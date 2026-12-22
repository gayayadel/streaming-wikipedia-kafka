"""Agrégation par fenêtres glissantes fixes (tumbling) en temps d'événement.

Principes, indépendants de Kafka (donc testables sans broker) :

* **Temps d'événement** : un événement compte dans la fenêtre de son horodatage
  métier, pas dans celle de son heure d'arrivée.
* **Watermark par partition** : pour chaque partition, `max(event_time vu) -
  allowed_lateness` ; le watermark global est le minimum sur toutes les partitions.
  Kafka ne garantit l'ordre qu'à l'intérieur d'une partition : sans ce minimum, un
  consommateur qui lit une partition en avance sur les autres fermerait des
  fenêtres trop tôt. Le résultat ne dépend donc pas de l'entrelacement des
  partitions. Une fenêtre se ferme quand le watermark dépasse sa fin.
* **Retardataires** : un événement qui arrive pour une fenêtre déjà fermée est
  compté à part (`late_events`) au lieu de corrompre un résultat déjà publié.
* **Déduplication** : la livraison Kafka est « au moins une fois » ; les doublons
  (même `event_id`) sont écartés grâce à un cache borné.
* **Reprise après crash** : le puits mémorise la fin de la dernière fenêtre
  publiée ; au redémarrage, les événements rejoués qui tombent dans une fenêtre
  déjà publiée sont ignorés, ce qui évite d'écraser un résultat complet par un
  résultat partiel. Avec les offsets ci-dessous, chaque fenêtre est publiée
  exactement une fois, même si Kafka redélivre des messages.
* **Offsets commitables** : on ne doit valider dans Kafka que les offsets dont
  *toutes* les fenêtres ont été écrites. Pour chaque partition, l'offset sûr est
  le plus petit offset encore retenu par une fenêtre ouverte.
"""

from __future__ import annotations

from collections import Counter, OrderedDict, defaultdict
from dataclasses import dataclass, field

from wikistream.schema import event_ts


@dataclass
class WindowAgg:
    window_start: float
    wiki: str
    events: int = 0
    edits: int = 0
    new_pages: int = 0
    bot_events: int = 0
    minor_edits: int = 0
    bytes_added: int = 0
    bytes_removed: int = 0
    titles: Counter = field(default_factory=Counter)

    def add(self, e: dict) -> None:
        self.events += 1
        self.edits += e["type"] == "edit"
        self.new_pages += e["type"] == "new"
        self.bot_events += e["bot"]
        self.minor_edits += e["minor"]
        if e["bytes_delta"] > 0:
            self.bytes_added += e["bytes_delta"]
        else:
            self.bytes_removed -= e["bytes_delta"]
        if e["type"] in ("edit", "new") and e["title"]:
            self.titles[e["title"]] += 1

    def as_row(self, window_size: int, top_n: int = 3) -> dict:
        return {
            "window_start": self.window_start,
            "window_end": self.window_start + window_size,
            "wiki": self.wiki,
            "events": self.events,
            "edits": self.edits,
            "new_pages": self.new_pages,
            "bot_events": self.bot_events,
            "minor_edits": self.minor_edits,
            "bytes_added": self.bytes_added,
            "bytes_removed": self.bytes_removed,
            "top_titles": [t for t, _ in self.titles.most_common(top_n)],
        }


class TumblingAggregator:
    def __init__(
        self,
        window_size: int = 60,
        allowed_lateness: int = 30,
        dedup_capacity: int = 200_000,
        published_until: float = float("-inf"),
        partitions: int | None = None,
    ):
        self.partitions = partitions  # nombre attendu ; None = partitions déjà vues
        self.window_size = window_size
        self.allowed_lateness = allowed_lateness
        self.watermark = float("-inf")
        self.max_ts: dict[int, float] = {}
        self.closed_until = published_until  # fin de la dernière fenêtre fermée
        self.published_until = published_until  # restauré depuis le puits au démarrage
        self.windows: dict[tuple[float, str], WindowAgg] = {}
        # offsets minimaux retenus par chaque fenêtre ouverte : {window_start: {partition: off}}
        self._held: dict[float, dict[int, int]] = defaultdict(dict)
        self._next_offset: dict[int, int] = {}
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._dedup_capacity = dedup_capacity
        self.stats = Counter()

    def _window_start(self, ts: float) -> float:
        return ts - ts % self.window_size

    def _is_duplicate(self, event_id: str) -> bool:
        if event_id in self._seen:
            self._seen.move_to_end(event_id)
            return True
        self._seen[event_id] = None
        if len(self._seen) > self._dedup_capacity:
            self._seen.popitem(last=False)
        return False

    def process(self, event: dict, partition: int = 0, offset: int = 0) -> list[dict]:
        """Intègre un événement ; renvoie les lignes des fenêtres qui viennent de se fermer."""
        self._next_offset[partition] = offset + 1
        if self._is_duplicate(event["event_id"]):
            self.stats["duplicates"] += 1
            return []
        ts = event_ts(event)
        start = self._window_start(ts)
        if start + self.window_size <= self.closed_until:
            if start + self.window_size <= self.published_until:
                self.stats["replayed_after_restart"] += 1
            else:
                self.stats["late_events"] += 1
            return []
        key = (start, event["wiki"])
        if key not in self.windows:
            self.windows[key] = WindowAgg(start, event["wiki"])
        self.windows[key].add(event)
        held = self._held[start]
        held[partition] = min(held.get(partition, offset), offset)
        self.stats["processed"] += 1
        if ts > self.max_ts.get(partition, float("-inf")):
            self.max_ts[partition] = ts
            if self.partitions is None or len(self.max_ts) >= self.partitions:
                self.watermark = min(self.max_ts.values()) - self.allowed_lateness
        return self._close_ready()

    def _close_ready(self, force: bool = False) -> list[dict]:
        ready = sorted(
            {s for s, _ in self.windows if force or s + self.window_size <= self.watermark}
        )
        rows = []
        for start in ready:
            for key in [k for k in self.windows if k[0] == start]:
                rows.append(self.windows.pop(key).as_row(self.window_size))
            self._held.pop(start, None)
            self.closed_until = max(self.closed_until, start + self.window_size)
        self.stats["windows_closed"] += len(rows)
        return rows

    def flush(self) -> list[dict]:
        """Ferme toutes les fenêtres (arrêt propre ou fin de rejeu)."""
        return self._close_ready(force=True)

    def committable_offsets(self) -> dict[int, int]:
        """Prochain offset à valider par partition, sans perdre d'état en cas de crash."""
        safe = dict(self._next_offset)
        for held in self._held.values():
            for partition, off in held.items():
                safe[partition] = min(safe[partition], off)
        return safe

"""Contrat de données : validation et normalisation d'un événement `recentchange`.

On ne garde que ce qui sert aux agrégats (minimisation des données) : le nom
d'utilisateur, le commentaire de modification et les URL ne sont jamais propagés
dans Kafka.
"""

from __future__ import annotations

from datetime import datetime, timezone

EVENT_TYPES = {"edit", "new", "log", "categorize", "external"}
USER_NAMESPACES = {2, 3}  # pages « Utilisateur: » et « Discussion utilisateur: »


class InvalidEvent(ValueError):
    """Événement non conforme au contrat : il part dans la file des rejets (DLQ)."""


def normalize(raw: dict) -> dict:
    try:
        meta = raw["meta"]
        event_id = str(meta["id"])
        event_time = datetime.fromisoformat(meta["dt"].replace("Z", "+00:00"))
        wiki = str(raw["wiki"])
        kind = str(raw["type"])
    except (KeyError, TypeError, ValueError) as exc:
        raise InvalidEvent(f"champ obligatoire manquant ou invalide : {exc}") from exc
    if kind not in EVENT_TYPES:
        raise InvalidEvent(f"type inconnu : {kind!r}")
    if event_time.tzinfo is None:
        raise InvalidEvent("horodatage sans fuseau")
    namespace = int(raw.get("namespace", 0))
    # le titre d'une page utilisateur contient un pseudonyme : on ne le propage pas
    title = "" if namespace in USER_NAMESPACES else str(raw.get("title", ""))
    length = raw.get("length") or {}
    old, new = length.get("old"), length.get("new")
    return {
        "event_id": event_id,
        "event_time": event_time.astimezone(timezone.utc).isoformat(timespec="milliseconds"),
        "wiki": wiki,
        "type": kind,
        "namespace": namespace,
        "title": title,
        "bot": bool(raw.get("bot", False)),
        "minor": bool(raw.get("minor", False)),
        "bytes_delta": (new or 0) - (old or 0) if kind in ("edit", "new") else 0,
    }


def event_ts(event: dict) -> float:
    """Horodatage métier (secondes epoch) d'un événement normalisé."""
    return datetime.fromisoformat(event["event_time"]).timestamp()

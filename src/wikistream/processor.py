"""Boucle de traitement : source de messages -> fenêtres -> puits -> commit des offsets.

La boucle ne dépend pas de Kafka : elle reçoit des `Message` (partition, offset,
valeur) et une fonction de commit. `kafka_io.py` fournit la version Kafka, les tests
une version en mémoire.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass

from wikistream.sink import DuckDBSink
from wikistream.windowing import TumblingAggregator

log = logging.getLogger("wikistream.processor")


@dataclass
class Message:
    partition: int
    offset: int
    value: bytes | None  # None = tick sans message (permet de commit / logger au repos)


def run(
    messages: Iterable[Message],
    sink: DuckDBSink,
    commit: Callable[[dict[int, int]], None],
    window_size: int = 60,
    allowed_lateness: int = 30,
    flush_at_end: bool = False,
    partitions: int | None = None,
) -> TumblingAggregator:
    agg = TumblingAggregator(
        window_size,
        allowed_lateness,
        published_until=sink.published_until(),
        partitions=partitions,
    )
    committed: dict[int, int] = {}

    def publish(rows: list[dict]) -> None:
        sink.write(rows, agg.closed_until, agg.stats)
        offsets = agg.committable_offsets()
        if offsets != committed:
            commit(offsets)  # toujours APRÈS l'écriture dans le puits
            committed.update(offsets)

    for msg in messages:
        if msg.value is None:
            continue
        try:
            event = json.loads(msg.value)
        except json.JSONDecodeError:
            agg.stats["unparseable"] += 1
            continue
        rows = agg.process(event, msg.partition, msg.offset)
        if rows:
            publish(rows)
            log.info(
                "%d fenêtres publiées (watermark %s), stats %s",
                len(rows),
                agg.watermark,
                dict(agg.stats),
            )
    if flush_at_end:
        publish(agg.flush())
    return agg

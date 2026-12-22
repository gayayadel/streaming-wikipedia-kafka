"""Exécution sans broker : rejoue des événements comme s'ils venaient de Kafka.

Sert au développement local (pas de Docker requis) et de référence pour le test
d'intégration : le résultat avec un vrai Kafka doit être identique.
"""

from __future__ import annotations

import gzip
import json
import zlib
from collections.abc import Iterable, Iterator
from pathlib import Path

from wikistream.processor import Message


def partition_for(key: str, partitions: int) -> int:
    return zlib.crc32(key.encode()) % partitions


def as_messages(events: Iterable[dict], partitions: int = 3) -> list[Message]:
    """Répartit les événements par clé (wiki) et numérote les offsets par partition,
    puis les entrelace dans l'ordre d'arrivée, comme le ferait un consommateur."""
    next_offset = [0] * partitions
    out = []
    for e in events:
        p = partition_for(e["wiki"], partitions)
        out.append(Message(p, next_offset[p], json.dumps(e, ensure_ascii=False).encode()))
        next_offset[p] += 1
    return out


def read_sample(path: Path) -> Iterator[dict]:
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            yield json.loads(line)

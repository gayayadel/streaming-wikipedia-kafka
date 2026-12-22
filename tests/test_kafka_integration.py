"""Test d'intégration avec un vrai broker (Redpanda, compatible Kafka).

Lancé dans la CI GitHub Actions (service Redpanda) ou en local avec
`docker compose up -d redpanda` puis `KAFKA_BOOTSTRAP=localhost:19092 pytest -m kafka`.
"""

import os
import uuid
from itertools import islice
from pathlib import Path

import pytest

from wikistream import kafka_io
from wikistream.local import as_messages, read_sample
from wikistream.processor import run
from wikistream.sink import DuckDBSink

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP")
SAMPLE = Path(__file__).resolve().parents[1] / "data" / "sample" / "recentchange.jsonl.gz"

pytestmark = [
    pytest.mark.kafka,
    pytest.mark.skipif(not BOOTSTRAP, reason="KAFKA_BOOTSTRAP non défini"),
]


def table(db):
    sink = DuckDBSink(db)
    rows = sink.con.execute(
        "SELECT window_start, wiki, events, edits, bot_events, bytes_added FROM window_stats "
        "ORDER BY 1, 2"
    ).fetchall()
    sink.close()
    return rows


def test_bout_en_bout_identique_au_rejeu_local(tmp_path, monkeypatch):
    # topics et groupe uniques : le test est rejouable sur le même broker
    suffix = uuid.uuid4().hex[:8]
    monkeypatch.setattr(kafka_io, "TOPIC", f"wiki.recentchange.{suffix}")
    monkeypatch.setattr(kafka_io, "DLQ_TOPIC", f"wiki.recentchange.dlq.{suffix}")
    monkeypatch.setattr(kafka_io, "GROUP_ID", f"test-{suffix}")
    events = list(islice(read_sample(SAMPLE), 20_000))
    invalid = [{"meta": {}, "type": "edit"}] * 3

    kafka_io.ensure_topics(BOOTSTRAP)
    source = [(None, e, e) for e in events] + [(None, None, r) for r in invalid]
    stats = kafka_io.produce(iter(source), BOOTSTRAP, None, None)
    assert stats == {"sent": len(events), "dlq": 3, "errors": 0}

    kafka_db = tmp_path / "kafka.duckdb"
    kafka_io.process(BOOTSTRAP, kafka_db, idle_timeout=15, flush_at_end=True)

    # Référence : même traitement sans broker. L'entrelacement des partitions diffère
    # (Kafka lit par lots), mais le watermark par partition rend le résultat identique.
    ref_db = tmp_path / "ref.duckdb"
    sink = DuckDBSink(ref_db)
    run(as_messages(events), sink, lambda _: None, flush_at_end=True, partitions=3)
    sink.close()

    kafka_rows, ref_rows = table(kafka_db), table(ref_db)
    assert sum(r[2] for r in kafka_rows) >= 0.99 * len(events)
    assert kafka_rows == ref_rows

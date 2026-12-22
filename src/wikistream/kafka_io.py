"""Entrées/sorties Kafka : producteur (flux Wikimedia ou rejeu) et consommateur.

wikistream produce --source live            # flux SSE réel -> Kafka
wikistream produce --source data/sample/recentchange.jsonl.gz
wikistream process --db data/wikistream.duckdb
wikistream simulate --source data/sample/recentchange.jsonl.gz   # sans broker
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import os
import signal
import time
from collections.abc import Iterator
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from wikistream.processor import Message, run
from wikistream.schema import InvalidEvent, normalize
from wikistream.sink import DuckDBSink
from wikistream.sse import stream_events

log = logging.getLogger("wikistream.kafka")

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC = "wiki.recentchange"
DLQ_TOPIC = "wiki.recentchange.dlq"
GROUP_ID = "wikistream-processor"


def ensure_topics(bootstrap: str = BOOTSTRAP, partitions: int = 3) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=10).topics
    new = [
        NewTopic(TOPIC, partitions, 1, config={"retention.ms": str(7 * 86_400_000)}),
        NewTopic(DLQ_TOPIC, 1, 1),
    ]
    todo = [t for t in new if t.topic not in existing]
    for topic, fut in admin.create_topics(todo).items():
        fut.result()
        log.info("topic créé : %s", topic)


# --------------------------------------------------------------------------- producteur


def live_source(checkpoint: Path) -> Iterator[tuple[str | None, dict | None, dict]]:
    """(id SSE, événement normalisé ou None si invalide, brut)."""
    last_id = checkpoint.read_text() if checkpoint.exists() else None
    if last_id:
        log.info("reprise du flux depuis le checkpoint")
    for sse_id, raw in stream_events(last_id):
        try:
            yield sse_id, normalize(raw), raw
        except InvalidEvent:
            yield sse_id, None, raw


def replay_source(path: Path, speedup: float | None) -> Iterator[tuple[None, dict | None, dict]]:
    """Rejoue un échantillon enregistré ; `speedup` respecte le rythme réel accéléré."""
    t0_event = t0_wall = None
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            event = json.loads(line)
            if speedup:
                from wikistream.schema import event_ts

                ts = event_ts(event)
                if t0_event is None:
                    t0_event, t0_wall = ts, time.monotonic()
                delay = (ts - t0_event) / speedup - (time.monotonic() - t0_wall)
                if delay > 0:
                    time.sleep(delay)
            yield None, event, event


def produce(source, bootstrap: str, checkpoint: Path | None, max_events: int | None) -> dict:
    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,  # pas de doublon côté producteur en cas de retry
            "acks": "all",
            "compression.type": "zstd",
            "linger.ms": 50,
        }
    )
    stats = {"sent": 0, "dlq": 0, "errors": 0}
    stop = False

    def on_signal(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    def on_delivery(err, _msg):
        if err:
            stats["errors"] += 1
            log.error("échec de livraison : %s", err)

    last_id = None
    for sse_id, event, raw in source:
        if event is None:
            producer.produce(DLQ_TOPIC, json.dumps(raw).encode(), on_delivery=on_delivery)
            stats["dlq"] += 1
        else:
            producer.produce(
                TOPIC,
                json.dumps(event, ensure_ascii=False).encode(),
                key=event["wiki"].encode(),
                on_delivery=on_delivery,
            )
            stats["sent"] += 1
        last_id = sse_id or last_id
        producer.poll(0)
        n = stats["sent"] + stats["dlq"]
        if checkpoint and last_id and n % 1000 == 0:
            producer.flush()  # le checkpoint n'avance qu'une fois les messages acquittés
            checkpoint.write_text(last_id)
        if n % 5000 == 0:
            log.info("%s", stats)
        if stop or (max_events and n >= max_events):
            break
    producer.flush()
    if checkpoint and last_id:
        checkpoint.write_text(last_id)
    log.info("producteur arrêté : %s", stats)
    return stats


# --------------------------------------------------------------------------- consommateur


def kafka_messages(consumer: Consumer, idle_timeout: float | None) -> Iterator[Message]:
    stop = False

    def on_signal(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    last_msg = time.monotonic()
    while not stop:
        msg = consumer.poll(1.0)
        if msg is None:
            if idle_timeout and time.monotonic() - last_msg > idle_timeout:
                log.info("aucun message depuis %.0fs : arrêt", idle_timeout)
                return
            yield Message(-1, -1, None)
            continue
        if msg.error():
            raise KafkaException(msg.error())
        last_msg = time.monotonic()
        yield Message(msg.partition(), msg.offset(), msg.value())


def process(bootstrap: str, db: Path, idle_timeout: float | None, flush_at_end: bool) -> dict:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,  # on valide nous-mêmes, après écriture du puits
            "isolation.level": "read_committed",
        }
    )
    consumer.subscribe([TOPIC])
    n_partitions = len(consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions)
    sink = DuckDBSink(db)

    def commit(offsets: dict[int, int]) -> None:
        consumer.commit(
            offsets=[TopicPartition(TOPIC, p, o) for p, o in offsets.items() if p >= 0],
            asynchronous=False,
        )

    try:
        agg = run(
            kafka_messages(consumer, idle_timeout),
            sink,
            commit,
            flush_at_end=flush_at_end,
            partitions=n_partitions,
        )
    finally:
        consumer.close()
        sink.close()
    log.info("consommateur arrêté : %s", dict(agg.stats))
    return dict(agg.stats)


def main() -> None:
    parser = argparse.ArgumentParser(prog="wikistream", description=__doc__.splitlines()[0])
    parser.add_argument("--bootstrap", default=BOOTSTRAP)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init", help="crée les topics")
    p = sub.add_parser("produce")
    p.add_argument("--source", default="live", help="'live' ou chemin d'un .jsonl.gz")
    p.add_argument("--speedup", type=float, default=None)
    p.add_argument("--checkpoint", type=Path, default=Path("data/sse_checkpoint.txt"))
    p.add_argument("--max-events", type=int, default=None)
    c = sub.add_parser("process")
    c.add_argument("--db", type=Path, default=Path("data/wikistream.duckdb"))
    c.add_argument("--idle-timeout", type=float, default=None)
    c.add_argument("--flush-at-end", action="store_true")
    s = sub.add_parser("simulate", help="rejoue un échantillon sans Kafka")
    s.add_argument("--source", type=Path, default=Path("data/sample/recentchange.jsonl.gz"))
    s.add_argument("--db", type=Path, default=Path("data/wikistream.duckdb"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.cmd == "init":
        ensure_topics(args.bootstrap)
    elif args.cmd == "produce":
        ensure_topics(args.bootstrap)
        if args.source == "live":
            args.checkpoint.parent.mkdir(parents=True, exist_ok=True)
            src = live_source(args.checkpoint)
            produce(src, args.bootstrap, args.checkpoint, args.max_events)
        else:
            produce(
                replay_source(Path(args.source), args.speedup),
                args.bootstrap,
                None,
                args.max_events,
            )
    elif args.cmd == "simulate":
        from wikistream.local import as_messages, read_sample

        sink = DuckDBSink(args.db)
        agg = run(
            as_messages(read_sample(args.source)),
            sink,
            lambda _: None,
            flush_at_end=True,
            partitions=3,
        )
        sink.close()
        log.info("simulation terminée : %s", dict(agg.stats))
    else:
        args.db.parent.mkdir(parents=True, exist_ok=True)
        process(args.bootstrap, args.db, args.idle_timeout, args.flush_at_end)


if __name__ == "__main__":
    main()

"""Enregistre un échantillon du flux réel (événements normalisés) pour le rejeu et les tests."""

from __future__ import annotations

import argparse
import gzip
import json
import time
from pathlib import Path

from wikistream.schema import InvalidEvent, normalize
from wikistream.sse import stream_events


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--minutes", type=float, default=10)
    parser.add_argument("--out", type=Path, default=Path("data/sample/recentchange.jsonl.gz"))
    args = parser.parse_args()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + args.minutes * 60
    n_ok = n_bad = 0
    with gzip.open(args.out, "wt", encoding="utf-8") as f:
        for _, raw in stream_events():
            try:
                f.write(json.dumps(normalize(raw), ensure_ascii=False) + "\n")
                n_ok += 1
            except InvalidEvent:
                n_bad += 1
            if time.monotonic() > deadline:
                break
    print(f"{n_ok} événements enregistrés, {n_bad} rejetés -> {args.out}")


if __name__ == "__main__":
    main()

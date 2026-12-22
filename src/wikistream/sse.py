"""Client Server-Sent Events minimal, avec reprise via `Last-Event-ID`."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterator

import requests

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = "wikistream-kafka/1.0 (projet open data)"

log = logging.getLogger("wikistream.sse")


def parse_sse(lines: Iterator[str]) -> Iterator[tuple[str | None, str]]:
    """Transforme un flux de lignes SSE en couples (id, data)."""
    event_id, data = None, []
    for line in lines:
        if line == "":
            if data:
                yield event_id, "\n".join(data)
            event_id, data = None, []
        elif line.startswith(":"):
            continue  # commentaire / keep-alive
        else:
            field, _, value = line.partition(":")
            value = value[1:] if value.startswith(" ") else value
            if field == "data":
                data.append(value)
            elif field == "id":
                event_id = value


def stream_events(
    last_event_id: str | None = None, url: str = STREAM_URL, max_backoff: float = 60.0
) -> Iterator[tuple[str | None, dict]]:
    """Itère indéfiniment sur le flux ; se reconnecte en reprenant au dernier id reçu."""
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT, "Accept": "text/event-stream"})
    backoff = 1.0
    while True:
        headers = {"Last-Event-ID": last_event_id} if last_event_id else {}
        try:
            with session.get(url, headers=headers, stream=True, timeout=(10, 60)) as resp:
                resp.raise_for_status()
                backoff = 1.0
                lines = resp.iter_lines(decode_unicode=True)
                for event_id, data in parse_sse(line or "" for line in lines):
                    try:
                        payload = json.loads(data)
                    except json.JSONDecodeError:
                        payload = {"_unparseable": data}
                    if event_id:
                        last_event_id = event_id
                    yield last_event_id, payload
        except requests.RequestException as exc:
            log.warning("flux interrompu (%s), reconnexion dans %.0fs", exc, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, max_backoff)

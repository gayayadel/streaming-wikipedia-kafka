from datetime import datetime, timedelta, timezone

T0 = datetime(2026, 12, 22, 9, 0, tzinfo=timezone.utc)


def ev(i, second: float, wiki="frwiki", kind="edit", bot=False, delta=10, title=None):
    """Événement normalisé, `second` = décalage en secondes depuis T0."""
    return {
        "event_id": f"id-{i}",
        "event_time": (T0 + timedelta(seconds=second)).isoformat(timespec="milliseconds"),
        "wiki": wiki,
        "type": kind,
        "namespace": 0,
        "title": title or f"Page {i % 3}",
        "bot": bot,
        "minor": False,
        "bytes_delta": delta,
    }


def raw_event(**overrides):
    raw = {
        "meta": {"id": "abc", "dt": "2026-12-22T09:04:13.414Z", "domain": "fr.wikipedia.org"},
        "type": "edit",
        "namespace": 0,
        "title": "Paris",
        "user": "QuelquUn",
        "comment": "correction",
        "bot": False,
        "minor": True,
        "length": {"old": 100, "new": 130},
        "wiki": "frwiki",
    }
    raw.update(overrides)
    return raw

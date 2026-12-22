"""Puits DuckDB idempotent : upsert par (fenêtre, wiki) + état du traitement."""

from __future__ import annotations

from pathlib import Path

import duckdb

DDL = """
CREATE TABLE IF NOT EXISTS window_stats (
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    wiki         VARCHAR NOT NULL,
    events       INTEGER NOT NULL,
    edits        INTEGER NOT NULL,
    new_pages    INTEGER NOT NULL,
    bot_events   INTEGER NOT NULL,
    minor_edits  INTEGER NOT NULL,
    bytes_added  BIGINT NOT NULL,
    bytes_removed BIGINT NOT NULL,
    top_titles   VARCHAR[],
    written_at   TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (window_start, wiki)
);
CREATE TABLE IF NOT EXISTS processor_state (
    id INTEGER PRIMARY KEY,
    published_until DOUBLE,
    duplicates BIGINT,
    late_events BIGINT
);
"""


class DuckDBSink:
    def __init__(self, path: Path | str):
        self.con = duckdb.connect(str(path))
        self.con.execute("SET TimeZone = 'UTC'")
        self.con.execute(DDL)

    def published_until(self) -> float:
        row = self.con.execute(
            "SELECT published_until FROM processor_state WHERE id = 1"
        ).fetchall()
        return row[0][0] if row else float("-inf")

    def write(self, rows: list[dict], published_until: float, stats: dict) -> None:
        """Écrit les fenêtres et l'état dans une seule transaction."""
        self.con.execute("BEGIN")
        try:
            if rows:
                self.con.executemany(
                    """INSERT OR REPLACE INTO window_stats
                       (window_start, window_end, wiki, events, edits, new_pages, bot_events,
                        minor_edits, bytes_added, bytes_removed, top_titles)
                       VALUES (to_timestamp(?), to_timestamp(?), ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    [
                        (
                            r["window_start"],
                            r["window_end"],
                            r["wiki"],
                            r["events"],
                            r["edits"],
                            r["new_pages"],
                            r["bot_events"],
                            r["minor_edits"],
                            r["bytes_added"],
                            r["bytes_removed"],
                            r["top_titles"],
                        )
                        for r in rows
                    ],
                )
            self.con.execute(
                "INSERT OR REPLACE INTO processor_state VALUES (1, ?, ?, ?)",
                (published_until, stats.get("duplicates", 0), stats.get("late_events", 0)),
            )
            self.con.execute("COMMIT")
        except Exception:
            self.con.execute("ROLLBACK")
            raise

    def close(self) -> None:
        self.con.close()

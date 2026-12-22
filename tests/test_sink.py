from conftest import ev

from wikistream.local import as_messages
from wikistream.processor import run
from wikistream.sink import DuckDBSink


def test_pipeline_local_idempotent(tmp_path):
    events = [ev(i, i * 7, wiki=["frwiki", "enwiki"][i % 2]) for i in range(100)]
    db = tmp_path / "w.duckdb"
    commits = []
    sink = DuckDBSink(db)
    run(as_messages(events), sink, commits.append, flush_at_end=True)
    totals = sink.con.execute("SELECT count(*), sum(events) FROM window_stats").fetchall()[0]
    assert totals[1] == 100
    assert commits, "les offsets doivent être validés après écriture"

    # rejouer les mêmes messages ne change rien (upsert + état publié)
    run(as_messages(events), sink, commits.append, flush_at_end=True)
    assert (
        sink.con.execute("SELECT count(*), sum(events) FROM window_stats").fetchall()[0] == totals
    )
    sink.close()

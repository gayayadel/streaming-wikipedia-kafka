import json
import random

from conftest import T0, ev

from wikistream.local import as_messages
from wikistream.windowing import TumblingAggregator

W0 = T0.timestamp()


def run_all(agg, events):
    rows = []
    for i, e in enumerate(events):
        rows += agg.process(e, 0, i)
    return rows


def test_fenetres_en_temps_d_evenement():
    agg = TumblingAggregator(window_size=60, allowed_lateness=10)
    rows = run_all(agg, [ev(1, 5), ev(2, 50, bot=True), ev(3, 59, wiki="enwiki"), ev(4, 68)])
    assert rows == []  # watermark = 58 : la fenêtre [0, 60) reste ouverte
    rows = agg.process(ev(5, 55), 0, 5)  # en retard mais dans la tolérance : accepté
    rows += agg.process(ev(6, 71), 0, 6)  # watermark = 61 : fermeture
    assert {(r["wiki"], r["events"], r["bot_events"]) for r in rows} == {
        ("frwiki", 3, 1),
        ("enwiki", 1, 0),
    }
    assert all(r["window_start"] == W0 for r in rows)


def test_retardataire_compte_a_part():
    agg = TumblingAggregator(window_size=60, allowed_lateness=0)
    run_all(agg, [ev(1, 10), ev(2, 61)])  # ferme [0, 60)
    assert agg.process(ev(3, 30), 0, 2) == []
    assert agg.stats["late_events"] == 1


def test_doublon_ecarte():
    agg = TumblingAggregator()
    run_all(agg, [ev(1, 1), ev(1, 1), ev(2, 2)])
    rows = agg.flush()
    assert rows[0]["events"] == 2 and agg.stats["duplicates"] == 1


def test_agregats_et_top_titres():
    agg = TumblingAggregator()
    run_all(
        agg,
        [
            ev(1, 1, delta=100, title="A"),
            ev(2, 2, delta=-40, title="A"),
            ev(3, 3, kind="new", delta=500, title="B"),
            ev(4, 4, kind="log", delta=0),
        ],
    )
    (row,) = agg.flush()
    assert (row["edits"], row["new_pages"], row["bytes_added"], row["bytes_removed"]) == (
        2,
        1,
        600,
        40,
    )
    assert row["top_titles"] == ["A", "B"]


def test_offsets_commitables_retenus_par_les_fenetres_ouvertes():
    agg = TumblingAggregator(window_size=60, allowed_lateness=0, partitions=2)
    agg.process(ev(1, 10), 0, 100)
    agg.process(ev(2, 15), 1, 7)
    agg.process(ev(3, 70), 0, 101)
    agg.process(ev(4, 75), 1, 8)  # watermark 70 : ferme [0, 60)
    assert agg.committable_offsets() == {0: 101, 1: 8}  # retenus par [60, 120)
    agg.process(ev(5, 130), 0, 102)
    agg.process(ev(6, 125), 1, 9)  # watermark 125 : ferme [60, 120)
    assert agg.committable_offsets() == {0: 102, 1: 9}


def _simulate(messages, crash_at=None, window=60, lateness=20):
    """Rejoue `messages` ; si `crash_at`, simule un crash puis une reprise
    depuis les derniers offsets validés, avec l'état publié restauré."""
    published: dict = {}
    state = {"until": float("-inf"), "committed": {}}

    def consume(msgs):
        agg = TumblingAggregator(window, lateness, published_until=state["until"], partitions=3)
        for n, m in enumerate(msgs):
            if crash_at is not None and n == crash_at:
                return False
            rows = agg.process(json.loads(m.value), m.partition, m.offset)
            if rows:
                for r in rows:
                    published[(r["window_start"], r["wiki"])] = r
                state["until"] = agg.closed_until
                state["committed"] = agg.committable_offsets()
        for r in agg.flush():
            published[(r["window_start"], r["wiki"])] = r
        return True

    if not consume(messages):
        crash_at = None
        restart = [m for m in messages if m.offset >= state["committed"].get(m.partition, 0)]
        consume(restart)
    return published


def test_reprise_apres_crash_donne_le_meme_resultat():
    rng = random.Random(0)
    wikis = ["frwiki", "enwiki", "dewiki", "wikidatawiki", "commonswiki"]
    events, t = [], 0.0
    for i in range(3000):
        t += rng.expovariate(10)
        jitter = rng.uniform(0, 8)  # désordre léger, inférieur à la tolérance de retard
        events.append(ev(i, t - jitter, wiki=rng.choice(wikis), bot=rng.random() < 0.3))
    messages = as_messages(events, partitions=3)
    reference = _simulate(messages)
    for crash_at in (1, 500, 1234, 2999):
        assert _simulate(messages, crash_at=crash_at) == reference, crash_at


def test_resultat_independant_de_l_entrelacement_des_partitions():
    """Lire une partition entière avant les autres (comme un consommateur Kafka qui
    rattrape son retard) doit donner exactement les mêmes fenêtres."""
    rng = random.Random(1)
    events = [
        ev(i, i * 0.3 + rng.uniform(0, 5), wiki=rng.choice(["a", "b", "c", "d"]))
        for i in range(2000)
    ]
    messages = as_messages(events, partitions=3)

    def windows(msgs):
        agg = TumblingAggregator(60, 20, partitions=3)
        rows = []
        for m in msgs:
            rows += agg.process(json.loads(m.value), m.partition, m.offset)
        rows += agg.flush()
        assert agg.stats["late_events"] == 0
        return sorted((r["window_start"], r["wiki"], r["events"]) for r in rows)

    by_partition = sorted(messages, key=lambda m: (m.partition, m.offset))
    assert windows(by_partition) == windows(messages)

import pytest
from conftest import raw_event

from wikistream.schema import InvalidEvent, normalize
from wikistream.sse import parse_sse


def test_normalize_minimise_les_donnees():
    e = normalize(raw_event())
    assert e == {
        "event_id": "abc",
        "event_time": "2026-12-22T09:04:13.414+00:00",
        "wiki": "frwiki",
        "type": "edit",
        "namespace": 0,
        "title": "Paris",
        "bot": False,
        "minor": True,
        "bytes_delta": 30,
    }
    assert "user" not in e and "comment" not in e


def test_titre_des_pages_utilisateur_masque():
    assert normalize(raw_event(namespace=2, title="Utilisateur:QuelquUn"))["title"] == ""


def test_nouvelle_page_sans_ancienne_longueur():
    assert normalize(raw_event(type="new", length={"new": 500}))["bytes_delta"] == 500


def test_log_n_a_pas_de_volume():
    assert normalize(raw_event(type="log", length=None))["bytes_delta"] == 0


@pytest.mark.parametrize(
    "overrides",
    [
        {"meta": {}},
        {"type": "inconnu"},
        {"meta": {"id": "x", "dt": "pas une date"}},
        {"meta": {"id": "x", "dt": "2026-12-22T09:04:13"}},  # sans fuseau
    ],
)
def test_evenements_invalides(overrides):
    raw = raw_event(**overrides)
    with pytest.raises(InvalidEvent):
        normalize(raw)


def test_parse_sse():
    lines = [":ok", "", "event: message", "id: 42", 'data: {"a":', "data: 1}", "", "data: x", ""]
    assert list(parse_sse(iter(lines))) == [("42", '{"a":\n1}'), (None, "x")]

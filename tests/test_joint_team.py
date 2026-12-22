"""Essen's U12 plays the NRW league in Oberhausen's team: those games, and only those, join its calendar."""

import sqlite3

import pytest
import requests

import combine
import config
import main
import scraper

ESSEN, HOST = "SG Wasserball Essen", "WSG Oberhausen 97/27"
RUHR, NRW = "U12 Ruhrgebietsliga - Gruppe A mixed", "U12 NRW - Gruppe B mixed"


def _game(game_id, home, away, competition):
    return {"id": game_id, "season": "2026/2027", "competition": competition,
            "game_date": "2099-01-16", "game_time": "16:00", "home_team": home, "away_team": away,
            "status": "scheduled", "detail_url": f"https://example.org/{game_id}"}


OWN = [_game("2026_261_A_1", ESSEN, HOST, RUHR), _game("2026_261_A_2", ESSEN, "Duisburger SV 1898", RUHR),
       _game("2026_196__1", ESSEN, "Stolberger SV 1910", "NRW Oberliga männlich")]
JOINT = [_game("2026_200_B_1", HOST, "SC Aqua Köln", NRW), _game("2026_200_B_16", "Düsseldorfer SC 1898", HOST, NRW)]
THEIRS = [_game("2026_261_A_4", HOST, "ASC Duisburg", RUHR), _game("2026_212__4", HOST, "TPSK", "Ruhrgebietsliga männlich"),
          _game("2026_200_B_9", "SC Aqua Köln", "Aachener SV 06", NRW), OWN[0]]


@pytest.fixture
def portal(tmp_path, monkeypatch):
    """The DSV: one listing per club id; an exception instead of a list is raised."""
    out = tmp_path / "output"
    monkeypatch.setattr(main, "OUTPUT_DIR", out)
    monkeypatch.setattr(combine, "CUSTOM_EVENTS_JSON", tmp_path / "custom_events.json")
    monkeypatch.setattr(combine, "LEGACY_CUSTOM_EVENTS_DB", out / "custom_events.db")
    listings = {"6638": OWN, "6552": JOINT + THEIRS}
    asked = []

    def fetch(key, club_id="6638"):
        asked.append((key, club_id))
        if isinstance(listings[club_id], Exception):
            raise listings[club_id]
        return club_id

    monkeypatch.setattr(scraper, "fetch_club_page", fetch)
    monkeypatch.setattr(scraper, "parse_games", lambda html, _key: [dict(g) for g in listings[html]])
    monkeypatch.setattr(config, "REQUEST_DELAY", 0)
    listings["asked"] = asked
    return listings


def _run(keys=("2026",)):
    return main.cmd_scrape(list(keys), fetch_details=False, write_ics_files=True)


def _ids(slug):
    conn = sqlite3.connect(main.OUTPUT_DIR / f"{slug}.db")
    ids = {r[0] for r in conn.execute("SELECT id FROM games")}
    conn.close()
    text = (main.OUTPUT_DIR.parent / f"{slug}.ics").read_text(encoding="utf-8")
    assert {line[4:].split("@")[0] for line in text.splitlines() if line.startswith("UID:")} == ids
    return ids


OWN_U12 = {"2026_261_A_1", "2026_261_A_2"}
JOINT_IDS = {"2026_200_B_1", "2026_200_B_16"}


@pytest.mark.usefixtures("portal")
def test_only_the_joint_league_joins_the_u12_calendar():
    assert _run() == 0
    assert _ids("sgw_essen_u12") == OWN_U12 | JOINT_IDS
    assert _ids("sgw_essen_herren_1") == {"2026_196__1"}
    assert not JOINT_IDS & {i.split("@")[0] for i in (main.OUTPUT_DIR.parent / "sgw_termine.ics").read_text(
        encoding="utf-8").replace("UID:", "").splitlines()}


def test_a_withdrawn_joint_game_disappears(portal):
    _run()
    portal["6552"] = JOINT[1:] + THEIRS
    _run()
    assert _ids("sgw_essen_u12") == OWN_U12 | {"2026_200_B_16"}


@pytest.mark.parametrize("listing", [requests.ConnectionError("down"), RuntimeError("no form"), [], THEIRS])
def test_trouble_with_the_other_clubs_page_neither_stops_the_run_nor_loses_games(portal, listing, capsys):
    more = [_game(f"2026_261_A_{n}", ESSEN, "ASC Duisburg", RUHR) for n in range(20, 26)]
    portal["6638"] = OWN + more
    _run()
    portal["6552"] = listing
    assert _run() == 0
    assert _ids("sgw_essen_u12") >= JOINT_IDS
    assert "WARNING" in capsys.readouterr().out


def test_a_short_own_listing_does_not_cost_the_own_games(portal, capsys):
    """The joint games must not make an incomplete own page look complete."""
    _run()
    portal["6638"] = OWN[2:]
    _run()
    assert _ids("sgw_essen_u12") == OWN_U12 | JOINT_IDS
    assert "no longer listed" not in capsys.readouterr().out


def test_other_seasons_do_not_ask_the_other_club(portal):
    _run(("2025",))
    assert portal["asked"] == [("2025", "6638")]


class _Page:
    text = "<form></form>"
    apparent_encoding = encoding = "utf-8"

    def raise_for_status(self):
        pass


def test_the_page_is_requested_for_the_other_club(monkeypatch):
    posted = []

    class Session:
        def get(self, _url, **_kwargs):
            return _Page()

        def post(self, _url, data, **_kwargs):
            posted.append(data["ClubsClubsSelect"])
            return _Page()

    monkeypatch.setattr(scraper, "_session", Session)
    scraper.fetch_club_page("2026", "6552")
    scraper.fetch_club_page("2026")
    assert posted == ["6552", config.CLUB_ID]

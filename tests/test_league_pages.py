"""The DSV club page leaves out away games of "Masters" teams; the league page has them.

league_page_2026.html is the real women's league of 2026-12-22, cut to its tables.
"""

import sqlite3
from pathlib import Path

import pytest
import requests

import combine
import config
import main
import scraper

PAGE = (Path(__file__).parent / "fixtures" / "league_page_2026.html").read_text(encoding="utf-8")
LEAGUE = "Ruhrgebietsliga weiblich"
MASTERS = "SG Wasserball Essen Masters"
BASE = "https://dsvdaten.dsv.de/Modules/WB/"
LEAGUE_URL = f"{BASE}League.aspx?Season=2026&LeagueID=225&Group=&LeagueKind=L"
AWAY = {f"2026_225__{n}" for n in (4, 5, 17, 20)}
UNDATED = "2026_225__7"  # a home game, also only on the league page
ADDED = AWAY | {UNDATED}


def _url(league, n, page="Game"):
    return f"{BASE}{page}.aspx?Season=2026&LeagueID={league}&Group=&LeagueKind=L&GameID={n}"


def _game(league, n, home, away, competition=LEAGUE):
    return {"id": f"2026_{league}__{n}", "season": "2026/2027", "competition": competition,
            "game_date": "2099-01-16", "game_time": "16:00", "home_team": home, "away_team": away,
            "status": "scheduled", "detail_url": _url(league, n)}


def _ours(games):
    return {g["id"] for g in games if config.CLUB.own_teams(g)}


# What the club page lists: the women's games without the ones only the league page has.
LISTED = [g for g in scraper.parse_league_games(PAGE, LEAGUE, "2026")
          if config.CLUB.own_teams(g) and g["id"] not in ADDED]
FOREIGN = _game(999, 1, "Duisburg 98", "TPSK", "Fremde Liga")


def test_a_league_page_yields_the_same_rows_as_a_club_page():
    game = next(g for g in scraper.parse_league_games(PAGE, LEAGUE, "2026") if g["id"] == "2026_225__4")
    assert game == {
        "id": "2026_225__4", "competition": LEAGUE, "season": "2026/2027",
        "game_date": "2026-11-26", "game_time": "20:15",
        "home_team": "WSG Vest", "away_team": MASTERS, "home_score": 10, "away_score": 4,
        "status": "played", "detail_url": _url(225, 4)}


def test_a_page_without_a_schedule_yields_nothing():
    assert scraper.parse_league_games("<table><tr><th>Platz</th></tr></table>", LEAGUE, "2026") == []


@pytest.mark.parametrize(("url", "league"), [
    (_url(225, 4), LEAGUE_URL),
    (f"{BASE}Game.aspx?Season=2026&LeagueID=261&Group=A&LeagueKind=L&GameID=1",
     f"{BASE}League.aspx?Season=2026&LeagueID=261&Group=A&LeagueKind=L"),
    ("https://example.org/3", None), ("", None),
])
def test_the_league_page_follows_from_the_game_page(url, league):
    assert scraper.league_url(url) == league


@pytest.fixture
def portal(tmp_path, monkeypatch):
    """The DSV: `listing` is the club page, `league` the answer to every league page."""
    out = tmp_path / "output"
    monkeypatch.setattr(main, "OUTPUT_DIR", out)
    monkeypatch.setattr(combine, "CUSTOM_EVENTS_JSON", tmp_path / "custom_events.json")
    monkeypatch.setattr(combine, "LEGACY_CUSTOM_EVENTS_DB", out / "custom_events.db")
    monkeypatch.setattr(config, "REQUEST_DELAY", 0)
    state = {"listing": [*LISTED, FOREIGN], "league": PAGE, "asked": []}

    def league_page(url):
        state["asked"].append(url)
        if isinstance(state["league"], Exception):
            raise state["league"]
        return state["league"]

    monkeypatch.setattr(scraper, "fetch_club_page", lambda _key, _club="": "")
    monkeypatch.setattr(scraper, "parse_games", lambda _html, _key: [dict(g) for g in state["listing"]])
    monkeypatch.setattr(scraper, "fetch_league_page", league_page)
    return state


def _run():
    return main.cmd_scrape(["2026"], fetch_details=False, write_ics_files=True)


def _women():
    conn = sqlite3.connect(main.OUTPUT_DIR / "sgw_essen_damen.db")
    ids = {r[0] for r in conn.execute("SELECT id FROM games")}
    conn.close()
    return ids


def test_away_games_missing_on_the_club_page_join_the_calendar(portal):
    assert _run() == 0
    assert _women() == _ours(LISTED) | ADDED
    text = (main.OUTPUT_DIR.parent / "sgw_essen_damen.ics").read_text(encoding="utf-8")
    assert all(f"UID:{i}@" in text for i in AWAY)
    assert UNDATED not in text
    assert portal["asked"] == [LEAGUE_URL], "one request per league we play in, none for others"


@pytest.mark.parametrize("answer", [None, "<html>Wartung</html>", requests.ConnectionError("down"),
                                    PAGE.replace("Essen", "Anderswo")],
                         ids=["no answer", "no schedule", "exception", "without our games"])
def test_an_unreadable_league_page_neither_stops_the_run_nor_loses_games(portal, answer, capsys):
    _run()
    portal["league"] = answer
    assert _run() == 0
    assert _women() == _ours(LISTED) | ADDED
    assert "WARNING" in capsys.readouterr().out


def test_an_away_game_the_league_page_drops_disappears(portal):
    _run()
    portal["league"] = PAGE.replace("GameID=17\"", "\"")
    _run()
    assert _women() == (_ours(LISTED) | ADDED) - {"2026_225__17"}


def test_games_of_other_leagues_are_still_pruned_when_one_league_page_fails(portal, monkeypatch):
    cup = [_game(251, n, MASTERS, "TPSK", "Pokalrunde Ruhrgebiet weiblich") for n in (1, 2)]
    portal["listing"] = [*LISTED, *cup]
    pages = {"225": PAGE, "251": None}
    monkeypatch.setattr(scraper, "fetch_league_page",
                        lambda url: pages[url.split("LeagueID=")[1][:3]])
    _run()
    portal["listing"] = [*LISTED[1:], cup[0]]
    pages["225"] = PAGE.replace(f"GameID={LISTED[0]['id'].split('_')[-1]}\"", "\"")
    _run()
    assert _women() == (_ours(LISTED[1:]) | ADDED | {c["id"] for c in cup})

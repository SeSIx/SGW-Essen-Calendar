"""The whole pipeline for another club: its own data folder, its names, nothing of Essen's.

Runs in a subprocess because the club is chosen once, when config is imported.
"""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = Path(__file__).parent / "fixtures"

MEN, SECOND, MASTERS = "WSG Oberhausen 97/27", "WSG Oberhausen 97/27 II", "WSG Oberhausen Masters"

# Stands in for the network: games come from games.json, every detail page is the club-internal one.
DRIVER = """
import json, sys
from pathlib import Path
import config, main, scraper
data = Path(sys.argv[1])
fetched = []
scraper.fetch_club_page = lambda key: ""
scraper.parse_games = lambda html, key: json.loads((data / "games.json").read_text())
def detail(url):
    fetched.append(url)
    return url
scraper.fetch_game_detail = detail
scraper.parse_game_detail = lambda html, url, team, home_team="", away_team="": {
    "venue": "AquaPark", "essen_players": [{"player_name": "Of " + team, "goals": 1}]}
config.REQUEST_DELAY = 0
code = main.cmd_scrape(["2026"], fetch_details=True, write_ics_files=True)
print("FETCHED", json.dumps(fetched))
sys.exit(code)
"""


def _game(n, home, away, competition="Ruhrgebietsliga männlich"):
    return {"id": f"2026_212__{n}", "season": "2026/2027", "competition": competition,
            "game_date": "2099-01-26", "game_time": "20:00", "home_team": home, "away_team": away,
            "status": "scheduled", "detail_url": f"https://example.org/{n}"}


INTERNAL = _game(3, MASTERS, MEN)
GAMES = [INTERNAL, _game(4, MEN, "Duisburg 98"), _game(5, MASTERS, "Duisburg 98"), _game(9, MEN, "TPSK"),
         _game(6, SECOND, "Duisburg 98", "Kreisliga Westfalen mixed"), _game(7, "Duisburg 98", "TPSK")]


@pytest.fixture
def folder(tmp_path):
    shutil.copy(FIXTURES / "club_wsg_oberhausen.toml", tmp_path / "club.toml")
    (tmp_path / "custom_events.json").write_text(json.dumps([
        {"id": "e1", "title": "Sommerfest", "start_date": "2099-07-01"}]), encoding="utf-8")
    return tmp_path


def _python(folder, *args):
    env = {**os.environ, "CALENDAR_ROOT": str(folder), "PYTHONPATH": str(ROOT)}
    return subprocess.run([sys.executable, *args], cwd=folder, env=env, capture_output=True, text=True)


def _run(folder, games=GAMES):
    (folder / "games.json").write_text(json.dumps(games), encoding="utf-8")
    done = _python(folder, "-c", DRIVER, str(folder))
    assert done.returncode == 0, done.stdout + done.stderr
    return done.stdout


def _ids(folder, name):
    text = (folder / f"{name}.ics").read_bytes().decode("utf-8").replace("\r\n ", "")
    return {line.removeprefix("UID:") for line in text.split("\r\n") if line.startswith("UID:")}


def _uid(*numbers):
    return {f"2026_212__{n}@wsg-oberhausen.local" for n in numbers}


def test_every_calendar_is_the_other_clubs(folder):
    _run(folder)
    names = {p.name for p in folder.glob("*.ics")}
    assert names == {f"wsgo_{t}.ics" for t in (
        "herren_1", "herren_2", "masters", "damen", "u16", "u14", "u12", "u10", "termine", "vereinstermine")}
    for path in folder.glob("*.ics"):
        text = path.read_text(encoding="utf-8")
        assert "essen" not in text.lower() and "sgw" not in text.lower(), path.name
        assert "PRODID:-//WSG Oberhausen//" in text
    assert "X-WR-CALNAME:WSG Oberhausen Masters\n" in (folder / "wsgo_masters.ics").read_text(encoding="utf-8")
    assert _ids(folder, "wsgo_vereinstermine") == {"custom-e1@wsg-oberhausen.local"}
    assert not list((folder / "output").glob("sgw_*"))


def test_an_internal_game_is_in_both_teams_calendars_and_fetched_once(folder):
    out = _run(folder)
    assert _ids(folder, "wsgo_masters") == _uid(3, 5)
    assert _ids(folder, "wsgo_herren_1") == _uid(3, 4, 9)
    assert _ids(folder, "wsgo_termine") == _uid(3, 4, 6, 9) | {"custom-e1@wsg-oberhausen.local"}
    assert out.count("https://example.org/3") == 1


def test_a_withdrawn_internal_game_leaves_every_calendar(folder):
    _run(folder)
    more = [_game(5, MASTERS, "Duisburg 98")]
    _run(folder, [g for g in GAMES if g is not INTERNAL and g["id"] != "2026_212__5"] + more)
    for name in ("wsgo_masters", "wsgo_herren_1", "wsgo_termine"):
        assert not _ids(folder, name) & _uid(3), name


def test_an_existing_calendar_of_a_team_without_games_is_kept(folder):
    old = b"BEGIN:VCALENDAR\r\nlast season\r\nEND:VCALENDAR\r\n"
    (folder / "wsgo_u14.ics").write_bytes(old)
    _run(folder)
    assert (folder / "wsgo_u14.ics").read_bytes() == old
    assert (folder / "wsgo_u10.ics").read_bytes().endswith(b"METHOD:PUBLISH\r\nEND:VCALENDAR\r\n")


def _players(folder, slug):
    conn = sqlite3.connect(folder / "output" / f"{slug}.db")
    rows = conn.execute("SELECT game_id, player_name FROM player_stats").fetchall()
    conn.close()
    return set(rows)


def test_player_statistics_are_stored_only_where_the_club_wants_them(folder):
    _run(folder)
    assert _players(folder, "wsgo_masters") == set()

    shutil.rmtree(folder / "output")
    toml = folder / "club.toml"
    toml.write_text(toml.read_text(encoding="utf-8").replace("players = false", "players = true"), encoding="utf-8")
    _run(folder)
    assert ("2026_212__3", f"Of {MASTERS}") in _players(folder, "wsgo_masters")
    assert ("2026_212__3", f"Of {MEN}") in _players(folder, "wsgo_herren_1")


def test_a_folder_without_club_toml_is_refused(tmp_path):
    done = _python(tmp_path, str(ROOT / "main.py"), "--summary")
    assert done.returncode != 0
    assert "club.toml" in done.stderr and "Traceback" not in done.stderr


def test_the_club_id_reaches_the_scraper(folder):
    done = _python(folder, "-c", "import scraper; print(scraper.CLUB_ID)")
    assert done.stdout.strip() == "6552"


def test_an_undated_internal_game_is_reported_once(folder):
    out = _run(folder, [*GAMES, {**_game(8, MASTERS, MEN), "game_date": None}])
    assert "1 game(s) have no date" in out

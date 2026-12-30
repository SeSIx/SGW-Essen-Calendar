"""Schema and upsert behaviour — the scraper reruns twice a day, so upserts must be idempotent."""

import db

GAME = {
    "id": "g1", "season": "2025", "competition": "Ruhrgebietsliga männlich",
    "game_date": "2026-01-19", "game_time": "20:20",
    "home_team": "SG Wasserball Essen II", "away_team": "Wfr. 1912 Mülheim Masters",
    "status": "scheduled",
}


def test_upsert_is_idempotent(tmp_path):
    conn = db.init_db(str(tmp_path / "t.db"))
    for _ in range(3):
        db.upsert_game(conn, GAME)
    conn.commit()
    assert conn.execute("SELECT COUNT(*) FROM games").fetchone()[0] == 1


def test_upsert_updates_result_without_duplicating(tmp_path):
    conn = db.init_db(str(tmp_path / "t.db"))
    db.upsert_game(conn, GAME)
    db.upsert_game(conn, {**GAME, "status": "played", "home_score": 21, "away_score": 10})
    conn.commit()
    rows = conn.execute("SELECT status, home_score, away_score FROM games").fetchall()
    assert rows == [("played", 21, 10)]


def test_slug_separates_teams_and_age_groups():
    assert db.slug_for_team("SG Wasserball Essen", "NRW Verbandsliga - Gruppe C") == "sgw_essen_herren_1"
    assert db.slug_for_team("SG Wasserball Essen II", "Ruhrgebietsliga männlich") == "sgw_essen_herren_2"
    for comp, expected in [
        ("U12 Ruhrgebietsliga - Gruppe A", "sgw_essen_u12"),
        ("U14 Ruhrgebietsliga", "sgw_essen_u14"),
        ("U16 Ruhrgebietsliga", "sgw_essen_u16"),
        ("Ruhrgebietsliga weiblich", "sgw_essen_damen"),
    ]:
        assert db.slug_for_team("SG Wasserball Essen", comp) == expected


FULL = {
    **GAME, "status": "played", "home_score": 21, "away_score": 10,
    "venue": 'Freibad Dellwig "Hesse"',
    "venue_address": "Scheppmannskamp 6, 45357 Essen",
    "referee_1": "Mustermann", "protocol_url": "https://dsvdaten.dsv.de/protocol/1",
}
# What the club page alone provides for the same fixture: no venue, no referees,
# no protocol link — but it agrees with the detail page on status and score.
STUB = {**GAME, "status": "played", "home_score": 21, "away_score": 10}


def test_stub_upsert_must_not_erase_detail_data(tmp_path):
    """The club page carries no venue or referees. Re-upserting a stub after a
    detail fetch must not wipe what the detail page already delivered."""
    conn = db.init_db(str(tmp_path / "t.db"))
    db.upsert_game(conn, FULL)
    db.upsert_game(conn, STUB)
    conn.commit()
    row = conn.execute(
        "SELECT venue, venue_address, referee_1, home_score, away_score, protocol_url "
        "FROM games WHERE id = ?", (GAME["id"],)
    ).fetchone()
    assert row == ('Freibad Dellwig "Hesse"', "Scheppmannskamp 6, 45357 Essen",
                   "Mustermann", 21, 10, "https://dsvdaten.dsv.de/protocol/1")


def test_a_date_removed_upstream_does_not_empty_the_calendar_entry(tmp_path):
    """DSV drops the date when it re-grades a fixture. Keeping the last known
    date keeps the entry in subscribers' calendars instead of silently deleting it."""
    conn = db.init_db(str(tmp_path / "t.db"))
    db.upsert_game(conn, {**GAME, "game_date": "2026-06-28", "game_time": "20:00"})
    db.upsert_game(conn, {**GAME, "game_date": "", "game_time": ""})
    conn.commit()
    assert conn.execute("SELECT game_date, game_time FROM games").fetchone() == ("2026-06-28", "20:00")


def test_real_updates_still_apply(tmp_path):
    """Preserving old values must not freeze the record: any non-empty value wins."""
    conn = db.init_db(str(tmp_path / "t.db"))
    db.upsert_game(conn, FULL)
    db.upsert_game(conn, {**FULL, "game_time": "18:45", "venue": "Sportbad Thurmfeld",
                          "home_score": 22})
    conn.commit()
    row = conn.execute("SELECT game_time, venue, home_score FROM games").fetchone()
    assert row == ("18:45", "Sportbad Thurmfeld", 22)


def test_zero_score_is_a_real_value_not_an_empty_one(tmp_path):
    """A 10:0 forfeit must survive; 0 is data, not absence."""
    conn = db.init_db(str(tmp_path / "t.db"))
    db.upsert_game(conn, {**FULL, "home_score": 10, "away_score": 0})
    db.upsert_game(conn, {**GAME, "status": "played"})  # stub carries no score at all
    conn.commit()
    assert conn.execute("SELECT home_score, away_score FROM games").fetchone() == (10, 0)


def test_unchanged_upsert_does_not_touch_last_updated(tmp_path):
    """last_updated drives DTSTAMP. Bumping it on a no-op rewrites every calendar
    entry and makes the scheduled job commit an identical file twice a day."""
    conn = db.init_db(str(tmp_path / "t.db"))
    db.upsert_game(conn, FULL)
    conn.commit()
    before = conn.execute("SELECT last_updated FROM games").fetchone()[0]

    conn.execute("UPDATE games SET last_updated = '2020-01-01 00:00:00'")
    conn.commit()
    db.upsert_game(conn, FULL)   # identical payload
    db.upsert_game(conn, STUB)   # club-page view: same facts, fewer fields
    conn.commit()

    after = conn.execute("SELECT last_updated FROM games").fetchone()[0]
    assert after == "2020-01-01 00:00:00", f"no-op upsert bumped last_updated to {after}"
    assert before is not None


def test_changed_upsert_does_touch_last_updated(tmp_path):
    conn = db.init_db(str(tmp_path / "t.db"))
    db.upsert_game(conn, FULL)
    conn.execute("UPDATE games SET last_updated = '2020-01-01 00:00:00'")
    conn.commit()
    db.upsert_game(conn, {**FULL, "home_score": 99})
    conn.commit()
    assert conn.execute("SELECT last_updated FROM games").fetchone()[0] != "2020-01-01 00:00:00"


def test_two_players_with_the_same_name_do_not_stop_the_update(tmp_path):
    conn = db.init_db(str(tmp_path / "t.db"))
    db.upsert_game(conn, GAME)
    db.replace_player_stats(conn, "g1", [
        {"player_name": "N.N.", "cap_number": 3, "goals": 2, "exclusions": 1},
        {"player_name": "N.N.", "cap_number": 7, "goals": 1, "penalty_throws": 1},
    ])
    rows = conn.execute("SELECT player_name, goals, exclusions, penalty_throws FROM player_stats").fetchall()
    assert [tuple(r) for r in rows] == [("N.N.", 3, 1, 1)]

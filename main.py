"""main.py — orchestrator for the DSV water-polo scraper.

Scrapes every relevant DSV season, stores fixtures per team in SQLite, and
writes iCalendar files. Exits non-zero when a run produces no upcoming
fixtures at all, which is how a silently dead calendar gets noticed.
"""

import argparse
import itertools
import sqlite3
import sys
import time
from datetime import date

import combine
import config
import db
import ics
import scraper

OUTPUT_DIR = config.ROOT / config.OUTPUT_DIR

_GAME_COLS_SET = set(db._GAME_COLS)


def _clean_game_dict(game: dict) -> dict:
    """Strip helper keys not in db._GAME_COLS before upserting."""
    return {k: v for k, v in game.items() if k in _GAME_COLS_SET}


def _is_joint(slug: str, season_key: str, game: dict) -> bool:
    """True if a stored or listed game of this calendar comes from another club's page."""
    return not config.CLUB.own_teams(game) and any(
        config.CLUB.file_slug(j.team) == slug and j.season == season_key and j.host_name(game)
        for j in config.CLUB.joint_teams)


def _league_of(game_id: str) -> str:
    """Season, league and group of a game id."""
    return game_id.rsplit("_", 1)[0]


def _prune_withdrawn(conn: sqlite3.Connection, slug: str, bucket: list[dict],
                     season_keys: list[str], unread: frozenset[str] = frozenset()) -> int:
    """Delete stored fixtures the DSV no longer lists for this team.

    Upserts alone keep a withdrawn or renumbered game forever, so it shows up
    next to its replacement. A truncated club page must not wipe real games,
    though: a season is only pruned when the fresh listing still has games for
    this team, and never when more than half of its stored games would go.
    Joint games come from another club's page, so they are judged separately.
    Leagues in `unread` keep all their games: the club page alone is incomplete.
    """
    rows = conn.execute("SELECT id, competition, home_team, away_team FROM games")
    stored = [dict(zip(("id", "competition", "home_team", "away_team"), r, strict=True)) for r in rows]
    removed = 0
    for key, joint in itertools.product(season_keys, (False, True)):
        def listed(games, key=key, joint=joint):
            return [g["id"] for g in games
                    if g["id"].startswith(f"{key}_") and _is_joint(slug, key, g) == joint]

        fresh = set(listed(bucket))
        if not fresh:
            continue
        season_ids = listed(stored)
        stale = [i for i in season_ids if i not in fresh and _league_of(i) not in unread]
        if not stale:
            continue
        if len(stale) * 2 > len(season_ids):
            print(f"[Main] WARNING: {slug}: {len(stale)} of {len(season_ids)} stored game(s) "
                  f"of season {config.season_label(key)} missing from the DSV listing — "
                  "not pruning, the club page may be incomplete")
            continue
        conn.executemany("DELETE FROM games WHERE id = ?", [(i,) for i in stale])
        print(f"[Main] {slug}: removed {len(stale)} game(s) no longer listed by the DSV: "
              f"{', '.join(sorted(stale))}")
        removed += len(stale)
    return removed


def cmd_summary() -> None:
    if not OUTPUT_DIR.exists():
        print("[Main] output/ directory not found — nothing to summarise")
        return
    dbs = sorted(OUTPUT_DIR.glob("*.db"))
    if not dbs:
        print("[Main] No .db files found in output/")
        return
    print(f"\n{'Team':<30} {'Total':>6} {'Played':>8} {'Scheduled':>10} {'Upcoming':>9}")
    print("-" * 68)
    for db_path in dbs:
        if db_path.name in ("custom_events.db", f"{combine.TERMINE}.db"):
            continue
        conn = sqlite3.connect(db_path)
        total  = conn.execute("SELECT COUNT(*) FROM games").fetchone()[0]
        played = conn.execute("SELECT COUNT(*) FROM games WHERE status='played'").fetchone()[0]
        sched  = conn.execute("SELECT COUNT(*) FROM games WHERE status='scheduled'").fetchone()[0]
        upcoming = db.count_upcoming(conn)
        conn.close()
        print(f"{db_path.stem:<30} {total:>6} {played:>8} {sched:>10} {upcoming:>9}")
    print()


def _add_league_games(by_id: dict[str, dict]) -> frozenset[str]:
    """Add our games that only the league pages have; return the leagues not read.

    The club page leaves out the away games of teams called "Masters".
    """
    leagues: dict[str, tuple[str, str]] = {}
    for game in by_id.values():
        url = scraper.league_url(game.get("detail_url") or "")
        if url and config.CLUB.own_teams(game):
            leagues.setdefault(_league_of(game["id"]), (url, game["competition"]))

    unread = set()
    for league, (url, competition) in leagues.items():
        time.sleep(config.REQUEST_DELAY)
        try:
            html = scraper.fetch_league_page(url)
            listing = scraper.parse_league_games(html, competition, league.split("_")[0]) if html else []
        except Exception as exc:
            print(f"[Main] {competition}: {exc.__class__.__name__}: {exc}")
            listing = []
        ours = [g for g in listing if config.CLUB.own_teams(g)]
        if not ours:
            unread.add(league)
            print(f"[Main] WARNING: league page of {competition} not read, away games may be missing")
            continue
        added = [g for g in ours if g["id"] not in by_id]
        by_id.update((g["id"], g) for g in added)
        if added:
            print(f"[Main] {competition}: {len(added)} game(s) only on the league page")
    return frozenset(unread)


def _collect_games(season_keys: list[str]) -> tuple[dict[str, list[dict]], frozenset[str]]:
    """Our fixtures by team slug, and the leagues whose own page could not be read."""
    by_id: dict[str, dict] = {}
    for key in season_keys:
        html = scraper.fetch_club_page(key)
        games = scraper.parse_games(html, key)
        print(f"[Main] Season {config.season_label(key)}: {len(games)} game(s)")
        for game in games:
            by_id[game["id"]] = game  # DSV ids are unique; later seasons win
    unread = _add_league_games(by_id)

    buckets: dict[str, list[dict]] = {}
    for game in by_id.values():
        # DSV returns full group schedules, so games without us are expected; a
        # game between two of our teams goes into both calendars.
        for slug, name in config.CLUB.own_teams(game).items():
            buckets.setdefault(slug, []).append({**game, "_essen_team_name": name})
    return buckets, unread


def _add_joint_games(buckets: dict[str, list[dict]], season_keys: list[str]) -> None:
    """Add the games our players play in another club's team.

    The other club's page must never stop our own calendars.
    """
    for joint in config.CLUB.joint_teams:
        if joint.season not in season_keys:
            continue
        slug = config.CLUB.file_slug(joint.team)
        time.sleep(config.REQUEST_DELAY)
        try:
            listing = scraper.parse_games(
                scraper.fetch_club_page(joint.season, joint.dsv_id), joint.season)
        except Exception as exc:
            print(f"[Main] WARNING: joint games of {slug} not read: {exc.__class__.__name__}: {exc}")
            continue
        known = {g["id"] for g in buckets.get(slug, [])}
        games = [{**g, "_essen_team_name": name} for g in listing
                 if g["id"] not in known and (name := joint.host_name(g))]
        if not games:
            print(f"[Main] WARNING: no joint games of {slug} in the listing of club {joint.dsv_id}")
            continue
        buckets.setdefault(slug, []).extend(games)
        print(f"[Main] {slug}: {len(games)} joint game(s) from club {joint.dsv_id}")


def cmd_scrape(season_keys: list[str], fetch_details: bool, write_ics_files: bool,
               force_details: bool = False) -> int:
    """Run the full pipeline. Returns a process exit code."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    today = date.today()

    buckets, unread = _collect_games(season_keys)
    _add_joint_games(buckets, season_keys)
    print(f"[Main] Bucketed into {len(buckets)} team(s): {', '.join(sorted(buckets))}")

    fetched = skipped = failed = 0
    conns: dict[str, sqlite3.Connection] = {}
    try:
        for slug, bucket in buckets.items():
            conn = db.init_db(str(OUTPUT_DIR / f"{slug}.db"))
            conns[slug] = conn
            for game in bucket:
                db.upsert_game(conn, _clean_game_dict(game))
            _prune_withdrawn(conn, slug, bucket, season_keys, unread)
            conn.commit()
            print(f"[Main] {slug}: upserted {len(bucket)} game(s)")

        if fetch_details:
            queue = [
                (slug, game)
                for slug, bucket in buckets.items()
                for game in bucket
                if game.get("detail_url")
                and (force_details or db.needs_detail(conns[slug], game, today))
            ]
            total_with_url = sum(
                1 for b in buckets.values() for g in b if g.get("detail_url")
            )
            skipped = total_with_url - len(queue)
            print(f"[Main] Detail pages: {len(queue)} to fetch, {skipped} already complete")

            pages: dict[str, str | None] = {}  # a club-internal game is queued twice
            for slug, game in queue:
                url = game["detail_url"]
                if url not in pages:
                    if pages:
                        time.sleep(config.REQUEST_DELAY)
                    pages[url] = scraper.fetch_game_detail(url)
                detail_html = pages[url]
                if detail_html is None:
                    failed += 1
                    continue

                detail = scraper.parse_game_detail(
                    detail_html, game["detail_url"], game["_essen_team_name"],
                    home_team=game.get("home_team", ""),
                    away_team=game.get("away_team", ""),
                )
                merged = {**_clean_game_dict(game)}
                for k, v in detail.items():
                    if k in _GAME_COLS_SET and v not in (None, "", []):
                        merged[k] = v
                db.upsert_game(conns[slug], merged)

                if config.CLUB.player_stats and detail.get("essen_players"):
                    db.replace_player_stats(conns[slug], game["id"], detail["essen_players"])
                if detail.get("essen_team_stats"):
                    db.replace_team_stats(conns[slug], game["id"], detail["essen_team_stats"])
                fetched += 1
            for conn in conns.values():
                conn.commit()
    finally:
        for conn in conns.values():
            conn.close()

    ics_counts: dict[str, int] = {}
    if write_ics_files:
        for slug in buckets:
            ics_path = OUTPUT_DIR.parent / f"{slug}.ics"  # tracked by git
            ics_counts[slug] = ics.write_ics(
                str(OUTPUT_DIR / f"{slug}.db"), str(ics_path),
                calendar_name=config.CLUB.team_calendar_name(slug),
            )
        for team in config.CLUB.visible_teams:
            slug = config.CLUB.file_slug(team.slug)
            ics.write_empty_if_missing(
                str(OUTPUT_DIR.parent / f"{slug}.ics"), config.CLUB.team_calendar_name(slug))
        print(f"[Main] Building {combine.TERMINE}.db + {combine.TERMINE}.ics...")
        combine.build_termine_db(OUTPUT_DIR)
        combine.write_termine_ics(OUTPUT_DIR)
        combine.write_vereinstermine_ics(OUTPUT_DIR)

    return _report(buckets, ics_counts, fetched, skipped, failed, today)


def _report(buckets, ics_counts, fetched, skipped, failed, today) -> int:
    """Print a run summary and decide the exit code."""
    print(f"\n{'Team':<26} {'Games':>6} {'ICS':>5} {'Upcoming':>9} {'No date':>8}")
    print("-" * 60)
    total_upcoming = 0
    total_undated: set[str] = set()  # a club-internal game is in two databases
    for slug in sorted(buckets):
        conn = sqlite3.connect(OUTPUT_DIR / f"{slug}.db")
        upcoming = db.count_upcoming(conn, today)
        undated = db.undated_game_ids(conn)
        conn.close()
        total_upcoming += upcoming
        total_undated.update(undated)
        print(f"{slug:<26} {len(buckets[slug]):>6} {str(ics_counts.get(slug, '-')):>5} "
              f"{upcoming:>9} {len(undated):>8}")

    print(f"\n[Main] Detail pages: {fetched} fetched, {skipped} skipped, {failed} failed")
    if total_undated:
        print(f"[Main] WARNING: {len(total_undated)} game(s) have no date and are absent "
              f"from every calendar: {', '.join(sorted(total_undated))}")

    if total_upcoming == 0:
        print("\n[Main] ERROR: no upcoming fixtures in any calendar. Either the season "
              "has not been published yet or the parser broke — the calendar is dead "
              "until this is resolved.")
        return 2

    print(f"[Main] OK: {total_upcoming} upcoming fixture(s) across all teams\n")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description=f"{config.CLUB.short_name} DSV water-polo scraper")
    parser.add_argument("--season", default=None,
                        help="Comma-separated DSV season keys (default: auto — "
                             f"currently {','.join(config.season_keys())})")
    parser.add_argument("--summary", action="store_true",
                        help="Print row counts from existing DBs; skip scraping")
    parser.add_argument("--no-ics", action="store_true", help="Skip ICS file generation")
    parser.add_argument("--no-details", action="store_true",
                        help="Skip Game.aspx detail fetches (fast mode)")
    parser.add_argument("--force-details", action="store_true",
                        help="Refetch every detail page, even ones already stored")
    args = parser.parse_args()

    if args.summary:
        cmd_summary()
        return

    keys = [k.strip() for k in args.season.split(",")] if args.season else config.season_keys()
    print(f"[Main] Seasons: {', '.join(config.season_label(k) for k in keys)}")

    sys.exit(cmd_scrape(
        season_keys=keys,
        fetch_details=not args.no_details,
        write_ics_files=not args.no_ics,
        force_details=args.force_details,
    ))


if __name__ == "__main__":
    main()

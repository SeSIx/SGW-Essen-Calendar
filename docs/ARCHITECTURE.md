# Architecture

## Data flow

```mermaid
flowchart TD
    DSV["dsvdaten.dsv.de<br/>ASP.NET pages, no API"]

    subgraph scrape["scraper.py"]
        CLUB["fetch_club_page(season)<br/>one page per season key"]
        LEAGUE["fetch_league_page(url)<br/>one page per league we play in"]
        PARSE["parse_games() · parse_league_games()<br/>fixtures, teams, status"]
        DETAIL["fetch_game_detail()<br/>venue, referees, roster<br/>4s delay + 429 backoff"]
    end

    subgraph store["db.py — one SQLite file per team"]
        H1[(sgw_essen_herren_1)]
        H2[(sgw_essen_herren_2)]
        REST[(damen · u16 · u14 · u12)]
    end

    subgraph render["ics.py / combine.py"]
        TEAM["per-team .ics"]
        MERGE["sgw_termine.ics<br/>Men I + II + club dates"]
        CLUBCAL["sgw_vereinstermine.ics<br/>club dates alone"]
    end

    CUSTOM[("custom_events.json<br/>club dates, version-controlled")]
    SUBS["Calendar apps<br/>subscribed by raw URL"]

    DSV --> CLUB --> LEAGUE --> PARSE --> H1 & H2 & REST
    PARSE -.->|"only when data is missing"| DETAIL --> H1 & H2 & REST
    H1 & H2 & REST --> TEAM --> SUBS
    H1 & H2 --> MERGE --> SUBS
    CUSTOM --> MERGE

    GHA["GitHub Actions<br/>twice daily + nightly smoke test"] -->|runs| CLUB
    GHA -->|commits .ics| SUBS
    GHA -->|"exit code 2 → issue"| ALARM["GitHub issue"]
```

## Modules

| Module | Responsibility |
|---|---|
| `club.py` | Loads and checks `club.toml`: names, DSV id, file names, and the rules that sort a game into a team |
| `config.py` | Endpoints, the data folder, the loaded club, and the season arithmetic that decides which DSV seasons to scrape |
| `scraper.py` | Everything that touches the network or raw HTML. Nothing else in the project parses markup |
| `db.py` | Schema, idempotent upserts, and the health queries the run report is built on |
| `ics.py` | RFC 5545 rendering for a single team |
| `combine.py` | The default calendar (Men I + II plus hand-maintained club dates) and the club-dates-only calendar |
| `main.py` | Orchestration, run report, exit codes. Holds no parsing or SQL of its own |

## Design decisions

### The club is data, not code

Everything that differs between clubs lives in `club.toml`. `CALENDAR_ROOT` names
the folder that holds it together with `custom_events.json`, `output/` and the
calendars; it defaults to this repository. Another club's repository can hold
only those files and run this code. The two are updated at different times, so a
key added later needs a default and an unknown key only warns.

`[[teams.joint]]` covers a team that plays a league inside another club's team:
Essen's U12 plays the 2026/27 NRW league as WSG Oberhausen. Only that league's
games are read from the other club's page. If the page fails, the run goes on and
nothing is pruned from that team.

A game between two of a club's own teams goes into both calendars. A team without
games gets an empty calendar if it has none, and an existing one is never emptied.

### League pages complete the club page

The club page leaves out the away games of teams called "Masters" (found in
December 2026: 6 of 14 games of WSG Oberhausen Masters were missing). The league
page of the same portal lists them, so every league a club team plays in is read
as well and adds what the club page lacks. If a league page fails, the run goes on
with a warning and nothing of that league is pruned; otherwise the away games would
count as withdrawn. A league in which the club page shows no game at all stays
unknown.

### One SQLite file per team, not one shared database

Teams are scraped, rendered and subscribed independently. Separate files mean a
broken parse for one age group cannot corrupt another team's calendar, and each
`.ics` can be rebuilt without touching the rest. The cost — no cross-team joins —
never mattered, because the only cross-team artefact is the combined calendar,
which `combine.py` assembles by reading two files.

### Empty values never overwrite stored ones

The club page lists fixtures without venues, referees or scores; only the detail
page has those. A naive `ON CONFLICT DO UPDATE SET col = excluded.col` therefore
erases detail data on every rerun. Upserts now keep the stored value whenever the
incoming one is `NULL` or empty.

This also protects against an upstream quirk: when the DSV re-grades a fixture
(a 10:0 forfeit, say) it strips the date from the record. Preserving the last
known date keeps the entry in subscribers' calendars instead of making it vanish.

### Detail pages are fetched only when something is missing

Each detail page is one throttled request. Refetching all of them on every run
cost 74 requests twice a day for data that almost never changes. `db.needs_detail`
skips a fixture whose venue and result are already stored and whose date has
passed; anything upcoming, unfinished or unknown is still refetched, because the
DSV edits fixtures freely.

### Two season keys during the changeover

A DSV season key is its starting year: `2025` means 2025/2026. Seasons begin in
August, but cup fixtures of the outgoing season can be scheduled into September or
October of the following calendar year. Between August and October both keys are
scraped and merged; DSV game ids are unique, so the upsert deduplicates.

Hardcoding a single season is what silently emptied this calendar in July 2026:
the pipeline kept scraping a finished season and published a calendar with no
future entries, and nothing complained.

### Silence is treated as failure

A scraper that runs cleanly and produces nothing is the dangerous case — exit code
`0`, green run, dead calendar. `main.py` therefore ends with a report of fixtures,
calendar entries, upcoming games and undated games, and exits `2` when no team has
a single upcoming fixture. The scheduled workflow turns that into a GitHub issue,
and a nightly live test against the real DSV catches HTML changes before the next
scheduled run publishes a broken calendar.

### Club dates are version-controlled, databases are not

Dates that exist nowhere in the DSV data — team meetings, training start, referee
courses — live in `custom_events.json` at the repository root. They used to live
in a SQLite file under the gitignored `output/` directory, which worked as long as
the calendar was built on the one machine that had it. The first scheduled run on
a clean runner could not see the file and silently republished the calendar
without those four entries. Anything the automation must preserve has to be
visible to the automation.

### Generated calendars are committed

`.ics` files are build artefacts, and committing build artefacts is usually wrong.
Here it is the delivery mechanism: the file in the repository *is* the product.
Databases stay out of version control — they are rebuildable from the DSV at any
time.

Events never link the DSV match page, even though that is the page a reader
wants. `Game.aspx` serves it only to requests carrying a `dsvdaten.dsv.de`
referer — the scraper sends one, a calendar client cannot — and answers
`302 -> Index.aspx` to everyone else. Linking it would guarantee a dead end, so
`event_url()` points the event at the live scoreboard on match day and at the
DSV portal otherwise. The match URL stays in the description as text. The choice
is made from the date alone: probing seventy links per run against a host that
rate-limits is not an option, and the run that first investigated this earned a
blanket `429` doing exactly that.

Delivery goes through GitHub Pages rather than the repository URLs, because
neither repository URL is usable by a calendar client: `github.com/…/raw/…`
answers with a 302 that clients do not follow, and `raw.githubusercontent.com`
answers `text/plain` alongside `X-Content-Type-Options: nosniff`, which
explicitly forbids reinterpreting it as a calendar. Pages serves `.ics` as
`text/calendar`, so Pages is the published interface and every push to `main`
redeploys it.

## Testing

The suite runs offline against real DSV pages captured on 2026-08-24 and checked
into `tests/fixtures/`. That keeps it deterministic and fast, and it means the test
run never adds load to a third party's server.

Calendars are verified by parsing the output back with the `icalendar` library
rather than by string matching, so RFC 5545 violations that clients would reject
(missing `VTIMEZONE`, wrong line endings, unescaped commas) fail the build.

Four tests marked `live` hit the real portal. They are excluded from the default
run and executed nightly by their own workflow.

## Operations

| Concern | Where |
|---|---|
| Twice-daily scrape and commit | `.github/workflows/update-calendar.yml`, which calls the shared `club-calendar.yml` |
| Tests and lint on every push | `.github/workflows/tests.yml` |
| Code for other clubs' repositories | each pins an approved commit in its `update-calendar.yml`, see "Release" in `admin/README.md` |
| Commits that can be released | branch `stable`, moved to `main` by `tests.yml` after green tests; the repository variable `HOLD_STABLE=1` stops that |
| Nightly live check against the DSV | `.github/workflows/live-smoke.yml` |
| Alarms | GitHub issue labelled `scrape-alarm`, deduplicated to one open issue, closed by the next successful scheduled run; red tests on `main` open one labelled `tests-red` |

Automation commits as `SGW Bot <bot@sgw-essen.local>`, which keeps machine commits
visually distinct from human ones.

### Fallback: running the scraper on a server

Before GitHub Actions, this ran from a server crontab via `run_scraper.sh`, which
is still in the repository and still works. To go back to it:

```bash
crontab -e
# 15 10 * * * /bin/bash ~/sgw-calendar/run_scraper.sh >> ~/sgw-calendar/scraper.log 2>&1
# 15 22 * * * /bin/bash ~/sgw-calendar/run_scraper.sh >> ~/sgw-calendar/scraper.log 2>&1
```

The script creates its own virtualenv on first run, pulls before scraping and
pushes only when a calendar actually changed. Disable the GitHub Actions schedule
first — otherwise both would push to the same branch.

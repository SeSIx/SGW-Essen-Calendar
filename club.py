"""club.py — everything that differs between clubs, read from club.toml.

The scraper and the calendar builder are shared by several clubs' repositories.
An outside club.toml and this code are updated at different times, so a key
added later needs a default, and a key this version does not know only warns.
"""

import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_FILE_PART = re.compile(r"[a-z0-9_]+")
_DOMAIN = re.compile(r"[a-z0-9.-]+")
# File names of the calendars that are not a team's.
_RESERVED = ("termine", "vereinstermine")
_SEASON = re.compile(r"20[0-9]{2}")
_HOST = re.compile(r"[a-z0-9-]+(\.[a-z0-9-]+)+")
_REPO = re.compile(r"[A-Za-z0-9-]+/[A-Za-z0-9._-]+")
_COLOR = re.compile(r"#[0-9a-f]{6}")
_CONDITIONS = ("competition_prefix", "competition_contains", "name_suffix", "name_contains")
_KNOWN = {
    "club": {"name", "short_name", "dsv_id", "match"},
    "calendar": {"team_prefix", "feed_prefix", "uid_domain", "prodid", "team_name",
                 "team_description", "combined_name", "combined_description",
                 "club_dates_name", "club_dates_description"},
    "teams": {"default", "fallback", "list", "rules", "joint"},
    "stats": {"players"},
    "app": {"host", "repo", "title", "contact", "author_suffix", "max_users", "pools", "colors"},
}


class ClubError(ValueError):
    """club.toml is missing, unreadable or incomplete."""


@dataclass(frozen=True)
class Team:
    slug: str
    label: str
    hidden: bool = False


@dataclass(frozen=True)
class Rule:
    team: str
    condition: str  # one of _CONDITIONS
    value: str

    def matches(self, name: str, competition: str) -> bool:
        # DSV competitions vary in case, team names do not.
        if self.condition == "competition_prefix":
            return competition.upper().startswith(self.value.upper())
        if self.condition == "competition_contains":
            return self.value.lower() in competition.lower()
        if self.condition == "name_suffix":
            return name.endswith(self.value)
        return self.value in name


@dataclass(frozen=True)
class JointTeam:
    """One of our teams that plays a competition inside another club's team."""

    team: str
    season: str  # DSV key; joint teams are agreed for one season
    dsv_id: str
    match: str
    competition_prefix: str

    def host_name(self, row: Mapping[str, Any]) -> str | None:
        """The other club's team name if this is one of the joint team's games."""
        if not (row.get("competition") or "").upper().startswith(self.competition_prefix.upper()):
            return None
        names = (row.get(side) or "" for side in ("home_team", "away_team"))
        return next((name for name in names if self.match in name.lower()), None)


@dataclass(frozen=True)
class Colors:
    """Colours of the admin app; the defaults suit any club."""

    header: str = "#111111"
    accent: str = "#111111"  # buttons, links, chosen teams
    highlight: str = "#111111"  # "today" and the round + button
    highlight_text: str = "#ffffff"
    plus: str = "#ffffff"  # the + on that button


@dataclass(frozen=True)
class App:
    """The club's admin app."""

    host: str
    repo: str
    title: str
    contact: str  # who sends new links and renews the GitHub access
    author_suffix: str
    max_users: int = 3
    pools: tuple[tuple[str, str], ...] = ()  # (short label, address)
    colors: Colors = Colors()


@dataclass(frozen=True)
class Club:
    name: str
    short_name: str
    dsv_id: str
    match: str
    team_prefix: str
    feed_prefix: str
    uid_domain: str
    prodid: str
    team_name: str
    team_description: str
    combined_name: str
    combined_description: str
    club_dates_name: str
    club_dates_description: str
    teams: tuple[Team, ...]
    rules: tuple[Rule, ...]
    fallback_team: str
    default_teams: tuple[str, ...]
    player_stats: bool = True
    joint_teams: tuple[JointTeam, ...] = ()

    @property
    def visible_teams(self) -> tuple[Team, ...]:
        return tuple(t for t in self.teams if not t.hidden)

    @property
    def source_slugs(self) -> tuple[str, ...]:
        """File names (without suffix) of the teams in the combined calendar."""
        return tuple(self.file_slug(team) for team in self.default_teams)

    def file_slug(self, team: str) -> str:
        return f"{self.team_prefix}{team}"

    def team_for(self, name: str, competition: str) -> str:
        name, competition = (name or "").strip(), competition or ""
        for rule in self.rules:
            if rule.matches(name, competition):
                return rule.team
        return self.fallback_team

    def own_teams(self, row: Mapping[str, Any]) -> dict[str, str]:
        """File slug -> DSV team name for each of our sides in a game, home side first.

        Two sides are ours when the club's teams play each other.
        """
        found: dict[str, str] = {}
        for side in ("home_team", "away_team"):
            name = row.get(side) or ""
            if self.match in name.lower():
                slug = self.file_slug(self.team_for(name, row.get("competition") or ""))
                found.setdefault(slug, name)
        return found

    def team_calendar_name(self, file_slug: str) -> str:
        team = file_slug.removeprefix(self.team_prefix)
        label = next((t.label for t in self.teams if t.slug == team), team)
        return self.team_name.format(file=file_slug, label=label)


class _Reader:
    """Typed access to one file, naming file and key in every complaint."""

    def __init__(self, path: Path, data: dict):
        self._path = path
        self._data = data

    def fail(self, key: str, problem: str) -> ClubError:
        return ClubError(f"{self._path}: {key} {problem}")

    def section(self, name: str, required: bool = True) -> dict:
        value = self._data.get(name, None if required else {})
        if not isinstance(value, dict):
            raise self.fail(f"[{name}]", "is missing or not a section")
        return value

    def text(self, section: str, key: str, pattern: re.Pattern | None = None) -> str:
        value = self.section(section).get(key)
        if not isinstance(value, str) or not value.strip() or not value.isprintable():
            raise self.fail(f"{section}.{key}", "is missing or not a non-empty text")
        if pattern and not pattern.fullmatch(value):
            raise self.fail(f"{section}.{key}", f"has characters outside {pattern.pattern}")
        return value

    def tables(self, section: str, key: str) -> list[dict]:
        value = self.section(section).get(key)
        if not isinstance(value, list) or not all(isinstance(v, dict) for v in value):
            raise self.fail(f"{section}.{key}", "is missing or not a list of tables")
        return value

    def warn_unknown(self) -> None:
        for name, section in self._data.items():
            if name not in _KNOWN:
                print(f"[Club] WARNING: {self._path.name}: ignoring unknown {name}")
            elif isinstance(section, dict):
                for key in section.keys() - _KNOWN[name]:
                    print(f"[Club] WARNING: {self._path.name}: ignoring unknown {name}.{key}")
        for part, known in (("list", {"slug", "label", "hidden"}), ("rules", {"team", *_CONDITIONS}),
                            ("joint", set(JointTeam.__dataclass_fields__))):
            entries = self.tables("teams", part) if part in self.section("teams") else []
            for key in {k for entry in entries for k in entry} - known:
                print(f"[Club] WARNING: {self._path.name}: ignoring unknown teams.{part}.{key}")


def _teams(read: _Reader) -> tuple[Team, ...]:
    teams: list[Team] = []
    for raw in read.tables("teams", "list"):
        slug, label, hidden = raw.get("slug"), raw.get("label"), raw.get("hidden", False)
        if not isinstance(slug, str) or not _FILE_PART.fullmatch(slug) or slug in _RESERVED:
            raise read.fail("teams.list", f"has an unusable slug {slug!r}")
        if not isinstance(label, str) or not label.strip() or not isinstance(hidden, bool):
            raise read.fail("teams.list", f"has an unusable label or hidden value for {slug!r}")
        if slug in {t.slug for t in teams}:
            raise read.fail("teams.list", f"lists {slug!r} twice")
        teams.append(Team(slug, label, hidden))
    return tuple(teams)


def _rules(read: _Reader) -> tuple[Rule, ...]:
    rules: list[Rule] = []
    for raw in read.tables("teams", "rules"):
        conditions = [key for key in _CONDITIONS if key in raw]
        if len(conditions) != 1:
            raise read.fail("teams.rules", f"needs exactly one of {', '.join(_CONDITIONS)} in {raw}")
        value = raw[conditions[0]]
        if not isinstance(value, str) or not value.strip():
            raise read.fail("teams.rules", f"has an empty condition in {raw}")
        rules.append(Rule(raw.get("team"), conditions[0], value))
    return tuple(rules)


def _joint_teams(read: _Reader) -> tuple[JointTeam, ...]:
    if "joint" not in read.section("teams"):
        return ()
    joint: list[JointTeam] = []
    for raw in read.tables("teams", "joint"):
        values = {key: raw.get(key) for key in JointTeam.__dataclass_fields__}
        for key, value in values.items():
            if not isinstance(value, str) or not value.strip():
                raise read.fail("teams.joint", f"needs a text for {key} in {raw}")
        entry = JointTeam(**values)
        if not _SEASON.fullmatch(entry.season) or not entry.dsv_id.isdecimal():
            raise read.fail("teams.joint", f"needs a season like 2026 and a numeric dsv_id in {raw}")
        if entry.match != entry.match.lower():
            raise read.fail("teams.joint", f"needs a lower-case match in {raw}")
        joint.append(entry)
    return tuple(joint)


def _open(path: Path) -> _Reader:
    try:
        return _Reader(path, tomllib.loads(path.read_text(encoding="utf-8")))
    except (OSError, UnicodeDecodeError) as exc:
        raise ClubError(f"{path}: cannot be read ({exc.__class__.__name__})") from exc
    except tomllib.TOMLDecodeError as exc:
        raise ClubError(f"{path}: is not valid TOML ({exc})") from exc


def load_app(path: Path) -> App:
    """The [app] section. Kept out of load(): a mistake here must not stop the calendars."""
    read = _open(path)
    section = read.section("app")

    max_users = section.get("max_users", App.max_users)
    if not isinstance(max_users, int) or isinstance(max_users, bool) or max_users < 1:
        raise read.fail("app.max_users", "must be a positive number")

    pools = []
    for raw in read.tables("app", "pools") if "pools" in section else []:
        pool = (raw.get("label"), raw.get("address"))
        if not all(isinstance(v, str) and v.strip() for v in pool):
            raise read.fail("app.pools", f"needs a label and an address in {raw}")
        pools.append(pool)

    colors = section.get("colors", {})
    if not isinstance(colors, dict):
        raise read.fail("app.colors", "is not a section")
    for key, value in colors.items():
        if key not in Colors.__dataclass_fields__:
            print(f"[Club] WARNING: {path.name}: ignoring unknown app.colors.{key}")
        elif not isinstance(value, str) or not _COLOR.fullmatch(value):
            raise read.fail(f"app.colors.{key}", "must look like #0c1f52")

    return App(
        host=read.text("app", "host", _HOST),
        repo=read.text("app", "repo", _REPO),
        title=read.text("app", "title"),
        contact=read.text("app", "contact"),
        author_suffix=read.text("app", "author_suffix"),
        max_users=max_users,
        pools=tuple(pools),
        colors=Colors(**{k: v for k, v in colors.items() if k in Colors.__dataclass_fields__}),
    )


def load(path: Path) -> Club:
    read = _open(path)
    match = read.text("club", "match")
    if match != match.lower():
        raise read.fail("club.match", "must be lower case")
    team_name = read.text("calendar", "team_name")
    try:
        team_name.format(file="", label="")
    except (KeyError, IndexError, ValueError, AttributeError) as exc:
        raise read.fail("calendar.team_name", "may only use {file} and {label}") from exc

    teams, rules, joint = _teams(read), _rules(read), _joint_teams(read)
    fallback = read.text("teams", "fallback")
    default = read.section("teams").get("default")
    if not isinstance(default, list) or not default:
        raise read.fail("teams.default", "is missing or empty")
    known = [t.slug for t in teams]
    for key, used in (("teams.default", default), ("teams.fallback", [fallback]),
                      ("teams.rules", [r.team for r in rules]),
                      ("teams.joint", [j.team for j in joint])):
        for slug in used:
            if slug not in known:
                raise read.fail(key, f"names {slug!r}, which is not in teams.list")

    for entry in joint:
        if entry.team in default:
            # The combined calendar recognises withdrawn games by our own name only.
            raise read.fail("teams.joint", f"cannot add games to {entry.team!r}, it is in teams.default")

    player_stats = read.section("stats", required=False).get("players", True)
    if not isinstance(player_stats, bool):
        raise read.fail("stats.players", "must be true or false")
    read.warn_unknown()

    return Club(
        name=read.text("club", "name"),
        short_name=read.text("club", "short_name"),
        dsv_id=read.text("club", "dsv_id", re.compile(r"[0-9]+")),
        match=match,
        team_prefix=read.text("calendar", "team_prefix", _FILE_PART),
        feed_prefix=read.text("calendar", "feed_prefix", _FILE_PART),
        uid_domain=read.text("calendar", "uid_domain", _DOMAIN),
        prodid=read.text("calendar", "prodid"),
        team_name=team_name,
        team_description=read.text("calendar", "team_description"),
        combined_name=read.text("calendar", "combined_name"),
        combined_description=read.text("calendar", "combined_description"),
        club_dates_name=read.text("calendar", "club_dates_name"),
        club_dates_description=read.text("calendar", "club_dates_description"),
        teams=teams,
        rules=rules,
        fallback_team=fallback,
        default_teams=tuple(default),
        player_stats=player_stats,
        joint_teams=joint,
    )

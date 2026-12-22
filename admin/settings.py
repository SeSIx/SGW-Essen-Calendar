"""Runtime configuration, read once from the environment.

Every combination that would run the app half-protected refuses to start.
"""

import os
import re
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

import club as club_config
from admin.auth import LOGIN_RE

ENVIRONMENTS = ("production", "e2e", "test")
# Holds club.toml and branding/. The image ships Essen's; another club's container
# mounts its own and points SGW_ADMIN_CLUB_DIR there.
APP_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Settings:
    env: str
    secret_key: str
    host: str
    scheme: str
    db_path: str
    github_token: str | None
    repo: str
    branch: str
    fake_github_dir: str | None
    git_authors: dict[str, tuple[str, str]] = field(default_factory=dict)  # login -> (name, email)
    club_dir: Path = APP_ROOT
    club: club_config.Club = field(default_factory=lambda: club_config.load(APP_ROOT / "club.toml"))
    app: club_config.App = field(default_factory=lambda: club_config.load_app(APP_ROOT / "club.toml"))

    @property
    def origin(self) -> str:
        return f"{self.scheme}://{self.host}"


_AUTHOR_RE = re.compile(r"([^=]*)=([^<>]*?)\s*<([^<>]*)>")
_GIT_AUTHORS_HINT = "SGW_ADMIN_GIT_AUTHORS ist fehlerhaft; erwartet: login=Name <mail@beispiel.de>;login2=…"


def parse_git_authors(raw: str) -> dict[str, tuple[str, str]]:
    """`login=Name <email>` entries separated by `;`; any malformed entry fails the whole value."""
    authors: dict[str, tuple[str, str]] = {}
    for entry in filter(None, (part.strip() for part in raw.split(";"))):
        match = _AUTHOR_RE.fullmatch(entry)
        if not match:
            raise RuntimeError(_GIT_AUTHORS_HINT)
        login, name, email = match.group(1), match.group(2).strip(), match.group(3)
        local, at, domain = email.partition("@")
        if (not LOGIN_RE.fullmatch(login) or login in authors or not name
                or any(unicodedata.category(c) == "Cc" for c in entry)
                or not at or "@" in domain or not local or not domain or any(c.isspace() for c in email)):
            raise RuntimeError(_GIT_AUTHORS_HINT)
        authors[login] = (name, email)
    return authors


def from_env(environ: Mapping[str, str] = os.environ) -> Settings:
    env = environ.get("SGW_ADMIN_ENV", "production")
    if env not in ENVIRONMENTS:
        raise RuntimeError(f"SGW_ADMIN_ENV muss einer von {', '.join(ENVIRONMENTS)} sein")
    secret = environ.get("SECRET_KEY", "")
    if len(secret) < 32:
        raise RuntimeError("SECRET_KEY fehlt oder ist kürzer als 32 Zeichen")
    if env == "production" and len(set(secret)) < 16:
        raise RuntimeError("SECRET_KEY hat zu wenig verschiedene Zeichen")
    club_dir = Path(environ.get("SGW_ADMIN_CLUB_DIR") or APP_ROOT)
    try:
        club, app = club_config.load(club_dir / "club.toml"), club_config.load_app(club_dir / "club.toml")
    except club_config.ClubError as exc:
        raise RuntimeError(str(exc)) from exc
    host = environ.get("SGW_ADMIN_HOST", app.host)
    scheme = environ.get("SGW_ADMIN_SCHEME", "https")
    fake = environ.get("SGW_ADMIN_FAKE_GITHUB") == "1"
    if env == "production":
        if fake:
            raise RuntimeError("SGW_ADMIN_FAKE_GITHUB ist in production verboten")
        if host != app.host or scheme != "https":
            raise RuntimeError(f"production läuft nur unter https://{app.host}")
    fake_dir = None
    if fake:
        if host.split(":")[0] not in ("localhost", "127.0.0.1"):
            raise RuntimeError("Fake-GitHub nur mit Host localhost oder 127.0.0.1")
        fake_dir = environ.get("SGW_ADMIN_FAKE_DIR")
        if not fake_dir:
            raise RuntimeError("SGW_ADMIN_FAKE_DIR fehlt")
    token = environ.get("GITHUB_TOKEN") or None
    if not fake and not token:
        raise RuntimeError("GITHUB_TOKEN fehlt")
    return Settings(
        env=env, secret_key=secret, host=host, scheme=scheme,
        db_path=environ.get("SGW_ADMIN_DB", "/data/sgw-admin.db"),
        github_token=token,
        repo=environ.get("SGW_ADMIN_REPO", app.repo),
        branch=environ.get("SGW_ADMIN_BRANCH", "main"),
        fake_github_dir=fake_dir,
        git_authors=parse_git_authors(environ.get("SGW_ADMIN_GIT_AUTHORS", "")),
        club_dir=club_dir, club=club, app=app)

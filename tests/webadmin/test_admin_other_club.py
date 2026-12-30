"""The same app for WSG Oberhausen: its own values everywhere, nothing of Essen's."""

import io
import re
import shutil
from dataclasses import asdict
from pathlib import Path

import pytest

import club
import custom_events
from admin import branding, cli
from admin.app import create_app
from admin.fake_store import FakeGitHubStore
from admin.settings import APP_ROOT, from_env
from webadmin.testdata import EVENT_TIMED, Clock, make_user

HOST = "wsgo-admin.srv1136792.hstgr.cloud"
BASE = f"https://{HOST}"
TOML = Path(__file__).resolve().parents[1] / "fixtures" / "club_wsg_oberhausen.toml"
MEN, MASTERS = "WSG Oberhausen 97/27", "WSG Oberhausen Masters"
FEEDS = {
    "herren_1": [("2026_1__3", f"{MASTERS} : {MEN} (Ruhrgebietsliga)", "20261116T193000Z"),
                 ("2026_1__4", f"{MEN} : Duisburg 98 (Ruhrgebietsliga)", "20261117T193000Z")],
    "herren_2": [], "damen": [], "u16": [], "u14": [], "u12": [], "u10": [],
    "masters": [("2026_1__3", f"{MASTERS} : {MEN} (Ruhrgebietsliga)", "20261116T193000Z")],
}


def _feed(games):
    events = "".join(
        f"BEGIN:VEVENT\r\nUID:{uid}@wsg-oberhausen.local\r\nDTSTAMP:20261001T000000Z\r\nSUMMARY:{summary}\r\n"
        f"DTSTART:{start}\r\nEND:VEVENT\r\n" for uid, summary, start in games)
    return f"BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//WSG//test//DE\r\n{events}END:VCALENDAR\r\n"


@pytest.fixture
def club_dir(tmp_path):
    folder = tmp_path / "club"
    shutil.copytree(APP_ROOT / "branding", folder / "branding")
    (folder / "branding" / "logo.png").write_bytes(b"the club's own logo")
    shutil.copy(TOML, folder / "club.toml")
    return folder


@pytest.fixture
def env(tmp_path, club_dir):
    fake = tmp_path / "github"
    fake.mkdir()
    (fake / "custom_events.json").write_text(custom_events.serialize([EVENT_TIMED]), encoding="utf-8")
    for team, games in FEEDS.items():
        (fake / f"wsgo_{team}.ics").write_text(_feed(games), encoding="utf-8")
    return {"SECRET_KEY": "s" * 40, "SGW_ADMIN_ENV": "test", "SGW_ADMIN_CLUB_DIR": str(club_dir),
            "SGW_ADMIN_DB": str(tmp_path / "wsgo.db"), "GITHUB_TOKEN": "unused", "FAKE": str(fake)}


@pytest.fixture
def app(env):
    return create_app(from_env(env), store=FakeGitHubStore(env["FAKE"]), clock=Clock())


@pytest.fixture
def get(app):
    client = app.test_client()
    client.set_cookie("__Host-sid", make_user(app, "jan", "Jan"), domain=HOST)
    return lambda path: client.get(path, base_url=BASE)


def _page(resp):
    assert resp.status_code == 200
    return resp.get_data(as_text=True)


def test_production_needs_this_clubs_host_and_uses_its_repository(env):
    env = {**env, "SGW_ADMIN_ENV": "production", "SECRET_KEY": "abcdefghijklmnopqrstuvwxyz0123456789"}
    settings = from_env({**env, "SGW_ADMIN_HOST": HOST})
    assert (settings.host, settings.repo) == (HOST, "SeSIx/WSG-Oberhausen-Calendar")
    with pytest.raises(RuntimeError, match=HOST):
        from_env({**env, "SGW_ADMIN_HOST": "sgw-admin.srv1136792.hstgr.cloud"})


def test_without_its_own_files_the_container_does_not_start_as_essen(env, club_dir):
    env = {**env, "SGW_ADMIN_ENV": "production", "SECRET_KEY": "abcdefghijklmnopqrstuvwxyz0123456789",
           "SGW_ADMIN_HOST": HOST}
    without = {k: v for k, v in env.items() if k != "SGW_ADMIN_CLUB_DIR"}
    with pytest.raises(RuntimeError, match="production"):
        from_env(without)
    (club_dir / "club.toml").unlink()
    with pytest.raises(RuntimeError, match=r"club\.toml"):
        from_env(env)


def test_a_missing_image_stops_the_start(env, club_dir):
    (club_dir / "branding" / "icon-192.png").unlink()
    with pytest.raises(RuntimeError, match=r"icon-192\.png"):
        create_app(from_env(env), store=FakeGitHubStore(env["FAKE"]))


def _link_logo_to(club_dir, target):
    logo = club_dir / "branding" / "logo.png"
    logo.unlink()
    logo.symlink_to(target)


def test_an_image_that_links_out_of_the_branding_folder_stops_the_start(env, club_dir):
    _link_logo_to(club_dir, club_dir / "club.toml")
    with pytest.raises(RuntimeError, match=r"logo\.png"):
        create_app(from_env(env), store=FakeGitHubStore(env["FAKE"]))


def test_an_image_replaced_by_a_link_while_running_is_not_followed(app, club_dir):
    _link_logo_to(club_dir, club_dir / "club.toml")
    assert app.test_client().get("/static/logo.png", base_url=BASE).data == b"the club's own logo"


@pytest.mark.parametrize("path", ["/", "/termin/neu", "/spiel/2026_1__4", f"/termin/{EVENT_TIMED['id']}",
                                  f"/termin/{EVENT_TIMED['id']}/loeschen", "/static/manifest.webmanifest",
                                  "/static/club.css"])
def test_no_page_mentions_essen(get, path):
    body = _page(get(path)).replace("Sportbad Thurmfeld", "")
    assert not re.search(r"sgw|essen|#0c1f52|#1d3fd0|#f5c800", body, re.IGNORECASE), path


def test_title_logo_and_login_page(app, get):
    body = _page(get("/"))
    assert "<title>WSGO Termine</title>" in body and 'alt="WSG Oberhausen"' in body
    assert get("/static/logo.png").get_data() == b"the club's own logo"
    login = _page(app.test_client().get("/login", base_url=BASE))
    assert "<small>WSG Oberhausen</small>" in login and "Julius schickt dir einen neuen Link" in login


def test_chips_and_default_teams(get):
    chips = re.findall(r'<a class="chip( on)?" data-team="([^"]+)"[^>]*>([^<]+)</a>', _page(get("/")))
    assert [(slug, label) for _, slug, label in chips] == [
        ("herren_1", "Herren I"), ("herren_2", "Herren II"), ("masters", "Masters"), ("damen", "Damen"),
        ("u16", "U16"), ("u14", "U14"), ("u12", "U12"), ("u10", "U10")]
    assert [slug for on, slug, _ in chips if on] == ["herren_1", "herren_2"]


def test_empty_calendars_are_not_an_outage(get):
    assert "nicht ganz aktuell" not in _page(get("/?teams=u14,u10"))


def _internal(body):
    return re.findall(r'<li data-team="([^"]* [^"]*)"( hidden)?>', body)


@pytest.mark.parametrize(("teams", "hidden"), [("herren_1", ""), ("masters", ""), ("herren_1,masters", ""),
                                               ("damen", " hidden"), ("keine", " hidden")])
def test_an_internal_game_is_listed_once_and_shown_for_either_team(get, teams, hidden):
    body = _page(get(f"/?teams={teams}"))
    assert _internal(body) == [("herren_1 masters", hidden)]
    assert body.count(f"{MASTERS}\u00a0: {MEN}") == 1


def test_an_internal_game_names_both_teams(get):
    assert "<dd>Herren I · Masters</dd>" in _page(get("/spiel/2026_1__3"))
    assert "20:30 · Herren I · Masters · 🔒 DSV" in _page(get("/"))


def test_a_saved_date_is_signed_for_this_club(app, env):
    client = app.test_client()
    client.set_cookie("__Host-sid", make_user(app, "trainer", "Trainer"), domain=HOST)
    page = client.get("/termin/neu", base_url=BASE).get_data(as_text=True)
    form = {name: re.search(rf'name="{name}" value="([^"]+)"', page).group(1) for name in ("csrf_token", "id")}
    resp = client.post("/termin/neu", base_url=BASE, headers={"Origin": BASE},
                       data={**form, "title": "Sommerfest", "start_date": "2027-07-01", "all_day": "1"})
    assert resp.status_code == 302
    assert FakeGitHubStore(env["FAKE"]).last_commit() == (
        "Trainer (WSGO-Admin)", "admin+trainer@wsg-oberhausen.local", "Trainer: „Sommerfest“ angelegt")


def test_five_accounts_fit(env):
    def invite(n):
        out = io.StringIO()
        code = cli.main(["invite", f"user{n}", "--name", f"U{n}"], environ=env, out=out)
        return code, out.getvalue()

    for n in range(5):
        code, text = invite(n)
        assert code == 0 and f"{BASE}/einladung/" in text
    assert invite(5) == (1, "Fehler: Es sind bereits 5 Konten angelegt\n")


def _contrast(one, two):
    def luminance(color):
        parts = [int(color[i:i + 2], 16) / 255 for i in (1, 3, 5)]
        r, g, b = (p / 12.92 if p <= 0.04045 else ((p + 0.055) / 1.055) ** 2.4 for p in parts)
        return 0.2126 * r + 0.7152 * g + 0.0722 * b
    high, low = sorted((luminance(one), luminance(two)), reverse=True)
    return (high + 0.05) / (low + 0.05)


@pytest.mark.parametrize("toml", [APP_ROOT / "club.toml", TOML], ids=["essen", "oberhausen"])
def test_club_colours_are_readable(toml):
    c = club.load_app(toml).colors
    for text, ground in (("#ffffff", c.header), ("#ffffff", c.accent), (c.accent, "#f6f7f9"), (c.header, "#f6f7f9"),
                         (c.highlight_text, c.highlight), (c.plus, c.highlight)):
        assert _contrast(text, ground) >= 4.5, (text, ground)


def test_the_stylesheet_names_every_colour_the_page_uses(app):
    css = app.test_client().get("/static/club.css", base_url=BASE)
    assert css.mimetype == "text/css" and css.headers["Cache-Control"] == "no-cache"
    defined = set(re.findall(r"(--[a-z-]+):", css.get_data(as_text=True)))
    assert defined == {f"--{name.replace('_', '-')}" for name in asdict(club.Colors())}
    shared = (APP_ROOT / "admin" / "static" / "app.css").read_text(encoding="utf-8")
    assert set(re.findall(r"var\((--[a-z-]+)\)", shared)) <= defined | set(re.findall(r"(--[a-z-]+):", shared))


def test_unchanged_branding_is_not_sent_again(app):
    client = app.test_client()
    for name in ("club.css", "manifest.webmanifest", *branding.IMAGES):
        first = client.get(f"/static/{name}", base_url=BASE)
        again = client.get(f"/static/{name}", base_url=BASE, headers={"If-None-Match": first.headers["ETag"]})
        assert (first.status_code, again.status_code) == (200, 304), name

"""Phone-sized walk through the real container (fake GitHub): invite, login, create, edit, delete, filter."""

import json
import os
import re
import tomllib
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import quote

import pytest
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import expect, sync_playwright

BASE = "http://localhost:8099"
SHOTS = Path(os.environ.get("SGW_E2E_SHOTS", "admin/e2e/screenshots"))
FAKE = Path(os.environ.get("SGW_E2E_FAKE_DIR", "/nonexistent"))
CLUB = tomllib.loads((Path(os.environ.get("SGW_E2E_CLUB_DIR", ".")) / "club.toml").read_text(encoding="utf-8"))
TITLE = "E2E Trainingslager"
PASSWORD = "E2E-Wasserball-Essen-2026"
# The start screen lists only what has not ended yet, so fixed dates would expire.
START = (date.today() + timedelta(days=30)).isoformat()
END = (date.today() + timedelta(days=32)).isoformat()
CLUB_DATE = {"id": "e2e-club-date", "title": "E2E Vereinstermin", "start_date": START, "start_time": "19:00",
             "end_date": None, "end_time": "21:00", "location": None, "description": None}


@pytest.fixture(scope="module")
def page():
    # The copied file may hold no upcoming club date; the filter test needs one.
    events = FAKE / "custom_events.json"
    events.write_text(json.dumps([*stored(), CLUB_DATE]), encoding="utf-8")
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        context = browser.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2,
                                      is_mobile=True, has_touch=True, locale="de-DE",
                                      timezone_id="Europe/Berlin")
        yield context.new_page()
        browser.close()


def stored():
    return json.loads((FAKE / "custom_events.json").read_text(encoding="utf-8"))


def ours():
    return [e for e in stored() if isinstance(e, dict) and e.get("title") == TITLE]


def shot(page, name):
    SHOTS.mkdir(parents=True, exist_ok=True)
    path = str(SHOTS / f"{name}.png")
    try:
        page.screenshot(path=path, full_page=True)
    except PlaywrightError:
        try:
            page.screenshot(path=path, full_page=True)
        except PlaywrightError:
            page.screenshot(path=path, full_page=False)


def test_full_flow(page):
    invite = os.environ["SGW_E2E_INVITE"]
    assert invite.startswith(BASE + "/einladung/")

    page.goto(invite)
    expect(page).to_have_title(f"Passwort wählen · {CLUB['app']['title']}")
    assert page.evaluate("getComputedStyle(document.querySelector('header')).backgroundColor") == "rgb({}, {}, {})".format(
        *bytes.fromhex(CLUB["app"]["colors"]["header"][1:]))
    assert page.evaluate("document.querySelector('.logo-tile img').naturalWidth") == 256
    expect(page.get_by_text("Hallo Julius, wähle dein Passwort")).to_be_visible()
    shot(page, "01-einladung")
    page.fill("input[name=password]", PASSWORD)
    page.fill("input[name=password2]", PASSWORD)
    page.get_by_role("button", name="Passwort speichern").click()
    expect(page.get_by_text("Hallo Julius", exact=True)).to_be_visible()
    shot(page, "02-agenda")

    page.locator("summary").click()
    page.get_by_role("button", name="Abmelden", exact=True).click()
    expect(page.locator("input[name=login]")).to_be_visible()
    shot(page, "03-login")
    page.fill("input[name=login]", "julius")
    page.fill("input[name=password]", PASSWORD)
    page.get_by_role("button", name="Anmelden").click()
    expect(page.locator("a.fab")).to_be_visible()

    page.locator("a.fab").click()
    page.fill("input[name=title]", TITLE)
    page.check("input[name=all_day]")
    page.check("input[name=multi_day]")
    expect(page.locator("input[name=start_time]")).to_be_hidden()
    page.fill("input[name=start_date]", START)
    page.fill("input[name=end_date]", END)
    page.fill("input[name=location]", "Sportpark Wedau")
    shot(page, "04-formular")
    page.get_by_role("button", name="Sichern").click()
    expect(page.get_by_text("Gespeichert ✓ – Kalender in ca. 1 Min. aktuell")).to_be_visible()
    shot(page, "05-gespeichert")
    [created] = ours()
    assert (created["start_time"], created["end_date"]) == (None, END)

    page.locator("a.item", has_text=TITLE).click()
    page.fill("input[name=location]", "Sportpark Duisburg-Wedau")
    page.get_by_role("button", name="Sichern").click()
    expect(page.get_by_text("Gespeichert ✓")).to_be_visible()
    assert [e["location"] for e in ours()] == ["Sportpark Duisburg-Wedau"]

    page.locator("a.item", has_text=TITLE).click()
    page.get_by_role("link", name="Termin löschen").click()
    expect(page.get_by_text("Termin wirklich löschen?")).to_be_visible()
    shot(page, "06-loeschen")
    page.get_by_role("button", name="Löschen", exact=True).click()
    expect(page.get_by_text("Gelöscht ✓ – Kalender in ca. 1 Min. aktuell")).to_be_visible()
    assert ours() == []

    page.get_by_role("link", name="Damen", exact=True).click()
    assert "teams=" in page.url
    expect(page.locator("a.item", has_text="Damen").first).to_be_visible()
    shot(page, "07-filter-damen")

    while page.locator("a.chip.on").count():
        page.locator("a.chip.on").first.click()
        page.wait_for_load_state()
    expect(page.get_by_text("Keine Mannschaft gewählt – nur Vereinstermine")).to_be_visible()
    expect(page.locator("li[data-team]:visible")).to_have_count(0)
    shot(page, "08-filter-keine")


def test_instant_filter_survives_reload(page):
    page.goto(BASE + "/?teams=herren_1")
    page.evaluate("window.__sameDocument = true")  # lost if the browser loads a new document
    games = page.locator("li[data-team]:visible")
    before = games.count()
    with page.expect_response(lambda r: r.url.endswith("/filter") and r.request.method == "POST") as saved:
        page.get_by_role("link", name="U16", exact=True).click()
    assert saved.value.status == 204
    assert page.evaluate("window.__sameDocument") is True, "toggling a chip must not reload the page"
    assert "teams=herren_1,u16" in page.url.replace("%2C", ",")
    assert page.locator("a.chip.on", has_text="U16").count() == 1
    assert games.count() >= before

    while page.locator("a.chip.on").count():
        with page.expect_response(lambda r: r.url.endswith("/filter")):
            page.locator("a.chip.on").first.click()
    assert page.evaluate("window.__sameDocument") is True
    expect(page.get_by_text("Keine Mannschaft gewählt – nur Vereinstermine")).to_be_visible()
    expect(page.locator("li[data-team]:visible")).to_have_count(0)
    expect(page.locator("a.item.event").first).to_be_visible()  # club dates stay

    with page.expect_response(lambda r: r.url.endswith("/filter")):
        page.get_by_role("link", name="Damen", exact=True).click()
    page.goto(BASE + "/")  # no query: the choice comes from the cookie
    expect(page.locator("a.chip.on")).to_have_count(1)
    expect(page.locator("a.chip.on")).to_have_text("Damen")
    expect(page.get_by_text("Keine Mannschaft gewählt")).to_be_hidden()
    expect(page.locator("li[data-team]:visible").first).to_contain_text("Damen")
    shot(page, "09-filter-sofort")


def test_timed_multi_day_event_asks_for_an_end_time(page):
    before = stored()
    page.goto(BASE + "/termin/neu")
    page.fill("input[name=title]", TITLE)
    page.check("input[name=multi_day]")
    page.fill("input[name=start_date]", START)
    page.fill("input[name=start_time]", "16:00")
    page.fill("input[name=end_date]", END)
    page.get_by_role("button", name="Sichern").click()
    expect(page.get_by_text("Endzeit fehlt – oder „Ganztägig“ wählen")).to_be_visible()
    expect(page.locator("input[name=title]")).to_have_value(TITLE)
    assert stored() == before


def test_pool_quick_picks_and_map_link(page):
    page.goto(BASE + "/termin/neu")
    expect(page.get_by_role("link", name="Karte öffnen")).to_have_count(0)
    form_link = page.get_by_role("link", name="Karte öffnen")
    for pool in CLUB["app"]["pools"]:
        button = page.get_by_role("button", name=pool["label"])
        button.click()
        expect(page.locator("input[name=location]")).to_have_value(pool["address"])
        expect(form_link).to_have_attribute("href", re.compile("query=" + quote(pool["address"].split(",")[0])))
        assert button.bounding_box()["height"] >= 44
    page.fill("input[name=location]", "Halle 1")
    expect(form_link).to_have_attribute("href", re.compile("query=Halle%201$"))
    page.fill("input[name=location]", "")
    expect(form_link).to_have_count(0)
    shot(page, "10-orte")

    page.goto(BASE + "/?teams=" + ",".join(team["slug"] for team in CLUB["teams"]["list"]))
    page.locator("li[data-team]:visible a.item.game").first.click()
    link = page.get_by_role("link", name="Karte öffnen")
    expect(link).to_have_attribute("target", "_blank")
    expect(link).to_have_attribute("rel", "noopener noreferrer")
    assert "google.com/maps/search/?api=1&query=" in link.get_attribute("href")

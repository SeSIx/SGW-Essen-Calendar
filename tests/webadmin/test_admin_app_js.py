"""app.js behavior that the rendered HTML cannot show, run in Node with fake elements."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

HARNESS = Path(__file__).with_name("app_js_harness.js")
APP_JS = Path(__file__).resolve().parents[2] / "admin" / "static" / "app.js"

pytestmark = pytest.mark.skipif(shutil.which("node") is None, reason="needs Node")


def run(scenario):
    done = subprocess.run(["node", str(HARNESS), str(APP_JS), scenario],
                          capture_output=True, text=True, timeout=60, check=False)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def test_the_last_selection_wins_when_answers_arrive_out_of_order():
    assert run("answersOutOfOrder") == {"cookie": "herren_1,damen", "warned": False}


def test_login_page_instead_of_204_counts_as_not_saved():
    assert run("redirectedToLogin") == {"warned": True}


def test_warning_disappears_after_the_next_successful_save():
    assert run("savedAfterAFailure") == {"warned": [True, False]}


def test_chip_state_follows_the_selection():
    states = [chip["aria-describedby"] for chip in run("chipState")]
    assert states == ["chip-on", "chip-off"]


def test_an_internal_game_stays_until_both_teams_are_off():
    assert run("internalGame") == [False, True]


def test_maps_link_follows_the_location_input():
    base = "https://maps.example/?query="
    picked, typed, emptied = run("mapsLink")
    assert picked == [False, base + "Bad%20%22A%22%20%26%20Co"]
    assert typed == [False, base + "M%C3%BCllerstra%C3%9Fe%201"]
    assert emptied[0] is True

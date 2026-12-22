"""admin/ops/update.sh: tested code only, one image, and a way back."""

import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "admin" / "ops" / "update.sh"
FAKE_DOCKER = """#!/usr/bin/env bash
echo "$*" >> "$FAKE_LOG"
case "$*" in
  inspect*) echo "$FAKE_GOOD" ;;
  *" build -q") exit "${FAKE_BUILD:-0}" ;;
  *"$FAKE_BROKEN up"*) exit 1 ;;
esac
"""


def git(folder, *args):
    subprocess.run(["git", "-C", str(folder), "-c", "user.name=t", "-c", "user.email=t@example.org", *args],
                   check=True, capture_output=True)


@pytest.fixture
def env(tmp_path):
    for name in ("code", "club"):
        origin = tmp_path / f"{name}-origin"
        origin.mkdir()
        git(origin, "init", "-q", "-b", "main")
        (origin / "version").write_text("tested")
        git(origin, "add", ".")
        git(origin, "commit", "-qm", "tested")
        git(origin, "branch", "stable")
        git(tmp_path, "clone", "-q", str(origin), str(tmp_path / name))
        (origin / "version").write_text("newer")
        git(origin, "commit", "-qam", "newer")
    fake = tmp_path / "bin" / "docker"
    fake.parent.mkdir()
    fake.write_text(FAKE_DOCKER)
    fake.chmod(0o755)
    return {**os.environ, "PATH": f"{fake.parent}:{os.environ['PATH']}", "FAKE_LOG": str(tmp_path / "log"),
            "FAKE_GOOD": "sha256:good", "FAKE_BROKEN": "none",
            "CODE_DIR": str(tmp_path / "code"), "CLUB_DIR": str(tmp_path / "club")}


def update(env):
    result = subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True, check=False)
    calls = Path(env["FAKE_LOG"]).read_text().replace(env["CODE_DIR"], "").splitlines()
    return result, [call for call in calls if not call.startswith("inspect")]


UP = "up -d --no-build --force-recreate --wait --wait-timeout 120"


def test_builds_the_tested_code_once_and_restarts_both(env):
    result, calls = update(env)
    assert result.returncode == 0, result.stderr
    assert calls == ["tag sha256:good sgw-admin:previous", "compose -f /admin/compose.yml build -q",
                     f"compose -f /admin/compose.yml {UP}", f"compose -f /admin/compose.wsgo.yml {UP}"]
    assert (Path(env["CODE_DIR"]) / "version").read_text() == "tested"
    assert (Path(env["CLUB_DIR"]) / "version").read_text() == "newer"


def test_a_failed_build_restarts_nothing(env):
    result, calls = update({**env, "FAKE_BUILD": "1"})
    assert result.returncode != 0
    assert not any(" up " in call for call in calls)


def test_a_broken_essen_leaves_oberhausen_running_and_says_how_to_go_back(env):
    result, calls = update({**env, "FAKE_BROKEN": "compose.yml"})
    assert result.returncode == 1
    assert not any("compose.wsgo.yml" in call for call in calls)
    assert "docker tag sgw-admin:previous sgw-admin:latest" in result.stderr


def test_an_unhealthy_image_never_becomes_the_way_back(env):
    result, calls = update({**env, "FAKE_GOOD": ""})
    assert result.returncode == 0
    assert not any(call.startswith("tag") for call in calls)


def test_local_changes_on_the_server_are_not_overwritten(env):
    (Path(env["CODE_DIR"]) / "version").write_text("edited on the server")
    Path(env["FAKE_LOG"]).touch()
    git(Path(env["CODE_DIR"] + "-origin"), "branch", "-f", "stable", "main")
    result, calls = update(env)
    assert result.returncode != 0 and calls == []
    assert (Path(env["CODE_DIR"]) / "version").read_text() == "edited on the server"

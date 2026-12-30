"""admin/ops/update.sh: only the approved commit, one image, and a way back."""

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


def commit_id(env, ref):
    return subprocess.run(["git", "-C", env["CODE_DIR"] + "-origin", "rev-parse", ref],
                          check=True, capture_output=True, text=True).stdout.strip()


def update(env, *args):
    result = subprocess.run(["bash", str(SCRIPT), *(args or [commit_id(env, "stable")])],
                            env=env, capture_output=True, text=True, check=False)
    log = Path(env["FAKE_LOG"])
    calls = (log.read_text() if log.exists() else "").replace(env["CODE_DIR"], "").splitlines()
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
    git(Path(env["CODE_DIR"] + "-origin"), "branch", "-f", "stable", "main")
    result, calls = update(env)
    assert result.returncode != 0 and calls == []
    assert (Path(env["CODE_DIR"]) / "version").read_text() == "edited on the server"


def refused(env, *args):
    result, calls = update(env, *args)
    assert result.returncode != 0 and calls == []
    assert (Path(env["CODE_DIR"]) / "version").read_text() == "tested"
    return result


def test_a_later_commit_on_stable_is_not_installed(env):
    approved = commit_id(env, "stable")
    git(Path(env["CODE_DIR"] + "-origin"), "branch", "-f", "stable", "main")
    result, _ = update(env, approved)
    assert result.returncode == 0, result.stderr
    assert (Path(env["CODE_DIR"]) / "version").read_text() == "tested"


def test_without_a_commit_it_only_lists_what_is_new(env):
    git(Path(env["CODE_DIR"] + "-origin"), "branch", "-f", "stable", "main")
    listed = refused(env, "").stdout
    newest = commit_id(env, "main")
    assert "newer" in listed and "version" in listed
    assert f"diff HEAD {newest} | cat -v" in listed and f"update.sh {newest}" in listed


def test_the_list_says_so_when_nothing_is_new(env):
    result = refused(env, "")
    assert "nothing new" in result.stdout and "update.sh " + commit_id(env, "stable") not in result.stdout


def test_a_commit_message_cannot_hide_lines_of_the_list(env):
    origin = Path(env["CODE_DIR"] + "-origin")
    (origin / "version").write_text("evil")
    git(origin, "commit", "-qam", "evil\x1b[2K\x1b[8m")
    git(origin, "branch", "-f", "stable", "main")
    listed = refused(env, "").stdout
    assert "evil" in listed and "\x1b" not in listed


def test_the_list_shows_a_file_that_only_a_merge_commit_changed(env):
    origin = Path(env["CODE_DIR"] + "-origin")
    git(origin, "checkout", "-qb", "side", "stable")
    git(origin, "commit", "-q", "--allow-empty", "-m", "side")
    git(origin, "checkout", "-q", "main")
    git(origin, "merge", "-q", "--no-commit", "side")
    (origin / "hidden.py").write_text("x")
    git(origin, "add", ".")
    git(origin, "commit", "-qm", "merge")
    git(origin, "branch", "-f", "stable", "main")
    assert "hidden.py" in refused(env, "").stdout


@pytest.mark.parametrize("name", ["stable", "main", "HEAD"])
def test_a_name_that_can_move_is_no_approval(env, name):
    git(Path(env["CODE_DIR"] + "-origin"), "branch", "-f", "stable", "main")
    refused(env, name)


def test_a_shortened_commit_is_no_approval(env):
    refused(env, commit_id(env, "stable")[:12])


def test_a_commit_that_is_not_on_stable_is_refused(env):
    assert "stable" in refused(env, commit_id(env, "main")).stderr


def test_an_older_commit_can_be_installed_and_is_named_as_such(env):
    git(Path(env["CODE_DIR"] + "-origin"), "branch", "-f", "stable", "main")
    assert update(env)[0].returncode == 0
    result, _ = update(env, commit_id(env, "main~1"))
    assert result.returncode == 0 and "does not contain the version before" in result.stderr
    assert (Path(env["CODE_DIR"]) / "version").read_text() == "tested"


@pytest.mark.parametrize("pinned, warned", [(True, False), (False, True)])
def test_it_says_when_oberhausens_calendar_is_not_pinned_to_the_commit(env, pinned, warned):
    origin = Path(env["CLUB_DIR"] + "-origin")
    flow = origin / ".github" / "workflows" / "update-calendar.yml"
    flow.parent.mkdir(parents=True)
    ref = commit_id(env, "stable") if pinned else "0" * 40
    flow.write_text(f"    uses: o/r/.github/workflows/club-calendar.yml@{ref}\n")
    git(origin, "add", ".")
    git(origin, "commit", "-qm", "pin")
    result, _ = update(env)
    assert result.returncode == 0
    assert ("update-calendar.yml" in result.stderr) is warned

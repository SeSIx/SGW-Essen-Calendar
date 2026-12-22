"""The scheduled workflow is what publishes the calendars; these checks pin the
parts of it that the admin app and other clubs' repositories rely on and that
must not change by accident."""

import sys
from pathlib import Path

import pytest

import combine

FOLDER = Path(__file__).resolve().parent.parent / ".github" / "workflows"
WORKFLOW = (FOLDER / "club-calendar.yml").read_text(encoding="utf-8")
CALLER = (FOLDER / "update-calendar.yml").read_text(encoding="utf-8")
TESTS = (FOLDER / "tests.yml").read_text(encoding="utf-8")


def _step(name: str) -> str:
    for block in WORKFLOW.split("\n      - name: ")[1:]:
        if block.startswith(name):
            return block
    raise AssertionError(f"step {name!r} not found")


def test_editing_club_dates_on_main_triggers_a_run():
    assert "  push:\n    branches: [main]\n    paths:\n      - custom_events.json\n" in CALLER
    assert "  schedule:\n" in CALLER and "  workflow_dispatch:\n" in CALLER


def test_essen_keeps_its_name_bot_and_legacy_branch():
    assert CALLER.startswith("name: Update calendar\n"), "the README badge and the agent platform use it"
    assert "    uses: ./.github/workflows/club-calendar.yml\n" in CALLER, "Essen runs its own commit's code"
    assert "      bot_name: SGW Bot\n      bot_email: bot@sgw-essen.local\n" in CALLER
    assert "      legacy_branch: sgw-scraper-rewrite\n" in CALLER


def test_a_called_workflow_gets_its_rights_and_queue_from_the_caller():
    assert "permissions:\n  contents: write\n  issues: write\n" in CALLER
    assert "concurrency:\n  group: update-calendar\n  cancel-in-progress: false\n" in CALLER
    assert "concurrency:" not in WORKFLOW, "the same group twice would block the run forever"


def test_code_and_data_come_from_different_checkouts():
    assert ("          repository: ${{ job.workflow_repository }}\n"
            "          ref: ${{ job.workflow_sha }}\n"
            "          path: .code\n") in WORKFLOW
    assert 'echo "CALENDAR_ROOT=$GITHUB_WORKSPACE" >> "$GITHUB_ENV"' in WORKFLOW
    assert "git add -- ':(glob)*.ics'" in _step("Commit changed calendars"), "never the code's own calendars"


def test_changing_the_club_configuration_scrapes_fully():
    assert "      - club.toml\n" in CALLER
    assert "|^club\\.toml|" in _step("Changed paths")


def test_scrape_step_is_unchanged_but_skipped_on_push():
    step = _step("Scrape DSV and rebuild calendars")
    assert "if: github.event_name != 'push'" in step
    assert "python .code/main.py 2>&1 | tee run.log" in step
    assert 'echo "exit_code=${PIPESTATUS[0]}" >> "$GITHUB_OUTPUT"' in step


def test_push_run_only_recombines():
    step = _step("Rebuild calendars from cached data")
    assert "if: github.event_name == 'push'" in step
    assert "python .code/combine.py --require-sources" in step
    assert "python .code/main.py" in step, "full scrape when the cache is gone"
    assert "::warning::Full scrape exited with $?" in step, "a failed fallback must still publish"


def test_rebuild_requires_every_source_db(tmp_path, monkeypatch):
    assert 'if [ "$rc" = 3 ]; then' in _step("Rebuild calendars from cached data")
    monkeypatch.setattr(combine, "build_termine_db", lambda _out: pytest.fail("built without its sources"))
    monkeypatch.setattr(sys, "argv", ["combine.py", "--require-sources", "--output-dir", str(tmp_path)])
    for slug in combine.SOURCE_SLUGS:
        with pytest.raises(SystemExit) as stop:
            combine.main()
        assert stop.value.code == 3
        (tmp_path / f"{slug}.db").touch()
    with pytest.raises(pytest.fail.Exception):
        combine.main()


def test_alarm_fires_only_when_the_scrape_ran():
    """A push without code changes skips the scrape, so its exit_code output is
    empty -- and '' != '0' would otherwise open a false scraper alarm. A code
    push scrapes fully, so a broken hotfix alarms like a scheduled run."""
    assert "if: steps.scrape.outputs.exit_code != '' && steps.scrape.outputs.exit_code != '0'" in _step("Raise alarm")
    assert "if: steps.scrape.outputs.exit_code == '0'" in _step("Clear alarm")


def test_commit_and_legacy_branch_steps_still_run_on_every_event():
    assert "\n        if:" not in _step("Commit changed calendars").split("\n        run:")[0]
    legacy = _step("Keep the legacy branch on the default branch")
    assert "\n        if: inputs.legacy_branch != '' && github.ref == 'refs/heads/main'\n" in legacy


def test_a_push_always_commits_and_a_quiet_repository_stays_active():
    step = _step("Commit changed calendars")
    assert ('if [ "$GITHUB_EVENT_NAME" != push ] && [ "$age_days" -le 45 ] '
            '&& git diff --cached --quiet; then') in step
    assert 'git commit --allow-empty -m "Auto-update: calendars ' in step


def test_only_scheduled_runs_stay_quiet_about_a_known_alarm():
    assert 'if [ "$GITHUB_EVENT_NAME" = schedule ] && [ -n "$recent" ]; then' in _step("Raise alarm")


def test_stable_moves_only_after_green_tests_on_main():
    publish = TESTS.split("\n  publish:\n")[1]
    assert "    needs: test\n    if: ${{ !cancelled() && github.event_name == 'push' }}\n" in publish
    assert "if: needs.test.result == 'success' && vars.HOLD_STABLE != '1'" in publish
    assert "force" not in publish.split("- name: Report red tests")[0], "only ever forwards"
    assert "permissions:" not in TESTS.split("\n  publish:\n")[0], "tests need no write access"


def test_cache_is_restored_before_any_build():
    step = _step("Restore scraped data")
    assert "uses: actions/cache/restore@v6" in step
    assert WORKFLOW.index("- name: Restore scraped data") < WORKFLOW.index(
        "- name: Scrape DSV and rebuild calendars")
    assert WORKFLOW.index("- name: Restore scraped data") < WORKFLOW.index(
        "- name: Rebuild calendars from cached data")


def test_cache_is_saved_even_after_a_failed_scrape():
    step = _step("Save scraped data")
    assert "uses: actions/cache/save@v6" in step
    assert "if: ${{ !cancelled() }}" in step
    assert "path: output\n" in step and "path: output\n" in _step("Restore scraped data")
    # Cache entries are immutable and a re-run keeps its run_id, so the attempt is part of the key.
    assert "key: dsv-data-${{ github.run_id }}-${{ github.run_attempt }}\n" in step
    assert WORKFLOW.index("- name: Commit changed calendars") < WORKFLOW.index(
        "- name: Save scraped data")

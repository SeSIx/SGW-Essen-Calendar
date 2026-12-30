"""Per-event conflict detection, idempotent create and the single retry."""

import json

import pytest

import custom_events
from admin import changes
from admin.fake_store import FakeGitHubStore
from admin.github_store import Author, Conflict, FileFull, Snapshot
from webadmin.testdata import EVENT_MULTI, EVENT_TIMED, STYLE

BROKEN = {"id": "kaputt-1", "title": "", "start_date": "2026-13-01"}


def snap(*entries):
    return Snapshot(custom_events.parse(custom_events.serialize(list(entries))), "sha-1")


def edited(event, **changes_):
    return {**event, **changes_}


def test_create_appends():
    new = edited(EVENT_TIMED, id="11111111-2222-4333-8444-555555555555", title="Neu")
    assert changes.create(snap(EVENT_TIMED), new) == [EVENT_TIMED, new]


def test_create_with_same_content_again_is_a_no_op():
    assert changes.create(snap(EVENT_TIMED), dict(EVENT_TIMED)) is None


def test_create_with_reused_id_but_other_content_is_refused():
    with pytest.raises(changes.DuplicateId):
        changes.create(snap(EVENT_TIMED), edited(EVENT_TIMED, title="Anders"))


def test_update_replaces_only_the_target():
    rev = custom_events.event_rev(EVENT_TIMED)
    new = edited(EVENT_TIMED, title="Lehrgang (verschoben)")
    assert changes.update(snap(EVENT_TIMED, EVENT_MULTI), EVENT_TIMED["id"], rev, new) == [new, EVENT_MULTI]


def test_update_to_what_is_already_stored_is_a_no_op():
    # A re-submitted edit: the stored event already equals the new one, whatever the rev says.
    stale_rev = custom_events.event_rev(EVENT_MULTI)
    new = edited(EVENT_TIMED, title="Lehrgang (verschoben)")
    assert changes.update(snap(new, EVENT_MULTI), EVENT_TIMED["id"], stale_rev, dict(new)) is None


def test_update_after_someone_else_changed_it_is_a_conflict():
    rev = custom_events.event_rev(EVENT_TIMED)
    theirs = edited(EVENT_TIMED, location="Hauptbad")
    with pytest.raises(changes.EventConflict) as info:
        changes.update(snap(theirs), EVENT_TIMED["id"], rev, edited(EVENT_TIMED, title="Mein"))
    assert info.value.current == theirs


def test_update_after_someone_deleted_it_is_a_conflict():
    with pytest.raises(changes.EventConflict) as info:
        changes.update(snap(EVENT_MULTI), EVENT_TIMED["id"], custom_events.event_rev(EVENT_TIMED), EVENT_TIMED)
    assert info.value.current is None


def test_keeping_my_version_of_a_deleted_event_recreates_it():
    assert changes.update(snap(EVENT_MULTI), EVENT_TIMED["id"], "", EVENT_TIMED) == [EVENT_MULTI, EVENT_TIMED]


def test_change_to_another_event_is_no_conflict():
    rev = custom_events.event_rev(EVENT_TIMED)
    others_changed = edited(EVENT_MULTI, title="Trainingslager Wedau")
    result = changes.update(snap(EVENT_TIMED, others_changed), EVENT_TIMED["id"], rev,
                            edited(EVENT_TIMED, title="Mein"))
    assert others_changed in result


def test_delete_and_delete_twice():
    rev = custom_events.event_rev(EVENT_TIMED)
    assert changes.delete(snap(EVENT_TIMED, EVENT_MULTI), EVENT_TIMED["id"], rev) == [EVENT_MULTI]
    assert changes.delete(snap(EVENT_MULTI), EVENT_TIMED["id"], rev) is None


def test_delete_of_changed_event_is_a_conflict():
    with pytest.raises(changes.EventConflict):
        changes.delete(snap(edited(EVENT_TIMED, title="X")), EVENT_TIMED["id"],
                       custom_events.event_rev(EVENT_TIMED))


def test_broken_entries_are_carried_along_and_editable():
    s = snap(EVENT_TIMED, BROKEN)
    result = changes.update(s, EVENT_TIMED["id"], custom_events.event_rev(EVENT_TIMED),
                            edited(EVENT_TIMED, title="Mein"))
    assert BROKEN in result
    fixed = {**EVENT_MULTI, "id": "kaputt-1"}
    repaired = changes.update(s, "kaputt-1", custom_events.event_rev(BROKEN), fixed)
    assert fixed in repaired and BROKEN not in repaired


def _with_duplicate():
    duplicate = edited(EVENT_TIMED, title="Kopie", start_date="2026-11-01")
    return duplicate, Snapshot(custom_events.parse(json.dumps([EVENT_TIMED, duplicate])), "sha-1")


def test_update_leaves_a_duplicate_of_the_id_alone():
    duplicate, s = _with_duplicate()
    new = edited(EVENT_TIMED, title="Mein")
    assert changes.update(s, EVENT_TIMED["id"], custom_events.event_rev(EVENT_TIMED), new) == [new, duplicate]


def test_delete_does_not_promote_a_duplicate_of_the_id():
    _, s = _with_duplicate()
    assert changes.delete(s, EVENT_TIMED["id"], custom_events.event_rev(EVENT_TIMED)) == []


def test_message_and_author():
    assert changes.message("Trainer", "Weihnachtsfeier", "geändert") == "Trainer: „Weihnachtsfeier“ geändert"
    assert changes.message("Trainer", "Zeile\nzwei", "angelegt") == "Trainer: „Zeile zwei“ angelegt"


def test_author_for_unmapped_login_cannot_match_a_github_account():
    author = changes.author_for("trainer", "Trainer", STYLE)
    assert author == Author("Trainer (SGW-Admin)", "admin+trainer@sgw-essen.local")
    assert changes.author_for("trainer", "Trainer", STYLE, {"julius": ("J", "j@x.de")}) == author


def test_author_for_mapped_login_uses_the_exact_identity():
    mapping = {"julius": ("Julius Gerecke", "76214201+SeSIx@users.noreply.github.com")}
    assert changes.author_for("julius", "Julius", STYLE, mapping) == Author(
        "Julius Gerecke", "76214201+SeSIx@users.noreply.github.com")


def test_commit_retries_once_on_conflict(fake_dir):
    store = FakeGitHubStore(fake_dir)
    store.fail["save"].append(Conflict("409"))
    new = edited(EVENT_TIMED, id="11111111-2222-4333-8444-555555555555", title="Neu")
    changes.commit(store, lambda s: changes.create(s, new), "m", Author("A", "a@b"))
    assert store.saves == 1
    assert new in store.load().result.valid


def test_commit_gives_up_after_second_conflict(fake_dir):
    store = FakeGitHubStore(fake_dir)
    store.fail["save"] += [Conflict("409"), Conflict("409")]
    with pytest.raises(changes.SaveConflict):
        changes.commit(store, lambda s: changes.create(s, edited(EVENT_TIMED, id="x-1")), "m", Author("A", "a@b"))


def test_commit_without_change_does_not_write(fake_dir):
    store = FakeGitHubStore(fake_dir)
    changes.commit(store, lambda s: changes.create(s, dict(EVENT_TIMED)), "m", Author("A", "a@b"))
    assert store.saves == 0


def test_shown_author_is_the_app_display_name():
    mapping = {"julius": ("Julius Gerecke", "j@x.de")}
    names = {"julius": "Julius", "trainer": "MaxK"}.get
    assert changes.shown_author(changes.author_for("trainer", "MaxK", STYLE), STYLE, mapping, names) == "MaxK"
    assert changes.shown_author(changes.author_for("julius", "Julius", STYLE, mapping), STYLE, mapping, names) == "Julius"
    assert changes.shown_author(Author("Julius Gerecke", "j@x.de"), STYLE, mapping, {}.get) == "Julius Gerecke"


@pytest.mark.parametrize("name", ["Fremder", "Julius Gerecke", "Fremder (SGW-Admin)"])
def test_shown_author_keeps_foreign_names(name):
    mapping = {"julius": ("Julius Gerecke", "j@x.de")}
    assert changes.shown_author(Author(name, "fremd@x.de"), STYLE, mapping, {"julius": "Julius"}.get) == name


def test_shown_author_tells_two_mapped_logins_with_one_name_apart():
    mapping = {"eins": ("Max", "eins@x.de"), "zwei": ("Max", "zwei@x.de")}
    names = {"eins": "Max E.", "zwei": "Max Z."}.get
    assert changes.shown_author(Author("Max", "zwei@x.de"), STYLE, mapping, names) == "Max Z."


def _filled_store(tmp_path, count):
    events = [{**EVENT_TIMED, "id": f"voll-{i}", "description": "x" * 2000} for i in range(count)]
    (tmp_path / "custom_events.json").write_text(custom_events.serialize(events), encoding="utf-8")
    return FakeGitHubStore(str(tmp_path))


def test_a_file_near_githubs_limit_takes_no_more_events(tmp_path):
    store = _filled_store(tmp_path, 450)
    new = edited(EVENT_TIMED, id="einer-zu-viel")
    with pytest.raises(FileFull):
        changes.commit(store, lambda s: changes.create(s, new), "m", Author("T", "t@x"))
    assert store.saves == 0


def test_a_full_file_can_still_be_emptied(tmp_path):
    store = _filled_store(tmp_path, 450)
    rev = custom_events.event_rev(store.load().result.valid[0])
    first = store.load().result.valid[0]["id"]
    changes.commit(store, lambda s: changes.delete(s, first, rev), "m", Author("T", "t@x"))
    assert store.saves == 1

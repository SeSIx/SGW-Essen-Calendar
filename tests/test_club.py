"""club.toml decides file names, UIDs and which team a game belongs to."""

from pathlib import Path

import pytest

import club

ROOT = Path(__file__).resolve().parent.parent
ESSEN = ROOT / "club.toml"
WSGO = Path(__file__).parent / "fixtures" / "club_wsg_oberhausen.toml"


@pytest.fixture(scope="module")
def essen():
    return club.load(ESSEN)


@pytest.fixture(scope="module")
def wsgo():
    return club.load(WSGO)


@pytest.mark.parametrize(("name", "competition", "team"), [
    ("SG Wasserball Essen", "NRW Verbandsliga - Gruppe C", "herren_1"),
    ("SG Wasserball Essen", "", "herren_1"),
    ("SG Wasserball Essen II", "Ruhrgebietsliga männlich", "herren_2"),
    ("SG Wasserball Essen II ", "Ruhrgebietsliga männlich", "herren_2"),
    ("SG Wasserball Essen III", "Kreisliga", "herren_3"),
    ("SG Wasserball Essen", "Ruhrgebietsliga weiblich", "damen"),
    ("SG Wasserball Essen", "Ruhrgebietsliga WEIBLICH", "damen"),
    ("SG Wasserball Essen Damen", "Pokal", "damen"),
    ("SG Wasserball Essen Masters", "Ruhrgebietsliga weiblich", "damen"),
    ("SG Wasserball Essen", "U12 NRW - Gruppe B mixed", "u12"),
    ("SG Wasserball Essen", "u14 Ruhrgebietsliga mixed", "u14"),
    ("SG Wasserball Essen II", "U16 Ruhrgebietsliga mixed", "u16"),
    ("SG Wasserball Essen", "U18 NRW weiblich", "u18"),
])
def test_essen_teams_as_before_the_config_existed(essen, name, competition, team):
    assert essen.team_for(name, competition) == team


@pytest.mark.parametrize(("name", "competition", "team"), [
    ("WSG Oberhausen 97/27", "Ruhrgebietsliga männlich", "herren_1"),
    ("WSG Oberhausen 97/27", "Pokalrunde Ruhrgebiet männlich", "herren_1"),
    ("WSG Oberhausen 97/27 II", "Kreisliga Westfalen mixed", "herren_2"),
    ("WSG Oberhausen Masters", "Ruhrgebietsliga männlich", "masters"),
    ("WSG Oberhausen 97/27", "Ruhrgebietsliga weiblich", "damen"),
    ("WSG Oberhausen 97/27", "Pokalrunde Ruhrgebiet weiblich", "damen"),
    ("WSG Oberhausen 97/27", "U10 NRW mixed", "u10"),
    ("WSG Oberhausen 97/27", "U12 NRW - Gruppe B mixed", "u12"),
    ("WSG Oberhausen 97/27", "U12 Ruhrgebietsliga - Gruppe A mixed", "u12"),
    ("WSG Oberhausen 97/27", "U14 Ruhrgebietsliga mixed", "u14"),
    ("WSG Oberhausen 97/27", "U16 Ruhrgebietsliga mixed", "u16"),
])
def test_oberhausen_teams(wsgo, name, competition, team):
    assert wsgo.team_for(name, competition) == team


def test_essen_published_names(essen):
    assert essen.source_slugs == ("sgw_essen_herren_1", "sgw_essen_herren_2")
    assert [t.slug for t in essen.visible_teams] == ["herren_1", "herren_2", "damen", "u16", "u14", "u12"]
    assert (essen.uid_domain, essen.feed_prefix) == ("sgw-essen.local", "sgw_")
    assert essen.team_calendar_name("sgw_essen_u12") == "SGW Essen — sgw_essen_u12"
    assert essen.team_description == "Spiele der SG Wasserball Essen, Daten vom DSV"
    assert essen.player_stats is True


def test_oberhausen_published_names(wsgo):
    assert wsgo.source_slugs == ("wsgo_herren_1", "wsgo_herren_2")
    assert wsgo.team_calendar_name("wsgo_masters") == "WSG Oberhausen Masters"
    assert wsgo.player_stats is True


def _game(home, away, competition="Ruhrgebietsliga männlich"):
    return {"home_team": home, "away_team": away, "competition": competition}


def test_a_club_internal_game_belongs_to_both_teams(wsgo):
    row = _game("WSG Oberhausen Masters", "WSG Oberhausen 97/27")
    assert wsgo.own_teams(row) == {
        "wsgo_masters": "WSG Oberhausen Masters", "wsgo_herren_1": "WSG Oberhausen 97/27"}


def test_an_internal_game_within_one_calendar_counts_once(essen):
    row = _game("SG Wasserball Essen", "SG Wasserball Essen Masters", "Ruhrgebietsliga weiblich")
    assert essen.own_teams(row) == {"sgw_essen_damen": "SG Wasserball Essen"}


def test_foreign_games_and_missing_values(essen):
    assert essen.own_teams(_game("Duisburg 98", "TPSK 1925")) == {}
    assert essen.own_teams({"home_team": None, "away_team": "SG WASSERBALL ESSEN", "competition": None}) == {
        "sgw_essen_herren_1": "SG WASSERBALL ESSEN"}


def _write(tmp_path, old="", new=""):
    text = ESSEN.read_text(encoding="utf-8")
    assert old in text
    path = tmp_path / "club.toml"
    path.write_text(text.replace(old, new, 1), encoding="utf-8")
    return path


@pytest.mark.parametrize(("old", "new", "message"), [
    ('dsv_id = "6638"', "", "club.dsv_id"),
    ('dsv_id = "6638"', "dsv_id = 6638", "club.dsv_id"),
    ('match = "wasserball essen"', 'match = ""', "club.match"),
    ('match = "wasserball essen"', 'match = "Wasserball Essen"', "club.match"),
    ('uid_domain = "sgw-essen.local"', "", "calendar.uid_domain"),
    ('team_prefix = "sgw_essen_"', 'team_prefix = "../x"', "calendar.team_prefix"),
    ("SGW Essen — {file}", "SGW Essen — {fil}", "calendar.team_name"),
    ("SGW Essen — {file}", "SGW Essen — {label.x}", "calendar.team_name"),
    ('default = ["herren_1", "herren_2"]', "default = []", "teams.default"),
    ('default = ["herren_1", "herren_2"]', 'default = ["herren_9"]', "herren_9"),
    ('fallback = "herren_1"', 'fallback = "herren"', "teams.fallback"),
    ('{ slug = "u16", label', '{ slug = "u14", label', "u14"),
    ('{ slug = "u16", label', '{ slug = "U 16", label', "U 16"),
    ('{ slug = "u16", label', '{ slug = "termine", label', "termine"),
    ('{ team = "u12", competition_prefix = "U12" }', '{ team = "u21", competition_prefix = "U12" }', "u21"),
    ('{ team = "u12", competition_prefix = "U12" }', '{ team = "u12" }', "teams.rules"),
    ('{ team = "u12", competition_prefix = "U12" }',
     '{ team = "u12", competition_prefix = "U12", name_suffix = "x" }', "teams.rules"),
    ('{ team = "u12", competition_prefix = "U12" }', '{ team = "u12", competition_prefix = "" }', "teams.rules"),
    ("[club]", "[club", "TOML"),
])
def test_a_broken_file_is_refused_with_the_key_named(tmp_path, old, new, message):
    with pytest.raises(club.ClubError) as err:
        club.load(_write(tmp_path, old, new))
    assert message in str(err.value) and "club.toml" in str(err.value)


def test_a_missing_file_is_refused(tmp_path):
    with pytest.raises(club.ClubError, match="club.toml"):
        club.load(tmp_path / "club.toml")


def test_unknown_keys_only_warn(tmp_path, capsys):
    """Code and an outside club.toml are updated at different times."""
    path = _write(tmp_path, "[teams]", 'later = 1\n\n[website]\ntitle = "x"\n\n[teams]')
    assert club.load(path) == club.load(ESSEN)
    out = capsys.readouterr().out
    assert "calendar.later" in out and "website" in out


@pytest.mark.parametrize(("old", "new", "key"), [
    ('label = "U18", hidden = true', 'label = "U18", hiden = true', "teams.list.hiden"),
    ('{ team = "u12", competition_prefix', '{ team = "u12", note = "x", competition_prefix', "teams.rules.note"),
])
def test_a_typo_inside_a_team_or_rule_warns(tmp_path, capsys, old, new, key):
    club.load(_write(tmp_path, old, new))
    assert key in capsys.readouterr().out


JOINT = """
[[teams.joint]]
team = "u12"
season = "2026"
dsv_id = "6552"
match = "wsg oberhausen"
competition_prefix = "U12 NRW"
"""


def _with_joint(tmp_path, old="", new=""):
    text = ESSEN.read_text(encoding="utf-8").split("[[teams.joint]]")[0] + JOINT.replace(old, new, 1)
    path = tmp_path / "club.toml"
    path.write_text(text, encoding="utf-8")
    return path


def test_a_joint_team_claims_only_its_competition(tmp_path):
    (joint,) = club.load(_with_joint(tmp_path)).joint_teams
    assert (joint.team, joint.season, joint.dsv_id) == ("u12", "2026", "6552")
    host = "WSG Oberhausen 97/27"
    assert joint.host_name(_game(host, "SC Aqua Köln", "U12 NRW - Gruppe B mixed")) == host
    assert joint.host_name(_game("SC Aqua Köln", host, "U12 NRW - Gruppe B mixed")) == host
    assert joint.host_name(_game(host, "ASC Duisburg", "U12 Ruhrgebietsliga - Gruppe A mixed")) is None
    assert joint.host_name(_game("SC Aqua Köln", "Aachener SV 06", "U12 NRW - Gruppe B mixed")) is None
    assert joint.host_name(_game(None, host, None)) is None


def test_no_joint_team_is_the_default(wsgo):
    assert wsgo.joint_teams == ()


def test_essens_u12_plays_the_nrw_league_with_oberhausen(essen):
    assert [(j.team, j.season, j.dsv_id, j.competition_prefix) for j in essen.joint_teams] == [
        ("u12", "2026", "6552", "U12 NRW")]


@pytest.mark.parametrize(("old", "new", "message"), [
    ('team = "u12"', 'team = "u13"', "u13"),
    ('team = "u12"', 'team = "herren_1"', "herren_1"),  # the combined calendar would keep withdrawn games
    ('season = "2026"', 'season = "26/27"', "teams.joint"),
    ('dsv_id = "6552"', "", "teams.joint"),
    ('match = "wsg oberhausen"', 'match = "WSG Oberhausen"', "teams.joint"),
    ('competition_prefix = "U12 NRW"', 'competition_prefix = " "', "teams.joint"),
])
def test_a_broken_joint_team_is_refused(tmp_path, old, new, message):
    with pytest.raises(club.ClubError, match=message):
        club.load(_with_joint(tmp_path, old, new))


def test_app_section():
    app = club.load_app(ESSEN)
    assert (app.host, app.repo, app.title) == (
        "sgw-admin.srv1136792.hstgr.cloud", "SeSIx/SGW-Essen-Calendar", "SGW Termine")
    assert (app.max_users, len(app.pools), app.colors.header) == (3, 3, "#0c1f52")


def _app_toml(tmp_path, old, new):
    text = ESSEN.read_text(encoding="utf-8")
    assert text.count(old) == 1
    path = tmp_path / "club.toml"
    path.write_text(text.replace(old, new), encoding="utf-8")
    return path


@pytest.mark.parametrize(("old", "new", "message"), [
    ('host = "sgw-admin.srv1136792.hstgr.cloud"', "", "app.host"),
    ('host = "sgw-admin.srv1136792.hstgr.cloud"', 'host = "https://x.de/"', "app.host"),
    ('repo = "SeSIx/SGW-Essen-Calendar"', 'repo = "SGW-Essen-Calendar"', "app.repo"),
    ('contact = "Julius"', 'contact = " "', "app.contact"),
    ("max_users = 3", "max_users = 0", "app.max_users"),
    ("max_users = 3", "max_users = true", "app.max_users"),
    ('label = "Hesse", ', "", "app.pools"),
    ('header = "#0c1f52"', 'header = "red; } body { display: none"', "app.colors.header"),
])
def test_a_broken_app_section_stops_the_app_but_not_the_calendars(tmp_path, old, new, message):
    path = _app_toml(tmp_path, old, new)
    with pytest.raises(club.ClubError, match=message):
        club.load_app(path)
    assert club.load(path).short_name == "SGW Essen"


def test_app_defaults(tmp_path):
    text = ESSEN.read_text(encoding="utf-8").split("max_users = 3")[0]
    path = tmp_path / "club.toml"
    path.write_text(text, encoding="utf-8")
    app = club.load_app(path)
    assert (app.max_users, app.pools, app.colors) == (3, (), club.Colors())

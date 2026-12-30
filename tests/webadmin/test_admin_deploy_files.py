"""The deployment files keep the promises the spec makes (and Phase 3 relies on)."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def read(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


def test_compose_hardening_and_names():
    c = read("admin/compose.yml")
    for needle in (
        "container_name: sgw-admin", "SGW_ADMIN_DB: /data/sgw-admin.db", "SGW_ADMIN_ENV: production",
        "env_file: .env", "read_only: true", "- ALL", "no-new-privileges:true", "sgw-admin-data:/data",
        "traefik.enable=true", "traefik.docker.network=root_default",
        "traefik.http.routers.sgw-admin.rule=Host(`sgw-admin.srv1136792.hstgr.cloud`)",
        "traefik.http.routers.sgw-admin.entrypoints=websecure",
        "traefik.http.routers.sgw-admin.tls.certresolver=mytlschallenge",
        "traefik.http.services.sgw-admin.loadbalancer.server.port=8000", "external: true",
    ):
        assert needle in c, needle
    assert "ports:" not in c, "no host ports: there is no host firewall"
    assert "docker.sock" not in c


def test_traefik_reads_a_form_completely_before_the_app_gets_it():
    # The app has four threads; a slowly sent form must wait in Traefik, not in one of them.
    c = read("admin/compose.yml")
    assert "traefik.http.middlewares.sgw-admin-form.buffering.maxRequestBodyBytes=131072" in c
    assert "traefik.http.routers.sgw-admin.middlewares=sgw-admin-form" in c


def test_oberhausens_compose_differs_only_in_its_own_values():
    essen = read("admin/compose.yml").split("services:\n", 1)[1]
    wsgo = read("admin/compose.wsgo.yml")
    assert "\nname: wsgo-admin\n" in wsgo
    wsgo = wsgo.split("services:\n", 1)[1]
    for essen_part, wsgo_part in (
        ("    build:\n      context: ..\n      dockerfile: admin/Dockerfile\n", ""),
        ("    image: sgw-admin:latest\n", "    image: sgw-admin:latest\n    pull_policy: never\n"),
        ("env_file: .env\n", "env_file: .env.wsgo\n"),
    ):
        assert essen_part in essen and wsgo_part in wsgo
        essen = essen.replace(essen_part, wsgo_part)
    own = [line for line in wsgo.splitlines() if line not in essen.replace("sgw-admin", "wsgo-admin").splitlines()]
    assert own == [
        "    image: sgw-admin:latest",
        "      SGW_ADMIN_DB: /data/sgw-admin.db",
        "      SGW_ADMIN_HOST: wsgo-admin.srv1136792.hstgr.cloud",
        "      SGW_ADMIN_CLUB_DIR: /club",
        "      - type: bind", "        source: /root/wsgo-admin/club.toml", "        target: /club/club.toml",
        "        read_only: true", "        bind:", "          create_host_path: false",
        "      - type: bind", "        source: /root/wsgo-admin/branding", "        target: /club/branding",
        "        read_only: true", "        bind:", "          create_host_path: false"]
    missing = set(essen.replace("sgw-admin", "wsgo-admin").splitlines()) - set(wsgo.splitlines())
    assert missing == {"    image: wsgo-admin:latest", "      SGW_ADMIN_DB: /data/wsgo-admin.db"}


def test_dockerfile_runs_as_non_root_and_ships_the_cli():
    d = read("admin/Dockerfile")
    assert "USER sgw" in d and "/usr/local/bin/sgw-admin" in d and "admin.wsgi:app" in d
    assert "SGW_ADMIN_DB=/data/sgw-admin.db" in d


def test_healthcheck_sends_the_production_host_and_proto():
    d = read("admin/Dockerfile")
    assert "HEALTHCHECK" in d and "'Host': from_env().host" in d and "X-Forwarded-Proto" in d


def test_the_image_ships_essens_club_and_everything_the_app_imports():
    d, ignore = read("admin/Dockerfile"), read("admin/Dockerfile.dockerignore").splitlines()
    assert "COPY club.py club.toml custom_events.py ./\nCOPY branding ./branding\n" in d
    assert {"!club.py", "!club.toml", "!custom_events.py", "!branding/"} <= set(ignore)


def test_secrets_never_reach_git_or_the_image():
    assert "admin/.env" in read(".gitignore")
    ignore = read("admin/Dockerfile.dockerignore")
    assert "admin/.env" in ignore and "admin/e2e/" in ignore


def test_e2e_only_binds_localhost():
    e = read("admin/e2e/compose.e2e.yml")
    assert '"127.0.0.1:8099:8000"' in e and "SGW_ADMIN_ENV: e2e" in e
    assert "container_name" not in e and "root_default" not in e


def test_ignore_patterns_cover_env_and_databases():
    ignore = read("admin/Dockerfile.dockerignore")
    for pat in ("admin/.env*", "**/*.db", "**/*.db-*", "**/__pycache__", "admin/e2e/"):
        assert pat in ignore.splitlines(), pat
    git = read(".gitignore").splitlines()
    assert "admin/.env*" in git and git.count("admin/.env") == 0


def test_gunicorn_keeps_tokens_out_of_logs():
    cmd = next(line for line in read("admin/Dockerfile").splitlines() if line.startswith("CMD"))
    assert "--access-logfile" not in cmd
    assert '"--timeout", "90"' in cmd and '"--graceful-timeout", "30"' in cmd
    assert '"--threads", "2"' in cmd, "a slow GitHub call must not starve /healthz"


def test_production_compose_limits_resources():
    c = read("admin/compose.yml")
    for needle in ("mem_limit: 512m", "pids_limit: 128", "cpus: 1.0", "/tmp:size=16m,noexec,nosuid,nodev"):
        assert needle in c, needle


def test_e2e_mirrors_production_hardening():
    e = read("admin/e2e/compose.e2e.yml")
    for needle in ("read_only: true", "- ALL", "no-new-privileges:true", "/tmp:size=16m,noexec,nosuid,nodev"):
        assert needle in e, needle
    assert "USER sgw" in read("admin/Dockerfile")


def test_e2e_run_script_is_robust():
    r = read("admin/e2e/run.sh")
    for needle in ("--remove-orphans", "--renew-anon-volumes", "logs --no-color", "python -m pip", "-rA"):
        assert needle in r, needle

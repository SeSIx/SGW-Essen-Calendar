"""Gunicorn workers open a brand-new database at the same moment."""

import multiprocessing

import pytest

from admin import db


def _open(path, barrier, out):
    barrier.wait()
    try:
        conn = db.connect(path)
        db.init_schema(conn)
        out.put("ok")
    except Exception as exc:  # reported to the parent
        out.put(repr(exc))


OLD_FAILURES = ("CREATE TABLE login_failures (login TEXT PRIMARY KEY, "
                "failures INTEGER NOT NULL DEFAULT 0, locked_until INTEGER)")


@pytest.mark.parametrize("old_schema", [None, OLD_FAILURES])
def test_parallel_first_start(tmp_path, old_schema):
    for attempt in range(20):
        path = str(tmp_path / f"fresh{attempt}.db")
        if old_schema:
            conn = db.connect(path)
            conn.execute(old_schema)
            conn.close()
        ctx = multiprocessing.get_context("fork")
        barrier, out = ctx.Barrier(6), ctx.Queue()
        procs = [ctx.Process(target=_open, args=(path, barrier, out)) for _ in range(6)]
        for p in procs:
            p.start()
        results = [out.get(timeout=60) for _ in procs]
        for p in procs:
            p.join()
        assert results == ["ok"] * 6, results

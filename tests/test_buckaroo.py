"""Tests for the Buckaroo lifecycle.

Three layers:
- `test_unit_*`: BuckarooManager with no subprocess (its HTTP client is stubbed). Tallyman keeps no record of Buckaroo's
  sessions (plans/ADR-007-tallyman-owned-materialization.md D6): a session id is derived from the project and the
  content hash, and every open posts. tests/test_buckaroo_handoff.py covers the hand-off itself (forgotten sessions,
  the view build, forced reload, the klass reload of an open grid).
- `test_integration_*`: real subprocess + real /load_expr round-trip.
  Marked slow; run with `pytest -m integration`.
- companion-level: entry_detail with a stub manager that returns a
  fixed session id, verifying the iframe lands in the response.
"""

from __future__ import annotations

import gc
import logging
import os
import select
import tempfile
import threading
import time
import warnings
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from tallyman_companion.buckaroo_lifecycle import BuckarooManager, BuckarooUnavailable
from tallyman_core import entry_dir
from tallyman_core.paths import entry_stat_cache_dir, entry_view_build_dir
from tallyman_xorq import build_and_persist


def _code(project: str) -> str:
    return f"""
from tallyman_xorq.io import tracked_expr_from_alias
t = tracked_expr_from_alias("orders_src", project={project!r})
expr = t.group_by("region").aggregate(n=t.count())
"""


def _cheap_code(project: str) -> str:  # a filter over one source alias: a cheap entry, re-run on every read
    return f"""
from tallyman_xorq.io import tracked_expr_from_alias
t = tracked_expr_from_alias("orders_src", project={project!r})
expr = t.filter(t.qty > 1)
"""


def _chain_parent_code(project: str) -> str:  # Aggregate → expensive → snapshot
    return f"""
from tallyman_xorq.io import tracked_expr_from_alias
t = tracked_expr_from_alias("orders_src", project={project!r})
expr = t.group_by("region").aggregate(total=t.price.sum(), n=t.count())
"""


def _chain_child_code(parent: str) -> str:  # cheap child chaining off an expensive parent
    return f"""
from tallyman_xorq.io import tracked_expr_from_alias
t = tracked_expr_from_alias({parent!r})
expr = t.mutate(total2=t.total * 2)
"""


# ---------------------------------------------------------------------------
# unit: the manager, with its HTTP client stubbed
# ---------------------------------------------------------------------------


def test_unit_ensure_session_short_circuits_when_not_running(project: str):
    mgr = BuckarooManager()
    # is_running is False because we never called start().
    assert mgr.ensure_session("anyhash", project) is None


def test_unit_ensure_session_restarts_dead_subprocess(project: str, orders_src: str, monkeypatch):
    """If buckaroo's subprocess died since the last call (mid-session crash,
    OOM, signal), ensure_session attempts one restart instead of silently
    falling back forever. Without this, a one-time death turns the rest of
    the session into pandas-only with no log line the user would notice."""
    res = build_and_persist(project, _code(project))

    mgr = BuckarooManager()

    # Simulate a previously-running buckaroo that has now exited.
    class _DeadProc:
        returncode = 1

        def poll(self):
            return 1

    mgr.proc = _DeadProc()  # type: ignore[assignment]
    mgr.bound_port = None

    # Stub start() so the test doesn't actually spawn a subprocess —
    # it just flips state to "running" as a real start would.
    restart_calls = {"n": 0}

    class _LiveProc:
        returncode = None
        pid = 99999

        def poll(self):
            return None

    def fake_start(self):
        restart_calls["n"] += 1
        self.proc = _LiveProc()
        self.bound_port = 8700

    monkeypatch.setattr(BuckarooManager, "start", fake_start)

    # Stub the /load POST so we don't need a real server.
    class _Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return {"session": "restored-session"}

    monkeypatch.setattr(mgr._client, "post", lambda *a, **kw: _Resp())

    sid = mgr.ensure_session(res.content_hash, project)
    assert sid == "restored-session"
    assert restart_calls["n"] == 1


def test_unit_ensure_session_restart_throttled(project: str, orders_src: str, monkeypatch):
    """If buckaroo restart fails, don't retry on every page hit — that
    would hammer the system with subprocess spawns. Throttle to one
    attempt per cooldown."""
    build_and_persist(project, _code(project))

    mgr = BuckarooManager()

    class _DeadProc:
        returncode = 1

        def poll(self):
            return 1

    mgr.proc = _DeadProc()  # type: ignore[assignment]
    mgr.bound_port = None

    from tallyman_companion.buckaroo_lifecycle import BuckarooUnavailable

    restart_calls = {"n": 0}

    def failing_start(self):
        restart_calls["n"] += 1
        raise BuckarooUnavailable("simulated startup failure")

    monkeypatch.setattr(BuckarooManager, "start", failing_start)

    # First call attempts a restart.
    assert mgr.ensure_session("anyhash", project) is None
    assert restart_calls["n"] == 1

    # Second call within the cooldown window does NOT attempt another.
    assert mgr.ensure_session("anyhash", project) is None
    assert restart_calls["n"] == 1


def _running_manager() -> BuckarooManager:
    mgr = BuckarooManager()
    mgr.bound_port = 65000
    mgr.proc = type("FakeProc", (), {"poll": staticmethod(lambda: None)})()
    return mgr


def test_unit_server_version_is_what_health_reports(monkeypatch):
    mgr = _running_manager()
    asked: list[str] = []

    class FakeResponse:
        def json(self):
            return {"status": "ok", "version": "0.15.10"}

    def fake_get(url, **kwargs):
        asked.append(url)
        return FakeResponse()

    monkeypatch.setattr(mgr._client, "get", fake_get)
    assert mgr.server_version() == "0.15.10"
    assert asked == ["http://127.0.0.1:65000/health"]


def test_unit_server_version_is_none_when_not_running():
    assert BuckarooManager().server_version() is None


def test_unit_server_version_is_none_when_health_does_not_answer(monkeypatch):
    mgr = _running_manager()

    def refuse(url, **kwargs):
        raise httpx.ConnectError("connection refused")

    monkeypatch.setattr(mgr._client, "get", refuse)
    assert mgr.server_version() is None


def test_unit_reload_project_sessions_posts_one_reload_per_entry_of_the_project(
    project: str, orders_src: str, monkeypatch
):
    """Klass hot-reload posts ``/reload_expr/<derived id>`` for every entry of THE project (ADR-007 D6): tallyman keeps
    no record of open sessions, so it asks Buckaroo about each entry. Another project's entries are never touched."""
    from tallyman_cli.fixtures import write_shoe_orders
    from tallyman_core import data_dir, ensure_project, get_alias, set_active_project
    from tallyman_xorq.source_import import update_and_depend

    src = get_alias(project, orders_src)  # the import is an entry of this project too, so it gets a post as well
    a = build_and_persist(project, _code(project)).content_hash
    b = build_and_persist(project, _cheap_code(project)).content_hash
    ensure_project("other")
    # The import's generated recipe resolves the active project, so "other" has to be active while it runs.
    set_active_project("other")
    update_and_depend(
        write_shoe_orders(data_dir("other") / "orders.parquet", n_rows=50, seed=1), orders_src, project="other"
    )
    build_and_persist("other", _code("other"))
    set_active_project(project)

    mgr = _running_manager()
    posted_urls: list[str] = []

    class FakeResponse:
        status_code = 200

        def raise_for_status(self):
            pass

    monkeypatch.setattr(mgr._client, "post", lambda url, **kw: (posted_urls.append(url), FakeResponse())[1])

    reloaded = mgr.reload_project_sessions(project)
    assert reloaded == 3
    assert sorted(posted_urls) == sorted(
        f"{mgr.base_url}/reload_expr/{mgr.session_id_for(project, h)}" for h in (src, a, b)
    )


def test_unit_reload_project_sessions_returns_zero_when_not_running(project: str, orders_src: str):
    build_and_persist(project, _code(project))
    mgr = BuckarooManager()
    # is_running is False because we never called start(): nothing is posted, nothing is reloaded.
    assert mgr.reload_project_sessions(project) == 0


def test_unit_reload_project_sessions_skips_sessions_buckaroo_does_not_hold(
    project: str, orders_src: str, monkeypatch
):
    """A 404 (never opened, or idle-evicted) or a 400 (no longer an xorq session) from /reload_expr means "not open"
    (ADR-007 D6): skipped and not counted. No entry's stat cache is cleared, the reloaded grid's included: Buckaroo
    keys each cached stat by a hash of its code, so a new or edited klass misses on its own cells and the rest still
    hit (buckaroo ADR-001, closes #177)."""
    from tallyman_core import get_alias

    live = build_and_persist(project, _code(project)).content_hash
    unopened = build_and_persist(project, _cheap_code(project)).content_hash
    not_xorq = build_and_persist(project, _code(project) + "\nexpr = expr.mutate(_v=1)").content_hash
    for h in (live, unopened, not_xorq):
        sentinel = entry_stat_cache_dir(project, h) / "parquet" / "stats.parquet"
        sentinel.parent.mkdir(parents=True, exist_ok=True)
        sentinel.write_text("stats")

    mgr = _running_manager()
    status_for = {
        mgr.session_id_for(project, live): 200,
        mgr.session_id_for(project, unopened): 404,
        mgr.session_id_for(project, not_xorq): 400,
        # The import's own entry is in the project and is posted too; nobody has it open.
        mgr.session_id_for(project, get_alias(project, orders_src)): 404,
    }

    class _Response:
        def __init__(self, status_code: int):
            self.status_code = status_code

        def raise_for_status(self):
            pass

    monkeypatch.setattr(mgr._client, "post", lambda url, **kw: _Response(status_for[url.rsplit("/", 1)[1]]))

    assert mgr.reload_project_sessions(project) == 1  # only the live grid reloaded
    assert (entry_stat_cache_dir(project, live) / "parquet" / "stats.parquet").exists()
    assert (entry_stat_cache_dir(project, unopened) / "parquet" / "stats.parquet").exists()
    assert (entry_stat_cache_dir(project, not_xorq) / "parquet" / "stats.parquet").exists()


def test_unit_load_body_sends_the_snapshot_digest_as_data_id(project: str, orders_src: str):
    """Buckaroo keys its summary-stat cache by ``data_id``, the identity of the rows the grid reads (buckaroo ADR-001
    D2). A worthy entry sends its snapshot's ``result_digest``; after an unfaithful heal, the digest that heal wrote,
    since the snapshot now holds different rows under the same content hash. A cheap entry has no snapshot and sends
    its content hash."""
    from tallyman_core import read_manifest, write_manifest
    from tallyman_xorq.materialize import ensure_materialized
    from tallyman_xorq.result_cache import entry_manifest

    worthy = build_and_persist(project, _code(project)).content_hash
    cheap = build_and_persist(project, _cheap_code(project)).content_hash
    for h in (worthy, cheap):
        ensure_materialized(project, h)
    mgr = _running_manager()

    digest = entry_manifest(project, worthy).result_digest
    assert digest
    assert mgr._load_body(project, worthy, None)["data_id"] == digest
    path = entry_dir(project, worthy)
    write_manifest(path, read_manifest(path).model_copy(update={"unfaithful_heal_digest": "arrow-sha256:healed"}))
    assert mgr._load_body(project, worthy, None)["data_id"] == "arrow-sha256:healed"
    parent = entry_manifest(project, cheap).parents[0].hash
    assert mgr._load_body(project, cheap, None)["data_id"] == f"{entry_manifest(project, parent).result_digest}-{cheap}"


def test_unit_data_id_of_a_cheap_entry_follows_its_parents_rows(project: str, orders_src: str):
    """A cheap entry has no snapshot: its rows are its parent's rows through its recipe. Its id is the parent's id and
    its own content hash, so an unfaithful heal of the parent, which rewrites the snapshot the child reads, changes the
    child's id too. The child's own content hash does not move, and Buckaroo would keep serving stats for old rows."""
    from tallyman_core import read_manifest, write_manifest
    from tallyman_xorq.result_cache import entry_manifest

    cheap = build_and_persist(project, _cheap_code(project)).content_hash
    parent = entry_manifest(project, cheap).parents[0].hash
    mgr = _running_manager()
    before = mgr._load_body(project, cheap, None)["data_id"]

    path = entry_dir(project, parent)
    write_manifest(path, read_manifest(path).model_copy(update={"unfaithful_heal_digest": "arrow-sha256:healed"}))
    after = mgr._load_body(project, cheap, None)["data_id"]
    assert after == f"arrow-sha256:healed-{cheap}"
    assert after != before


def test_unit_load_body_asks_for_deferred_stats(project: str, orders_src: str):
    """The grid's client merges ``stats_update`` (buckaroo-js-core 0.15.10), so Buckaroo sends rows first and pushes the
    stats once they are sent (buckaroo ADR-002 D2). Both kinds of entry ask for it."""
    from tallyman_xorq.materialize import ensure_materialized

    worthy = build_and_persist(project, _code(project)).content_hash
    cheap = build_and_persist(project, _cheap_code(project)).content_hash
    for h in (worthy, cheap):
        ensure_materialized(project, h)
    mgr = _running_manager()
    assert mgr._load_body(project, worthy, None)["stats_delivery"] == "deferred"
    assert mgr._load_body(project, cheap, None)["stats_delivery"] == "deferred"


def test_unit_data_id_ignores_an_empty_heal_digest(project: str, orders_src: str):
    """An empty ``unfaithful_heal_digest`` is no pin: the id falls back to the digest recorded at create."""
    from tallyman_core import read_manifest, write_manifest
    from tallyman_xorq.materialize import ensure_materialized
    from tallyman_xorq.result_cache import entry_manifest

    worthy = build_and_persist(project, _code(project)).content_hash
    ensure_materialized(project, worthy)
    path = entry_dir(project, worthy)
    write_manifest(path, read_manifest(path).model_copy(update={"unfaithful_heal_digest": ""}))

    digest = entry_manifest(project, worthy).result_digest
    assert digest
    assert _running_manager()._load_body(project, worthy, None)["data_id"] == digest


def _counted_manifests(monkeypatch, manifests: dict) -> dict[str, int]:
    """Serve *manifests* from ``entry_manifest`` and count the reads of each hash."""
    import tallyman_xorq.result_cache as result_cache

    reads: dict[str, int] = {}

    def entry_manifest(project: str, content_hash: str):
        reads[content_hash] = reads.get(content_hash, 0) + 1
        return manifests[content_hash]

    monkeypatch.setattr(result_cache, "entry_manifest", entry_manifest)
    return reads


def _manifest(content_hash: str, *parents: str, digest: str | None = None):
    from types import SimpleNamespace

    return SimpleNamespace(
        content_hash=content_hash,
        result_digest=digest,
        unfaithful_heal_digest=None,
        parents=[SimpleNamespace(hash=p) for p in parents] or None,
    )


def test_unit_data_id_reads_each_ancestor_manifest_once(monkeypatch):
    """A cheap entry over two cheap parents that share a worthy grandparent (a diamond) reads the grandparent's
    manifest once, not once per path to it."""
    from tallyman_companion.buckaroo_lifecycle import _data_id

    manifests = {
        "a": _manifest("a", digest="arrow-sha256:a"),
        "b": _manifest("b", "a"),
        "c": _manifest("c", "a"),
    }
    reads = _counted_manifests(monkeypatch, manifests)

    assert _data_id("p", _manifest("d", "b", "c")) == "arrow-sha256:a-b-arrow-sha256:a-c-d"
    assert reads == {"a": 1, "b": 1, "c": 1}


def test_unit_diff_data_id_reads_a_shared_parent_once(monkeypatch):
    """Both sides of a diff over the same parent read that parent's manifest once."""
    from tallyman_companion.buckaroo_lifecycle import diff_data_id

    manifests = {
        "a": _manifest("a", digest="arrow-sha256:a"),
        "b": _manifest("b", "a"),
        "c": _manifest("c", "a"),
    }
    reads = _counted_manifests(monkeypatch, manifests)

    diff_data_id("p", "b", "c", ("region",))
    assert reads == {"a": 1, "b": 1, "c": 1}


def test_unit_force_reload_reads_the_entry_manifest_once(project: str, orders_src: str, monkeypatch):
    """A forced reload builds the body and the timeout from one read of the entry's manifest."""
    import tallyman_xorq.result_cache as result_cache
    from tallyman_xorq.materialize import ensure_materialized

    worthy = build_and_persist(project, _code(project)).content_hash
    ensure_materialized(project, worthy)
    mgr = _running_manager()
    mgr._client = type(
        "Client",
        (),
        {"post": staticmethod(lambda *a, **kw: httpx.Response(200, request=httpx.Request("POST", "http://x")))},
    )()

    real = result_cache.entry_manifest
    reads: list[str] = []

    def entry_manifest(project: str, content_hash: str):
        reads.append(content_hash)
        return real(project, content_hash)

    monkeypatch.setattr(result_cache, "entry_manifest", entry_manifest)
    assert mgr.force_reload_session(project, worthy) is True
    assert reads.count(worthy) == 1


def test_unit_force_reload_skips_an_entry_with_no_manifest(project: str, orders_src: str):
    """A forced reload builds its body from the entry's manifest. With none to read, it returns False, as it does for
    any grid it could not refresh, and posts nothing to Buckaroo."""
    from tallyman_core.manifest import ENTRY_MANIFEST_FILENAME
    from tallyman_xorq.materialize import ensure_materialized

    worthy = build_and_persist(project, _code(project)).content_hash
    ensure_materialized(project, worthy)
    (entry_dir(project, worthy) / ENTRY_MANIFEST_FILENAME).unlink()
    mgr = _running_manager()
    posted: list = []
    mgr._client = type("Client", (), {"post": staticmethod(lambda *a, **kw: posted.append((a, kw)))})()

    assert mgr.force_reload_session(project, worthy) is False
    assert posted == []


def test_unit_status_shape(project: str):
    mgr = BuckarooManager()
    s = mgr.status()
    assert s["running"] is False
    assert s["port"] is None
    assert "session_count" not in s  # there is no session record to count (ADR-007 D6)


def test_unit_ensure_session_uses_load_expr_with_xorq_build_dir(project: str, orders_src: str, monkeypatch):
    """When an entry has an xorq_build/ dir (every catalog entry does),
    ensure_session posts to /load_expr so Buckaroo serves it via the
    xorq backend with push-down sort/search rather than paging over a
    materialised parquet."""
    from tallyman_xorq import build_and_persist

    res = build_and_persist(project, _code(project))

    mgr = BuckarooManager()
    mgr.bound_port = 65000
    mgr.proc = type("FakeProc", (), {"poll": staticmethod(lambda: None)})()

    captured: dict[str, Any] = {}

    class FakeResponse:
        status_code = 200

        def raise_for_status(self):
            pass

        def json(self):
            return {"session": "abc123def456"}

    def fake_post(url, json=None, timeout=None):
        captured["url"] = url
        captured["json"] = json
        return FakeResponse()

    monkeypatch.setattr(mgr._client, "post", fake_post)
    session = mgr.ensure_session(res.content_hash, project)
    assert session == "abc123def456"
    assert captured["url"].endswith("/load_expr"), captured["url"]
    assert captured["json"]["no_browser"] is True
    # The build_dir we POST must already have ${TALLYMAN_PROJECT_ROOT}
    # expanded — buckaroo's xorq_loading.load_expr_build_dir calls
    # xorq.api.load_expr directly and does no placeholder handling, so
    # an unexpanded build_dir produces a session whose paged reads return
    # zero rows (the bug we hit on 2026-05-20).
    posted_dir = Path(captured["json"]["build_dir"])
    assert posted_dir.is_dir(), posted_dir
    expr_yaml = (posted_dir / "expr.yaml").read_text()
    assert "${TALLYMAN_PROJECT_ROOT}" not in expr_yaml


def test_unit_ensure_session_worthy_entry_is_served_from_its_snapshot_no_result_parquet(
    project: str, orders_src: str, monkeypatch
):
    """A worthy entry's grid is handed a build that only READS its snapshot (ADR-007 D6): Buckaroo is never given the
    aggregate to re-run, and no per-entry result.parquet is materialised for the viewer."""
    from tallyman_xorq.materialize import snapshot_path
    from tallyman_xorq.result_cache import cache_worthy

    res = build_and_persist(project, _code(project))  # group_by.aggregate → worthy
    assert cache_worthy(project, res.content_hash) is True

    mgr = _running_manager()
    captured: dict[str, Any] = {}

    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"session": "s"}

    def fake_post(url, json=None, timeout=None):
        captured["json"] = json
        return FakeResponse()

    monkeypatch.setattr(mgr._client, "post", fake_post)
    mgr.ensure_session(res.content_hash, project)

    posted = Path(captured["json"]["build_dir"])
    assert posted.is_dir(), posted
    posted_yaml = (posted / "expr.yaml").read_text()
    assert "op: Aggregate" not in posted_yaml  # nothing for Buckaroo to compute
    assert str(snapshot_path(project, res.content_hash)) in posted_yaml  # the one file it reads
    # No on-demand result.parquet was materialised for the viewer.
    assert not (entry_dir(project, res.content_hash) / "result.parquet").exists()


def test_unit_ensure_session_posts_a_build_over_files_that_exist_on_a_cold_cache(project, orders_src, monkeypatch):
    """Everything the posted build reads exists by the time Buckaroo is called, on a cold compute cache.

    Historically the build ensure_session posted had to feed a cold grid with no pre-heal: under ADR-006 D4 the child's
    build carried the parent's cache node, so Buckaroo's replay regenerated the evicted snapshot itself. ADR-007
    retires that (a child's build holds a bare read of the parent's snapshot, and Buckaroo never heals): tallyman makes
    every file exist first (``ensure_materialized``, D5), so the POST goes out over files that are there, and replaying
    the posted build exactly as Buckaroo does (``load_expr`` with no cache directory) reads them and writes nothing.
    """
    import shutil

    from xorq.ibis_yaml.compiler import load_expr

    from tallyman_core.paths import compute_cache_dir
    from tallyman_mcp.server import catalog_create
    from tallyman_xorq.materialize import snapshot_path
    from tallyman_xorq.result_cache import cached_result_expr

    monkeypatch.setenv("TALLYMAN_PROJECT", project)
    parent_h = catalog_create("agg", _chain_parent_code(project))["hash"]  # expensive parent (Aggregate)
    child_h = catalog_create("chain", _chain_child_code("agg"))["hash"]  # cheap child chained off it

    # Cold start, as a fresh clone / not-yet-warmed entry has: evict every file under compute_cache (the parent's
    # snapshot and the source version's snapshot under it) and clear the plan memo the in-process build warmed. The
    # clone of the imported bytes under data/.cas survives, which is what the source's snapshot is written again from.
    shutil.rmtree(compute_cache_dir(project), ignore_errors=True)
    cached_result_expr.cache_clear()

    mgr = _running_manager()
    posted: dict = {}
    parent_existed_at_post: list[bool] = []

    class _Resp:
        status_code = 200

        def raise_for_status(self):
            pass

        def json(self):
            return {"session": "sess-cold-heal"}

    def _capture_post(url, json=None, timeout=None):
        parent_existed_at_post.append(snapshot_path(project, parent_h).is_file())
        posted.update(json or {})
        return _Resp()

    monkeypatch.setattr(mgr._client, "post", _capture_post)

    mgr.ensure_session(child_h, project)

    assert posted.get("build_dir"), "no /load_expr POST captured"
    assert parent_existed_at_post == [True], "the parent's snapshot must be made again before Buckaroo is called"

    # Replay the posted build exactly as Buckaroo does: load it with no cache directory and execute. It reads files
    # that exist and writes nothing under compute_cache.
    before = {str(p) for p in compute_cache_dir(project).rglob("*") if p.is_file()}
    replayed = load_expr(posted["build_dir"])
    assert int(replayed.count().execute()) > 0
    assert {str(p) for p in compute_cache_dir(project).rglob("*") if p.is_file()} == before


# ---------------------------------------------------------------------------
# unit: the descriptors start() leaves, with a stand-in Buckaroo
# ---------------------------------------------------------------------------

# What ``python -m buckaroo.server`` does that start() relies on: the port handshake, a /health that answers with the
# server's version, and an exit when stdin closes (``--stdio-control``). It starts in milliseconds, so the fast suite
# runs start() for real. It reports the version in ``FAKE_BUCKAROO_VERSION``.
_FAKE_BUCKAROO_SERVER = """\
import http.server, json, os, sys, threading

class Health(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({"started": 1.0, "version": os.environ["FAKE_BUCKAROO_VERSION"]}).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass

server = http.server.HTTPServer(("127.0.0.1", 0), Health)
print(f"BUCKAROO_PORT={server.server_address[1]}", flush=True)
threading.Thread(target=server.serve_forever, daemon=True).start()
sys.stdin.read()
"""


@pytest.fixture
def fake_buckaroo(tmp_path: Path, monkeypatch) -> None:
    """Make ``python -m buckaroo.server`` in a child run ``_FAKE_BUCKAROO_SERVER`` (this process keeps the real one).

    The stand-in reports the buckaroo this process imports, as a server spawned from the companion's venv does; a test
    sets ``FAKE_BUCKAROO_VERSION`` to play a server from another one.
    """
    import buckaroo  # noqa: PLC0415

    pkg = tmp_path / "fake_buckaroo" / "buckaroo"
    pkg.mkdir(parents=True)
    (pkg / "__init__.py").write_text("")
    (pkg / "server.py").write_text(_FAKE_BUCKAROO_SERVER)
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(filter(None, [str(pkg.parent), os.environ.get("PYTHONPATH")])))
    monkeypatch.setenv("FAKE_BUCKAROO_VERSION", buckaroo.__version__)


def test_unit_buckaroo_inherits_no_descriptor_of_the_companion(fake_buckaroo):
    """Buckaroo holds none of the companion's descriptors, including one a C library opened inheritable.

    PEP 446 covers only the descriptors Python opens. A parquet file pyarrow has open, or a socket accepted on another
    thread a moment before the spawn, would otherwise stay open in Buckaroo for its whole life: a file ``gc_cas``
    unlinks keeps its disk space, and a client socket uvicorn closes sends no FIN.
    """
    r, w = os.pipe()
    os.set_inheritable(w, True)  # what a C library's open() leaves
    mgr = BuckarooManager(port=0)
    try:
        mgr.start()
        os.close(w)
        w = -1
        ready, _, _ = select.select([r], [], [], 2.0)
        assert ready and os.read(r, 1) == b"", "Buckaroo holds the companion's descriptor open"
    finally:
        mgr.stop()
        os.close(r)
        if w != -1:
            os.close(w)


def test_unit_start_closes_its_own_handle_on_the_log_file(fake_buckaroo, tmp_path: Path):
    """Buckaroo writes its stderr to the log file; start() closes the handle it opened for that, not the GC.

    CPython happens to close an unreferenced file when start() returns, with a ResourceWarning. A handle kept alive by a
    reference (a traceback, a debugger, another interpreter) stays open, one more after every crash and restart.
    """
    mgr = BuckarooManager(port=0, log_file=tmp_path / "buckaroo.log")
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", ResourceWarning)
            mgr.start()
            gc.collect()
    finally:
        mgr.stop()
    unclosed = [str(w.message) for w in caught if "buckaroo.log" in str(w.message)]
    assert not unclosed, unclosed


def test_unit_start_refuses_a_buckaroo_server_of_another_version(fake_buckaroo, monkeypatch, caplog):
    """A server on another buckaroo than the companion imports is stopped and refused, with both versions named.

    The companion runs buckaroo in-process (diffs, klass validation) and spawns the server from the same venv, so the
    two agree at startup. The server is spawned again whenever it dies, and a venv synced to another buckaroo in
    between (a pull that bumped the pin) gives the new server a version the companion was not started with.
    """
    import buckaroo  # noqa: PLC0415

    monkeypatch.setenv("FAKE_BUCKAROO_VERSION", "0.0.1")
    mgr = BuckarooManager(port=0)
    try:
        with caplog.at_level(logging.ERROR, logger="tallyman.buckaroo"):
            with pytest.raises(BuckarooUnavailable) as refused:
                mgr.start()
        assert not mgr.is_running, "the refused server is still running"
    finally:
        mgr.stop()
    assert "0.0.1" in str(refused.value)
    assert buckaroo.__version__ in str(refused.value)
    assert [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR] == [str(refused.value)]


# ---------------------------------------------------------------------------
# stress: tmp-dir lifecycle, concurrency
# ---------------------------------------------------------------------------


def test_unit_ensure_session_writes_stable_expanded_dir(project: str, orders_src: str, monkeypatch):
    """A cheap entry is handed its own build, expanded into a stable per-entry .xorq_build_expanded dir.

    The expansion used to go to a random mkdtemp tracked in _expanded_dirs and
    deleted by stop(); it now lives under the (immutable, content-addressed)
    entry dir so the path is identical across restarts — Buckaroo's stat-cache keys include the build directory's path,
    so a stable path is what lets them hit. It must therefore survive stop(). (A worthy entry's stable directory is its
    view build, under .xorq_view_build: tests/test_buckaroo_handoff.py.)
    """
    res = build_and_persist(project, _cheap_code(project))

    mgr = _running_manager()
    posted: list[str] = []

    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"session": "s"}

    def fake_post(url, json=None, timeout=None):
        posted.append(json["build_dir"])
        return FakeResponse()

    monkeypatch.setattr(mgr._client, "post", fake_post)

    mgr.ensure_session(res.content_hash, project)
    expanded = entry_dir(project, res.content_hash) / ".xorq_build_expanded"
    assert expanded.is_dir()
    assert posted == [str(expanded)]

    # Simulate already-exited subprocess so stop()'s early-return path runs.
    mgr.proc = None
    mgr.stop()
    # The expansion is reused across restarts — stop() must NOT delete it.
    assert expanded.is_dir()


def test_unit_ensure_session_heals_partial_expansion(project: str, orders_src: str, monkeypatch):
    """A crash mid-expansion must not poison the stable expanded dir forever.

    The expansion writes files into .xorq_build_expanded; a kill/OOM partway
    leaves a half-written dir. The old ``if not expanded.exists()`` guard then
    treated that truncated dir as complete and fed buckaroo a build_dir missing
    files (zero rows), or — if a subdir landed half-copied — raised
    FileExistsError out of the lock on every later load. ensure_session must key
    off a completion marker written last, and re-expand when it's absent.
    """
    res = build_and_persist(project, _cheap_code(project))

    mgr = _running_manager()

    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"session": "s"}

    monkeypatch.setattr(mgr._client, "post", lambda *a, **kw: FakeResponse())

    # Simulate an interrupted expansion: a dir with stray contents, no marker.
    expanded = entry_dir(project, res.content_hash) / ".xorq_build_expanded"
    marker = entry_dir(project, res.content_hash) / ".xorq_build_expanded.complete"
    expanded.mkdir(parents=True)
    (expanded / "stale_partial.txt").write_text("interrupted")
    assert not marker.exists()

    mgr.ensure_session(res.content_hash, project)

    # Healed: the stray file is gone, the marker exists, and every file from the
    # source build_dir was expanded in.
    assert marker.exists()
    assert not (expanded / "stale_partial.txt").exists()
    build_dir = entry_dir(project, res.content_hash) / "xorq_build"
    for item in build_dir.iterdir():
        assert (expanded / item.name).exists(), item.name


def test_unit_diff_sessions_invalidated_on_buckaroo_restart(project: str):
    """A buckaroo restart must drop loaded diff-compare sessions.

    Buckaroo's /load_expr sessions live only in the subprocess's RAM, so a
    restart (fresh ``started_at`` from /health) invalidates every session_id.
    Entry sessions need no record on tallyman's side (their ids are derived and every open
    posts, ADR-007 D6), but the live diff still keeps one: the bookkeeping used to be a module global that nothing
    reset, so a post-restart diff view skipped the re-POST and handed the client a session the new process never
    loaded.
    """
    mgr = BuckarooManager()
    mgr._buckaroo_started_at = 1000.0
    mgr.mark_diff_session_loaded("diff-aaaa-bbbb")
    assert mgr.diff_session_is_loaded("diff-aaaa-bbbb")

    # Same started_at → not a restart → bookkeeping preserved.
    mgr._reset_session_bookkeeping_if_restarted(1000.0)
    assert mgr.diff_session_is_loaded("diff-aaaa-bbbb")

    # Fresh started_at → restart → the diff sessions are dropped.
    mgr._reset_session_bookkeeping_if_restarted(2000.0)
    assert not mgr.diff_session_is_loaded("diff-aaaa-bbbb")


def test_unit_stop_cleans_many_expanded_dirs(project: str):
    """Leak guard: stop() must clean every tracked tmp dir, not just one.

    Constructs N synthetic tmp dirs directly (bypassing ensure_session
    for speed — we only care about the cleanup contract here).
    """
    N = 25
    mgr = BuckarooManager()
    tmp_paths = []
    for i in range(N):
        d = Path(tempfile.mkdtemp(prefix="tallyman_load_test_"))
        mgr._expanded_dirs[f"hash_{i:02d}"] = d
        tmp_paths.append(d)

    assert all(p.exists() for p in tmp_paths)
    mgr.stop()  # subprocess never started; only tmp-dir cleanup runs

    assert mgr._expanded_dirs == {}
    for p in tmp_paths:
        assert not p.exists(), p


@pytest.mark.parametrize("recipe", [_code, _cheap_code], ids=["worthy", "cheap"])
def test_unit_concurrent_opens_of_one_entry_share_one_intact_build_dir(
    project: str, orders_src: str, monkeypatch, recipe
):
    """N threads opening the same entry at once all get its derived session id and are all handed the SAME build
    directory, complete (ADR-007 D6).

    Tallyman keeps no session map, so every open posts (Buckaroo's own short-circuit makes a repeat post cheap) and
    there is no session lock to serialise on. What must hold is that racing writers of the stable build dir (the view
    build of a worthy entry, the expanded build of a cheap one) never hand Buckaroo a half-written one.
    """
    res = build_and_persist(project, recipe(project))

    mgr = _running_manager()
    posted: list[dict] = []

    class FakeResponse:
        def __init__(self, session: str):
            self._session = session

        def raise_for_status(self):
            pass

        def json(self):
            return {"session": self._session}

    def fake_post(url, json=None, timeout=None):
        posted.append(json)
        # Small sleep so threads have a chance to contend.
        time.sleep(0.02)
        return FakeResponse(json["session"])

    monkeypatch.setattr(mgr._client, "post", fake_post)

    results: list[str | None] = []
    barrier = threading.Barrier(8)

    def worker():
        barrier.wait()
        results.append(mgr.ensure_session(res.content_hash, project))

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert results == [mgr.session_id_for(project, res.content_hash)] * 8
    assert len(posted) == 8  # every open posts: tallyman remembers nothing
    build_dirs = {body["build_dir"] for body in posted}
    assert len(build_dirs) == 1, build_dirs
    (build_dir,) = build_dirs
    assert (Path(build_dir) / "expr.yaml").is_file()


def test_unit_concurrent_different_hashes_each_load_once(project: str, orders_src: str, monkeypatch):
    """Threads racing on N distinct content_hashes each get their own
    /load_expr POST, session id and build dir; no cross-talk.
    """
    hashes = [
        build_and_persist(project, _code(project) + f"\nexpr = expr.mutate(_v={i})").content_hash
        for i in range(5)
    ]

    mgr = _running_manager()

    posted: list[dict] = []
    posted_lock = threading.Lock()

    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"session": "any"}

    def fake_post(url, json=None, timeout=None):
        with posted_lock:
            posted.append(json)
        time.sleep(0.01)
        return FakeResponse()

    monkeypatch.setattr(mgr._client, "post", fake_post)

    barrier = threading.Barrier(len(hashes))

    def worker(h):
        barrier.wait()
        mgr.ensure_session(h, project)

    threads = [threading.Thread(target=worker, args=(h,)) for h in hashes]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(posted) == len(hashes)
    assert {body["session"] for body in posted} == {mgr.session_id_for(project, h) for h in hashes}
    assert len({body["build_dir"] for body in posted}) == len(hashes)  # one build dir per hash
    assert all(entry_view_build_dir(project, h).is_dir() for h in hashes)  # these are worthy: a view build each


# ---------------------------------------------------------------------------
# integration: real subprocess + real /load
# ---------------------------------------------------------------------------


@pytest.mark.integration
def test_integration_spawn_and_load(project: str, orders_src: str, isolated_home: Path):
    # Build at least one catalog entry so there is a build to /load_expr.
    res = build_and_persist(project, _code(project))

    # Use port=0 to dodge collisions with anything else on :8700.
    mgr = BuckarooManager(port=0, startup_timeout=15.0)
    try:
        mgr.start()
        assert mgr.is_running
        assert mgr.bound_port is not None and mgr.bound_port > 0
        session = mgr.ensure_session(res.content_hash, project)
        # The id is derived from the project and the hash (ADR-007 D6), and Buckaroo honours the id it is given.
        assert session == mgr.session_id_for(project, res.content_hash)
        # A repeat open posts again and gets the same id: Buckaroo skips the work while it holds the session.
        assert mgr.ensure_session(res.content_hash, project) == session
        # Tallyman keeps no record of the session anywhere.
        assert not list(isolated_home.rglob("buckaroo_sessions.json"))
    finally:
        mgr.stop()
    assert not mgr.is_running


@pytest.mark.integration
def test_integration_load_expr_returns_nonzero_rows(project: str, orders_src: str):
    """Smoking-gun integration test for the placeholder-expansion fix.

    Without expansion, /load_expr loads the schema fine (it reads YAML
    metadata) but its `rows` field is 0 — buckaroo's xorq.api.load_expr
    call can't resolve ``${TALLYMAN_PROJECT_ROOT}`` paths so the underlying
    parquet read returns empty. The original
    ``test_integration_spawn_and_load`` test passed even with that bug
    in place because it only asserted a session id came back. This
    test asserts the actual contract callers care about: data flows, for the
    build tallyman hands Buckaroo (a worthy entry's view build of its snapshot;
    a cheap entry's own expanded build).
    """
    worthy = build_and_persist(project, _code(project))
    cheap = build_and_persist(project, _cheap_code(project))

    mgr = BuckarooManager(port=0, startup_timeout=15.0)
    try:
        mgr.start()
        for res in (worthy, cheap):
            assert mgr.ensure_session(res.content_hash, project) is not None

        # A worthy entry: Buckaroo reads the snapshot through the view build, whose columns are the snapshot's, and
        # __row_order is the last of them.
        view = entry_view_build_dir(project, worthy.content_hash)
        assert "${TALLYMAN_PROJECT_ROOT}" not in (view / "expr.yaml").read_text()
        # /load_expr's response surfaces rows — POST a probe directly to inspect it. With unexpanded paths this comes
        # back rows=0.
        resp = httpx.post(f"{mgr.base_url}/load_expr", json={"build_dir": str(view), "no_browser": True}, timeout=10.0)
        resp.raise_for_status()
        body = resp.json()
        assert body["rows"] > 0, body
        # Same schema buckaroo will report over WS to the embed.
        assert [c["name"] for c in body["columns"]] == ["region", "n", "__row_order"]

        # A cheap entry: the expansion lives in the entry's stable .xorq_build_expanded dir; expr.yaml must be
        # placeholder-free so xorq can read the source version's snapshot upstream of it.
        expanded = entry_dir(project, cheap.content_hash) / ".xorq_build_expanded"
        assert "${TALLYMAN_PROJECT_ROOT}" not in (expanded / "expr.yaml").read_text()
        resp = httpx.post(
            f"{mgr.base_url}/load_expr", json={"build_dir": str(expanded), "no_browser": True}, timeout=10.0
        )
        resp.raise_for_status()
        body = resp.json()
        assert body["rows"] > 0, body
        assert [c["name"] for c in body["columns"]][-1] == "__row_order"
    finally:
        mgr.stop()


@pytest.mark.integration
def test_integration_server_version_is_the_installed_buckaroo():
    import buckaroo

    mgr = BuckarooManager(port=0, startup_timeout=15.0)
    try:
        mgr.start()
        assert mgr.server_version() == buckaroo.__version__
    finally:
        mgr.stop()


@pytest.mark.integration
def test_integration_stop_cleans_up(project: str, orders_src: str):
    mgr = BuckarooManager(port=0, startup_timeout=15.0)
    mgr.start()
    assert mgr.proc is not None
    pid = mgr.proc.pid
    mgr.stop()
    # The proc reference is cleared after stop.
    assert mgr.proc is None
    # The pid is no longer alive (give it a moment).
    import time

    time.sleep(0.2)
    import os

    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


# ---------------------------------------------------------------------------
# companion: entry_detail picks up the iframe when a session is available
# ---------------------------------------------------------------------------


class _StubBuckaroo:
    """A BuckarooManager-shaped stub that returns a predetermined session id."""

    def __init__(self, *, session: str, port: int = 8700):
        self.session = session
        self.bound_port = port
        self.is_running = True

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.bound_port}"

    @property
    def ws_base_url(self) -> str:
        return f"ws://127.0.0.1:{self.bound_port}"

    def ensure_session(self, content_hash: str, project: str, column_config_overrides=None) -> str | None:
        return self.session

    def load_session(self, content_hash: str, project: str, column_config_overrides=None) -> dict:
        return {"status": "ok", "session_id": self.session, "detail": ""}


def test_entry_detail_decoupled_grid_session_via_session_endpoint(project: str, orders_src: str):
    """The detail payload is metadata-only; the grid session loads lazily via
    /api/session so the detail request never blocks on Buckaroo (#133)."""
    from tallyman_companion import create_app

    res = build_and_persist(project, _code(project))
    bk: Any = _StubBuckaroo(session="abc123", port=8700)
    app = create_app(project, buckaroo=bk)
    c = TestClient(app)

    # Detail no longer carries a session — it's decoupled.
    body = c.get(f"/{project}/api/entry/{res.content_hash}").json()
    assert body["buckaroo_session"] is None
    assert body["buckaroo_ws_base"] == "ws://127.0.0.1:8700"

    # The session endpoint provides the widget on demand, with a typed status.
    sr = c.get(f"/{project}/api/session/{res.content_hash}").json()
    assert sr["status"] == "ok"
    assert sr["ws_url"] == "ws://127.0.0.1:8700/ws/abc123"


def test_entry_detail_falls_back_when_session_unavailable(project: str, orders_src: str):
    """When ensure_session returns None, API returns null for buckaroo fields."""
    from tallyman_companion import create_app

    res = build_and_persist(project, _code(project))

    class _DownBuckaroo:
        bound_port = None
        is_running = False
        base_url = "http://127.0.0.1:8700"

        def ensure_session(self, content_hash, project, column_config_overrides=None):
            return None

    app = create_app(project, buckaroo=_DownBuckaroo())  # type: ignore[arg-type]
    c = TestClient(app)
    r = c.get(f"/{project}/api/entry/{res.content_hash}")
    assert r.status_code == 200
    body = r.json()
    assert body["buckaroo_session"] is None
    assert body["buckaroo_ws_base"] is None

import asyncio
import copy
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import mongomock
import pytest
import pytest_asyncio

from biothings.hub.dataindex import snapshot_cleanup, snapshot_lifecycle, snapshot_registrar, snapshooter
from biothings.hub.dataindex.snapshot_repo import Repository
from biothings.hub.dataindex.snapshot_task import Snapshot
from biothings.hub.dataindex.indexer_registrar import MainIndexJSR, PostIndexJSR
from biothings.hub.dataindex.snapshooter import ProcessInfo, RepositoryConfig, SnapshotEnv, SnapshotManager
from biothings.utils.es import Collection as ESCollection
from biothings.utils.sqlite3 import Database as SQLiteDatabase


def portable_collection(backend, tmp_path):
    if backend == "sqlite":
        return SQLiteDatabase(str(tmp_path), "hubdb")["builds"]

    class MemoryDatabase:
        def __init__(self):
            self.documents = {}

        def _exists(self, name):
            return True

        def _read(self, name):
            return copy.deepcopy(self.documents)

        def _modify(self, name, operation):
            operation(self.documents)

    return ESCollection("builds", MemoryDatabase())


@pytest.fixture(params=["sqlite", "es"])
def portable_builds(request, tmp_path):
    return portable_collection(request.param, tmp_path)


@pytest_asyncio.fixture
async def creation(monkeypatch):
    """Real manager, environment and registrar; only storage/worker bodies are fakes."""
    builds = mongomock.MongoClient().db.builds
    builds.insert_one(
        {
            "_id": "shared",
            "index": {name: {"environment": "source"} for name in ("alpha", "beta")},
            "build_config": {"autobuild": {"env": ["source", "snapshots"]}},
        }
    )
    monkeypatch.setattr(snapshooter, "get_src_build", lambda: builds)
    loop = asyncio.get_running_loop()
    entered = asyncio.Queue()
    release = threading.Event()
    events = []
    failures = set()

    async def defer(pinfo, operation):
        return loop.create_task(asyncio.to_thread(operation))

    def create(cfg, index, snapshot, **kwargs):
        events.append(("start", index))
        loop.call_soon_threadsafe(entered.put_nowait, index)
        if index == "alpha":
            assert release.wait(5), "Test did not release the first snapshot worker"
        events.append(("end", index))
        if index in failures:
            raise RuntimeError(f"Failed {index}")
        return {"index_name": index}

    env = SnapshotEnv.__new__(SnapshotEnv)
    env.idxenv = "source"
    env.repcfg = RepositoryConfig({"name": "repository"})
    env.pinfo = ProcessInfo("snapshots")
    env.job_manager = SimpleNamespace(loop=loop, defer_to_thread=defer)
    env.setup_log = Mock()
    env.logger = Mock()
    env.pre_snapshot = Mock(return_value={"environment": "snapshots"})
    env._snapshot = create
    env.post_snapshot = Mock(return_value={})
    env.client = Mock()
    env.client.indices.get.return_value = {"alpha": {}, "beta": {}}
    monkeypatch.setattr(snapshooter, "Snapshot", lambda *args: SimpleNamespace(state=lambda: "MISSING"))
    manager = SnapshotManager.__new__(SnapshotManager)
    manager.register = {"snapshots": env, "other-snapshots": copy.copy(env)}
    manager.job_manager = env.job_manager
    yield SimpleNamespace(
        manager=manager,
        env=env,
        builds=builds,
        entered=entered,
        release=release,
        events=events,
        failures=failures,
    )
    release.set()


@pytest.mark.asyncio
@pytest.mark.parametrize("second_path", ["batch", "single", "automatic"])
async def test_build_gate_covers_separate_batches_single_and_automatic_paths(creation, second_path):
    state = creation
    # Return only the requested concrete indices during each batch preflight.
    state.env.client.indices.get.side_effect = lambda index, **kwargs: {name: {} for name in index}
    first = state.manager.create_snapshots("snapshots", ["alpha"])
    assert await asyncio.wait_for(state.entered.get(), 2) == "alpha"
    if second_path == "batch":
        second = state.manager.create_snapshots("other-snapshots", ["beta"])
    elif second_path == "single":
        second = state.manager.create_snapshot("other-snapshots", "beta")
    else:
        # snapshot_a_build retains its historical outer-task/child-task return.
        second = await state.manager.snapshot_a_build(state.builds.find_one({"_id": "shared"}))
    try:
        await asyncio.sleep(0.02)
        assert state.events == [("start", "alpha")]
        assert [job["status"] for job in state.builds.find_one({"_id": "shared"})["jobs"]] == ["success", "in progress"]
    finally:
        state.release.set()
        await asyncio.gather(first, second)
    assert state.events == [("start", "alpha"), ("end", "alpha"), ("start", "beta"), ("end", "beta")]
    build = state.builds.find_one({"_id": "shared"})
    assert len(build["jobs"]) == 6
    assert all(job["status"] == "success" for job in build["jobs"])
    assert set(build["snapshot"]) == {"alpha", "beta"}
    assert not snapshot_lifecycle._build_locks


@pytest.mark.asyncio
async def test_same_custom_snapshot_name_is_serialized_across_different_builds(creation):
    state = creation
    state.builds.delete_many({})
    for index in ("alpha", "beta"):
        state.builds.insert_one({"_id": f"build-{index}", "index": {index: {"environment": "source"}}})
    first = state.manager.create_snapshot("snapshots", "alpha", "shared-snapshot")
    assert await asyncio.wait_for(state.entered.get(), 2) == "alpha"
    second = state.manager.create_snapshot("other-snapshots", "beta", "shared-snapshot")
    try:
        await asyncio.sleep(0.02)
        assert state.events == [("start", "alpha")]
    finally:
        state.release.set()
        await asyncio.gather(first, second)
    assert state.events == [("start", "alpha"), ("end", "alpha"), ("start", "beta"), ("end", "beta")]
    assert not snapshot_lifecycle._build_locks


@pytest.mark.asyncio
async def test_one_batch_uses_shared_leaf_build_gate(creation):
    state = creation
    task = state.manager.create_snapshots("snapshots", ["alpha", "beta"])
    assert await asyncio.wait_for(state.entered.get(), 2) == "alpha"
    try:
        await asyncio.sleep(0.02)
        assert state.events == [("start", "alpha")]
    finally:
        state.release.set()
        await task
    assert state.events == [("start", "alpha"), ("end", "alpha"), ("start", "beta"), ("end", "beta")]


@pytest.mark.asyncio
async def test_different_builds_and_snapshot_names_can_run_concurrently(creation):
    state = creation
    state.builds.delete_many({})
    for index in ("alpha", "beta"):
        state.builds.insert_one({"_id": f"build-{index}", "index": {index: {"environment": "source"}}})
    first = state.manager.create_snapshot("snapshots", "alpha")
    assert await asyncio.wait_for(state.entered.get(), 2) == "alpha"
    try:
        await state.manager.create_snapshot("snapshots", "beta")
        assert state.events == [("start", "alpha"), ("start", "beta"), ("end", "beta")]
    finally:
        state.release.set()
        await first


@pytest.mark.asyncio
@pytest.mark.parametrize("worker_fails", [False, True])
async def test_cancellation_holds_build_gate_until_worker_drains(creation, worker_fails):
    state = creation
    state.env.client.indices.get.side_effect = lambda index, **kwargs: {name: {} for name in index}
    if worker_fails:
        state.failures.add("alpha")
    first = state.manager.create_snapshots("snapshots", ["alpha"])
    assert await asyncio.wait_for(state.entered.get(), 2) == "alpha"
    first.cancel()
    await asyncio.sleep(0)
    first.cancel()
    second = state.manager.create_snapshot("snapshots", "beta")
    try:
        await asyncio.sleep(0.02)
        assert not first.done()
        assert state.events == [("start", "alpha")]
    finally:
        state.release.set()
        outcomes = await asyncio.gather(first, second, return_exceptions=True)
    assert isinstance(outcomes[0], asyncio.CancelledError)
    build = state.builds.find_one({"_id": "shared"})
    assert [job["status"] for job in build["jobs"]] == [
        "success",
        "failed" if worker_fails else "cancelled",
        "success",
        "success",
        "success",
    ]
    assert state.events == [("start", "alpha"), ("end", "alpha"), ("start", "beta"), ("end", "beta")]
    assert not snapshot_lifecycle._build_locks


@pytest.mark.asyncio
async def test_cancelling_queued_snapshot_does_not_start_a_worker_or_leak_gate(creation):
    state = creation
    first = state.manager.create_snapshot("snapshots", "alpha")
    assert await asyncio.wait_for(state.entered.get(), 2) == "alpha"
    second = state.manager.create_snapshot("snapshots", "beta")
    await asyncio.sleep(0)
    second.cancel()
    with pytest.raises(asyncio.CancelledError):
        await second
    state.release.set()
    await first
    assert state.events == [("start", "alpha"), ("end", "alpha")]
    assert len(state.builds.find_one({"_id": "shared"})["jobs"]) == 3
    assert not snapshot_lifecycle._build_locks


@pytest.mark.asyncio
async def test_cancelling_pending_worker_admission_does_not_submit_it(creation):
    state = creation
    admitting = asyncio.Event()

    async def defer(pinfo, operation):
        admitting.set()
        await asyncio.Event().wait()
        pytest.fail("A cancelled admission must not submit its worker")

    state.env.job_manager.defer_to_thread = defer
    task = state.manager.create_snapshot("snapshots", "alpha")
    await admitting.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert state.events == []
    state.env.pre_snapshot.assert_not_called()
    assert [job["status"] for job in state.builds.find_one({"_id": "shared"})["jobs"]] == ["cancelled"]
    assert not snapshot_lifecycle._build_locks


@pytest.mark.asyncio
@pytest.mark.parametrize("snapshot", ["*", "_all", "prefix*", "snapshot?", "one,two", ""])
@pytest.mark.parametrize("path", ["single", "batch", "dry_run"])
async def test_custom_snapshot_selectors_are_rejected_before_any_side_effect(creation, snapshot, path):
    state = creation
    with pytest.raises(ValueError, match="exact concrete snapshot"):
        if path == "single":
            state.manager.create_snapshot("snapshots", "alpha", snapshot)
        elif path == "batch":
            state.manager.create_snapshots("snapshots", ["alpha"], snapshot)
        else:
            state.manager.run_snapshot("snapshots", "alpha", snapshot, dry_run=True)
    state.env.setup_log.assert_not_called()
    state.env.client.indices.get.assert_not_called()
    assert state.env.client.snapshot.mock_calls == []
    assert "jobs" not in state.builds.find_one({"_id": "shared"})


@pytest.mark.parametrize("backend", ["mongo", "wrapped", "sqlite", "es"])
def test_registrar_finishes_its_own_job_and_preserves_unrelated_build_fields(backend, tmp_path):
    if backend in {"sqlite", "es"}:
        builds = portable_collection(backend, tmp_path)
    else:
        builds = mongomock.MongoClient().db.builds
    builds.insert_one({"_id": "shared", "pending": ["snapshot"]})
    collection = (
        builds if backend != "wrapped" else SimpleNamespace(find_one=builds.find_one, update_one=builds.update_one)
    )
    first = snapshot_registrar.MainSnapshotState(collection, "shared")
    second = snapshot_registrar.MainSnapshotState(collection, "shared")
    first.started()
    second.started()
    first.succeed({"alpha": {"index_name": "alpha"}})
    build = builds.find_one({"_id": "shared"})
    assert [job["status"] for job in build["jobs"]] == ["success", "in progress"]
    second.succeed({"beta": {"index_name": "beta"}})
    build = builds.find_one({"_id": "shared"})
    assert [job["status"] for job in build["jobs"]] == ["success", "success"]
    assert set(build["snapshot"]) == {"alpha", "beta"}
    assert build["pending"] == ["snapshot"]


def test_registrar_does_not_replace_a_concurrent_unrelated_build_update():
    builds = mongomock.MongoClient().db.builds
    builds.insert_one({"_id": "shared"})

    def update(query, delta):
        # Simulate another writer committing between the registrar's read/write.
        builds.update_one({"_id": "shared"}, {"$set": {"pending": ["release_note"], "index.new": {}}})
        return builds.update_one(query, delta)

    collection = SimpleNamespace(find_one=builds.find_one, update_one=update)
    state = snapshot_registrar.MainSnapshotState(collection, "shared")
    state.started()
    state.succeed({"alpha": {"index_name": "alpha"}})
    build = builds.find_one({"_id": "shared"})
    assert build["pending"] == ["release_note"]
    assert build["index"] == {"new": {}}


@pytest.mark.parametrize("first", ["index", "snapshot"])
@pytest.mark.parametrize("finish_first", ["index", "snapshot"])
def test_index_and_snapshot_registrars_finish_their_own_interleaved_jobs(first, finish_first):
    builds = mongomock.MongoClient().db.builds
    builds.insert_one({"_id": "shared", "pending": ["release_note"]})
    states = {
        "index": MainIndexJSR(builds, "shared", "index-new"),
        "snapshot": snapshot_registrar.MainSnapshotState(builds, "shared"),
    }
    order = [first, "snapshot" if first == "index" else "index"]
    for name in order:
        states[name].started()
    finish_order = [finish_first, "snapshot" if finish_first == "index" else "index"]
    for position, name in enumerate(finish_order):
        if name == "index":
            states[name].succeed({"environment": "source"})
        else:
            states[name].succeed({"snapshot-old": {"index_name": "index-old"}})
        build = builds.find_one({"_id": "shared"})
        assert sum(job["status"] == "success" for job in build["jobs"]) == position + 1
    assert build["index"] == {"index-new": {"environment": "source"}}
    assert build["snapshot"] == {"snapshot-old": {"index_name": "index-old"}}
    assert build["pending"] == ["release_note"]
    assert all("pid" not in job for job in build["jobs"])


@pytest.mark.parametrize("native_mongo", [False, True])
def test_index_registrar_removes_only_its_incomplete_registration(native_mongo):
    builds = mongomock.MongoClient().db.builds
    builds.insert_one({"_id": "shared", "index": {"incomplete": {}, "ready": {"environment": "source"}}})
    collection = builds if native_mongo else SimpleNamespace(find_one=builds.find_one, update_one=builds.update_one)
    state = MainIndexJSR(collection, "shared", "incomplete")
    state.started()
    state.succeed_without_registration()
    assert builds.find_one({"_id": "shared"})["index"] == {"ready": {"environment": "source"}}


@pytest.mark.parametrize("index_name", ["incomplete", "incomplete.v1"])
@pytest.mark.parametrize("other_indices", [{}, {"ready": {"environment": "source"}}])
def test_portable_registration_stays_absent_when_post_indexing_fails(portable_builds, index_name, other_indices):
    builds = portable_builds
    builds.insert_one(
        {
            "_id": "shared",
            "index": {index_name: {"environment": "source"}, **other_indices},
            "snapshot": {"previous": {"index_name": "ready"}},
            "pending": ["snapshot"],
        }
    )
    main = MainIndexJSR(builds, "shared", index_name)
    main.started()
    main.succeed_without_registration()
    post = PostIndexJSR(builds, "shared", index_name)
    post.started()
    assert builds.find_one({"_id": "shared"})["index"] == other_indices
    post.failed("post-index processing failed")
    build = builds.find_one({"_id": "shared"})
    assert build["index"] == other_indices
    assert [job["status"] for job in build["jobs"]] == ["success", "failed"]
    assert build["snapshot"] == {"previous": {"index_name": "ready"}}
    assert build["pending"] == ["snapshot"]


@pytest.mark.parametrize("group", ["index", "snapshot"])
@pytest.mark.parametrize("name", ["entry", "entry.v1"])
def test_portable_registrar_replacement_drops_stale_nested_metadata(portable_builds, group, name):
    builds = portable_builds
    builds.insert_one(
        {
            "_id": "shared",
            group: {name: {"old": True, "nested": {"stale": True}}, "untouched": {"keep": True}},
            "pending": ["release_note"],
        }
    )
    replacement = {"__REPLACE__": True, "nested": {"current": "$literal"}}
    if group == "index":
        state = MainIndexJSR(builds, "shared", name)
        result = replacement
    else:
        state = snapshot_registrar.MainSnapshotState(builds, "shared")
        result = {name: replacement}
    state.started()
    state.succeed(result)
    build = builds.find_one({"_id": "shared"})
    assert build[group] == {name: {"nested": {"current": "$literal"}}, "untouched": {"keep": True}}
    assert build["pending"] == ["release_note"]
    assert build["jobs"][0]["status"] == "success"


def test_portable_registrar_preserves_unrelated_update_after_its_read(portable_builds, monkeypatch):
    builds = portable_builds
    builds.insert_one({"_id": "shared", "index": {"incomplete": {"environment": "source"}}})
    state = MainIndexJSR(builds, "shared", "incomplete")
    state.started()
    original_update = builds.update_one

    def update(query, delta, **kwargs):
        if kwargs.get("replace_fields"):
            original_update(query, {"$set": {"pending": ["release_note"], "snapshot": {"new": {}}}})
        return original_update(query, delta, **kwargs)

    monkeypatch.setattr(builds, "update_one", update)
    state.succeed_without_registration()
    build = builds.find_one({"_id": "shared"})
    assert build["index"] == {}
    assert build["pending"] == ["release_note"]
    assert build["snapshot"] == {"new": {}}


def test_portable_exact_field_replacement_is_opt_in(portable_builds):
    builds = portable_builds
    builds.insert_one({"_id": "shared", "index": {"old": {}}, "pending": ["snapshot"]})
    builds.update_one({"_id": "shared"}, {"$set": {"index": {"new.v1": {}}}})
    assert builds.find_one({"_id": "shared"})["index"] == {"old": {}, "new.v1": {}}
    builds.update_one({"_id": "shared"}, {"$set": {"index": {}}}, replace_fields=True)
    assert builds.find_one({"_id": "shared"}) == {"_id": "shared", "index": {}, "pending": ["snapshot"]}


@pytest.mark.parametrize("update", [{"$unset": {"index": ""}}, {"$push": {"jobs": {}}}])
def test_portable_exact_field_replacement_requires_set(portable_builds, update):
    builds = portable_builds
    document = {"_id": "shared", "index": {"ready": {}}}
    builds.insert_one(document)
    operations = [builds.update_one]
    if isinstance(builds, ESCollection):
        operations.append(builds.update_many)
    for operation in operations:
        with pytest.raises(ValueError, match="replace_fields requires only the \\$set operator"):
            operation({"_id": "shared"}, update, replace_fields=True)
        assert builds.find_one({"_id": "shared"}) == document


@pytest.mark.parametrize("native_mongo", [False, True])
def test_registrars_preserve_literal_dotted_metadata_names(native_mongo):
    builds = mongomock.MongoClient().db.builds
    builds.insert_one({"_id": "shared"})
    collection = builds if native_mongo else SimpleNamespace(find_one=builds.find_one, update_one=builds.update_one)
    index = MainIndexJSR(collection, "shared", "index.v1")
    snapshot = snapshot_registrar.MainSnapshotState(collection, "shared")
    index.started()
    snapshot.started()
    index.succeed({"environment": "source"})
    snapshot.succeed({"snapshot.v1": {"index_name": "index.v1"}})
    build = builds.find_one({"_id": "shared"})
    assert build["index"] == {"index.v1": {"environment": "source"}}
    assert build["snapshot"] == {"snapshot.v1": {"index_name": "index.v1"}}


def test_mongo_registrar_preserves_job_appends_and_literal_metadata_written_after_its_read(monkeypatch):
    builds = mongomock.MongoClient().db.builds
    builds.insert_one({"_id": "shared"})
    state = snapshot_registrar.MainSnapshotState(builds, "shared")
    state.started()
    original_update = builds.update_one

    def update(query, delta):
        if isinstance(delta, list):
            original_update({"_id": "shared"}, {"$push": {"jobs": {"id": "concurrent", "status": "in progress"}}})
            original_update({"_id": "shared"}, {"$set": {"snapshot": {"keep.me": {"index_name": "keep.me"}}}})
        return original_update(query, delta)

    monkeypatch.setattr(builds, "update_one", update)
    state.succeed({"new.snapshot": {"index_name": "$literal-value"}})
    build = builds.find_one({"_id": "shared"})
    assert [job["status"] for job in build["jobs"]] == ["success", "in progress"]
    assert build["snapshot"] == {
        "keep.me": {"index_name": "keep.me"},
        "new.snapshot": {"index_name": "$literal-value"},
    }


@pytest.mark.asyncio
async def test_repository_gate_fails_fast_on_event_loop_and_is_reentrant_in_workers():
    entered, release = threading.Event(), threading.Event()
    client = Mock()

    def hold():
        with snapshot_lifecycle.repository_operation():
            with snapshot_lifecycle.repository_operation():
                entered.set()
                assert release.wait(5)

    holder = asyncio.create_task(asyncio.to_thread(hold))
    assert await asyncio.to_thread(entered.wait, 2)
    try:
        with pytest.raises(RuntimeError, match="busy.*retry"):
            Repository(client, "repository").delete()
        client.snapshot.delete_repository.assert_not_called()
    finally:
        release.set()
        await holder


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["register", "unregister", "create", "delete", "cleanup"])
async def test_all_snapshot_mutations_wait_for_repository_gate_in_workers(operation):
    held, release, attempted = threading.Event(), threading.Event(), threading.Event()
    client = Mock()
    repository = Repository(client, "repository")
    snapshot = Snapshot(client, "repository", "snapshot")
    record = snapshot_cleanup._Ele(
        "Snapshot",
        {
            "_id": "snapshot",
            "build_name": "build",
            "environment": "env",
            "conf": {"repository": {"name": "repository"}},
        },
        [],
    )
    operations = {
        "register": lambda: repository.create(type="fs", settings={}),
        "unregister": repository.delete,
        "create": lambda: snapshot.create("source"),
        "delete": snapshot.delete,
        "cleanup": lambda: snapshot_cleanup._delete(Mock(), record, {"env": SimpleNamespace(client=client)}),
    }

    def hold():
        with snapshot_lifecycle.repository_operation():
            held.set()
            assert release.wait(5)

    def mutate():
        attempted.set()
        operations[operation]()

    holder = asyncio.create_task(asyncio.to_thread(hold))
    assert await asyncio.to_thread(held.wait, 2)
    mutation = asyncio.create_task(asyncio.to_thread(mutate))
    try:
        assert await asyncio.to_thread(attempted.wait, 2)
        await asyncio.sleep(0.02)
        assert not mutation.done()
        assert client.snapshot.mock_calls == []
    finally:
        release.set()
        await asyncio.gather(holder, mutation)
    assert client.snapshot.mock_calls


@pytest.mark.asyncio
async def test_snapshot_replacement_keeps_delete_and_create_in_one_critical_section(monkeypatch):
    deleted, release, inspected = threading.Event(), threading.Event(), threading.Event()
    state = {"created": False}

    class FakeSnapshot:
        def exists(self):
            return True

        def delete(self):
            deleted.set()
            assert release.wait(5)

        def create(self, index):
            state["created"] = True

        def state(self):
            return "SUCCESS"

        def info(self):
            return {"uuid": "snapshot-uuid", "indices": ["source"], "state": "SUCCESS"}

    monkeypatch.setattr(snapshooter, "Snapshot", lambda *args: FakeSnapshot())
    env = SnapshotEnv.__new__(SnapshotEnv)
    env.client = Mock()
    env.logger = Mock()

    def inspect():
        with snapshot_lifecycle.repository_operation():
            inspected.set()
            assert state["created"]

    replacement = asyncio.create_task(
        asyncio.to_thread(env._snapshot, RepositoryConfig({"name": "repo"}), "source", "snapshot")
    )
    assert await asyncio.to_thread(deleted.wait, 2)
    inspection = asyncio.create_task(asyncio.to_thread(inspect))
    try:
        await asyncio.sleep(0.02)
        assert not inspected.is_set()
    finally:
        release.set()
        await asyncio.gather(replacement, inspection)


@pytest.mark.parametrize(
    "replacement",
    [
        None,
        {"uuid": "new", "indices": ["source"], "state": "SUCCESS"},
        {"uuid": "original", "indices": ["other"], "state": "SUCCESS"},
    ],
)
def test_creation_rejects_snapshot_replacement_or_source_change_while_polling(replacement):
    original = {"uuid": "original", "indices": ["source"], "state": "IN_PROGRESS"}
    client = Mock()
    client.snapshot.get.side_effect = [
        {"snapshots": []},
        {"snapshots": [original]},
        {"snapshots": [] if replacement is None else [replacement]},
    ]
    env = SnapshotEnv.__new__(SnapshotEnv)
    env.client = client
    env.logger = Mock()
    with pytest.raises(ValueError, match="identity or source index changed"):
        env._snapshot(RepositoryConfig({"name": "repo"}), "source", "snapshot")

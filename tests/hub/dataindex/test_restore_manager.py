import asyncio
import copy
import json
import threading
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
import pytest_asyncio
from elasticsearch import Elasticsearch, NotFoundError

from biothings.hub import HubServer
from biothings.hub.dataindex import snapshot_restore, snapshooter
from biothings.hub.dataindex.snapshooter import (
    ProcessInfo,
    RepositoryConfig,
    RestoreBatchError,
    SnapshotEnv,
    SnapshotManager,
)
from biothings.hub.dataindex.snapshot_task import Snapshot
from biothings.utils.es import ESIndexer
from biothings.utils.hub_db import restore as restore_hub_database
from tests.hub.terminal_fakes import make_terminal


@pytest_asyncio.fixture
async def manager(monkeypatch):
    monkeypatch.setattr(snapshot_restore, "get_src_build", lambda: SimpleNamespace(find=lambda *args, **kwargs: []))
    monkeypatch.setattr(snapshot_restore.config, "VERSION_URLS", [])
    env = SnapshotEnv.__new__(SnapshotEnv)
    env.name = "target_snapshots"
    env.idxenv = "destination"
    env.pinfo = ProcessInfo(env.name)
    env.wtime = 0.001
    env.client = Mock()
    env.client.options.return_value = env.client
    env.repcfg = RepositoryConfig({"name": "shared_repository", "settings": {"readonly": True}})
    env.client.snapshot.get_repository.side_effect = lambda name: {name: {"type": "fs", "settings": {"readonly": True}}}
    env._doc = Mock(side_effect=AssertionError("Restoration must not need source build records"))
    state = SimpleNamespace(metadata={}, existing={}, calls=[], polls=[], steps=[], failures={}, recoveries={})
    for part in ("alpha", "beta"):
        state.metadata[f"snapshot_{part}"] = {
            "snapshot": f"snapshot_{part}",
            "uuid": f"uuid-{part}",
            "state": "SUCCESS",
            "indices": [f"index_{part}"],
            "shards": {"failed": 0},
        }
    env.client.snapshot.get.side_effect = lambda repository, snapshot, **kwargs: {
        "snapshots": [copy.deepcopy(state.metadata[name]) for name in snapshot if name in state.metadata]
    }
    env.client.indices.get.side_effect = lambda **kwargs: copy.deepcopy(state.existing)
    env.client.indices.get_settings.side_effect = lambda index, **kwargs: {index: copy.deepcopy(state.existing[index])}

    def delete(index):
        state.existing.pop(index, None)
        return {"acknowledged": True}

    env.client.indices.delete.side_effect = delete

    async def defer(pinfo, operation):
        state.steps.append(pinfo["step"])
        return asyncio.create_task(asyncio.to_thread(operation))

    env.job_manager = SimpleNamespace(loop=asyncio.get_running_loop(), defer_to_thread=defer)

    class Indexer:
        def __init__(self, index, *, client, check_index):
            assert client is env.client and check_index is False
            self.index = index

        def restore(self, repository, snapshot, index, *, expected_snapshot_uuid, expected_index, **options):
            assert state.metadata[snapshot]["uuid"] == expected_snapshot_uuid
            assert state.metadata[snapshot]["indices"] == [expected_index]
            state.calls.append((repository, snapshot, index, options))
            state.existing[index] = {"settings": {"index": {"uuid": uuid4().hex}}}
            if state.failures.get(snapshot) == "submit":
                raise RuntimeError(f"Submission failed: {snapshot}")
            return {"accepted": state.failures.get(snapshot) != "unaccepted"}

        def get_restore_status(self):
            state.polls.append(self.index)
            statuses = state.recoveries.get(self.index, [{"status": "DONE", "progress": "100%"}])
            status = statuses.pop(0) if len(statuses) > 1 else statuses[0]
            if isinstance(status, Exception):
                raise status
            return status

    monkeypatch.setattr(snapshooter, "ESIndexer", Indexer)
    manager = SnapshotManager.__new__(SnapshotManager)
    manager.register = {env.name: env}
    manager.job_manager = env.job_manager
    return manager, env, state


@pytest.fixture
def native_indexer(manager, monkeypatch):
    """Use the real submission and recovery implementations with a fake ES transport."""
    manager, env, state = manager
    original = env.client.snapshot.get.side_effect
    env.client.snapshot.get.side_effect = lambda repository, snapshot, **kwargs: original(
        repository, [snapshot] if isinstance(snapshot, str) else snapshot, **kwargs
    )
    env.client.info.return_value = {"version": {"number": "8.17.10"}}

    def submit(**kwargs):
        name = kwargs["body"]["rename_replacement"]
        state.existing[name] = {"settings": {"index": {"uuid": uuid4().hex, "number_of_shards": "1"}}}
        return {"accepted": True}

    env.client.snapshot.restore.side_effect = submit
    env.client.indices.recovery.side_effect = lambda index: {
        index: {"shards": [{"id": 0, "primary": True, "stage": "DONE"}]}
    }
    monkeypatch.setattr(snapshooter, "ESIndexer", ESIndexer)
    return manager, env, state


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [{"uuid": "replacement"}, {"indices": ["other_index"]}, {"state": "PARTIAL"}])
async def test_real_indexer_rejects_snapshot_replaced_after_final_preflight(native_indexer, change):
    manager, env, state = native_indexer
    original = env.client.snapshot.get.side_effect

    def metadata(repository, snapshot, **kwargs):
        if isinstance(snapshot, str):
            state.metadata[snapshot].update(change)
        return original(repository, snapshot, **kwargs)

    env.client.snapshot.get.side_effect = metadata
    with pytest.raises(RuntimeError, match="Snapshot changed|contents changed"):
        await manager.run_restore(env.name, "snapshot_alpha")
    env.client.snapshot.restore.assert_not_called()
    assert state.existing == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["before_first_poll", "within_status", "between_polls"])
async def test_real_recovery_preserves_recreated_destination(native_indexer, monkeypatch, when):
    manager, env, state = native_indexer
    original = env.job_manager.defer_to_thread
    polls = []

    def replace():
        state.existing["index_alpha"]["settings"]["index"]["uuid"] = "unrelated-index"

    async def defer(pinfo, operation):
        if pinfo["step"] == "recovery:snapshot_alpha":
            if when == "before_first_poll" or (when == "between_polls" and polls):
                replace()
        return await original(pinfo, operation)

    def recovery(index):
        polls.append(index)
        if when == "within_status":
            replace()
        stage = "INDEX" if when == "between_polls" and len(polls) == 1 else "DONE"
        return {index: {"shards": [{"id": 0, "primary": True, "stage": stage}]}}

    monkeypatch.setattr(env.job_manager, "defer_to_thread", defer)
    env.client.indices.recovery.side_effect = recovery
    with pytest.raises(RuntimeError, match="changed during restore recovery.*not removed"):
        await manager.run_restore(env.name, "snapshot_alpha")
    assert state.existing["index_alpha"]["settings"]["index"]["uuid"] == "unrelated-index"
    env.client.indices.delete.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled", [False, True])
async def test_repository_delete_waits_for_real_restore_submission(native_indexer, cancelled):
    manager, env, _ = native_indexer
    entered = threading.Event()
    finish = threading.Event()
    original_get = env.client.snapshot.get.side_effect
    original_submit = env.client.snapshot.restore.side_effect
    order = []

    def metadata(repository, snapshot, **kwargs):
        response = original_get(repository, snapshot, **kwargs)
        if isinstance(snapshot, str):
            entered.set()
            if not finish.wait(5):
                raise RuntimeError("submission test timed out")
        return response

    def submit(**kwargs):
        order.append("submit")
        return original_submit(**kwargs)

    env.client.snapshot.get.side_effect = metadata
    env.client.snapshot.restore.side_effect = submit
    env.client.snapshot.delete.side_effect = lambda **kwargs: order.append("delete")
    task = manager.run_restore(env.name, "snapshot_alpha")
    deletion = None
    try:
        assert await asyncio.to_thread(entered.wait, 2)
        if cancelled:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        deletion = asyncio.create_task(
            asyncio.to_thread(Snapshot(env.client, "shared_repository", "snapshot_alpha").delete)
        )
        done, _ = await asyncio.wait({deletion}, timeout=0.01)
        assert not done and order == []
        finish.set()
        if not cancelled:
            assert (await asyncio.wait_for(task, 2))["status"] == "DONE"
        await asyncio.wait_for(deletion, 2)
        assert order == ["submit", "delete"]
    finally:
        finish.set()
        await asyncio.gather(task, *([deletion] if deletion is not None else []), return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["restore", "run_restore"])
async def test_single_restore_reads_metadata_and_waits_for_recovery(manager, method):
    manager, env, state = manager
    state.recoveries["index_alpha"] = [
        {"status": "INIT", "progress": "0%"},
        {"status": "IN_PROGRESS", "progress": "50%"},
        {"status": "DONE", "progress": "100%"},
    ]
    task = getattr(manager, method)(env.name, "snapshot_alpha")
    assert isinstance(task, asyncio.Task) and state.calls == []
    result = await task
    assert (result["index_name"], result["snapshot"], result["status"]) == ("index_alpha", "snapshot_alpha", "DONE")
    assert (result["snapshot_env"], result["indexer_env"]) == (env.name, "destination")
    assert state.polls == ["index_alpha"] * 3
    assert state.calls[0][0:3] == ("shared_repository", "snapshot_alpha", "index_alpha")
    assert state.calls[0][3]["include_aliases"] is False
    assert task.progress == ["index_alpha: DONE 100%"]
    assert "restore:snapshot_alpha" in state.steps and "recovery:snapshot_alpha" in state.steps
    env.client.options.assert_called_once_with(max_retries=0, retry_on_timeout=False)
    env.client.close.assert_not_called()
    env._doc.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("snapshots", ["snapshot_alpha", ["snapshot_alpha", "snapshot_beta"]])
async def test_dry_run_previews_metadata_destinations_without_starting_restore_jobs(manager, snapshots):
    manager, env, state = manager
    preview = await manager.run_restore(env.name, snapshots, dry_run=True)
    assert preview["dry_run"] is True
    assert preview["indices"][0]["index_name"] == "index_alpha"
    assert all(row["action"] == "restore" for row in preview["indices"])
    assert state.calls == state.polls == []
    assert len(state.steps) == 1 and state.steps[0].startswith("preflight:")
    env.client.options.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason", ["missing", "incomplete", "failed_shards", "multiple_indices", "index", "alias", "duplicate_destination"]
)
async def test_entire_batch_is_blocked_before_submission(manager, reason):
    manager, env, state = manager
    metadata = state.metadata["snapshot_beta"]
    if reason == "missing":
        del state.metadata["snapshot_beta"]
    elif reason == "incomplete":
        metadata["state"] = "IN_PROGRESS"
    elif reason == "failed_shards":
        metadata["shards"]["failed"] = 1
    elif reason == "multiple_indices":
        metadata["indices"].append("another_index")
    elif reason == "index":
        state.existing["index_beta"] = {}
    elif reason == "alias":
        state.existing["other_index"] = {"aliases": {"index_beta": {}}}
    else:
        metadata["indices"] = ["index_alpha"]
    preview = await manager.run_restore(env.name, ["snapshot_alpha", "snapshot_beta"], dry_run=True)
    assert preview["indices"][1]["action"] == "blocked"
    with pytest.raises(ValueError, match="Cannot restore snapshots"):
        manager.restore_many(env.name, ["snapshot_alpha", "snapshot_beta"])
    assert state.calls == []
    assert len(state.steps) == 1 and state.steps[0].startswith("preflight:")


@pytest.mark.parametrize(
    "snapshots,options",
    [
        (["snapshot_alpha"] * 2, {}),
        (["*"], {}),
        (None, {}),
        (["snapshot_alpha", "snapshot_beta"], {"index": "renamed"}),
        (["snapshot_alpha"], {"index": "alias*"}),
        (["snapshot_alpha"], {"include_aliases": "false"}),
        (["snapshot_alpha"], {"index_settings": []}),
        (["snapshot_alpha"], {"ignore_index_settings": "index.routing.*"}),
        (["snapshot_alpha"], {"recovery_timeout": 0}),
        (["snapshot_alpha"], {"recovery_timeout": -1}),
        (["snapshot_alpha"], {"recovery_timeout": True}),
        (["snapshot_alpha"], {"recovery_timeout": "3600"}),
        (["snapshot_alpha"], {"recovery_timeout": float("nan")}),
        (["snapshot_alpha"], {"recovery_timeout": float("inf")}),
        (["snapshot_alpha"], {"repository": "repo*"}),
        (["snapshot_alpha"], {"repository": ["shared_repository"]}),
    ],
)
def test_invalid_input_is_rejected_before_queries(manager, snapshots, options):
    manager, env, _ = manager
    with pytest.raises((TypeError, ValueError)):
        manager.run_restore(env.name, snapshots, **options)
    env.client.snapshot.get.assert_not_called()
    env.client.indices.get.assert_not_called()


def test_empty_batch_and_unknown_environment(manager):
    manager, env, _ = manager
    assert manager.restore_many(env.name, []) == []
    assert manager.run_restore(env.name, [], dry_run=True)["indices"] == []
    env.client.snapshot.get.assert_not_called()
    env.client.indices.get.assert_not_called()
    for method in (manager.restore, manager.restore_many, manager.run_restore):
        with pytest.raises(ValueError, match="Unknown snapshot environment"):
            method("missing", "snapshot_alpha")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method,selected",
    [
        ("restore", "snapshot_alpha"),
        ("restore_many", ["snapshot_alpha"]),
        ("run_restore", "snapshot_alpha"),
        ("run_restore", ["snapshot_alpha"]),
    ],
)
async def test_restore_can_rename_and_forward_settings_without_mutating_them(manager, method, selected):
    manager, env, state = manager
    settings = {"index.number_of_replicas": 0}
    ignored = ["index.routing.allocation.*"]
    task = getattr(manager, method)(
        env.name, selected, "renamed", include_aliases=True, index_settings=settings, ignore_index_settings=ignored
    )
    settings["index.number_of_replicas"] = 2
    ignored.append("index.refresh_interval")
    result = await task
    if isinstance(selected, list):
        result = result["indices"][0]
    assert result["index_name"] == "renamed"
    assert state.calls[0][3] == {
        "include_aliases": True,
        "index_settings": {"index.number_of_replicas": 0},
        "ignore_index_settings": ["index.routing.allocation.*"],
    }


@pytest.mark.asyncio
async def test_snapshot_and_destination_are_rechecked_before_submission(manager):
    manager, env, state = manager
    task = manager.restore(env.name, "snapshot_alpha")
    state.metadata["snapshot_alpha"]["uuid"] = "replacement"
    with pytest.raises(ValueError, match="Snapshot changed after preflight"):
        await task
    assert state.calls == []
    task = manager.restore(env.name, "snapshot_alpha")
    state.existing["index_alpha"] = {}
    with pytest.raises(ValueError, match="already exists"):
        await task
    assert state.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["restore", "restore_many"])
async def test_resolved_repository_is_pinned_without_repeating_metadata_lookup(manager, monkeypatch, method):
    manager, env, state = manager
    collection = SimpleNamespace(
        find=Mock(
            return_value=[
                {
                    "snapshot": {"snapshot_alpha": {"conf": {"repository": {"name": "recorded_repo"}}}},
                }
            ]
        )
    )
    lookup = Mock(return_value=collection)
    monkeypatch.setattr(snapshot_restore, "get_src_build", lookup)
    selected = ["snapshot_alpha"] if method == "restore_many" else "snapshot_alpha"
    task = getattr(manager, method)(env.name, selected)
    lookup.side_effect = AssertionError("Submission must reuse the resolved repository")
    env.repcfg["name"] = "different_creation_repository"
    await task
    assert state.calls[0][0] == "recorded_repo"
    assert lookup.call_count == collection.find.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("repository", [None, "shared_repository"])
@pytest.mark.parametrize("snapshots", ["snapshot_alpha", ["snapshot_beta", "snapshot_alpha"]])
async def test_command_keeps_elasticsearch_requests_off_the_hub_event_loop(
    manager, monkeypatch, dry_run, repository, snapshots
):
    manager, env, state = manager
    hub_thread = threading.get_ident()

    for operation in (
        env.client.snapshot.get_repository,
        env.client.snapshot.get,
        env.client.indices.get,
        env.client.indices.get_settings,
    ):

        def request(*args, original=operation.side_effect, **kwargs):
            assert threading.get_ident() != hub_thread, "Elasticsearch requests must not block the Hub event loop"
            return original(*args, **kwargs)

        monkeypatch.setattr(operation, "side_effect", request)

    task = manager.run_restore(env.name, snapshots, repository=repository, dry_run=dry_run)
    assert isinstance(task, asyncio.Task)
    result = await task
    count = len(snapshots) if isinstance(snapshots, list) else 1
    if dry_run:
        assert result["dry_run"] is True
    elif isinstance(snapshots, list):
        assert all(row["status"] == "SUCCESS" for row in result["indices"])
    else:
        assert result["status"] == "DONE"
    assert len(state.calls) == (0 if dry_run else count)
    # One initial batch read, then one final safety check per submission.
    assert env.client.snapshot.get.call_count == (1 if dry_run else 1 + count)


@pytest.mark.asyncio
@pytest.mark.parametrize("snapshots", ["snapshot_alpha", ["snapshot_alpha"]])
@pytest.mark.parametrize("change", ["snapshot", "destination"])
async def test_command_rechecks_resolved_plan_before_submission(manager, monkeypatch, snapshots, change):
    manager, env, state = manager
    original = env._restore_plan

    def preflight(*args, **kwargs):
        plan = original(*args, **kwargs)
        if kwargs.get("repository") is None:
            if change == "snapshot":
                state.metadata["snapshot_alpha"]["uuid"] = "replacement-uuid"
            else:
                state.existing["index_alpha"] = {}
        return plan

    monkeypatch.setattr(env, "_restore_plan", preflight)
    error = RestoreBatchError if isinstance(snapshots, list) else ValueError
    reason = "Snapshot changed after preflight" if change == "snapshot" else "already exists"
    with pytest.raises(error, match=reason):
        await manager.run_restore(env.name, snapshots)
    assert state.calls == []


@pytest.mark.asyncio
async def test_batch_rejects_snapshot_replaced_after_batch_preflight(manager):
    manager, env, state = manager
    task = manager.restore_many(env.name, ["snapshot_alpha"])
    state.metadata["snapshot_alpha"]["uuid"] = "replacement-uuid"
    with pytest.raises(RestoreBatchError, match="Snapshot changed after preflight"):
        await task
    assert state.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["submit", "unaccepted", "recovery"])
async def test_batch_failure_keeps_successes_and_never_resubmits(manager, failure):
    manager, env, state = manager
    state.failures["snapshot_beta"] = failure
    if failure == "recovery":
        state.recoveries["index_beta"] = [{"status": "FAILED", "reason": "disk watermark"}]
    task = manager.restore_many(env.name, ["snapshot_alpha", "snapshot_beta"])
    with pytest.raises(RestoreBatchError) as error:
        await task
    assert [row["status"] for row in error.value.results] == ["SUCCESS", "FAILED"]
    assert error.value.results[0]["result"]["status"] == "DONE"
    assert error.value.results[1]["snapshot"] == "snapshot_beta"
    assert len(state.calls) == 2
    assert '"status": "SUCCESS"' in str(error.value)
    assert task.progress == ["index_alpha: SUCCESS", "index_beta: FAILED"]


@pytest.mark.asyncio
async def test_monitoring_retries_without_resubmitting_and_has_a_deadline(manager):
    manager, env, state = manager
    state.recoveries["index_alpha"] = [RuntimeError("transient"), {"status": "DONE", "progress": "100%"}]
    await manager.restore(env.name, "snapshot_alpha")
    assert len(state.calls) == 1 and len(state.polls) == 2
    state.existing.clear()
    state.recoveries["index_alpha"] = [{"status": "IN_PROGRESS", "progress": "50%"}]
    with pytest.raises(TimeoutError, match="Recovery timed out"):
        await manager.restore(env.name, "snapshot_alpha", recovery_timeout=0.01)
    assert len(state.calls) == 2
    state.existing.clear()
    state.recoveries["index_alpha"] = [RuntimeError("persistent")]
    state.polls.clear()
    with pytest.raises(RuntimeError, match="persistent"):
        await manager.restore(env.name, "snapshot_alpha")
    assert len(state.calls) == 3 and len(state.polls) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["restore", "restore_many", "run_restore"])
@pytest.mark.parametrize("options", [{}, {"recovery_timeout": None}])
async def test_unlimited_monitoring_can_finish_after_an_hour(manager, method, options):
    manager, env, state = manager
    elapsed = iter((0, 7200, 14400, 21600))
    env.job_manager.loop = SimpleNamespace(create_task=asyncio.create_task, time=lambda: next(elapsed))
    state.recoveries["index_alpha"] = [
        {"status": "IN_PROGRESS", "progress": "50%"},
        {"status": "DONE", "progress": "100%"},
    ]
    selected = ["snapshot_alpha"] if method == "restore_many" else "snapshot_alpha"
    result = await getattr(manager, method)(env.name, selected, **options)
    if method == "restore_many":
        result = result["indices"][0]["result"]
    assert result["status"] == "DONE"
    assert state.polls == ["index_alpha"] * 2
    env.client.indices.delete.assert_not_called()


@pytest.mark.asyncio
async def test_confirmed_failure_cleans_only_failed_destination_and_allows_retry(manager):
    manager, env, state = manager
    state.recoveries["index_beta"] = [{"status": "FAILED", "reason": "disk watermark"}]
    with pytest.raises(RestoreBatchError) as error:
        await manager.restore_many(env.name, ["snapshot_alpha", "snapshot_beta"])
    assert "index_alpha" in state.existing and "index_beta" not in state.existing
    env.client.indices.delete.assert_called_once_with(index="index_beta")
    assert "disk watermark" in error.value.results[1]["error"]
    assert "Removed failed destination" in error.value.results[1]["error"]
    assert "retry" in error.value.results[1]["error"]
    assert "cleanup:snapshot_beta" in state.steps
    state.recoveries["index_beta"] = [{"status": "DONE", "progress": "100%"}]
    assert (await manager.restore(env.name, "snapshot_beta"))["status"] == "DONE"
    env.client.close.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["delete_error", "unacknowledged", "changed_destination", "missing_destination"])
async def test_failed_restore_reports_cleanup_outcome_without_hiding_recovery_error(manager, failure):
    manager, env, state = manager
    state.recoveries["index_alpha"] = [{"status": "FAILED", "reason": "disk watermark"}]
    if failure == "delete_error":
        env.client.indices.delete.side_effect = RuntimeError("permission denied")
        expected = "permission denied"
    elif failure == "unacknowledged":
        env.client.indices.delete.side_effect = None
        env.client.indices.delete.return_value = {"acknowledged": False}
        expected = "not acknowledged"
    else:
        initial = {"index_alpha": {"settings": {"index": {"uuid": "restored-uuid"}}}}
        if failure == "changed_destination":
            current = {"index_alpha": {"settings": {"index": {"uuid": "replacement-uuid"}}}}
            expected = "destination index changed"
        else:
            current = NotFoundError("missing", Mock(status=404), {"error": "index_not_found_exception"})
            expected = "already absent"
        env.client.indices.get_settings.side_effect = [initial, initial, initial, current]
    with pytest.raises(RuntimeError, match="disk watermark") as error:
        await manager.restore(env.name, "snapshot_alpha")
    assert expected in str(error.value)
    assert "retry" in str(error.value)
    if failure in {"changed_destination", "missing_destination"}:
        env.client.indices.delete.assert_not_called()
    if failure != "missing_destination":
        assert "index_alpha" in state.existing


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["submit", "unaccepted", "poll_error", "unknown_status", "timeout"])
async def test_uncertain_outcomes_preserve_destination_and_report_retry_guidance(manager, failure):
    manager, env, state = manager
    options = {}
    if failure in {"submit", "unaccepted"}:
        state.failures["snapshot_alpha"] = failure
    elif failure == "poll_error":
        state.recoveries["index_alpha"] = [RuntimeError("persistent connection failure")]
    elif failure == "unknown_status":
        state.recoveries["index_alpha"] = [{"status": "UNKNOWN"}]
    else:
        state.recoveries["index_alpha"] = [{"status": "IN_PROGRESS"}]
        options["recovery_timeout"] = 0.01
    with pytest.raises((RuntimeError, TimeoutError)) as error:
        await manager.restore(env.name, "snapshot_alpha", **options)
    assert "not removed" in str(error.value) and "before retrying" in str(error.value)
    assert "index_alpha" in state.existing
    assert len(state.calls) == 1
    env.client.indices.delete.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("index_uuid", [None, ""])
async def test_unidentified_destination_is_never_cleaned_up(manager, index_uuid):
    manager, env, state = manager
    env.client.indices.get_settings.side_effect = None
    env.client.indices.get_settings.return_value = {"index_alpha": {"settings": {"index": {"uuid": index_uuid}}}}
    state.recoveries["index_alpha"] = [{"status": "FAILED", "reason": "disk watermark"}]
    with pytest.raises(RuntimeError, match="Cannot identify.*not removed"):
        await manager.restore(env.name, "snapshot_alpha")
    assert state.polls == [] and "index_alpha" in state.existing
    env.client.indices.delete.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["restore", "run_restore"])
async def test_cancelling_monitoring_preserves_destination(manager, caplog, method):
    manager, env, state = manager
    env.wtime = 60
    state.recoveries["index_alpha"] = [{"status": "IN_PROGRESS"}]
    task = getattr(manager, method)(env.name, "snapshot_alpha")

    async def wait_for_poll():
        while not state.polls:
            await asyncio.sleep(0)

    await asyncio.wait_for(wait_for_poll(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert "index_alpha" in state.existing
    env.client.indices.delete.assert_not_called()
    assert "before retrying" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method,snapshots",
    [
        ("restore", "snapshot_alpha"),
        ("restore_many", ["snapshot_alpha"]),
        ("run_restore", "snapshot_alpha"),
        ("run_restore", ["snapshot_alpha"]),
    ],
)
@pytest.mark.parametrize("delete_error", [False, True])
async def test_cancelling_cleanup_waits_and_reports_its_outcome(manager, caplog, method, snapshots, delete_error):
    manager, env, state = manager
    state.recoveries["index_alpha"] = [{"status": "FAILED", "reason": "disk watermark"}]
    started = threading.Event()
    finish = threading.Event()
    finished = threading.Event()

    def delete(index):
        started.set()
        try:
            if not finish.wait(5):
                raise RuntimeError("cleanup test timed out")
            if delete_error:
                raise RuntimeError("permission denied")
            state.existing.pop(index, None)
            return {"acknowledged": True}
        finally:
            finished.set()

    env.client.indices.delete.side_effect = delete
    task = getattr(manager, method)(env.name, snapshots)
    try:
        assert await asyncio.to_thread(started.wait, 2)
        for _ in range(2):
            task.cancel()
            done, _ = await asyncio.wait({task}, timeout=0.01)
            assert not done, "Cancellation must wait for the running deletion worker"
        assert "index_alpha" in state.existing
        finish.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
        assert finished.is_set()
        assert ("index_alpha" in state.existing) is delete_error
        outcome = (
            "Automatic cleanup failed: RuntimeError: permission denied"
            if delete_error
            else "Removed failed destination"
        )
        assert outcome in caplog.text and outcome in task.progress[0]
        assert "CANCELLED" in task.progress[0]
        assert "was not removed" not in caplog.text
        env.client.indices.delete.assert_called_once_with(index="index_alpha")
    finally:
        finish.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        if started.is_set():
            assert await asyncio.to_thread(finished.wait, 2)


@pytest.mark.asyncio
async def test_interrupted_cleanup_reports_unknown_outcome(manager, monkeypatch, caplog):
    manager, env, state = manager
    state.recoveries["index_alpha"] = [{"status": "FAILED", "reason": "disk watermark"}]
    original = env.job_manager.defer_to_thread

    async def defer(pinfo, operation):
        if pinfo["step"] == "cleanup:snapshot_alpha":
            job = asyncio.get_running_loop().create_future()
            job.cancel()
            return job
        return await original(pinfo, operation)

    monkeypatch.setattr(env.job_manager, "defer_to_thread", defer)
    task = manager.restore(env.name, "snapshot_alpha")
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert "outcome is unknown" in caplog.text and "outcome is unknown" in task.progress[0]
    assert "was not removed" not in caplog.text
    env.client.indices.delete.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["restore_many", "run_restore"])
async def test_batch_reuses_preflight_and_preserves_order(manager, method):
    manager, env, _ = manager
    result = await getattr(manager, method)(env.name, ["snapshot_beta", "snapshot_alpha"])
    assert [row["snapshot"] for row in result["indices"]] == ["snapshot_beta", "snapshot_alpha"]
    assert all(row["status"] == "SUCCESS" for row in result["indices"])
    assert env.client.snapshot.get.call_count == 3


@pytest.mark.asyncio
async def test_terminal_tracks_batch_and_preserves_database_restore_command(manager):
    manager, env, state = manager
    server = HubServer(source_list=[], name="Restore test Hub")
    server.features = []
    server.managers = {"dump_manager": Mock(), "upload_manager": Mock(), "snapshot_manager": manager}
    server.configure_commands()
    assert server.commands["restore_snapshot"] == manager.run_restore
    terminal, shell, _ = make_terminal(restore_snapshot=server.commands["restore_snapshot"])
    assert shell.commands["restore"] is restore_hub_database
    argv = ["restore_snapshot", env.name, '["snapshot_alpha", "snapshot_beta"]']
    preview = terminal.run(argv=[*argv, "--repository", "shared_repository", "--dry-run"])
    assert preview["is_done"] is False
    await asyncio.gather(*shell.launched_commands[preview["id"]]["jobs"])
    shell.refresh_commands()
    preview_done = shell.command_info(preview["id"])
    assert preview_done["failed"] is False and len(preview_done["results"][0]["indices"]) == 2
    assert state.calls == []
    started = terminal.run(argv=argv)
    assert started["is_done"] is False
    await asyncio.gather(*shell.launched_commands[started["id"]]["jobs"])
    shell.refresh_commands()
    done = shell.command_info(started["id"])
    assert done["failed"] is False
    assert [row["status"] for row in done["results"][0]["indices"]] == ["SUCCESS", "SUCCESS"]


@pytest.mark.asyncio
@pytest.mark.parametrize("snapshots", ["snapshot_alpha", ["snapshot_alpha", "snapshot_beta"]])
@pytest.mark.parametrize("failed", [False, True])
async def test_terminal_follows_restore_progress_after_preflight(manager, monkeypatch, snapshots, failed):
    manager, env, state = manager
    state.recoveries["index_alpha"] = [
        {"status": "IN_PROGRESS", "progress": "50%"},
        {"status": "FAILED", "reason": "disk watermark"} if failed else {"status": "DONE", "progress": "100%"},
    ]
    recovery_paused = asyncio.Event()
    finish_recovery = asyncio.Event()
    original = env.job_manager.defer_to_thread

    async def defer(pinfo, operation):
        if pinfo["step"] == "recovery:snapshot_alpha" and "index_alpha" in state.polls:
            recovery_paused.set()
            await finish_recovery.wait()
        return await original(pinfo, operation)

    monkeypatch.setattr(env.job_manager, "defer_to_thread", defer)
    terminal, shell, _ = make_terminal(restore_snapshot=manager.run_restore)
    argument = json.dumps(snapshots) if isinstance(snapshots, list) else snapshots
    started = terminal.run(argv=["restore_snapshot", env.name, argument])
    command_id = started["id"]
    jobs = shell.launched_commands[command_id]["jobs"]
    try:
        await asyncio.wait_for(recovery_paused.wait(), 2)
        shell.refresh_commands()
        running = shell.command_info(id=command_id)
        expected = "index_alpha: RUNNING" if isinstance(snapshots, list) else "index_alpha: IN_PROGRESS 50%"
        assert running["is_done"] is False and expected in running["progress"]
        finish_recovery.set()
        await asyncio.gather(*jobs, return_exceptions=True)
        shell.refresh_commands()
        done = shell.command_info(id=command_id)
        expected = "index_alpha: FAILED" if failed else "index_alpha: SUCCESS"
        if not isinstance(snapshots, list) and not failed:
            expected = "index_alpha: DONE 100%"
        assert done["is_done"] is True and done["failed"] is failed
        assert expected in done["progress"]
    finally:
        finish_recovery.set()
        for job in jobs:
            if not job.done():
                job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)


@pytest.mark.asyncio
async def test_restore_real_snapshots_and_settings_on_target(monkeypatch):
    monkeypatch.setattr(snapshot_restore, "get_src_build", lambda: SimpleNamespace(find=lambda *args, **kwargs: []))
    monkeypatch.setattr(snapshot_restore.config, "VERSION_URLS", [])
    client = Elasticsearch("http://localhost:9200")
    paths = [
        node["settings"]["path.repo"]
        for node in client.nodes.info(metric="settings", flat_settings=True)["nodes"].values()
        if node["settings"].get("path.repo")
    ]
    if not paths:
        client.close()
        pytest.skip("Elasticsearch needs path.repo configured for filesystem snapshot tests")
    suffix = uuid4().hex
    repository = f"biothings-restore-2024-{suffix}"
    duplicate_repository = f"biothings-restore-2025-{suffix}"
    names = [f"biothings-restore-{part}-{suffix}" for part in ("alpha", "beta")]
    snapshots = [f"snapshot-{part}-{suffix}" for part in ("alpha", "beta")]
    renamed = f"renamed-{suffix}"
    literal = f"literal-$1-{suffix}"
    failed = f"failed-{suffix}"
    alias = f"source-alias-{suffix}"
    root = paths[0][0] if isinstance(paths[0], list) else paths[0]

    async def defer(pinfo, operation):
        return asyncio.create_task(asyncio.to_thread(operation))

    try:
        client.snapshot.create_repository(
            name=repository, body={"type": "fs", "settings": {"location": f"{root.rstrip('/')}/{repository}"}}
        )
        for position, (name, snapshot) in enumerate(zip(names, snapshots)):
            client.indices.create(index=name, settings={"number_of_shards": 1, "number_of_replicas": 1})
            client.index(index=name, id="1", document={"value": position}, refresh=True)
            if position == 0:
                client.indices.put_alias(index=name, name=alias)
            client.snapshot.create(
                repository=repository,
                snapshot=snapshot,
                indices=name,
                include_global_state=False,
                wait_for_completion=True,
            )
        client.indices.delete(index=names)
        env = SnapshotEnv.__new__(SnapshotEnv)
        env.name = "target_snapshots"
        env.idxenv = "target"
        env.client = client
        env.repcfg = RepositoryConfig(
            {
                "name": f"biothings-restore-$(Y)-{suffix}",
                "settings": {"readonly": True, "base_path": "%(build_config.name)s"},
            }
        )
        env.pinfo = ProcessInfo(env.name)
        env.wtime = 0.01
        env.job_manager = SimpleNamespace(loop=asyncio.get_running_loop(), defer_to_thread=defer)
        env._doc = Mock(side_effect=AssertionError("No build lookup on the target"))
        manager = SnapshotManager.__new__(SnapshotManager)
        manager.register = {env.name: env}
        manager.job_manager = env.job_manager
        options = {"index_settings": {"index.number_of_replicas": 0}}
        preview = await manager.run_restore(env.name, snapshots, dry_run=True, **options)
        assert [row["index_name"] for row in preview["indices"]] == names
        assert all(row["repository"] == repository for row in preview["indices"])
        client.snapshot.create_repository(
            name=duplicate_repository,
            body={
                "type": "fs",
                "settings": {"location": f"{root.rstrip('/')}/{repository}", "readonly": True},
            },
        )
        ambiguous = await manager.run_restore(env.name, snapshots, dry_run=True)
        assert all(
            row["action"] == "blocked" and "multiple repositories" in row["reason"] for row in ambiguous["indices"]
        )
        explicit = await manager.run_restore(env.name, snapshots, repository=repository, dry_run=True)
        assert all(row["action"] == "restore" for row in explicit["indices"])
        client.snapshot.delete_repository(name=duplicate_repository)
        assert not any(client.indices.exists(index=name) for name in names)
        result = await asyncio.wait_for(manager.restore_many(env.name, snapshots, **options), 60)
        assert [row["status"] for row in result["indices"]] == ["SUCCESS", "SUCCESS"]
        assert all(row["result"]["status"] == "DONE" for row in result["indices"])
        for position, name in enumerate(names):
            assert client.get(index=name, id="1")["_source"] == {"value": position}
            assert client.indices.get_settings(index=name)[name]["settings"]["index"]["number_of_replicas"] == "0"
        assert not client.indices.exists_alias(name=alias)
        single = await asyncio.wait_for(manager.run_restore(env.name, snapshots[0], renamed, **options), 60)
        assert single["status"] == "DONE" and single["index_name"] == renamed
        assert client.get(index=renamed, id="1")["_source"] == {"value": 0}
        literal_result = await asyncio.wait_for(manager.run_restore(env.name, snapshots[0], literal, **options), 60)
        assert literal_result["index_name"] == literal
        assert client.get(index=literal, id="1")["_source"] == {"value": 0}
        with pytest.raises(RuntimeError, match="Recovery failed.*Removed failed destination"):
            await asyncio.wait_for(
                manager.run_restore(
                    env.name,
                    snapshots[0],
                    failed,
                    index_settings={"index.routing.allocation.require._name": f"missing-node-{suffix}"},
                ),
                60,
            )
        assert not client.indices.exists(index=failed)
        retried = await asyncio.wait_for(manager.run_restore(env.name, snapshots[0], failed, **options), 60)
        assert retried["status"] == "DONE" and client.get(index=failed, id="1")["_source"] == {"value": 0}
        env._doc.assert_not_called()
    finally:
        try:
            client.options(ignore_status=404).indices.delete(index=[*names, renamed, literal, failed])
            client.options(ignore_status=404).snapshot.delete(repository=repository, snapshot="_all")
            client.options(ignore_status=404).snapshot.delete_repository(name=duplicate_repository)
            client.options(ignore_status=404).snapshot.delete_repository(name=repository)
        finally:
            client.close()

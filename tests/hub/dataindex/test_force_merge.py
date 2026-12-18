import asyncio
import importlib

import pytest
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch import NotFoundError

INDEX = "test_index"


@pytest.fixture
def merge(root_configuration, tmp_path):
    """The force_merge module, imported once the hub config is in place."""
    root_configuration.override(
        {
            "__file__": str(tmp_path / "test_config.py"),
            "HUB_DB_BACKEND": {
                "module": "biothings.utils.sqlite3",
                "sqlite_db_folder": str(tmp_path),
            },
            "DATA_HUB_DB_DATABASE": "force_merge_hubdb",
        }
    )

    importlib.import_module("biothings.hub")._config_for_app(root_configuration)

    yield importlib.import_module("biothings.hub.dataindex.force_merge")

    root_configuration.reset()


def not_found():
    meta = ApiResponseMeta(
        status=404, http_version="1.1", headers=HttpHeaders(), duration=0.0, node=NodeConfig("http", "localhost", 9200)
    )
    return NotFoundError("task not found", meta, {})


class FakeElasticsearch:
    """
    The parts of AsyncElasticsearch that a force merge uses.

    "primaries" holds the segment count of each primary shard. A submitted merge keeps running
    until its task has been polled "polls_to_finish" times, then leaves the shard counts given,
    in turn, by "results".
    """

    def __init__(self, primaries, results=(), polls_to_finish=1):
        self.primaries = list(primaries)
        self.results = list(results)
        self.polls_to_finish = polls_to_finish

        self.submitted = []  # arguments of each forcemerge request
        self.running = False
        self.running_description = None  # description of a merge already running at the start
        self.polls = 0
        self.task_gone = False  # tasks.get raises: the finished task's result was not kept

        self.indices = self
        self.tasks = self

    async def stats(self, index, metric, level):
        assert (metric, level) == ("segments", "shards")
        shards = {}
        for number, count in enumerate(self.primaries):
            shards[str(number)] = [
                {"routing": {"primary": True}, "segments": {"count": count}},
                # An unmerged replica: counting it would make every shard look unmerged.
                {"routing": {"primary": False}, "segments": {"count": 40}},
            ]
        return {"indices": {index: {"shards": shards}}}

    async def forcemerge(self, index, max_num_segments, wait_for_completion):
        self.submitted.append(
            {"index": index, "max_num_segments": max_num_segments, "wait_for_completion": wait_for_completion}
        )
        self.running = True
        self.polls = 0
        return {"task": "node:1"}

    async def list(self, actions, detailed):
        assert actions == "indices:admin/forcemerge*" and detailed
        description = self.running_description
        if self.running and description is None:
            description = f"Force-merge indices [{INDEX}], maxSegments[1], onlyExpungeDeletes[false], flush[true]"
        if description is None:
            return {"nodes": {}}
        return {"nodes": {"node": {"tasks": {"node:2": {"description": description}}}}}

    async def get(self, task_id):
        if self.task_gone:
            self.running = False
            self._finish()
            raise not_found()
        self.polls += 1
        completed = self.polls >= self.polls_to_finish
        if completed:
            self.running = False
            self._finish()
        return {"completed": completed}

    def finish_external_merge(self, primaries):
        """End the merge that was already running at the start."""
        self.running_description = None
        self.primaries = list(primaries)

    def _finish(self):
        if self.results:
            self.primaries = list(self.results.pop(0))


def run(merge, client, **kwargs):
    return asyncio.run(merge.force_merge_index(client, INDEX, poll_interval=0, **kwargs))


def test_the_merge_is_submitted_as_a_task_and_waited_for(merge):
    client = FakeElasticsearch([20, 25, 30], results=[[1, 1, 1]], polls_to_finish=3)

    summary = run(merge, client)

    assert client.submitted == [{"index": INDEX, "max_num_segments": 1, "wait_for_completion": False}]
    assert client.polls == 3
    assert summary["status"] == "merged"
    assert summary["segments_before"] == 75
    assert summary["segments_after"] == 3


def test_a_merged_index_is_left_alone(merge):
    client = FakeElasticsearch([1, 1, 1])

    summary = run(merge, client)

    assert client.submitted == []
    assert summary["status"] == "skipped"


def test_a_merge_already_running_is_waited_for_not_repeated(merge):
    client = FakeElasticsearch([10, 12])
    client.running_description = f"Force-merge indices [other, {INDEX}], maxSegments[1], flush[true]"

    async def scenario():
        waiting = asyncio.create_task(merge.force_merge_index(client, INDEX, poll_interval=0))
        await asyncio.sleep(0.01)
        assert not waiting.done()
        client.finish_external_merge([1, 1])
        return await waiting

    summary = asyncio.run(scenario())

    assert client.submitted == []
    assert summary["status"] == "merged"


def test_a_finished_task_whose_result_was_not_kept_counts_as_done(merge):
    client = FakeElasticsearch([10], results=[[1]])
    client.task_gone = True

    summary = run(merge, client)

    assert summary["status"] == "merged"


def test_shards_missed_by_the_first_merge_are_merged_again(merge):
    # e.g. a shard that relocated during the merge
    client = FakeElasticsearch([10, 10], results=[[1, 6], [1, 1]])

    summary = run(merge, client)

    assert len(client.submitted) == 2
    assert summary["status"] == "merged"


def test_a_shard_that_stays_unmerged_is_reported_after_one_more_attempt(merge):
    client = FakeElasticsearch([10, 10], results=[[1, 6], [1, 6], [1, 1]])

    summary = run(merge, client)

    assert len(client.submitted) == merge.MAX_ATTEMPTS
    assert summary["status"] == "incomplete"
    assert summary["shards_unmerged"] == 1

import asyncio
import copy
import importlib

import pytest


class FakeSrcBuildCollection:
    def __init__(self, docs):
        self.docs = {doc["_id"]: copy.deepcopy(doc) for doc in docs}

    def find(self, query=None):
        return [copy.deepcopy(doc) for doc in self.docs.values() if self._matches(doc, query or {})]

    def find_one(self, query):
        for doc in self.docs.values():
            if self._matches(doc, query):
                return copy.deepcopy(doc)
        return None

    def replace_one(self, query, doc):
        existing = self.find_one(query)
        assert existing, f"document not found: {query}"
        self.docs[existing["_id"]] = copy.deepcopy(doc)

    def update(self, query, update):
        doc = self._find_stored(query)
        assert doc, f"document not found: {query}"
        for op, changes in update.items():
            if op == "$set":
                for path, value in changes.items():
                    parent, key = self._ensure_parent(doc, path)
                    parent[key] = copy.deepcopy(value)
            elif op == "$push":
                for path, value in changes.items():
                    parent, key = self._ensure_parent(doc, path)
                    parent.setdefault(key, []).append(copy.deepcopy(value))
            elif op == "$addToSet":
                for path, value in changes.items():
                    parent, key = self._ensure_parent(doc, path)
                    values = parent.setdefault(key, [])
                    if value not in values:
                        values.append(copy.deepcopy(value))
            elif op == "$pull":
                for path, value in changes.items():
                    parent, key = self._ensure_parent(doc, path)
                    parent[key] = [item for item in parent.get(key, []) if item != value]
            elif op == "$unset":
                for path in changes:
                    parent, key = self._ensure_parent(doc, path)
                    parent.pop(key, None)
            else:
                raise NotImplementedError(op)

    def _find_stored(self, query):
        for doc in self.docs.values():
            if self._matches(doc, query):
                return doc
        return None

    def _matches(self, doc, query):
        return all(self._get(doc, path) == expected for path, expected in query.items())

    def _get(self, doc, path):
        value = doc
        for part in path.split("."):
            if not isinstance(value, dict) or part not in value:
                return None
            value = value[part]
        return value

    def _ensure_parent(self, doc, path):
        value = doc
        parts = path.split(".")
        for part in parts[:-1]:
            value = value.setdefault(part, {})
        return value, parts[-1]


def make_build_doc(index=None):
    doc = {
        "_id": "test_build",
        "target_name": "test_build",
        "build_config": {
            "name": "test",
            "doc_type": "doc",
        },
        "mapping": {},
        "_meta": {},
        "jobs": [],
    }
    if index is not None:
        doc["index"] = index
    return doc


@pytest.fixture
def dataindex_modules(root_configuration, tmp_path):
    root_configuration.override(
        {
            "__file__": str(tmp_path / "test_config.py"),
            "HUB_DB_BACKEND": {
                "module": "biothings.utils.sqlite3",
                "sqlite_db_folder": str(tmp_path),
            },
            "DATA_HUB_DB_DATABASE": "indexer_lifecycle_hubdb",
        }
    )

    importlib.import_module("biothings.hub")._config_for_app(root_configuration)
    indexer_module = importlib.import_module("biothings.hub.dataindex.indexer")
    snapshooter_module = importlib.import_module("biothings.hub.dataindex.snapshooter")

    yield indexer_module, snapshooter_module

    root_configuration.reset()


def make_lifecycle_indexer_class(indexer_module):
    class LifecycleIndexer(indexer_module.Indexer):
        async def pre_index(self, *args, mode, **kwargs):
            return {
                "__REPLACE__": True,
                "host": self.es_client_args.get("hosts"),
                "environment": self.env_name,
            }

        async def do_index(self, job_manager, batch_size, ids, mode, **kwargs):
            return {
                "count": 2,
                "created_at": "index-step",
            }

        async def post_index(self, *args, **kwargs):
            return {
                "post": {
                    "embeddings": "done",
                    "force_merge": "done",
                }
            }

    return LifecycleIndexer


def make_indexer(collection, indexer_class):
    build_doc = collection.find_one({"_id": "test_build"})
    return indexer_class(
        build_doc,
        {
            "name": "local",
            "args": {
                "hosts": "http://localhost:9200",
            },
        },
        "test_index",
    )


def test_full_index_flow_registers_ready_index_only_after_post(monkeypatch, dataindex_modules):
    indexer_module, _ = dataindex_modules
    lifecycle_indexer = make_lifecycle_indexer_class(indexer_module)
    collection = FakeSrcBuildCollection([make_build_doc()])
    monkeypatch.setattr(indexer_module, "get_src_build", lambda: collection)
    observations = []

    class ObservingIndexer(lifecycle_indexer):
        async def post_index(self, *args, **kwargs):
            build_doc = collection.find_one({"_id": self.build_name})
            observations.append(copy.deepcopy(build_doc.get("index", {})))
            return await super().post_index(*args, **kwargs)

    indexer = make_indexer(collection, ObservingIndexer)

    asyncio.run(indexer.index(object(), steps=("pre", "index", "post")))

    assert "test_index" not in observations[0]
    build_doc = collection.find_one({"_id": "test_build"})
    assert build_doc["index"]["test_index"] == {
        "host": "http://localhost:9200",
        "environment": "local",
        "count": 2,
        "created_at": "index-step",
        "post": {
            "embeddings": "done",
            "force_merge": "done",
        },
    }


def test_index_without_post_registers_ready_index_after_index(monkeypatch, dataindex_modules):
    indexer_module, _ = dataindex_modules
    lifecycle_indexer = make_lifecycle_indexer_class(indexer_module)
    collection = FakeSrcBuildCollection([make_build_doc()])
    monkeypatch.setattr(indexer_module, "get_src_build", lambda: collection)

    indexer = make_indexer(collection, lifecycle_indexer)

    asyncio.run(indexer.index(object(), steps=("pre", "index")))

    build_doc = collection.find_one({"_id": "test_build"})
    assert build_doc["index"]["test_index"] == {
        "host": "http://localhost:9200",
        "environment": "local",
        "count": 2,
        "created_at": "index-step",
    }


def test_post_failure_after_index_success_does_not_expose_ready_index(monkeypatch, dataindex_modules):
    indexer_module, _ = dataindex_modules
    lifecycle_indexer = make_lifecycle_indexer_class(indexer_module)
    collection = FakeSrcBuildCollection(
        [
            make_build_doc(
                index={
                    "test_index": {
                        "environment": "local",
                        "count": 99,
                    }
                }
            )
        ]
    )
    monkeypatch.setattr(indexer_module, "get_src_build", lambda: collection)

    class FailingPostIndexer(lifecycle_indexer):
        async def post_index(self, *args, **kwargs):
            raise RuntimeError("force merge failed")

    indexer = make_indexer(collection, FailingPostIndexer)

    with pytest.raises(RuntimeError, match="force merge failed"):
        asyncio.run(indexer.index(object(), steps=("pre", "index", "post")))

    build_doc = collection.find_one({"_id": "test_build"})
    assert "test_index" not in build_doc.get("index", {})
    assert build_doc["jobs"][-2]["step"] == "index"
    assert build_doc["jobs"][-2]["status"] == "success"
    assert build_doc["jobs"][-1]["step"] == "post-index"
    assert build_doc["jobs"][-1]["status"] == "failed"
    assert build_doc["jobs"][-1]["err"] == "force merge failed"


def test_snapshot_lookup_cannot_find_index_until_post_succeeds(monkeypatch, dataindex_modules):
    indexer_module, snapshooter = dataindex_modules
    lifecycle_indexer = make_lifecycle_indexer_class(indexer_module)
    collection = FakeSrcBuildCollection([make_build_doc()])
    monkeypatch.setattr(indexer_module, "get_src_build", lambda: collection)
    monkeypatch.setattr(snapshooter, "get_src_build", lambda: collection)
    snapshot_env = object.__new__(snapshooter.SnapshotEnv)
    snapshot_env.idxenv = "local"

    class SnapshotLookupIndexer(lifecycle_indexer):
        async def post_index(self, *args, **kwargs):
            with pytest.raises(ValueError, match="Not a hub-managed index"):
                snapshooter.SnapshotEnv._doc(snapshot_env, "test_index")
            return await super().post_index(*args, **kwargs)

    indexer = make_indexer(collection, SnapshotLookupIndexer)

    asyncio.run(indexer.index(object(), steps=("pre", "index", "post")))

    build_doc = snapshooter.SnapshotEnv._doc(snapshot_env, "test_index")
    assert build_doc["_id"] == "test_build"


def make_collection(**build_config):
    doc = make_build_doc()
    doc["build_config"].update(build_config)
    return FakeSrcBuildCollection([doc])


def fake_force_merge(calls, observe=None, error=None):
    async def force_merge_index(client, index, max_num_segments, *, logger):
        calls.append((index, max_num_segments))
        if observe:
            observe()
        if error:
            raise error
        return {"status": "merged", "max_num_segments": max_num_segments, "segments_before": 75, "segments_after": 3}

    return force_merge_index


@pytest.mark.parametrize(
    "hub_default, build_config, expected",
    [
        (False, {}, None),
        (True, {}, 1),
        (True, {"force_merge": False}, None),
        (False, {"force_merge": 3}, 3),
    ],
)
def test_force_merge_setting_comes_from_the_build_config_or_else_the_hub(
    root_configuration, dataindex_modules, hub_default, build_config, expected
):
    indexer_module, _ = dataindex_modules
    root_configuration.override({"INDEX_FORCE_MERGE": hub_default})

    indexer = make_indexer(make_collection(**build_config), indexer_module.Indexer)

    assert indexer.force_merge == expected


def test_an_invalid_force_merge_value_is_refused_before_indexing(dataindex_modules):
    indexer_module, _ = dataindex_modules

    with pytest.raises(ValueError, match="force_merge"):
        make_indexer(make_collection(force_merge="yes"), indexer_module.Indexer)


def test_force_merge_runs_after_post_index_and_before_the_index_is_registered(monkeypatch, dataindex_modules):
    indexer_module, _ = dataindex_modules
    lifecycle_indexer = make_lifecycle_indexer_class(indexer_module)
    collection = make_collection(force_merge=True)
    calls = []
    order = []

    def observe():
        order.append("force_merge")
        assert "test_index" not in collection.find_one({"_id": "test_build"}).get("index", {})

    # Overrides post_index() without calling super(), as a subclass may.
    class OverridingIndexer(lifecycle_indexer):
        async def post_index(self, *args, **kwargs):
            order.append("post_index")
            return await super().post_index(*args, **kwargs)

    monkeypatch.setattr(indexer_module, "get_src_build", lambda: collection)
    monkeypatch.setattr(indexer_module, "force_merge_index", fake_force_merge(calls, observe))

    asyncio.run(make_indexer(collection, OverridingIndexer).index(object(), steps=("pre", "index", "post")))

    assert order == ["post_index", "force_merge"]
    assert calls == [("test_index", 1)]
    registered = collection.find_one({"_id": "test_build"})["index"]["test_index"]
    assert registered["force_merge"] == {
        "status": "merged",
        "max_num_segments": 1,
        "segments_before": 75,
        "segments_after": 3,
    }
    # Results from post_index() and the earlier steps are kept.
    assert registered["post"] == {"embeddings": "done", "force_merge": "done"}
    assert registered["environment"] == "local"
    assert registered["host"] == "http://localhost:9200"


def test_a_failed_force_merge_does_not_fail_the_build(monkeypatch, dataindex_modules):
    indexer_module, _ = dataindex_modules
    lifecycle_indexer = make_lifecycle_indexer_class(indexer_module)
    collection = make_collection(force_merge=True)
    calls = []
    monkeypatch.setattr(indexer_module, "get_src_build", lambda: collection)
    monkeypatch.setattr(
        indexer_module, "force_merge_index", fake_force_merge(calls, error=RuntimeError("merge task lost"))
    )

    asyncio.run(make_indexer(collection, lifecycle_indexer).index(object(), steps=("pre", "index", "post")))

    build_doc = collection.find_one({"_id": "test_build"})
    assert build_doc["jobs"][-1]["step"] == "post-index"
    assert build_doc["jobs"][-1]["status"] == "success"
    assert build_doc["index"]["test_index"]["force_merge"] == {
        "max_num_segments": 1,
        "status": "failed",
        "error": "merge task lost",
    }


@pytest.mark.parametrize(
    "build_config, run_option, expected_calls",
    [
        ({"force_merge": True}, False, []),
        ({}, 4, [("test_index", 4)]),
    ],
)
def test_force_merge_can_be_overridden_for_one_run(
    monkeypatch, dataindex_modules, build_config, run_option, expected_calls
):
    indexer_module, _ = dataindex_modules
    lifecycle_indexer = make_lifecycle_indexer_class(indexer_module)
    collection = make_collection(**build_config)
    calls = []
    monkeypatch.setattr(indexer_module, "get_src_build", lambda: collection)
    monkeypatch.setattr(indexer_module, "force_merge_index", fake_force_merge(calls))

    asyncio.run(
        make_indexer(collection, lifecycle_indexer).index(
            object(), steps=("pre", "index", "post"), force_merge=run_option
        )
    )

    assert calls == expected_calls


def test_the_cold_hot_indexer_passes_a_force_merge_override_to_the_hot_indexer_only(dataindex_modules):
    indexer_module, _ = dataindex_modules
    received = {"cold": [], "hot": []}

    class RecordingIndexer:
        def __init__(self, name):
            self.name = name

        async def index(self, job_manager, **kwargs):
            received[self.name].append(kwargs)
            return {}

    cold_hot = object.__new__(indexer_module.ColdHotIndexer)
    cold_hot.cold, cold_hot.hot = RecordingIndexer("cold"), RecordingIndexer("hot")

    asyncio.run(cold_hot.index(object(), force_merge=2))
    asyncio.run(cold_hot.index(object()))

    assert received["hot"][0]["force_merge"] == 2
    assert "force_merge" not in received["cold"][0]
    assert "force_merge" not in received["hot"][1]

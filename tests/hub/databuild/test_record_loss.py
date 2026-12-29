"""
Once a build is merged, its sources are compared with the previous build of the same build configuration:
the ones which lost an unusually large part of their documents are stored in the build, and reported
"""

import asyncio
import datetime
import logging
from types import SimpleNamespace

import mongomock
import pytest

from biothings.hub.databuild import record_loss
from biothings.hub.databuild.builder import DataBuilder
from biothings.hub.databuild.record_loss import (
    check_record_loss,
    find_previous_build,
    find_record_losses,
    get_threshold,
    record_loss_warning,
    release_warning,
)

PREVIOUS = "disease_20261106_k2v9xw4c"
BUILD = "disease_20261112_r7tq3hzn"
CONFIG = {"_id": "disease", "name": "disease", "doc_type": "disease", "sources": ["mondo", "hpo", "umls", "ctd"]}
# what the previous build had, and a build after a source was uploaded with part of its records
PREVIOUS_COUNTS = {"mondo": 26000, "hpo": 1250, "umls": 5000000, "ctd": 7000}
COUNTS = {"mondo": 11000, "hpo": 1250, "umls": 4890000, "ctd": 7100}
LOST = {
    "threshold": 0.1,
    "compared_with": PREVIOUS,
    "sources": {"mondo": {"old": 26000, "new": 11000, "loss": 0.5769}},
}
WARNING = (
    "Record loss in build 'disease_20261112_r7tq3hzn', review it before releasing: 1 source lost 10% or more "
    "of its documents since build 'disease_20261106_k2v9xw4c': mondo: 26,000 -> 11,000 (-57.7%)"
)


@pytest.fixture
def hub_config(monkeypatch):
    config = SimpleNamespace(RECORD_LOSS_THRESHOLD=0.1)
    monkeypatch.setattr(record_loss, "btconfig", config)
    return config


def build_doc(name, day, config=CONFIG, **fields):
    return {"_id": name, "build_config": config, "started_at": datetime.datetime(2026, 11, day, 8, 0), **fields}


@pytest.fixture
def src_build():
    collection = mongomock.MongoClient()["hubdb"]["src_build"]
    collection.update = collection.update_one  # like biothings.utils.mongo's collections
    collection.insert_many([build_doc(PREVIOUS, 6, merge_stats=PREVIOUS_COUNTS), build_doc(BUILD, 12)])
    return collection


@pytest.mark.parametrize(
    "old, new, lost",
    [
        (1000, 900, True),  # the threshold itself
        (1000, 901, False),
        (1000, 0, True),
        (1000, 5000, False),
        (0, 0, False),
    ],
)
def test_record_loss_threshold(old, new, lost):
    assert bool(find_record_losses({"mondo": old}, {"mondo": new}, 0.1, [])) is lost


def test_get_threshold(hub_config):
    assert get_threshold({}) == 0.1
    # a build configuration can have its own
    assert get_threshold({"record_loss_threshold": 0.05}) == 0.05
    assert get_threshold({"record_loss_threshold": 0}) == 0
    for no_check in (None, False):
        assert get_threshold({"record_loss_threshold": no_check}) is None
    for invalid in (10, -0.1, "10%", True):
        with pytest.raises(ValueError, match="must be a number between 0 and 1"):
            get_threshold({"record_loss_threshold": invalid})


def test_find_previous_build(src_build):
    src_build.insert_many(
        [
            build_doc("disease_20261101_older", 1, merge_stats={"mondo": 1}),
            build_doc("disease_20261108_failed", 8),  # never merged
            build_doc("disease_20261109_archived", 9, merge_stats={"mondo": 2}, archived=True),
            build_doc("disease_20261120_later", 20, merge_stats={"mondo": 3}),
            build_doc("other_20261110_other", 10, config={"name": "other"}, merge_stats={"mondo": 4}),
        ]
    )
    previous = find_previous_build(src_build, src_build.find_one({"_id": BUILD}))
    # only what the comparison needs: build documents are large (mappings, metadata of the sources...)
    assert previous == {"_id": PREVIOUS, "started_at": previous["started_at"], "merge_stats": PREVIOUS_COUNTS}
    assert find_previous_build(src_build, src_build.find_one({"_id": "disease_20261101_older"})) is None


def test_check_record_loss(hub_config, src_build):
    build = src_build.find_one({"_id": BUILD})
    # umls lost 2% of its documents and ctd gained some: not reported
    assert check_record_loss(src_build, build, COUNTS) == LOST
    # sources which weren't merged (eg. their collection is gone) lost everything. The largest loss comes first
    build["build_config"]["sources"].remove("ctd")  # unless they were removed from the build configuration
    lost = check_record_loss(src_build, build, {"umls": 4000000})
    assert list(lost["sources"].items()) == [
        ("hpo", {"old": 1250, "new": 0, "loss": 1.0}),
        ("mondo", {"old": 26000, "new": 0, "loss": 1.0}),
        ("umls", {"old": 5000000, "new": 4000000, "loss": 0.2}),
    ]
    # nothing lost, nothing merged, no previous build, no check
    assert check_record_loss(src_build, build, PREVIOUS_COUNTS) is None
    assert check_record_loss(src_build, build, {}) is None
    assert check_record_loss(src_build, src_build.find_one({"_id": PREVIOUS}), COUNTS) is None
    hub_config.RECORD_LOSS_THRESHOLD = None
    assert check_record_loss(src_build, build, COUNTS) is None


def test_record_loss_warning():
    assert record_loss_warning(BUILD, LOST) == WARNING
    assert record_loss_warning(BUILD, None) is None
    sources = {"source_%d" % i: {"old": 1000, "new": 875, "loss": 0.125} for i in range(12)}
    warning = record_loss_warning(BUILD, dict(LOST, threshold=0.125, sources=sources))
    assert "12 sources lost 12.5% or more of their documents since build" in warning
    assert warning.endswith("source_9: 1,000 -> 875 (-12.5%), and 2 more")


def test_release_warning(src_build):
    """What terminals show with the commands of a build's release, given the build, one of its indices or snapshots"""
    names = {"index": {"disease_index": {}}, "snapshot": {"disease_snapshot": {}}}
    src_build.update_one({"_id": BUILD}, {"$set": {"record_loss": LOST, **names}})
    for name in (BUILD, "disease_index", "disease_snapshot"):
        assert release_warning(src_build, name) == WARNING
    # nothing lost, or no such build
    for name in (PREVIOUS, "nope"):
        assert release_warning(src_build, name) is None
    # a name which doesn't tell which build it's about
    src_build.insert_one(build_doc("disease_20261120_later", 20, snapshot={"disease_snapshot": {}}))
    assert release_warning(src_build, "disease_snapshot") is None


class Builder(DataBuilder):
    """A builder whose sources are merged already: the end of a merge, which registers the build"""

    build_config = CONFIG
    check_ready = clean_old_collections = setup_log = store_metadata = lambda *args, **kwargs: None

    def resolve_sources(self, sources):
        return sources


def test_merge_reports_record_loss(hub_config, src_build, caplog):
    async def defer_to_thread(pinfo, func):
        return asyncio.to_thread(func)

    def merge(counts):
        """End of a merge, given the number of documents of its sources: what it returns, and the build"""

        async def run():
            target = SimpleNamespace(
                name="mongo", target_name=BUILD, set_target_name=lambda name: None, get_backend_url=lambda: BUILD
            )
            builder = Builder("disease", SimpleNamespace(build=src_build), target, log_folder=None)
            builder.logger = logging.getLogger("test_record_loss")
            builder.merge_stats = counts
            manager = SimpleNamespace(loop=asyncio.get_running_loop(), defer_to_thread=defer_to_thread)
            return await builder.merge(list(counts), BUILD, steps="metadata", job_manager=manager)

        return asyncio.run(run()), src_build.find_one({"_id": BUILD})

    warning, build = merge(COUNTS)
    assert (warning, build["record_loss"]) == (WARNING, LOST)
    notified = [(log.getMessage(), log.notify) for log in caplog.records if log.levelno == logging.WARNING]
    assert notified == [(WARNING, True)]
    # only some sources merged again: the others have what they had when they were merged, and mondo's loss,
    # which is fixed, isn't kept
    warning, build = merge({"mondo": 26200, "hpo": 440})
    assert build["record_loss"] == {**LOST, "sources": {"hpo": {"old": 1250, "new": 440, "loss": 0.648}}}
    # a build doesn't fail because of the check
    hub_config.RECORD_LOSS_THRESHOLD = "10%"
    warning, build = merge(COUNTS)
    assert (warning, build["record_loss"], build["jobs"][-1]["status"]) == (None, None, "success")
    assert "Can't check record loss: Record loss threshold must be a number between 0 and 1" in caplog.text

"""
Once a build is merged, its sources are compared with the previous build of the same build configuration:
the ones which lost an unusually large part of their documents are stored in the build, and reported
"""

import datetime
import logging
from functools import partial
from types import SimpleNamespace

import mongomock
import pytest

from biothings.hub.databuild import record_loss
from biothings.hub.databuild.builder import DataBuilder
from biothings.hub.databuild.record_loss import (
    check_record_loss,
    describe_record_loss,
    find_previous_build,
    find_record_losses,
    find_release_build,
    get_threshold,
    record_loss_warning,
    release_warning,
)

PREVIOUS = "disease_20261106_k2v9xw4c"
BUILD = "disease_20261112_r7tq3hzn"
# what the previous build had, and a build after a source was uploaded with part of its records
PREVIOUS_COUNTS = {"mondo": 26000, "hpo": 1250, "umls": 5000000, "ctd": 7000}
COUNTS = {"mondo": 11000, "hpo": 1250, "umls": 4890000, "ctd": 7100}


@pytest.fixture
def hub_config(monkeypatch):
    config = SimpleNamespace()
    monkeypatch.setattr(record_loss, "btconfig", config)
    return config


def build_doc(name, day, counts=None, config="disease", **fields):
    doc = {
        "_id": name,
        "build_config": {"_id": config, "name": config, "sources": ["mondo", "hpo", "umls", "ctd"]},
        "started_at": datetime.datetime(2026, 11, day, 8, 0),
    }
    if counts is not None:
        doc["merge_stats"] = counts
    return dict(doc, **fields)


@pytest.fixture
def src_build():
    collection = mongomock.MongoClient()["hubdb"]["src_build"]
    collection.insert_many([build_doc(PREVIOUS, 6, PREVIOUS_COUNTS), build_doc(BUILD, 12)])
    return collection


def test_find_record_losses():
    # umls lost 2% of its documents and ctd gained some: not reported
    assert find_record_losses(PREVIOUS_COUNTS, COUNTS) == {"mondo": {"old": 26000, "new": 11000, "loss": 0.5769}}
    assert find_record_losses(PREVIOUS_COUNTS, COUNTS, threshold=0.02) == {
        "mondo": {"old": 26000, "new": 11000, "loss": 0.5769},
        "umls": {"old": 5000000, "new": 4890000, "loss": 0.022},
    }
    assert find_record_losses(PREVIOUS_COUNTS, PREVIOUS_COUNTS, threshold=0) == {}


@pytest.mark.parametrize(
    "old, new, lost",
    [
        (1000, 900, True),  # the threshold itself
        (1000, 901, False),
        (30, 27, True),
        (3, 2, True),
        (1000, 0, True),
        (1000, 1000, False),
        (1000, 5000, False),
        (0, 0, False),
    ],
)
def test_record_loss_threshold(old, new, lost):
    assert bool(find_record_losses({"mondo": old}, {"mondo": new}, threshold=0.1)) is lost


def test_sources_of_one_build_only():
    old, new = {"mondo": 1000, "hpo": 500}, {"mondo": 1000, "umls": 300}
    # hpo isn't in the new build: removed from its build configuration, not a loss
    assert find_record_losses(old, new) == {}
    # still in its build configuration (eg. its collection is gone): it lost everything
    assert find_record_losses(old, new, expected=["mondo", "hpo"]) == {"hpo": {"old": 500, "new": 0, "loss": 1.0}}
    # counts which aren't numbers of documents are left out
    assert find_record_losses({"mondo": None, "hpo": "500", "umls": True}, {"mondo": 1, "hpo": 1, "umls": 0}) == {}


def test_get_threshold(hub_config):
    assert get_threshold() == 0.1  # default
    hub_config.RECORD_LOSS_THRESHOLD = 0.25
    assert get_threshold({"name": "disease"}) == 0.25
    # a build configuration can have its own
    assert get_threshold({"name": "disease", "record_loss_threshold": 0.05}) == 0.05
    assert get_threshold({"name": "disease", "record_loss_threshold": 0}) == 0
    # no check
    assert get_threshold({"name": "disease", "record_loss_threshold": None}) is None
    hub_config.RECORD_LOSS_THRESHOLD = None
    assert get_threshold({"name": "disease"}) is None
    assert get_threshold({"name": "disease", "record_loss_threshold": 0.05}) == 0.05


@pytest.mark.parametrize("threshold", [10, -0.1, "10%", True, [0.1]])
def test_invalid_threshold(hub_config, threshold):
    with pytest.raises(ValueError, match="record_loss_threshold must be a number between 0 and 1"):
        get_threshold({"record_loss_threshold": threshold})
    hub_config.RECORD_LOSS_THRESHOLD = threshold
    with pytest.raises(ValueError, match="RECORD_LOSS_THRESHOLD must be a number between 0 and 1"):
        get_threshold()


def test_find_previous_build(src_build):
    build = src_build.find_one({"_id": BUILD})
    assert find_previous_build(src_build, build)["_id"] == PREVIOUS
    src_build.insert_many(
        [
            build_doc("disease_20261101_older", 1, {"mondo": 1}),
            build_doc("disease_20261108_failed", 8),  # never merged
            build_doc("disease_20261109_archived", 9, {"mondo": 2}, archived=datetime.datetime(2026, 11, 10)),
            build_doc("disease_20261120_later", 20, {"mondo": 3}),
            build_doc("other_20261110_other", 10, {"mondo": 4}, config="other"),
        ]
    )
    previous = find_previous_build(src_build, build)
    # only what the comparison needs: build documents are large (mappings, metadata of the sources...)
    assert previous == {
        "_id": PREVIOUS,
        "started_at": datetime.datetime(2026, 11, 6, 8, 0),
        "merge_stats": PREVIOUS_COUNTS,
    }
    assert find_previous_build(src_build, src_build.find_one({"_id": "disease_20261101_older"})) is None
    assert find_previous_build(src_build, src_build.find_one({"_id": "other_20261110_other"})) is None


def test_find_previous_build_without_projections(src_build):
    class Collection:  # eg. the sqlite3 hub db
        def find(self, *args):
            if len(args) > 1:
                raise NotImplementedError("find: args=%s" % repr(args))
            return src_build.find(*args)

    assert find_previous_build(Collection(), src_build.find_one({"_id": BUILD}))["_id"] == PREVIOUS


def test_check_record_loss(hub_config, src_build):
    build = src_build.find_one({"_id": BUILD})
    assert check_record_loss(src_build, build, COUNTS) == {
        "threshold": 0.1,
        "compared_with": PREVIOUS,
        "sources": {"mondo": {"old": 26000, "new": 11000, "loss": 0.5769}},
    }
    # a source of the build configuration which wasn't merged (no collection) lost everything
    assert check_record_loss(src_build, build, {"mondo": 26000, "umls": 5000000, "ctd": 7000})["sources"] == {
        "hpo": {"old": 1250, "new": 0, "loss": 1.0}
    }
    # unless it was removed from the build configuration
    build["build_config"]["sources"].remove("hpo")
    assert check_record_loss(src_build, build, {"mondo": 26000, "umls": 5000000, "ctd": 7000})["sources"] == {}
    # nothing lost
    assert check_record_loss(src_build, build, PREVIOUS_COUNTS) == {
        "threshold": 0.1,
        "compared_with": PREVIOUS,
        "sources": {},
    }
    # nothing merged
    assert check_record_loss(src_build, build, {}) == {"threshold": 0.1, "compared_with": None, "sources": {}}
    # threshold of the build configuration
    build["build_config"]["record_loss_threshold"] = 0.02
    assert sorted(check_record_loss(src_build, build, COUNTS)["sources"]) == ["mondo", "umls"]
    build["build_config"]["record_loss_threshold"] = None
    assert check_record_loss(src_build, build, COUNTS) is None


def test_check_record_loss_of_a_first_build(hub_config, src_build):
    first = src_build.find_one({"_id": PREVIOUS})
    assert check_record_loss(src_build, first, PREVIOUS_COUNTS) == {
        "threshold": 0.1,
        "compared_with": None,
        "sources": {},
    }


def test_describe_record_loss():
    lost = {
        "threshold": 0.1,
        "compared_with": PREVIOUS,
        "sources": {"mondo": {"old": 26000, "new": 11000, "loss": 0.5769}},
    }
    assert describe_record_loss(lost) == (
        "1 source lost 10% or more of its documents since build 'disease_20261106_k2v9xw4c': "
        "mondo: 26,000 -> 11,000 (-57.7%)"
    )
    lost["sources"]["hpo"] = {"old": 1250, "new": 440, "loss": 0.648}
    lost["sources"]["umls"] = {"old": 5000000, "new": 3850000, "loss": 0.23}
    lost["threshold"] = 0.125
    # the sources which lost the largest part of their documents first
    assert describe_record_loss(lost) == (
        "3 sources lost 12.5% or more of their documents since build 'disease_20261106_k2v9xw4c': "
        "hpo: 1,250 -> 440 (-64.8%), mondo: 26,000 -> 11,000 (-57.7%), umls: 5,000,000 -> 3,850,000 (-23.0%)"
    )
    assert describe_record_loss(lost, limit=1).endswith("hpo: 1,250 -> 440 (-64.8%), and 2 more")
    for nothing in (None, {}, {"threshold": 0.1, "compared_with": PREVIOUS, "sources": {}}):
        assert describe_record_loss(nothing) is None


def test_release_warning(src_build):
    """What terminals show with the commands of a build's release, given the build, one of its indices or snapshots"""
    lost = {
        "threshold": 0.1,
        "compared_with": PREVIOUS,
        "sources": {"mondo": {"old": 26000, "new": 11000, "loss": 0.5769}},
    }
    warning = (
        "Record loss in build 'disease_20261112_r7tq3hzn', review it before releasing: 1 source lost 10% or more "
        "of its documents since build 'disease_20261106_k2v9xw4c': mondo: 26,000 -> 11,000 (-57.7%)"
    )
    assert record_loss_warning(BUILD, lost) == warning
    assert record_loss_warning(BUILD, dict(lost, sources={})) is None
    assert record_loss_warning(BUILD, None) is None
    src_build.update_one(
        {"_id": BUILD},
        {"$set": {"record_loss": lost, "index": {"disease_index": {}}, "snapshot": {"disease_snapshot": {}}}},
    )
    for name in (BUILD, "disease_index", "disease_snapshot"):
        assert find_release_build(src_build, name)["_id"] == BUILD
        assert release_warning(src_build, name) == warning
    # nothing lost, or no such build
    for name in (PREVIOUS, "nope"):
        assert release_warning(src_build, name) is None
    # a name which doesn't tell which build it's about
    src_build.update_one({"_id": PREVIOUS}, {"$set": {"snapshot": {"disease_snapshot": {}}}})
    assert find_release_build(src_build, "disease_snapshot") is None
    assert release_warning(src_build, "disease_snapshot") is None


def test_release_warning_without_projections(src_build):
    class Collection:  # eg. the sqlite3 hub db
        find_one = src_build.find_one

        def find(self, *args):
            if len(args) > 1:
                raise NotImplementedError("find: args=%s" % repr(args))
            return src_build.find(*args)

    src_build.update_one({"_id": BUILD}, {"$set": {"snapshot": {"disease_snapshot": {}}}})
    assert find_release_build(Collection(), "disease_snapshot")["_id"] == BUILD


@pytest.fixture
def fake_builder(src_build):
    """What DataBuilder needs to check the record loss of a build, and to register it"""
    build_config = src_build.find_one({"_id": BUILD})["build_config"]
    # like biothings.utils.mongo's collections, which have pymongo 3's update()
    builds = SimpleNamespace(
        find=src_build.find,
        find_one=src_build.find_one,
        insert_one=src_build.insert_one,
        replace_one=src_build.replace_one,
        update=src_build.update_one,
    )
    fake = SimpleNamespace(
        build_config=build_config,
        merge_stats=dict(COUNTS),
        logger=logging.getLogger("test_record_loss"),
        logfile=None,
        ti=0,
        t0=0,
        source_backend=SimpleNamespace(build=builds),
        target_backend=SimpleNamespace(target_name=BUILD, name="mongo", get_backend_url=lambda: BUILD),
    )
    fake.check_record_loss = partial(DataBuilder.check_record_loss, fake)
    fake.register_status = partial(DataBuilder.register_status, fake)
    return fake


def test_builder_checks_record_loss(hub_config, src_build, fake_builder):
    build = src_build.find_one({"_id": BUILD})
    assert fake_builder.check_record_loss(build) == {
        "threshold": 0.1,
        "compared_with": PREVIOUS,
        "sources": {"mondo": {"old": 26000, "new": 11000, "loss": 0.5769}},
        "__REPLACE__": True,  # see DataBuilder.register_status()
    }
    # only some sources merged this time: the others have what they had when they were merged
    fake_builder.merge_stats = {"hpo": 440}
    build["merge_stats"] = {"mondo": 26000, "hpo": 1250, "umls": 5000000, "ctd": 7000}
    assert fake_builder.check_record_loss(build)["sources"] == {"hpo": {"old": 1250, "new": 440, "loss": 0.648}}
    # not checked
    hub_config.RECORD_LOSS_THRESHOLD = None
    assert fake_builder.check_record_loss(build) is None


def test_builder_never_fails_checking_record_loss(hub_config, src_build, fake_builder, caplog):
    hub_config.RECORD_LOSS_THRESHOLD = "10%"
    with caplog.at_level(logging.ERROR, logger="test_record_loss"):
        assert fake_builder.check_record_loss(src_build.find_one({"_id": BUILD})) is None
    assert "Can't check record loss: RECORD_LOSS_THRESHOLD must be a number between 0 and 1" in caplog.text


def test_record_loss_is_registered_in_the_build(hub_config, src_build, fake_builder):
    def merged():
        """End of a merge: the record loss is registered with the other results"""
        fake_builder.register_status("building", transient=True, init=True, job={"step": "metadata"})
        lost = fake_builder.check_record_loss(src_build.find_one({"_id": BUILD}))
        fake_builder.register_status("success", build={"merge_stats": fake_builder.merge_stats, "record_loss": lost})
        return src_build.find_one({"_id": BUILD})

    assert merged()["record_loss"] == {
        "threshold": 0.1,
        "compared_with": PREVIOUS,
        "sources": {"mondo": {"old": 26000, "new": 11000, "loss": 0.5769}},
    }
    # merged again once mondo is fixed, while hpo lost documents: replaced, mondo isn't kept
    fake_builder.merge_stats = {"mondo": 26200, "hpo": 440}
    build = merged()
    assert build["merge_stats"] == {"mondo": 26200, "hpo": 440, "umls": 4890000, "ctd": 7100}
    assert build["record_loss"]["sources"] == {"hpo": {"old": 1250, "new": 440, "loss": 0.648}}
    # and again without the check
    hub_config.RECORD_LOSS_THRESHOLD = None
    assert merged()["record_loss"] is None
    hub_config.RECORD_LOSS_THRESHOLD = 0.1
    assert merged()["record_loss"]["sources"] == {"hpo": {"old": 1250, "new": 440, "loss": 0.648}}

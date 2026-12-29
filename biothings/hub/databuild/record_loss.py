"""
Record loss check: once a build is merged, the number of documents of each of its sources is compared
with the previous build of the same build configuration. A source can be uploaded successfully with only
part of its data, eg. when its provider changed a format and most of its records fail to parse: no step
fails, the build just has fewer documents, which is hard to notice before it's released.

The sources which lost an unusually large part of their documents are stored in the build document, as
"record_loss" (None when there aren't any):

    {
        "threshold": 0.1,                             # part of its documents a source has to lose
        "compared_with": "mynews_20260101_abcdefgh",  # the previous build
        "sources": {"mynews": {"old": 1000, "new": 400, "loss": 0.6}},  # the largest loss first
    }
"""

from biothings import config as btconfig

# sources named in a warning, the build document has them all
MAX_NAMED_SOURCES = 10


def get_threshold(build_config):
    """RECORD_LOSS_THRESHOLD, unless the build configuration has its own. None: no check"""
    threshold = build_config.get("record_loss_threshold", btconfig.RECORD_LOSS_THRESHOLD)
    if threshold is None or threshold is False:
        return None
    if threshold is True or not (isinstance(threshold, (int, float)) and 0 <= threshold <= 1):
        raise ValueError(f"Record loss threshold must be a number between 0 and 1 (0.1 is 10%), got {threshold!r}")
    return threshold


def find_record_losses(old_counts, new_counts, threshold, expected):
    """
    Sources with fewer documents in new_counts than in old_counts, by at least threshold. One missing from
    new_counts lost everything if it's expected, otherwise it was removed from the build configuration.
    """
    losses = {}
    for source, old in old_counts.items():
        new = new_counts.get(source, 0 if source in expected else old)
        if new < old and (old - new) / old >= threshold:
            losses[source] = {"old": old, "new": new, "loss": round((old - new) / old, 4)}
    return dict(sorted(losses.items(), key=lambda item: (-item[1]["loss"], item[0])))


def find_previous_build(src_build, build_doc):
    """The last build of the same build configuration merged before build_doc and not archived, if any"""
    builds = src_build.find(
        {"build_config.name": build_doc["build_config"]["name"]},
        projection={"started_at": 1, "archived": 1, "merge_stats": 1},  # build documents are large
    )
    previous = [
        build
        for build in builds
        if build.get("merge_stats") and "archived" not in build and build["started_at"] < build_doc["started_at"]
    ]
    return max(previous, key=lambda build: build["started_at"], default=None)


def check_record_loss(src_build, build_doc, new_counts):
    """What a build lost since the previous one (see above), given its number of documents per source"""
    build_config = build_doc["build_config"]
    threshold = get_threshold(build_config)
    if threshold is None or not new_counts:
        return None
    previous = find_previous_build(src_build, build_doc)
    if previous is None:
        return None
    sources = find_record_losses(previous["merge_stats"], new_counts, threshold, build_config["sources"])
    return {"threshold": threshold, "compared_with": previous["_id"], "sources": sources} if sources else None


def format_loss(counts):
    """What a source lost, eg. 1,000 -> 400 (-60.0%)"""
    return f"{counts['old']:,} -> {counts['new']:,} (-{counts['loss']:.1%})"


def summarize_record_loss(record_loss):
    """eg. 2 sources lost 10% or more of their documents since build 'mynews_20260101_abcdefgh'"""
    count = len(record_loss["sources"])
    return "%d %s lost %g%% or more of %s documents since build '%s'" % (
        count,
        "source" if count == 1 else "sources",
        record_loss["threshold"] * 100,
        "its" if count == 1 else "their",
        record_loss["compared_with"],
    )


def record_loss_warning(name, record_loss):
    """What to review before releasing the build named name, None when it didn't lose anything"""
    if not record_loss:
        return None
    lost = ["%s: %s" % (source, format_loss(counts)) for source, counts in record_loss["sources"].items()]
    if len(lost) > MAX_NAMED_SOURCES:
        lost[MAX_NAMED_SOURCES:] = ["and %d more" % (len(lost) - MAX_NAMED_SOURCES)]
    summary = summarize_record_loss(record_loss)
    return "Record loss in build '%s', review it before releasing: %s: %s" % (name, summary, ", ".join(lost))


def release_warning(src_build, name):
    """record_loss_warning() of a build, given its name or the name of one of its indices or snapshots"""
    build = src_build.find_one({"_id": name}, projection={"record_loss": 1})
    if not build:
        builds = [
            build
            for build in src_build.find({}, projection={"index": 1, "snapshot": 1, "record_loss": 1})
            if name in (build.get("index") or {}) or name in (build.get("snapshot") or {})
        ]
        build = builds[0] if len(builds) == 1 else None  # several: can't tell which one it's about
    return record_loss_warning(build["_id"], build.get("record_loss")) if build else None

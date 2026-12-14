"""
Record loss check: once a build is merged, how many documents each of its sources brought is compared
with the previous build of the same build configuration, to tell which sources lost an unusually
large part of them.

A source can be uploaded successfully with only part of its data, eg. when its provider changed a
format and most of its records fail to parse: no step fails, the build just has fewer documents,
which is hard to notice before it's released. Sources gaining documents aren't reported, that's
expected.

The outcome is stored in the build document, as "record_loss", where BioThings Studio, build_summary
and the release note read it:

    {
        "threshold": 0.1,                             # part of its documents a source has to lose
        "compared_with": "mynews_20260101_abcdefgh",  # the previous build, None when there's none
        "sources": {                                  # the sources which lost that much, if any
            "mynews": {"old": 1000, "new": 400, "loss": 0.6},
        },
    }
"""

from biothings import config as btconfig

# part of its documents a source has to lose to be reported, when RECORD_LOSS_THRESHOLD isn't set
DEFAULT_THRESHOLD = 0.1
# sources named in a message, the build document has them all
MAX_NAMED_SOURCES = 10


def get_threshold(build_config=None):
    """
    Part of its documents (eg. 0.1 for 10%) a source has to lose to be reported: "record_loss_threshold"
    of the build configuration if it has one, RECORD_LOSS_THRESHOLD otherwise. None: no check.
    """
    build_config = build_config or {}
    if "record_loss_threshold" in build_config:
        name, threshold = "record_loss_threshold", build_config["record_loss_threshold"]
    else:
        name, threshold = "RECORD_LOSS_THRESHOLD", getattr(btconfig, "RECORD_LOSS_THRESHOLD", DEFAULT_THRESHOLD)
    if threshold is None or threshold is False:
        return None
    if isinstance(threshold, bool) or not isinstance(threshold, (int, float)) or not 0 <= threshold <= 1:
        raise ValueError("%s must be a number between 0 and 1 (eg. 0.1 for 10%%), got %r" % (name, threshold))
    return threshold


def is_count(value):
    return isinstance(value, int) and not isinstance(value, bool)


def find_record_losses(old_counts, new_counts, threshold=DEFAULT_THRESHOLD, expected=()):
    """
    Sources with fewer documents in new_counts than in old_counts (number of documents per source,
    eg. a build's merge_stats), by at least threshold (a part of them: 0.1 is 10%):

        {"mynews": {"old": 1000, "new": 400, "loss": 0.6}}

    Sources gaining documents are fine. So are the ones old_counts is the only one to have (eg.
    removed from the build configuration), unless they are expected: those lost everything.
    """
    losses = {}
    for source, old in old_counts.items():
        if source in new_counts:
            new = new_counts[source]
        elif source in expected:
            new = 0
        else:
            continue
        if not is_count(old) or not is_count(new) or new >= old:
            continue
        loss = (old - new) / old
        if loss >= threshold:
            losses[source] = {"old": old, "new": new, "loss": round(loss, 4)}
    return losses


def started_at(build_doc):
    return str(build_doc.get("started_at") or "")


def find_previous_build(src_build, build_doc):
    """
    The build to compare build_doc with: the last one of the same build configuration which was
    merged before it and isn't archived, None if there's none. Its document only has what the
    comparison needs.
    """
    query = {"build_config.name": (build_doc.get("build_config") or {}).get("name")}
    try:
        builds = list(src_build.find(query, {"started_at": 1, "archived": 1, "merge_stats": 1}))
    except NotImplementedError:  # hub db backends without projections
        builds = list(src_build.find(query))
    previous = [
        build
        for build in builds
        if build["_id"] != build_doc["_id"]
        and "archived" not in build
        and build.get("merge_stats")  # merged (its metadata is stored)
        and started_at(build) < started_at(build_doc)
    ]
    return max(previous, key=started_at, default=None)


def check_record_loss(src_build, build_doc, new_counts):
    """
    Compare the number of documents per source of a build (new_counts, with the document of the build
    in src_build: build_doc) with its previous build. Returns the outcome (see the module's
    documentation), None when there's no check (no threshold).
    """
    build_config = build_doc.get("build_config") or {}
    threshold = get_threshold(build_config)
    if threshold is None:
        return None
    record_loss = {"threshold": threshold, "compared_with": None, "sources": {}}
    previous = find_previous_build(src_build, build_doc) if new_counts else None
    if previous:
        record_loss["compared_with"] = previous["_id"]
        record_loss["sources"] = find_record_losses(
            previous["merge_stats"], new_counts, threshold, expected=build_config.get("sources") or ()
        )
    return record_loss


def format_loss(counts):
    """What a source lost, eg. 1,000 -> 400 (-60.0%)"""
    return "%s -> %s (-%.1f%%)" % (f"{counts['old']:,}", f"{counts['new']:,}", counts["loss"] * 100)


def ranked_losses(record_loss):
    """The sources which lost documents with what they lost, the ones which lost the largest part first"""
    return sorted(record_loss["sources"].items(), key=lambda item: (-item[1]["loss"], item[0]))


def summarize_record_loss(record_loss, noun="source"):
    """eg. 2 sources lost 10% or more of their documents since build 'mynews_20260101_abcdefgh'"""
    count = len(record_loss["sources"])
    return "%d %s%s lost %g%% or more of %s documents since build '%s'" % (
        count,
        noun,
        "" if count == 1 else "s",
        record_loss["threshold"] * 100,
        "its" if count == 1 else "their",
        record_loss["compared_with"],
    )


def describe_record_loss(record_loss, limit=MAX_NAMED_SOURCES):
    """
    What a build lost, in a sentence naming the sources which lost the most (limit: how many of them,
    None for all). None when it didn't lose anything.
    """
    if not (record_loss or {}).get("sources"):
        return None
    ranked = ranked_losses(record_loss)
    named = ["%s: %s" % (source, format_loss(counts)) for source, counts in ranked[:limit]]
    if len(ranked) > len(named):
        named.append("and %d more" % (len(ranked) - len(named)))
    return "%s: %s" % (summarize_record_loss(record_loss), ", ".join(named))


def record_loss_warning(name, record_loss, limit=MAX_NAMED_SOURCES):
    """What to review before releasing the build named name: what it lost (see describe_record_loss()), if anything"""
    lost = describe_record_loss(record_loss, limit)
    return "Record loss in build '%s', review it before releasing: %s" % (name, lost) if lost else None


def find_release_build(src_build, name):
    """
    The build document a release command is about, given the name of the build or of one of its indices
    or snapshots (usually named like their build). None when there's no such build, or more than one.
    """
    build = src_build.find_one({"_id": name})
    if build:
        return build
    try:
        builds = list(src_build.find({}, {"index": 1, "snapshot": 1, "record_loss": 1}))
    except NotImplementedError:  # hub db backends without projections
        builds = list(src_build.find())
    builds = [
        build
        for build in builds
        if any(isinstance(build.get(kind), dict) and name in build[kind] for kind in ("index", "snapshot"))
    ]
    return builds[0] if len(builds) == 1 else None


def release_warning(src_build, name):
    """
    What to review before releasing a build, given its name or the name of one of its indices or snapshots:
    see record_loss_warning(). None when there's nothing to review.
    """
    build = find_release_build(src_build, name)
    return record_loss_warning(build["_id"], build.get("record_loss")) if build else None

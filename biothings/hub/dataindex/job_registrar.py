"""Update the job owned by an operation without replacing its build document."""

from pymongo.collection import Collection

from biothings.utils.es import Collection as ESCollection
from biothings.utils.sqlite3 import Collection as SQLiteCollection

REMOVE = object()


def metadata_fields(build, group, names):
    """Describe changed metadata entries while preserving their literal names."""
    entries = {name: build[group].get(name, REMOVE) for name in names}
    return {group: entries} if entries else {}


def update_one(collection, query, update, **kwargs):
    operation = getattr(collection, "update_one", None) or collection.update
    return operation(query, update, **kwargs)


def finish_job(collection, build_id, job_id, prepare):
    """Apply prepare(build, job)'s metadata fields to this operation's own job.

    Mongo atomically updates the identified job and affected metadata entries.
    Update pipelines require MongoDB 4.2 or newer. The lightweight HubDB
    backends cannot address array members and require replacing the jobs list.
    Their fallback preserves unrelated top-level fields, but those backends do
    not provide atomicity against concurrent thread/process writers.
    """
    build = collection.find_one({"_id": build_id})
    if not build:
        raise ValueError(f"Can't find build document '{build_id}'")
    job = next((job for job in build["jobs"] if job.get("id") == job_id), None)
    if job is None:
        raise ValueError(f"Can't find job '{job_id}' in build '{build_id}'")
    changes = prepare(build, job)
    query = {"_id": build_id}
    options = {}
    mongo = isinstance(collection, Collection) or type(collection).__module__.split(".")[0] == "mongomock"
    if mongo:
        query["jobs.id"] = job_id
        fields = {
            "jobs": {
                "$map": {
                    "input": "$jobs",
                    "as": "job",
                    "in": {
                        "$cond": [
                            {"$eq": ["$$job.id", {"$literal": job_id}]},
                            {"$literal": job},
                            "$$job",
                        ]
                    },
                }
            }
        }
        for group, entries in changes.items():
            # Work with literal key/value pairs: dotted index/snapshot names are
            # valid and must not be interpreted as update paths. Filter only the
            # touched entries from the current server-side mapping, preserving
            # concurrent additions to both metadata and the jobs array.
            fields[group] = {
                "$arrayToObject": {
                    "$concatArrays": [
                        {
                            "$filter": {
                                "input": {"$objectToArray": {"$ifNull": [f"${group}", {}]}},
                                "as": "entry",
                                "cond": {"$eq": [{"$in": ["$$entry.k", {"$literal": list(entries)}]}, False]},
                            }
                        },
                        {
                            "$literal": [
                                {"k": name, "v": value} for name, value in entries.items() if value is not REMOVE
                            ]
                        },
                    ]
                }
            }
        update = [{"$set": fields}]
    else:
        fields = {"jobs": build["jobs"], **{group: build[group] for group in changes}}
        update = {"$set": fields}
        if isinstance(collection, (SQLiteCollection, ESCollection)):
            # These backends merge dictionaries by default, which would
            # resurrect removed metadata and retain replaced nested fields.
            options["replace_fields"] = True
    update_one(collection, query, update, **options)

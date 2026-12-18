"""
Force merge an index once it is fully indexed.

This runs at the end of the post-index step, before the index is registered as ready,
so anything built from the index afterwards (a snapshot, for example) is already merged.
"""

import asyncio
import logging
import re
import time

from elasticsearch import NotFoundError

logger = logging.getLogger(__name__)

# Seconds between checks on a running merge.
DEFAULT_POLL_INTERVAL = 60

# A shard that relocates during a merge stays unmerged, so a second attempt covers the shards the first one missed.
MAX_ATTEMPTS = 2

_BRACKETED = re.compile(r"\[([^\]]*)\]")


def parse_force_merge(value):
    """
    Return the number of segments to merge down to, or None if the merge is off.

    None, False and 0 turn the merge off. True means one segment, and a positive integer
    is the number of segments per shard.
    """
    if value is None or value is False:
        return None
    if value is True:
        return 1
    if isinstance(value, int) and value >= 0:
        return value or None
    raise ValueError(f"force_merge must be a boolean or a non-negative integer, got {value!r}")


async def _primary_segments(client, index):
    """Return the segment count of each primary shard."""
    response = await client.indices.stats(index=index, metric="segments", level="shards")
    return [
        shard["segments"]["count"]
        for stats in response["indices"].values()
        for copies in stats["shards"].values()
        for shard in copies
        if shard["routing"]["primary"]
    ]


async def _merge_running(client, index):
    """Return whether a force merge of the index is running on any node."""
    response = await client.tasks.list(actions="indices:admin/forcemerge*", detailed=True)
    for node in response["nodes"].values():
        for task in node["tasks"].values():
            # Description format: "Force-merge indices [name, name], maxSegments[1], ..."
            match = _BRACKETED.search(task.get("description", ""))
            if match and index in {name.strip() for name in match.group(1).split(",")}:
                return True
    return False


async def _wait(client, index, task_id, poll_interval):
    """Wait for the merge to end: the submitted task if there is one, otherwise any merge running on the index."""
    while True:
        if task_id:
            try:
                if (await client.tasks.get(task_id=task_id))["completed"]:
                    return
            except NotFoundError:
                return  # the task finished and its result was not kept
        elif not await _merge_running(client, index):
            return
        await asyncio.sleep(poll_interval)


async def force_merge_index(client, index, max_num_segments=1, *, poll_interval=DEFAULT_POLL_INTERVAL, logger=logger):
    """
    Merge each primary shard of the index down to at most max_num_segments segments, and wait for it.

    The merge runs as an Elasticsearch task that is polled, not as one blocking request: on a large
    index it takes hours, far past any request timeout, and a client retry would send it again.
    A merge already running on the index is waited for instead of repeated, and a merged index is
    left alone, so calling this again after an interruption is safe.

    Segment counts are checked at the end, since a shard that relocates during the merge stays
    unmerged. The merge is submitted once more if any shard was missed.

    Return a summary of the merge, to be registered with the index.
    """
    started = time.monotonic()
    counts = await _primary_segments(client, index)
    summary = {"max_num_segments": max_num_segments, "segments_before": sum(counts)}

    attempts = 0
    while attempts < MAX_ATTEMPTS and any(count > max_num_segments for count in counts):
        attempts += 1
        task_id = None
        if await _merge_running(client, index):
            logger.info("A force merge of '%s' is already running, waiting for it", index)
        else:
            response = await client.indices.forcemerge(
                index=index, max_num_segments=max_num_segments, wait_for_completion=False
            )
            task_id = response.get("task")
            logger.info("Submitted the force merge of '%s' as task %s", index, task_id)
        await _wait(client, index, task_id, poll_interval)
        counts = await _primary_segments(client, index)
        logger.info("Force merge of '%s' (attempt %s): %s segments in all", index, attempts, sum(counts))

    unmerged = sum(1 for count in counts if count > max_num_segments)
    if not attempts:
        summary["status"] = "skipped"
    elif unmerged:
        summary["status"] = "incomplete"
        summary["shards_unmerged"] = unmerged
        logger.warning("%s primary shards of '%s' still have more than %s segments", unmerged, index, max_num_segments)
    else:
        summary["status"] = "merged"
    summary["segments_after"] = sum(counts)
    summary["time_in_s"] = round(time.monotonic() - started)
    return summary

"""In-process coordination for snapshot creation, deletion and restore submission.

These gates coordinate one Hub process. Other Hubs and direct Elasticsearch
clients must coordinate repository writes separately.
"""

import asyncio
import threading
import weakref
from contextlib import asynccontextmanager, contextmanager

_repository_lock = threading.RLock()
_build_locks = weakref.WeakKeyDictionary()


@contextmanager
def repository_operation(*, blocking=None):
    """Keep repository mutations and restore submission in one critical section.

    The gate is deliberately shared across environments: different clients or
    repository registrations can refer to the same underlying snapshot store.
    Do not hold it while polling a long-running snapshot or recovery.
    """
    if blocking is None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            blocking = True
        else:
            # Synchronous cleanup and legacy direct APIs can run on the Hub
            # loop. They must not wait there for a worker holding the gate.
            blocking = False
    if not _repository_lock.acquire(blocking=blocking):
        raise RuntimeError("Snapshot repository is busy with another operation; retry this operation")
    try:
        yield
    finally:
        _repository_lock.release()


@asynccontextmanager
async def _workflow(key):
    loop = asyncio.get_running_loop()
    locks = _build_locks.setdefault(loop, {})
    entry = locks.setdefault(key, [asyncio.Lock(), 0])
    entry[1] += 1
    try:
        async with entry[0]:
            yield
    finally:
        entry[1] -= 1
        if not entry[1]:
            del locks[key]
        if not locks:
            _build_locks.pop(loop, None)


def build_workflow(build_id):
    """Serialize snapshot workflows for a build across all environments/batches."""
    return _workflow(("build", build_id))


def snapshot_workflow(repository, snapshot):
    """Keep creation/registration of one snapshot name sequential across builds."""
    return _workflow(("snapshot", repository, snapshot))

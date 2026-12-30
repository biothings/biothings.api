"""
Tests for KubernetesJobDumper against fake Kubernetes API clients, so no cluster is needed.

The fakes encode our reading of the Kubernetes API. They check the dumper's logic, not
the API's behavior, which only a real cluster can confirm.
"""

import asyncio
import errno
import json
import logging
import os
import re
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("kubernetes")

from kubernetes import client as k8s_client  # noqa: E402
from kubernetes.client.rest import ApiException  # noqa: E402
from urllib3.exceptions import ProtocolError  # noqa: E402

from biothings.hub import default_config  # noqa: E402
from biothings.hub.dataload import dumper as dumper_module  # noqa: E402
from biothings.hub.dataload.dumper import (  # noqa: E402
    DumperException,
    KubernetesJobDumper,
    KubernetesJobException,
)
from biothings.utils.configuration import ConfigurationError, _parse_comments  # noqa: E402
from biothings.utils.parsers import kubernetes_source_info_parser  # noqa: E402


def condition(kind, status="True", reason=None, message=None):
    return SimpleNamespace(type=kind, status=status, reason=reason, message=message)


def make_job(*conditions, name="ark-hub-1", failed=None):
    """A V1Job look-alike. `failed` mirrors status.failed, a pod count the dumper must not trust."""
    status = SimpleNamespace(conditions=list(conditions) or None, failed=failed, succeeded=None)
    return SimpleNamespace(metadata=SimpleNamespace(name=name), status=status)


def waiting_status(reason, message="details"):
    """container_statuses of a pod whose container is waiting for `reason`."""
    state = SimpleNamespace(waiting=SimpleNamespace(reason=reason, message=message))
    return [SimpleNamespace(name="ark", state=state)]


def make_pod(name, age=0, phase="Running", conditions=None, waiting=None):
    created = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=age)
    return SimpleNamespace(
        metadata=SimpleNamespace(name=name, creation_timestamp=created),
        status=SimpleNamespace(phase=phase, conditions=conditions, container_statuses=waiting),
    )


class FakeBatchApi:
    def __init__(self, polls=(None,)):
        self.jobs = []  # answer of list_namespaced_job
        self.polls = list(polls)  # successive answers of read_namespaced_job_status, the last one repeats
        self.created = []
        self.deleted = []
        self.create_error = None
        self.delete_error = None
        self.calls = 0  # read_namespaced_job_status calls

    def list_namespaced_job(self, namespace, label_selector=None):
        return SimpleNamespace(items=self.jobs)

    def read_namespaced_job_status(self, name, namespace):
        self.calls += 1
        poll = self.polls.pop(0) if len(self.polls) > 1 else self.polls[0]
        if isinstance(poll, Exception):
            raise poll
        return poll

    def create_namespaced_job(self, namespace, body):
        if self.create_error:
            raise self.create_error
        self.created.append(body)

    def delete_namespaced_job(self, name, namespace, propagation_policy=None):
        if self.delete_error:
            raise self.delete_error
        self.deleted.append(name)


class FakeCoreApi:
    def __init__(self, pods=(), logs=None, template=None):
        self.pods = list(pods)
        self.logs = logs or {}
        self.template = template
        self.templates = None  # name -> PodTemplate; when set, any other name is a 404
        self.templates_read = []
        self.template_error = None
        self.log_error = None
        self.tail_lines = None  # as asked by the last read_namespaced_pod_log

    def list_namespaced_pod(self, namespace, label_selector=None):
        return SimpleNamespace(items=self.pods)

    def read_namespaced_pod_log(self, name, namespace, tail_lines=None):
        self.tail_lines = tail_lines
        if self.log_error:
            raise self.log_error
        return self.logs.get(name, "")

    def read_namespaced_pod_template(self, name, namespace):
        self.templates_read.append(name)
        if self.template_error:
            raise self.template_error
        if self.templates is not None:
            if name not in self.templates:
                raise api_error(404, f'podtemplates "{name}" not found')
            return self.templates[name]
        return self.template


class FakeSrcDump:
    """The Hub's collection of sources, with the only source of the test. Keeps a copy of each save."""

    def __init__(self, doc=None):
        self.doc = doc
        self.saves = []
        self.threads = set()

    def find_one(self, query):
        return deepcopy(self.doc)

    def save(self, doc):
        self.doc = deepcopy(doc)
        self.saves.append(self.doc)
        self.threads.add(threading.current_thread())

    @property
    def statuses(self):
        return [doc.get("download", {}).get("status") for doc in self.saves]


class FakeDumper(KubernetesJobDumper):
    SRC_NAME = "ark"
    SRC_URLS = ["k8s://in-cluster?namespace=nde&podtemplate=ark-template&path=/data/ark_crawled/data.ndjson"]
    POLL_INTERVAL = 0
    OUTPUT_VISIBILITY_TIMEOUT = 0  # no waiting here, the NFS retry has its own test
    # BaseDumper resolves these through the hub database
    current_data_folder = None
    new_data_folder = None


@pytest.fixture
def build(tmp_path):
    def _build(batch=None, core=None):
        dumper = FakeDumper(log_folder=str(tmp_path))
        dumper._state.update(
            logger=logging.getLogger(__name__),
            client=batch or FakeBatchApi([make_job()]),
            core_client=core or FakeCoreApi(),
            src_dump=FakeSrcDump(),
            src_doc={"_id": "ark"},
        )
        dumper.prepare_dumper_params()
        dumper.job_name = "ark-hub-1"
        return dumper

    return _build


@pytest.mark.parametrize(
    "job,expected",
    [
        (make_job(), "running"),
        (make_job(failed=1), "running"),  # a pod failed, the Job is retrying
        (make_job(condition("Complete")), "succeeded"),
        (make_job(condition("Failed", reason="BackoffLimitExceeded")), "failed"),
        (make_job(condition("Complete", status="False")), "running"),
        (make_job(condition("SuccessCriteriaMet")), "running"),  # intermediate conditions are not verdicts
    ],
)
def test_job_state(job, expected):
    assert KubernetesJobDumper._job_state(job) == expected


def test_find_active_job_skips_finished_jobs_but_not_retrying_ones(build):
    batch = FakeBatchApi()
    batch.jobs = [make_job(condition("Complete"), name="done"), make_job(failed=1, name="retrying")]
    assert build(batch=batch)._find_active_job() == "retrying"


def test_find_active_job_returns_none_when_every_job_finished(build):
    batch = FakeBatchApi()
    batch.jobs = [make_job(condition("Complete"), name="a"), make_job(condition("Failed"), name="b")]
    assert build(batch=batch)._find_active_job() is None


def test_wait_returns_once_the_job_completes(build):
    batch = FakeBatchApi([make_job(), make_job(condition("Complete"))])
    build(batch=batch).wait_for_job_completion()


def test_wait_does_not_fail_on_a_failed_pod_while_the_job_retries(build):
    """status.failed=1 shows up before the retry pod starts. Only the Job's own verdict counts."""
    batch = FakeBatchApi([make_job(failed=1), make_job(failed=1), make_job(condition("Complete"))])
    build(batch=batch).wait_for_job_completion()


def test_wait_raises_with_the_reason_and_the_pod_log_tail(build):
    failed = make_job(condition("Failed", reason="BackoffLimitExceeded", message="reached the backoff limit"))
    core = FakeCoreApi(pods=[make_pod("p1")], logs={"p1": "401 invalid token"})
    with pytest.raises(KubernetesJobException) as error:
        build(batch=FakeBatchApi([failed]), core=core).wait_for_job_completion()
    assert "BackoffLimitExceeded" in str(error.value)
    assert "401 invalid token" in str(error.value)


def test_log_tail_comes_from_the_newest_pod(build):
    core = FakeCoreApi(pods=[make_pod("second", age=60), make_pod("first", age=0)], logs={"first": "1", "second": "2"})
    assert build(core=core)._tail_pod_logs() == "2"


RELEASE_1 = "2026-12-04T10:00:00Z"
RELEASE_2 = "2026-12-05T10:00:00Z"


def write_release(directory, release):
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "release.txt").write_text(release)


def write_output(directory, release, content='{"id": 1}\n'):
    """Write crawler output the way the crawlers do: to a temp file, then rename over the old one."""
    directory.mkdir(parents=True, exist_ok=True)
    for name, text in (("data.ndjson", content), ("release.txt", release)):
        temp = directory / f".{name}.tmp"
        temp.write_text(text)
        temp.replace(directory / name)


def make_crawl_dumper(build, tmp_path, produce=None, previous=None, dumped=None):
    """
    Build a dumper whose Job is replaced by `produce(output_dir)`.
    previous: release already on the shared volume. dumped: release already in the hub's archive.
    """
    output_dir = tmp_path / "crawled"
    if previous:
        write_output(output_dir, previous)
    dumper = build(core=FakeCoreApi(pods=[make_pod("p1")], logs={"p1": "crawler log"}))
    dumper.DATA_PATH = str(output_dir / "data.ndjson")
    dumper.new_data_folder = str(tmp_path / "new")
    if dumped:
        write_release(tmp_path / "dumped", dumped)
        dumper.current_data_folder = str(tmp_path / "dumped")
    dumper.trigger_job = lambda: None
    dumper.wait_for_job_completion = lambda: produce and produce(output_dir)
    return dumper


def create_todump_list(dumper, force=False):
    asyncio.run(dumper.create_todump_list(force=force))


def test_stat_output(tmp_path):
    assert KubernetesJobDumper._stat_output(str(tmp_path / "missing")) is None
    path = tmp_path / "file"
    path.write_text("abc")
    inode, _, size = KubernetesJobDumper._stat_output(str(path))
    assert (inode, size) == (path.stat().st_ino, 3)


def test_new_output_is_queued_for_download(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, produce=lambda d: write_output(d, RELEASE_1))
    create_todump_list(dumper)
    assert dumper.release == RELEASE_1
    assert [Path(item["local"]).name for item in dumper.to_dump] == ["release.txt", "data.ndjson"]


def test_output_replaced_by_rename_is_new_output(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, previous=RELEASE_1, produce=lambda d: write_output(d, RELEASE_2))
    create_todump_list(dumper)
    assert dumper.release == RELEASE_2


def test_output_rewritten_in_place_is_new_output(build, tmp_path):
    def rewrite(directory):
        for name, text in (("data.ndjson", "{}\n"), ("release.txt", RELEASE_2)):
            path = directory / name
            path.write_text(text)
            stat = path.stat()
            os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 10**9))  # same inode, newer mtime

    dumper = make_crawl_dumper(build, tmp_path, previous=RELEASE_1, produce=rewrite)
    create_todump_list(dumper)
    assert dumper.release == RELEASE_2


def test_job_that_wrote_nothing_fails_on_a_clean_volume(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path)
    with pytest.raises(DumperException, match="does not exist") as error:
        create_todump_list(dumper)
    assert "crawler log" in str(error.value)


def test_job_that_left_the_previous_output_fails(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, previous=RELEASE_1)
    with pytest.raises(DumperException, match="was not updated") as error:
        create_todump_list(dumper)
    assert "crawler log" in str(error.value)


def test_job_that_wrote_an_empty_file_fails(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, produce=lambda d: write_output(d, RELEASE_1, content=""))
    with pytest.raises(DumperException, match="is empty"):
        create_todump_list(dumper)


def refuse_links(monkeypatch):
    """Make os.link fail the way it does between two file systems."""

    def link(src, dst):
        raise OSError(errno.EXDEV, os.strerror(errno.EXDEV))

    monkeypatch.setattr(dumper_module.os, "link", link)


def test_download_links_the_output_into_a_new_folder(build, tmp_path, caplog):
    remote, local = tmp_path / "data.ndjson", tmp_path / "release" / "data.ndjson"
    remote.write_text("new")
    build().download(str(remote), str(local))
    assert local.samefile(remote)
    assert not caplog.records


def test_download_replaces_an_existing_file_with_a_link(build, tmp_path, caplog):
    remote, local, old = tmp_path / "data.ndjson", tmp_path / "local.ndjson", tmp_path / "old.ndjson"
    remote.write_text("new")
    local.write_text("old")
    os.link(local, old)  # stands for whoever still uses the replaced file
    build().download(str(remote), str(local))
    assert local.samefile(remote)
    assert old.read_text() == "old"
    assert not caplog.records


def test_download_accepts_a_file_that_is_already_linked(build, tmp_path):
    remote, local = tmp_path / "release.txt", tmp_path / "local.txt"
    remote.write_text(RELEASE_1)
    os.link(remote, local)
    build().download(str(remote), str(local))
    assert local.samefile(remote)
    assert remote.read_text() == RELEASE_1


def test_download_does_not_delete_an_output_written_straight_into_the_release_folder(build, tmp_path):
    output = tmp_path / "data.ndjson"
    output.write_text("new")
    build().download(str(output), str(output))
    assert output.read_text() == "new"


def test_download_keeps_the_existing_file_when_the_output_is_gone(build, tmp_path):
    local = tmp_path / "local.ndjson"
    local.write_text("old")
    with pytest.raises(FileNotFoundError):
        build().download(str(tmp_path / "missing"), str(local))
    assert local.read_text() == "old"


@pytest.mark.parametrize("existing", [None, "old"])
def test_download_copies_with_a_warning_when_it_cannot_link(build, tmp_path, monkeypatch, caplog, existing):
    remote, local = tmp_path / "data.ndjson", tmp_path / "local.ndjson"
    remote.write_text("new")
    if existing:
        local.write_text(existing)
    refuse_links(monkeypatch)
    build().download(str(remote), str(local))
    assert local.read_text() == "new"
    assert not local.samefile(remote)
    assert f'Cannot hard link "{remote}" ({os.strerror(errno.EXDEV)})' in caplog.text


@pytest.mark.parametrize("rewrites_release", [True, False])
def test_a_forced_dump_of_the_same_release_links_the_new_output(build, tmp_path, rewrites_release):
    def crawl(directory):
        if rewrites_release or not (directory / "release.txt").exists():
            write_output(directory, RELEASE_1)
        else:
            (directory / "temp").write_text("{}\n")
            (directory / "temp").replace(directory / "data.ndjson")

    dumper = make_crawl_dumper(build, tmp_path, produce=crawl)
    for _ in range(2):
        create_todump_list(dumper, force=True)
        assert len(dumper.to_dump) == 2
        for item in dumper.to_dump:
            dumper.download(item["remote"], item["local"])
            assert os.path.samefile(item["remote"], item["local"])


class HeldCrawl:
    """A crawl that runs until release() is called, for tests with several dumps at once."""

    def __init__(self):
        self.started = threading.Event()
        self._end = threading.Event()

    def __call__(self, directory):
        self.started.set()
        assert self._end.wait(10), "the test never released the crawl"
        write_output(directory, RELEASE_1)

    def release(self):
        self._end.set()


def test_a_second_dump_of_a_source_does_nothing_while_the_first_one_waits(build, tmp_path, caplog):
    crawl = HeldCrawl()
    first = make_crawl_dumper(build, tmp_path, produce=crawl)
    second = make_crawl_dumper(build, tmp_path, produce=lambda d: pytest.fail("the second dump waited for the crawl"))
    second.trigger_job = lambda: pytest.fail("the second dump looked for a Job")
    thread = threading.Thread(target=create_todump_list, args=(first,))
    thread.start()
    try:
        assert crawl.started.wait(10)
        create_todump_list(second, force=True)
    finally:
        crawl.release()
        thread.join(10)
    assert second.to_dump == []
    assert 'Another dump of "ark" is still waiting' in caplog.text
    assert len(first.to_dump) == 2


def test_dumps_of_different_sources_do_not_block_each_other(build, tmp_path):
    crawl = HeldCrawl()
    first = make_crawl_dumper(build, tmp_path / "ark", produce=crawl)
    other = make_crawl_dumper(build, tmp_path / "vdj", produce=lambda d: write_output(d, RELEASE_2))
    other.src_name = "vdj"
    thread = threading.Thread(target=create_todump_list, args=(first,))
    thread.start()
    try:
        assert crawl.started.wait(10)
        create_todump_list(other)
    finally:
        crawl.release()
        thread.join(10)
    assert other.release == RELEASE_2


def test_a_failed_crawl_does_not_block_the_next_dump(build, tmp_path):
    with pytest.raises(DumperException, match="does not exist"):
        create_todump_list(make_crawl_dumper(build, tmp_path))
    dumper = make_crawl_dumper(build, tmp_path, produce=lambda d: write_output(d, RELEASE_1))
    create_todump_list(dumper)
    assert dumper.release == RELEASE_1


def test_dump_crawls_outside_the_job_manager(build, tmp_path):
    threads = []

    def crawl(directory):
        threads.append(threading.current_thread().name)
        write_output(directory, RELEASE_1)

    dumper = make_crawl_dumper(build, tmp_path, produce=crawl)
    dumper._state["src_doc"] = {"_id": "ark"}
    dumper.prepare_client = lambda: None
    job_manager = SimpleNamespace()  # any use of it fails the dump
    assert asyncio.run(dumper.dump(job_manager=job_manager, check_only=True)) == RELEASE_1
    assert [name.split("_")[0] for name in threads] == ["k8s-crawl"]


@pytest.fixture
def one_crawl_at_a_time(monkeypatch):
    with ThreadPoolExecutor(1) as threads:
        monkeypatch.setattr(KubernetesJobDumper, "MAX_PARALLEL_CRAWLS", 1)
        monkeypatch.setattr(KubernetesJobDumper, "_crawl_threads", threads)
        yield


def make_two_sources(build, tmp_path, crawl):
    """Return a dumper whose crawl is held, and one of another source that records in a list when its Job starts."""
    first = make_crawl_dumper(build, tmp_path / "ark", produce=crawl)
    other = make_crawl_dumper(build, tmp_path / "vdj", produce=lambda d: write_output(d, RELEASE_2))
    other.src_name = "vdj"
    started = []
    other.trigger_job = lambda: started.append("vdj")
    return first, other, started


def test_a_crawl_over_the_limit_starts_once_another_one_ends(build, tmp_path, caplog, one_crawl_at_a_time):
    caplog.set_level(logging.INFO)
    crawl = HeldCrawl()
    first, other, started = make_two_sources(build, tmp_path, crawl)

    async def run():
        dumps = [asyncio.create_task(dumper.create_todump_list()) for dumper in (first, other)]
        try:
            assert await asyncio.to_thread(crawl.started.wait, 10)
            assert started == []  # no Job yet, so its start_timeout does not run
        finally:
            crawl.release()
        await asyncio.gather(*dumps)

    asyncio.run(run())
    assert started == ["vdj"]
    assert (first.release, other.release) == (RELEASE_1, RELEASE_2)
    assert '1 crawls are running, "vdj" waits for one to end' in caplog.text


async def cancel(task):
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def test_a_cancelled_dump_keeps_its_source_busy_until_the_crawl_ends(build, tmp_path):
    crawl = HeldCrawl()
    first = make_crawl_dumper(build, tmp_path, produce=crawl)
    second = make_crawl_dumper(build, tmp_path, produce=lambda d: write_output(d, RELEASE_2))

    async def run():
        dump = asyncio.create_task(first.create_todump_list())
        try:
            assert await asyncio.to_thread(crawl.started.wait, 10)
            await cancel(dump)
            await second.create_todump_list()
            assert second.to_dump == []
        finally:
            crawl.release()
        while "ark" in KubernetesJobDumper._crawling:
            await asyncio.sleep(0.01)
        await second.create_todump_list()

    asyncio.run(asyncio.wait_for(run(), 20))
    assert second.release == RELEASE_2


def test_a_dump_cancelled_before_its_crawl_starts_frees_its_source(build, tmp_path, one_crawl_at_a_time):
    crawl = HeldCrawl()
    first, other, started = make_two_sources(build, tmp_path, crawl)

    async def run():
        running, waiting = (asyncio.create_task(dumper.create_todump_list()) for dumper in (first, other))
        try:
            assert await asyncio.to_thread(crawl.started.wait, 10)
            await cancel(waiting)
            assert "vdj" not in KubernetesJobDumper._crawling
        finally:
            crawl.release()
        await running

    asyncio.run(run())
    assert started == []


LAST_SUCCESS = datetime(2026, 12, 1, tzinfo=timezone.utc)
FAILED = {
    "status": "failed",
    "started_at": datetime(2026, 12, 2, tzinfo=timezone.utc),
    "last_success": LAST_SUCCESS,
    "time": "53m26.64s",
    "release": RELEASE_1,
    "data_folder": "/data/ark/1",
    "err": "the previous Job failed",
    "tb": "Traceback",
}


def make_known_source(build, tmp_path, download, produce):
    """Return a dumper of a source with this download info, and an upload, in the Hub."""
    dumper = make_crawl_dumper(build, tmp_path, produce=produce)
    dumper.prepare_client = lambda: None
    doc = {"_id": "ark", "upload": {"jobs": {"ark": {"status": "success"}}}}
    if download:
        doc["download"] = download
    dumper.src_dump = FakeSrcDump(doc)
    dumper.src_doc = dumper.src_dump.find_one({"_id": "ark"})
    return dumper


def run_dump(dumper, **kwargs):
    return asyncio.run(dumper.dump(job_manager=SimpleNamespace(), **kwargs))


def test_a_source_is_downloading_while_its_crawl_runs(build, tmp_path):
    during = []

    def crawl(directory):
        during.append(dumper.src_dump.doc)
        write_output(directory, RELEASE_2)

    dumper = make_known_source(build, tmp_path, FAILED, crawl)
    create_todump_list(dumper)
    download = during[0]["download"]
    assert download["status"] == "downloading"
    assert not {"err", "tb", "time"} & set(download)  # the page would show the error of the last dump
    assert download["started_at"] > FAILED["started_at"]
    kept = ("last_success", "release", "data_folder")
    assert {key: download[key] for key in kept} == {key: FAILED[key] for key in kept}
    assert during[0]["upload"] == {"jobs": {"ark": {"status": "success"}}}


def test_the_last_success_survives_a_dump_that_follows_it(build, tmp_path):
    during = []
    success = {"status": "success", "started_at": LAST_SUCCESS}
    dumper = make_known_source(build, tmp_path, success, lambda d: during.append(dumper.src_dump.doc))
    with pytest.raises(DumperException, match="does not exist"):
        run_dump(dumper)
    assert during[0]["download"]["last_success"] == LAST_SUCCESS
    assert dumper.src_dump.doc["download"]["last_success"] == LAST_SUCCESS


@pytest.mark.parametrize("download", [FAILED, None])
def test_a_check_puts_the_last_status_back(build, tmp_path, download):
    dumper = make_known_source(build, tmp_path, download, lambda d: write_output(d, RELEASE_2))
    assert run_dump(dumper, check_only=True) == RELEASE_2
    assert "downloading" in dumper.src_dump.statuses
    assert dumper.src_dump.doc.get("download") == download


def test_a_dump_that_finds_nothing_new_puts_the_last_status_back(build, tmp_path):
    success = {"status": "success", "started_at": LAST_SUCCESS, "last_success": LAST_SUCCESS}
    dumper = make_known_source(build, tmp_path, success, lambda d: write_output(d, RELEASE_1))
    write_release(tmp_path / "dumped", RELEASE_1)
    dumper.current_data_folder = str(tmp_path / "dumped")
    assert run_dump(dumper) == "Nothing to dump"
    assert "downloading" in dumper.src_dump.statuses
    assert dumper.src_dump.doc["download"] == success


def test_a_failed_crawl_registers_its_own_error(build, tmp_path):
    dumper = make_known_source(build, tmp_path, FAILED, None)
    with pytest.raises(DumperException, match="does not exist"):
        run_dump(dumper)
    download = dumper.src_dump.doc["download"]
    assert download["status"] == "failed"
    assert "does not exist" in download["err"]
    assert download["last_success"] == LAST_SUCCESS


def test_an_upload_made_during_the_crawl_is_not_overwritten(build, tmp_path):
    """Before, the dump saved the source as it was when the crawl started, hours earlier."""

    def crawl(directory):
        dumper.src_dump.doc["upload"]["jobs"]["ark"] = {"status": "success", "count": 37}
        write_output(directory, RELEASE_2)

    dumper = make_known_source(build, tmp_path, FAILED, crawl)
    create_todump_list(dumper)
    dumper.register_status("success")
    assert dumper.src_dump.doc["download"]["status"] == "success"
    assert dumper.src_dump.doc["upload"]["jobs"]["ark"]["count"] == 37


def test_the_status_is_saved_from_the_event_loop(build, tmp_path):
    """Saving a source puts an event in an asyncio.Queue, which other threads must not touch."""
    crawl_threads = []

    def crawl(directory):
        crawl_threads.append(threading.current_thread())
        write_output(directory, RELEASE_2)

    dumper = make_known_source(build, tmp_path, FAILED, crawl)
    create_todump_list(dumper)
    assert crawl_threads != [threading.current_thread()]
    assert dumper.src_dump.threads == {threading.current_thread()}


def test_a_cancelled_dump_leaves_its_source_canceled(build, tmp_path):
    crawl = HeldCrawl()
    dumper = make_known_source(build, tmp_path, FAILED, crawl)

    async def run():
        dump = asyncio.create_task(dumper.create_todump_list())
        try:
            assert await asyncio.to_thread(crawl.started.wait, 10)
            await cancel(dump)
        finally:
            crawl.release()

    asyncio.run(run())
    assert dumper.src_dump.statuses == ["downloading", "canceled"]
    assert "err" not in dumper.src_dump.doc["download"]


def test_a_second_dump_does_not_change_the_status_of_the_first_one(build, tmp_path):
    crawl = HeldCrawl()
    first = make_known_source(build, tmp_path, FAILED, crawl)
    second = make_crawl_dumper(build, tmp_path)
    second.src_dump = first.src_dump

    async def run():
        dump = asyncio.create_task(first.create_todump_list())
        try:
            assert await asyncio.to_thread(crawl.started.wait, 10)
            await second.create_todump_list()
            assert first.src_dump.statuses == ["downloading"]
        finally:
            crawl.release()
        await dump

    asyncio.run(run())


def write_data_only(directory):
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "data.ndjson").write_text("{}\n")


def test_output_that_becomes_visible_late_is_accepted(build, monkeypatch):
    """An NFS client can serve stale attributes for up to a minute, so the check retries."""
    dumper = build()
    dumper.OUTPUT_VISIBILITY_TIMEOUT = 60
    answers = iter([None, (1, 2, 0), (1, 2, 3)])
    monkeypatch.setattr(dumper, "_stat_output", lambda path: next(answers))
    dumper._wait_for_new_output("/data/data.ndjson", None)


def test_unchanged_release_queues_nothing(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, dumped=RELEASE_1, produce=lambda d: write_output(d, RELEASE_1))
    create_todump_list(dumper)
    assert dumper.to_dump == []


def test_force_queues_an_unchanged_release(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, dumped=RELEASE_1, produce=lambda d: write_output(d, RELEASE_1))
    create_todump_list(dumper, force=True)
    assert len(dumper.to_dump) == 2


def test_release_older_than_the_dumped_one_fails(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, dumped=RELEASE_2, produce=lambda d: write_output(d, RELEASE_1))
    with pytest.raises(DumperException, match=f"{RELEASE_1} is older than the dumped release {RELEASE_2}"):
        create_todump_list(dumper)


def make_pod_template(restart_policy="Never"):
    container = k8s_client.V1Container(name="ark", image="ark:1")
    spec = k8s_client.V1PodSpec(containers=[container], restart_policy=restart_policy)
    return k8s_client.V1PodTemplate(template=k8s_client.V1PodTemplateSpec(spec=spec))


def api_error(status, message):
    error = ApiException(status=status, reason="reason")
    error.body = json.dumps({"message": message})
    return error


def test_job_spec_expires_finished_jobs(build):
    assert build()._job_spec(make_pod_template().template).ttl_seconds_after_finished == 72 * 3600


def test_job_spec_has_no_ttl_when_the_job_is_kept(build):
    dumper = build()
    dumper.KEEP_JOB = True
    assert dumper._job_spec(make_pod_template().template).ttl_seconds_after_finished is None


def test_trigger_job_clones_the_pod_template(build):
    batch = FakeBatchApi()
    dumper = build(batch=batch, core=FakeCoreApi(template=make_pod_template()))
    dumper.trigger_job()
    job = batch.created[0]
    assert dumper.job_name.startswith("ark-hub-")
    assert dumper.POD_TEMPLATE_NAME == "ark-template"
    assert job.metadata.labels == {KubernetesJobDumper.JOB_LABEL_KEY: "ark"}
    assert job.spec.ttl_seconds_after_finished == 72 * 3600
    assert job.spec.template.spec.containers[0].image == "ark:1"


@pytest.mark.parametrize(
    "stored,expected",
    [("Always", "Never"), (None, "Never"), ("Never", "Never"), ("OnFailure", "OnFailure")],
)
def test_trigger_job_makes_the_restart_policy_valid_for_a_job(build, stored, expected):
    """PodTemplates are stored with restartPolicy defaulted to Always, which a Job rejects."""
    batch = FakeBatchApi()
    build(batch=batch, core=FakeCoreApi(template=make_pod_template(stored))).trigger_job()
    assert batch.created[0].spec.template.spec.restart_policy == expected


def test_trigger_job_from_an_image(build):
    batch = FakeBatchApi()
    dumper = build(batch=batch)
    dumper.POD_TEMPLATE_NAMES, dumper.JOB_IMAGE, dumper.JOB_COMMAND = [], "ark:1", ["python", "run.py"]
    dumper.trigger_job()
    spec = batch.created[0].spec
    assert spec.template.spec.restart_policy == "Never"
    assert spec.template.spec.containers[0].command == ["python", "run.py"]
    assert spec.ttl_seconds_after_finished == 72 * 3600


def test_trigger_job_reuses_the_running_job(build):
    batch = FakeBatchApi()
    batch.jobs = [make_job(name="ark-hub-0")]
    dumper = build(batch=batch)
    dumper.trigger_job()
    assert dumper.job_name == "ark-hub-0"
    assert batch.created == []


def test_missing_pod_template_is_reported_with_the_api_message(build):
    core = FakeCoreApi()
    core.template_error = api_error(404, 'podtemplates "ark-template" not found')
    with pytest.raises(KubernetesJobException, match='PodTemplate "ark-template".*not found'):
        build(core=core).trigger_job()


def make_shared_template(containers=1):
    template = make_pod_template()
    template.template.spec.containers = [
        k8s_client.V1Container(name=f"crawler-{i}", image="placeholder:0", command=["sleep"]) for i in range(containers)
    ]
    return template


def test_the_first_pod_template_that_exists_is_cloned(build):
    batch = FakeBatchApi()
    core = FakeCoreApi()
    core.templates = {"shared-template": make_shared_template()}
    dumper = build(batch=batch, core=core)
    dumper.POD_TEMPLATE_NAMES = ["ark-template", "shared-template"]
    dumper.trigger_job()
    assert core.templates_read == ["ark-template", "shared-template"]
    assert dumper.POD_TEMPLATE_NAME == "shared-template"
    assert dumper.job_name.startswith("ark-hub-")
    assert batch.created[0].metadata.labels == {KubernetesJobDumper.JOB_LABEL_KEY: "ark"}


def test_a_source_own_pod_template_wins_over_the_shared_one(build):
    batch = FakeBatchApi()
    core = FakeCoreApi()
    core.templates = {"ark-template": make_pod_template(), "shared-template": make_shared_template()}
    dumper = build(batch=batch, core=core)
    dumper.POD_TEMPLATE_NAMES = ["ark-template", "shared-template"]
    dumper.trigger_job()
    assert core.templates_read == ["ark-template"]
    assert batch.created[0].spec.template.spec.containers[0].image == "ark:1"


def test_no_existing_pod_template_reports_every_name(build):
    core = FakeCoreApi()
    core.templates = {}
    dumper = build(core=core)
    dumper.POD_TEMPLATE_NAMES = ["ark-template", "shared-template"]
    with pytest.raises(KubernetesJobException, match='"ark-template", "shared-template".*"shared-template" not found'):
        dumper.trigger_job()


def test_an_error_other_than_not_found_does_not_fall_back(build):
    core = FakeCoreApi()
    core.template_error = api_error(403, "forbidden")
    dumper = build(core=core)
    dumper.POD_TEMPLATE_NAMES = ["ark-template", "shared-template"]
    with pytest.raises(KubernetesJobException, match="forbidden"):
        dumper.trigger_job()
    assert core.templates_read == ["ark-template"]


def test_the_image_and_command_replace_those_of_the_pod_template(build):
    batch = FakeBatchApi()
    dumper = build(batch=batch, core=FakeCoreApi(template=make_shared_template()))
    dumper.JOB_IMAGE, dumper.JOB_COMMAND = "repo:ark-abc", ["/home/biothings/run-api-crawler.sh"]
    dumper.trigger_job()
    container = batch.created[0].spec.template.spec.containers[0]
    assert container.image == "repo:ark-abc"
    assert container.command == ["/home/biothings/run-api-crawler.sh"]


def test_the_image_alone_keeps_the_command_of_the_pod_template(build):
    batch = FakeBatchApi()
    dumper = build(batch=batch, core=FakeCoreApi(template=make_shared_template()))
    dumper.JOB_IMAGE = "repo:ark-abc"
    dumper.trigger_job()
    container = batch.created[0].spec.template.spec.containers[0]
    assert (container.image, container.command) == ("repo:ark-abc", ["sleep"])


def test_the_image_needs_a_pod_template_with_a_single_container(build):
    dumper = build(core=FakeCoreApi(template=make_shared_template(containers=2)))
    dumper.JOB_IMAGE = "repo:ark-abc"
    with pytest.raises(KubernetesJobException, match="has 2 containers"):
        dumper.trigger_job()


def test_a_command_without_an_image_is_rejected(build, monkeypatch):
    dumper = build()
    url = 'k8s://in-cluster?namespace=nde&podtemplate=t&command=["run.sh"]&path=/d'
    monkeypatch.setattr(FakeDumper, "SRC_URLS", [url])
    dumper._source_info = {}
    with pytest.raises(DumperException, match='"command" needs "image"'):
        dumper.prepare_dumper_params()


def build_from_url(build, monkeypatch, params, **kwargs):
    """A dumper whose source has these url parameters besides namespace and path."""
    monkeypatch.setattr(FakeDumper, "SRC_URLS", [f"k8s://in-cluster?namespace=nde&path=/d&{params}"])
    return build(**kwargs)


def test_the_memory_replaces_that_of_the_pod_template_and_keeps_its_cpu(build, monkeypatch):
    batch, template = FakeBatchApi(), make_shared_template()
    template.template.spec.containers[0].resources = k8s_client.V1ResourceRequirements(
        requests={"cpu": "250m", "memory": "1Gi"}, limits={"cpu": "1", "memory": "2Gi"}
    )
    params = "podtemplate=t&image=repo&tag=ark-1&memory=4Gi"
    build_from_url(build, monkeypatch, params, batch=batch, core=FakeCoreApi(template=template)).trigger_job()
    container = batch.created[0].spec.template.spec.containers[0]
    assert container.image == "repo:ark-1"
    assert container.resources.requests == {"cpu": "250m", "memory": "4Gi"}
    assert container.resources.limits == {"cpu": "1", "memory": "4Gi"}


def test_the_memory_works_without_an_image_and_without_resources_in_the_pod_template(build, monkeypatch):
    batch, core = FakeBatchApi(), FakeCoreApi(template=make_shared_template())
    build_from_url(build, monkeypatch, "podtemplate=t&memory=512Mi", batch=batch, core=core).trigger_job()
    container = batch.created[0].spec.template.spec.containers[0]
    assert (container.image, container.command) == ("placeholder:0", ["sleep"])
    assert container.resources.requests == container.resources.limits == {"memory": "512Mi"}


def test_the_memory_applies_to_a_job_built_from_an_image(build, monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    batch = FakeBatchApi()
    build_from_url(build, monkeypatch, "image=ark&tag=1&memory=4Gi", batch=batch).trigger_job()
    resources = batch.created[0].spec.template.spec.containers[0].resources
    assert resources.requests == resources.limits == {"memory": "4Gi"}
    assert "4Gi of memory" in caplog.text


def test_without_memory_the_resources_of_the_pod_template_are_kept(build):
    batch, template = FakeBatchApi(), make_shared_template()
    resources = k8s_client.V1ResourceRequirements(requests={"memory": "1Gi"}, limits={"memory": "2Gi"})
    template.template.spec.containers[0].resources = resources
    dumper = build(batch=batch, core=FakeCoreApi(template=template))
    dumper.JOB_IMAGE = "repo:ark-abc"
    dumper.trigger_job()
    kept = batch.created[0].spec.template.spec.containers[0].resources
    assert (kept.requests, kept.limits) == ({"memory": "1Gi"}, {"memory": "2Gi"})


def test_the_memory_needs_a_pod_template_with_a_single_container(build, monkeypatch):
    core = FakeCoreApi(template=make_shared_template(containers=2))
    with pytest.raises(KubernetesJobException, match="has 2 containers"):
        build_from_url(build, monkeypatch, "podtemplate=t&memory=4Gi", core=core).trigger_job()


@pytest.mark.parametrize("memory", ["4", "4GB", "4G", "4gi", "1.5Gi", "0Gi", "-4Gi", "4 Gi", "lots"])
def test_a_memory_that_is_not_a_number_of_mi_or_gi_is_rejected(build, monkeypatch, memory):
    with pytest.raises(DumperException, match=f'like 4Gi, not "{re.escape(memory)}"'):
        build_from_url(build, monkeypatch, f"podtemplate=t&memory={memory}")


@pytest.mark.parametrize("memory,accepted", [("32Gi", True), ("32768Mi", True), ("33Gi", False), ("32769Mi", False)])
def test_the_memory_has_a_maximum(build, monkeypatch, memory, accepted):
    if accepted:
        assert build_from_url(build, monkeypatch, f"podtemplate=t&memory={memory}").JOB_MEMORY == memory
    else:
        with pytest.raises(DumperException, match="over the maximum of 32Gi"):
            build_from_url(build, monkeypatch, f"podtemplate=t&memory={memory}")


def test_rejected_job_is_reported_with_the_api_message(build):
    batch = FakeBatchApi()
    batch.create_error = api_error(422, "spec.template.spec.restartPolicy: Unsupported value: Always")
    with pytest.raises(KubernetesJobException, match="Unsupported value: Always"):
        build(batch=batch, core=FakeCoreApi(template=make_pod_template())).trigger_job()


def test_api_message_falls_back_to_the_reason_when_the_body_is_not_json():
    error = ApiException(status=502, reason="Bad Gateway")
    error.body = "<html>"
    assert KubernetesJobDumper._api_message(error) == "Bad Gateway"


class FakeClock:
    """Stands in for the dumper module's `time`. sleep() only moves the clock, so waits cost nothing."""

    def __init__(self):
        self.now = 0.0
        self.on_sleep = None

    def monotonic(self):
        return self.now

    def time(self):
        return 1_700_000_000 + self.now

    def sleep(self, seconds):
        self.now += seconds
        if self.on_sleep:
            self.on_sleep()

    def __getattr__(self, name):
        return getattr(time, name)  # strftime and the rest behave as in the real module


@pytest.fixture
def clock(monkeypatch):
    fake = FakeClock()
    monkeypatch.setattr(dumper_module, "time", fake)
    return fake


def test_a_pod_that_never_starts_fails_the_dump_and_deletes_the_job(build, clock):
    batch = FakeBatchApi([make_job()])
    unschedulable = condition("PodScheduled", status="False", reason="Unschedulable", message="0/3 nodes are available")
    core = FakeCoreApi(pods=[make_pod("p1", phase="Pending", conditions=[unschedulable])])
    dumper = build(batch=batch, core=core)
    dumper.POLL_INTERVAL = 60
    with pytest.raises(KubernetesJobException, match="did not start within 900s") as error:
        dumper.wait_for_job_completion()
    assert "Unschedulable: 0/3 nodes are available" in str(error.value)
    assert clock.now >= 900
    assert batch.deleted == ["ark-hub-1"]


def test_a_job_without_any_pod_fails_the_dump_after_the_start_timeout(build, clock):
    dumper = build()
    dumper.POLL_INTERVAL = 300
    with pytest.raises(KubernetesJobException, match="no pod was created"):
        dumper.wait_for_job_completion()


def test_a_kept_job_is_not_deleted_when_its_pod_never_starts(build, clock):
    batch = FakeBatchApi([make_job()])
    dumper = build(batch=batch, core=FakeCoreApi(pods=[make_pod("p1", phase="Pending")]))
    dumper.POLL_INTERVAL, dumper.KEEP_JOB = 300, True
    with pytest.raises(KubernetesJobException):
        dumper.wait_for_job_completion()
    assert batch.deleted == []


def test_a_crawl_can_run_for_hours_when_no_wait_timeout_is_set(build, clock):
    polls = [make_job()] * 10 + [make_job(condition("Complete"))]
    dumper = build(batch=FakeBatchApi(polls), core=FakeCoreApi(pods=[make_pod("p1")]))
    dumper.POLL_INTERVAL = 3600
    dumper.wait_for_job_completion()
    assert clock.now == 10 * 3600


def test_wait_timeout_counts_from_the_pod_start(build, clock):
    pod = make_pod("p1", phase="Pending")
    clock.on_sleep = lambda: setattr(pod.status, "phase", "Running") if clock.now >= 600 else None
    dumper = build(batch=FakeBatchApi([make_job()]), core=FakeCoreApi(pods=[pod]))
    dumper.POLL_INTERVAL, dumper.WAIT_TIMEOUT = 300, 1200
    with pytest.raises(KubernetesJobException, match="still running after 1200s"):
        dumper.wait_for_job_completion()
    assert clock.now >= 600 + 1200


def test_a_crawl_over_the_wait_timeout_is_deleted_and_the_error_keeps_its_log(build, clock):
    batch = FakeBatchApi([make_job()])
    core = FakeCoreApi(pods=[make_pod("p1")], logs={"p1": "stuck on page 41"})
    delete = batch.delete_namespaced_job

    def delete_with_the_pod(*args, **kwargs):
        delete(*args, **kwargs)
        core.pods.clear()  # the pod and its log go away with the Job

    batch.delete_namespaced_job = delete_with_the_pod
    dumper = build(batch=batch, core=core)
    dumper.POLL_INTERVAL, dumper.WAIT_TIMEOUT = 60, 600
    with pytest.raises(KubernetesJobException, match="still running after 600s") as error:
        dumper.wait_for_job_completion()
    assert batch.deleted == ["ark-hub-1"]
    assert "stuck on page 41" in str(error.value)


def test_a_failed_delete_does_not_hide_the_wait_timeout(build, clock):
    batch = FakeBatchApi([make_job()])
    batch.delete_error = api_error(403, "forbidden")
    dumper = build(batch=batch, core=FakeCoreApi(pods=[make_pod("p1")]))
    dumper.POLL_INTERVAL, dumper.WAIT_TIMEOUT = 60, 600
    with pytest.raises(KubernetesJobException, match="still running after 600s"):
        dumper.wait_for_job_completion()


def test_a_kept_job_is_not_deleted_after_the_wait_timeout(build, clock):
    batch = FakeBatchApi([make_job()])
    dumper = build(batch=batch, core=FakeCoreApi(pods=[make_pod("p1")]))
    dumper.POLL_INTERVAL, dumper.WAIT_TIMEOUT, dumper.KEEP_JOB = 60, 600, True
    with pytest.raises(KubernetesJobException, match="still running after 600s"):
        dumper.wait_for_job_completion()
    assert batch.deleted == []


@pytest.mark.parametrize("keep_job", [False, True])
def test_kubernetes_stops_the_job_once_the_start_and_wait_timeouts_are_over(build, keep_job):
    """The backstop for a Hub that is down, or that may not delete the Job."""
    dumper = build()
    dumper.START_TIMEOUT, dumper.WAIT_TIMEOUT, dumper.KEEP_JOB = 100, 600, keep_job
    assert dumper._job_spec(make_pod_template().template).active_deadline_seconds == 700


def test_a_job_has_no_deadline_without_a_wait_timeout(build):
    assert build()._job_spec(make_pod_template().template).active_deadline_seconds is None


def test_a_job_does_not_retry(build):
    assert build()._job_spec(make_pod_template().template).backoff_limit == 0


def test_timeouts_come_from_the_source_url(build, monkeypatch):
    url = "k8s://in-cluster?namespace=nde&podtemplate=t&path=/d&start_timeout=120&wait_timeout=7200"
    monkeypatch.setattr(FakeDumper, "SRC_URLS", [url])
    dumper = build()
    assert (dumper.START_TIMEOUT, dumper.WAIT_TIMEOUT) == (120, 7200)


def test_timeouts_default_when_the_source_url_omits_them(build):
    dumper = build()
    assert (dumper.START_TIMEOUT, dumper.WAIT_TIMEOUT) == (900, None)


def test_parser_reads_the_optional_params():
    url = "k8s://in-cluster?namespace=n&podtemplate=t&path=/d&start_timeout=60&wait_timeout=600&keep_job=true"
    config = kubernetes_source_info_parser(url)
    assert (config["start_timeout"], config["wait_timeout"], config["keep_job"]) == (60, 600, True)


def test_parser_reads_the_memory():
    config = kubernetes_source_info_parser("k8s://in-cluster?namespace=n&podtemplate=t&path=/d&memory=4Gi")
    assert config["memory"] == "4Gi"


def test_parser_splits_the_pod_template_list():
    url = "k8s://in-cluster?namespace=n&podtemplate=own-template, shared-template&image=repo&tag=ark-1&path=/d"
    config = kubernetes_source_info_parser(url)
    assert config["podtemplate_names"] == ["own-template", "shared-template"]
    assert config["job_image"] == "repo:ark-1"


def test_parser_leaves_out_the_unset_optional_params():
    config = kubernetes_source_info_parser("k8s://in-cluster?namespace=n&podtemplate=t&path=/d")
    assert not {"memory", "keep_job", "wait_timeout", "start_timeout"} & config.keys()


def test_without_a_release_file_the_release_is_the_current_utc_time(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, produce=write_data_only)
    create_todump_list(dumper)
    age = datetime.now(timezone.utc) - dumper._release_time(dumper.release)
    assert dumper.release.endswith("Z") and timedelta(0) <= age < timedelta(minutes=1)
    assert [Path(item["local"]).name for item in dumper.to_dump] == ["data.ndjson"]


def test_a_timestamp_release_is_newer_than_the_dumped_release(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, dumped=RELEASE_1, produce=write_data_only)
    create_todump_list(dumper)
    assert len(dumper.to_dump) == 1


def test_the_release_file_is_stripped(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, produce=lambda d: write_output(d, RELEASE_1 + "\n"))
    create_todump_list(dumper)
    assert dumper.release == RELEASE_1


@pytest.mark.parametrize("content", ["", "not a date", "2026-13-45"])
def test_a_malformed_release_file_fails_naming_the_value(build, tmp_path, content):
    dumper = make_crawl_dumper(build, tmp_path, produce=lambda d: write_output(d, content))
    with pytest.raises(DumperException, match="ISO 8601") as error:
        create_todump_list(dumper)
    assert f'"{content}"' in str(error.value)


def test_a_malformed_dumped_release_fails(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, dumped="garbage", produce=lambda d: write_output(d, RELEASE_1))
    with pytest.raises(DumperException, match="garbage"):
        create_todump_list(dumper)


def test_a_subclass_can_supply_the_release(build, tmp_path):
    dumper = make_crawl_dumper(build, tmp_path, produce=write_data_only)
    dumper.get_release = lambda: "2030-01-01T00:00:00Z"
    create_todump_list(dumper)
    assert dumper.release == "2030-01-01T00:00:00Z"


@pytest.mark.parametrize("reason", ["InvalidImageName", "CreateContainerConfigError"])
def test_a_permanent_container_error_fails_at_once_and_deletes_the_job(build, clock, reason):
    batch = FakeBatchApi([make_job()])
    pod = make_pod("p1", phase="Pending", waiting=waiting_status(reason, "bad image"))
    dumper = build(batch=batch, core=FakeCoreApi(pods=[pod]))
    dumper.POLL_INTERVAL = 60
    with pytest.raises(KubernetesJobException, match="cannot start") as error:
        dumper.wait_for_job_completion()
    assert f"{reason}: bad image" in str(error.value)
    assert clock.now == 0
    assert batch.deleted == ["ark-hub-1"]


def test_an_image_pull_error_fails_once_it_outlasts_the_grace_period(build, clock):
    pod = make_pod("p1", phase="Pending", waiting=waiting_status("ImagePullBackOff"))
    batch = FakeBatchApi([make_job()])
    dumper = build(batch=batch, core=FakeCoreApi(pods=[pod]))
    dumper.POLL_INTERVAL = 60
    with pytest.raises(KubernetesJobException, match="cannot start"):
        dumper.wait_for_job_completion()
    assert clock.now == dumper.PULL_ERROR_GRACE
    assert batch.deleted == ["ark-hub-1"]


def test_an_image_pull_error_that_clears_does_not_fail_the_dump(build, clock):
    pod = make_pod("p1", phase="Pending", waiting=waiting_status("ErrImagePull"))

    def recover():
        if clock.now >= 120:
            pod.status.phase, pod.status.container_statuses = "Running", None

    clock.on_sleep = recover
    polls = [make_job()] * 4 + [make_job(condition("Complete"))]
    dumper = build(batch=FakeBatchApi(polls), core=FakeCoreApi(pods=[pod]))
    dumper.POLL_INTERVAL = 60
    dumper.wait_for_job_completion()


def test_the_pull_error_grace_period_restarts_when_the_error_clears_for_a_while(build, clock):
    pod = make_pod("p1", phase="Pending", waiting=waiting_status("ImagePullBackOff"))

    def alternate():
        reason = "ContainerCreating" if 240 <= clock.now < 300 else "ImagePullBackOff"
        pod.status.container_statuses = waiting_status(reason)

    clock.on_sleep = alternate
    dumper = build(batch=FakeBatchApi([make_job()]), core=FakeCoreApi(pods=[pod]))
    dumper.POLL_INTERVAL = 60
    with pytest.raises(KubernetesJobException, match="cannot start"):
        dumper.wait_for_job_completion()
    assert clock.now == 300 + dumper.PULL_ERROR_GRACE


@pytest.fixture
def kube_config(monkeypatch):
    """Replace the kubeconfig loaders. Each sets a host named after its context on the Configuration it gets."""

    def load_kube_config(config_file=None, context=None, client_configuration=None):
        client_configuration.host = f"https://{context}"

    def load_incluster_config(client_configuration=None):
        client_configuration.host = "https://in-cluster"

    monkeypatch.setattr(dumper_module.k8s_config, "load_kube_config", load_kube_config)
    monkeypatch.setattr(dumper_module.k8s_config, "load_incluster_config", load_incluster_config)
    connections = {"one": {"context": "one"}, "two": {"context": "two"}, "here": {"in_cluster": True}}
    config = SimpleNamespace(KUBERNETES_HOST=None, KUBERNETES_CONFIG=connections, DATA_ARCHIVE_ROOT="/archive")
    monkeypatch.setattr(dumper_module, "btconfig", config)
    return config


def unprepared_dumper(tmp_path, connection):
    class Dumper(FakeDumper):
        SRC_URLS = [f"k8s://{connection}?namespace=nde&podtemplate=t&path=/d"]

    dumper = Dumper(log_folder=str(tmp_path))
    dumper._state["logger"] = logging.getLogger(__name__)
    return dumper


def test_both_apis_share_one_client_built_on_a_private_configuration(kube_config, tmp_path):
    dumper = unprepared_dumper(tmp_path, "one")
    api_client = dumper.client.api_client
    assert dumper.core_client.api_client is api_client
    assert api_client.configuration.host == "https://one"
    assert k8s_client.Configuration.get_default_copy().host != "https://one"


def test_dumpers_on_different_connections_each_reach_their_own_cluster(kube_config, tmp_path):
    one, two = unprepared_dumper(tmp_path, "one"), unprepared_dumper(tmp_path, "two")
    one.prepare_client()
    two.prepare_client()
    # the core client of the first used to be built after the second had loaded its connection
    assert one.core_client.api_client.configuration.host == "https://one"
    assert two.core_client.api_client.configuration.host == "https://two"


def test_the_in_cluster_connection_is_loaded_the_same_way(kube_config, tmp_path):
    dumper = unprepared_dumper(tmp_path, "here")
    assert dumper.client.api_client.configuration.host == "https://in-cluster"


def test_kubernetes_host_overrides_the_connection_in_the_url(kube_config, tmp_path):
    kube_config.KUBERNETES_HOST = "two"
    dumper = unprepared_dumper(tmp_path, "one")
    assert dumper.client.api_client.configuration.host == "https://two"


def test_an_unknown_connection_is_reported(kube_config, tmp_path):
    with pytest.raises(KubernetesJobException, match='"nowhere"'):
        unprepared_dumper(tmp_path, "nowhere").prepare_client()


def test_asking_for_the_core_client_first_prepares_both(kube_config, tmp_path):
    dumper = unprepared_dumper(tmp_path, "one")
    assert dumper.core_client is not None
    assert dumper._state["client"] is not None


def test_releasing_the_clients_closes_the_connection_pool(build):
    dumper = build()
    closed = []
    dumper._state["api_client"] = SimpleNamespace(close=lambda: closed.append(True))
    dumper.release_client()
    assert closed == [True]
    assert [dumper._state[key] for key in ("client", "core_client", "api_client")] == [None, None, None]


def test_a_transient_api_error_does_not_abandon_the_crawl(build):
    batch = FakeBatchApi(
        [api_error(503, "unavailable"), ProtocolError("connection reset"), make_job(condition("Complete"))]
    )
    build(batch=batch).wait_for_job_completion()
    assert batch.calls == 3


def test_a_persistent_api_error_fails_the_dump_after_the_last_attempt(build):
    batch = FakeBatchApi([api_error(503, "unavailable")])
    with pytest.raises(KubernetesJobException, match="Kubernetes API call failed: unavailable"):
        build(batch=batch).wait_for_job_completion()
    assert batch.calls == KubernetesJobDumper.API_ATTEMPTS


@pytest.mark.parametrize("status,message", [(403, "forbidden"), (404, "jobs not found")])
def test_an_api_error_that_cannot_clear_is_not_retried(build, status, message):
    batch = FakeBatchApi([api_error(status, message), make_job(condition("Complete"))])
    with pytest.raises(KubernetesJobException, match=message):
        build(batch=batch).wait_for_job_completion()
    assert batch.calls == 1


def test_the_end_of_the_pod_output_is_logged_when_the_job_succeeds(build, caplog):
    caplog.set_level(logging.INFO)
    core = FakeCoreApi(pods=[make_pod("p1")], logs={"p1": "crawled 35 records"})
    build(batch=FakeBatchApi([make_job(condition("Complete"))]), core=core).wait_for_job_completion()
    assert "crawled 35 records" in caplog.text


def test_deleting_the_job_tolerates_a_missing_job(build):
    batch = FakeBatchApi()
    batch.delete_error = api_error(404, "not found")
    build(batch=batch)._delete_job()


def test_a_failed_delete_is_logged_and_does_not_raise(build, caplog):
    batch = FakeBatchApi()
    batch.delete_error = api_error(403, "jobs is forbidden")
    build(batch=batch)._delete_job()
    assert "jobs is forbidden" in caplog.text


def test_a_kept_job_is_not_deleted(build):
    batch = FakeBatchApi()
    dumper = build(batch=batch)
    dumper.KEEP_JOB = True
    dumper._delete_job()
    assert batch.deleted == []


@pytest.mark.parametrize(
    "name,expected",
    [("NCBI_GEO", "ncbi-geo"), ("a__b..c", "a-b-c"), ("-edge-", "edge"), ("___", "job"), ("a" * 80, "a" * 63)],
)
def test_dns_label(name, expected):
    assert KubernetesJobDumper._dns_label(name) == expected


def test_a_long_source_name_still_gives_a_valid_job_name(build):
    batch = FakeBatchApi()
    dumper = build(batch=batch, core=FakeCoreApi(template=make_pod_template()))
    dumper.src_name = "crawler_" + "x" * 90
    dumper.trigger_job()
    assert len(dumper.job_name) <= 63
    assert re.fullmatch(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?", dumper.job_name)
    assert re.search(r"-hub-\d+$", dumper.job_name)


def test_a_source_name_with_underscores_gives_valid_names_in_image_mode(build):
    batch = FakeBatchApi()
    dumper = build(batch=batch)
    dumper.src_name = "NCBI_GEO"
    dumper.POD_TEMPLATE_NAMES, dumper.JOB_IMAGE = [], "geo:1"
    dumper.trigger_job()
    assert dumper.job_name.startswith("ncbi-geo-hub-")
    assert batch.created[0].spec.template.spec.containers[0].name == "ncbi-geo"


@pytest.mark.parametrize("error", [api_error(500, "internal error"), ProtocolError("connection reset")])
def test_a_failed_log_fetch_does_not_hide_why_the_job_failed(build, error):
    core = FakeCoreApi(pods=[make_pod("p1")])
    core.log_error = error
    failed = make_job(condition("Failed", reason="BackoffLimitExceeded", message="gave up"))
    with pytest.raises(KubernetesJobException, match="gave up") as raised:
        build(batch=FakeBatchApi([failed]), core=core).wait_for_job_completion()
    assert "could not fetch pod logs" in str(raised.value)


def test_a_connection_error_on_delete_is_logged_and_does_not_raise(build, caplog):
    batch = FakeBatchApi()
    batch.delete_error = ProtocolError("connection reset")
    build(batch=batch)._delete_job()
    assert "connection reset" in caplog.text


def test_a_connection_error_on_delete_does_not_hide_why_the_pod_did_not_start(build, clock):
    batch = FakeBatchApi([make_job()])
    batch.delete_error = ProtocolError("connection reset")
    pod = make_pod("p1", phase="Pending", waiting=waiting_status("InvalidImageName"))
    with pytest.raises(KubernetesJobException, match="cannot start"):
        build(batch=batch, core=FakeCoreApi(pods=[pod])).wait_for_job_completion()


def test_the_log_tail_length_comes_from_the_class_setting(build):
    core = FakeCoreApi(pods=[make_pod("p1")])
    dumper = build(core=core)
    dumper.LOG_TAIL_LINES = 7
    dumper._tail_pod_logs()
    assert core.tail_lines == 7
    dumper._tail_pod_logs(tail_lines=3)
    assert core.tail_lines == 3


@pytest.fixture
def base_post_dump(monkeypatch):
    """BaseDumper.post_dump needs the hub database. Replace it, and let a test make it fail."""
    outcome = {"error": None}

    def post_dump(self, *args, **kwargs):
        if outcome["error"]:
            raise outcome["error"]

    monkeypatch.setattr(dumper_module.BaseDumper, "post_dump", post_dump)
    return outcome


def test_post_dump_deletes_the_job_then_releases_the_clients(build, base_post_dump):
    batch = FakeBatchApi()
    dumper = build(batch=batch)
    closed = []
    dumper._state["api_client"] = SimpleNamespace(close=lambda: closed.append(True))
    dumper.post_dump()
    assert batch.deleted == ["ark-hub-1"]
    assert closed == [True]
    assert dumper._state["client"] is None


def test_post_dump_releases_the_clients_even_when_it_fails(build, base_post_dump):
    base_post_dump["error"] = RuntimeError("sanity check failed")
    dumper = build()
    with pytest.raises(RuntimeError, match="sanity check failed"):
        dumper.post_dump()
    assert dumper._state["client"] is None


@pytest.fixture
def configurable():
    """A stand-in for KubernetesJobDumper: apply_config changes the class it is called on."""

    class Configurable(FakeDumper):
        pass

    return Configurable


def timeouts(klass, tmp_path, url_params="", **attributes):
    """Return the start and wait timeouts of a source of this dumper class."""
    attributes["SRC_URLS"] = [f"k8s://in-cluster?namespace=nde&podtemplate=t&path=/d{url_params}"]
    dumper = type("Source", (klass,), attributes)(log_folder=str(tmp_path))
    dumper.prepare_dumper_params()
    return dumper.START_TIMEOUT, dumper.WAIT_TIMEOUT


def test_the_config_replaces_the_defaults_but_not_the_values_of_a_source(configurable, tmp_path):
    assert timeouts(configurable, tmp_path) == (900, None)
    configurable.apply_config({"START_TIMEOUT": 1800, "WAIT_TIMEOUT": 7200})
    assert timeouts(configurable, tmp_path) == (1800, 7200)
    assert timeouts(configurable, tmp_path, WAIT_TIMEOUT=None) == (1800, None)
    assert timeouts(configurable, tmp_path, "&wait_timeout=60", WAIT_TIMEOUT=None) == (1800, 60)


def test_the_config_sizes_the_crawl_threads(configurable):
    configurable.apply_config({})
    assert configurable._crawl_threads._max_workers == 20
    configurable.apply_config({"MAX_PARALLEL_CRAWLS": 3})
    assert configurable._crawl_threads._max_workers == 3


def test_the_config_can_leave_crawls_without_a_limit(configurable):
    configurable.WAIT_TIMEOUT = 60
    configurable.apply_config({"WAIT_TIMEOUT": None})
    assert configurable.WAIT_TIMEOUT is None


@pytest.mark.parametrize("name", ["WAIT_TIMOUT", "wait_timeout", "KEEP_JOB", "BACKOFF_LIMIT"])
def test_a_setting_that_is_not_configurable_is_rejected(configurable, name):
    with pytest.raises(ConfigurationError, match=f'unknown setting "{name}", use one of MAX_PARALLEL_CRAWLS'):
        configurable.apply_config({name: 1})


@pytest.mark.parametrize("value", ["1800", 0, -1, 1.5, True, None])
def test_a_setting_with_a_wrong_value_is_rejected(configurable, value):
    with pytest.raises(ConfigurationError, match=f"START_TIMEOUT must be a whole number above 0, not {value!r}"):
        configurable.apply_config({"START_TIMEOUT": value})
    assert configurable.START_TIMEOUT == 900


def test_every_configurable_constant_is_described_with_its_default():
    described = dict(re.findall(r"^# - ([A-Z_]+) \((\w+)", Path(default_config.__file__).read_text(), re.M))
    assert described == {name: str(getattr(KubernetesJobDumper, name)) for name in KubernetesJobDumper.CONFIGURABLE}


def test_the_config_cannot_be_changed_from_the_hub():
    """A mistake saved there would keep the Hub from starting, and so from being corrected there."""
    setting = _parse_comments(default_config, default_config)["KUBERNETES_JOB_DUMPER_CONFIG"]
    assert setting["readonly"]
    assert "MAX_PARALLEL_CRAWLS (20)" in setting["description"]


@pytest.mark.parametrize(
    "settings,expected",
    [("{'MAX_PARALLEL_CRAWLS': 7}", "7 crawls"), ("{'MAX_CRAWLS': 7}", 'unknown setting "MAX_CRAWLS"')],
)
def test_the_config_file_of_the_hub_is_applied_when_the_hub_starts(tmp_path, settings, expected):
    folder = str(tmp_path)
    names = ("DATA_SRC_SERVER", "DATA_SRC_DATABASE", "DATA_TARGET_SERVER", "DATA_TARGET_DATABASE")
    lines = [f"{name} = 'unused'" for name in names]
    lines += [f"{name} = {folder!r}" for name in ("DATA_ARCHIVE_ROOT", "LOG_FOLDER", "RUN_DIR")]
    lines += ["DATA_HUB_DB_DATABASE = 'hub'", f"KUBERNETES_JOB_DUMPER_CONFIG = {settings}"]
    lines += [f"HUB_DB_BACKEND = {{'module': 'biothings.utils.sqlite3', 'sqlite_db_folder': {folder!r}}}"]
    (tmp_path / "config.py").write_text("\n".join(lines))
    code = (
        "from biothings.hub.dataload.dumper import KubernetesJobDumper as K\n"
        "print(K._crawl_threads._max_workers, 'crawls')"
    )
    env = {**os.environ, "PYTHONPATH": str(Path(default_config.__file__).parents[2])}
    env.pop("HUB_CONFIG", None)
    hub = subprocess.run([sys.executable, "-c", code], cwd=folder, env=env, capture_output=True, text=True, timeout=60)
    assert expected in hub.stdout + hub.stderr

"""S3 change detection and per-file HTTP validators saved by the Hub."""

import asyncio
import logging
import os
import pickle
from email.utils import formatdate
from types import SimpleNamespace
from unittest.mock import Mock

import mongomock
import pytest
import requests

from biothings.hub.dataload import dumper as dumper_module
from biothings.hub.dataload.dumper import BaseDumper, DumperException, HTTPDumper, LastModifiedHTTPDumper

REMOTE = "https://example.s3.amazonaws.com/data.gz"
ETAG = '"49deea57c5b9d36fad9429d2fb761a78-2"'


def http_response(url=REMOTE, etag=ETAG, headers=None, status=200):
    response = requests.Response()
    response.url = url
    response.status_code = status
    response.headers.update(headers or {})
    if etag is not None:
        response.headers["ETag"] = etag
    response._content = b"downloaded data"
    response._content_consumed = True
    return response


@pytest.fixture
def http_dumper(tmp_path):
    instance = LastModifiedHTTPDumper(src_name="example", src_root_folder=str(tmp_path))
    instance.release = "v1"
    localfile = tmp_path / "v1" / "data.gz"
    localfile.parent.mkdir()
    localfile.write_bytes(b"downloaded data")
    instance.src_doc = {
        "_id": "example",
        "download": {"release": "v1", "data_folder": str(localfile.parent), "status": "success"},
    }
    collection = mongomock.MongoClient().hubdb.src_dump
    collection.insert_one(instance.src_doc)
    instance.src_dump = SimpleNamespace(
        find_one=collection.find_one,
        update_one=collection.update_one,
        save=lambda doc: collection.replace_one({"_id": doc["_id"]}, doc, upsert=True),
    )
    instance.client = Mock(spec=requests.Session)
    instance.logger = logging.getLogger(__name__)
    instance.prepared = True
    return instance, localfile


@pytest.mark.parametrize(
    "url,headers,expected",
    [
        (REMOTE, {}, True),
        ("https://s3.amazonaws.com/example/data.gz", {}, True),
        ("https://example.s3.us-west-2.amazonaws.com/data.gz", {}, True),
        ("https://example.s3-us-west-2.amazonaws.com/data.gz", {}, True),
        ("https://example.s3.dualstack.us-west-2.amazonaws.com/data.gz", {}, True),
        ("https://example.s3.cn-north-1.amazonaws.com.cn/data.gz", {}, True),
        ("https://example.org/data.gz", {"Server": "AmazonS3"}, True),
        ("https://example.org/data.gz", {"x-amz-server-side-encryption": "AES256"}, True),
        ("https://example.org/data.gz", {"x-amz-expiration": "expiry-date=..."}, True),
        ("https://example.org/data.gz", {"x-amz-request-id": "id", "x-amz-id-2": "id2"}, True),
        ("https://example.cloudfront.net/data.gz", {"x-amz-cf-id": "cdn-id"}, False),
        ("https://example.org/data.gz", {"x-amz-request-id": "id"}, False),
        ("https://s3.amazonaws.com.example.org/data.gz", {}, False),
        ("https://example.org/data.gz?source=s3.amazonaws.com", {}, False),
        ("https://ec2.us-west-2.amazonaws.com/data.gz", {}, False),
        ("https://example.org/data.gz", {}, False),
    ],
)
def test_recognize_s3_responses(url, headers, expected):
    assert HTTPDumper()._is_s3_response(http_response(url=url, headers=headers)) is expected


@pytest.mark.parametrize(
    "url,saved_etag,remote_etag,modified_offset,expected",
    [
        (REMOTE, ETAG, ETAG, 86400, False),  # ETag overrides a newer timestamp.
        (REMOTE, ETAG, '"changed"', -86400, True),
        (REMOTE, None, ETAG, -86400, True),  # Establish a baseline for existing files.
        (REMOTE, 'W/"old"', ETAG, -86400, True),
        (REMOTE, ETAG, 'W/"weak"', -86400, False),  # Weak/missing tags use Last-Modified.
        (REMOTE, ETAG, None, 86400, True),
        (REMOTE, ETAG, None, -86400, False),
        ("https://example.org/data.gz", ETAG, ETAG, 86400, True),
        ("https://example.org/data.gz", ETAG, '"changed"', -86400, False),
        (REMOTE, ETAG, ETAG, None, False),  # S3 comparison doesn't require Last-Modified.
        ("https://example.org/data.gz", ETAG, ETAG, None, True),
    ],
)
def test_remote_is_better(http_dumper, url, saved_etag, remote_etag, modified_offset, expected):
    instance, localfile = http_dumper
    if saved_etag is not None:
        instance._store_download_metadata(url, localfile, http_response(url=url, etag=saved_etag))
    headers = {}
    if modified_offset is not None:
        headers["Last-Modified"] = formatdate(localfile.stat().st_mtime + modified_offset, usegmt=True)
    instance.client.head.return_value = http_response(url=url, etag=remote_etag, headers=headers)
    assert instance.remote_is_better(url, localfile) is expected


def test_head_method_not_allowed_falls_back_to_get(http_dumper):
    instance, localfile = http_dumper
    instance.client.head.return_value = http_response(status=405)
    assert instance.remote_is_better(REMOTE, localfile) is True


@pytest.mark.parametrize("status", [201, 404, 429, 503])
def test_unexpected_head_status_fails_the_check(http_dumper, status):
    instance, localfile = http_dumper
    instance._store_download_metadata(REMOTE, localfile, http_response())
    instance.client.head.return_value = http_response(status=status)
    with pytest.raises(DumperException, match=f"HTTP {status}") as error:
        instance.remote_is_better(REMOTE, localfile)
    assert REMOTE in str(error.value)


def test_changed_url_or_local_file_invalidates_saved_etag(http_dumper):
    instance, localfile = http_dumper
    instance._store_download_metadata(REMOTE, localfile, http_response())
    assert instance._get_saved_etag(REMOTE, localfile) == ETAG
    assert instance._get_saved_etag(REMOTE + "?version=2", localfile) is None
    instance.client.head.return_value = http_response()
    localfile.write_bytes(b"locally changed")
    assert instance.remote_is_better(REMOTE, localfile) is True
    localfile.unlink()
    assert instance._get_saved_etag(REMOTE, localfile) is None
    assert instance.remote_is_better(REMOTE, localfile) is True
    assert instance.remote_is_better(REMOTE, None) is True


@pytest.mark.asyncio
async def test_save_get_etag_in_parent_and_reload_next_run(http_dumper, monkeypatch):
    instance, localfile = http_dumper
    instance._store_download_metadata(REMOTE, localfile, http_response())
    instance.client.head.return_value = http_response(etag='"head-version"')
    assert instance.remote_is_better(REMOTE, localfile) is True
    assert instance._get_saved_etag(REMOTE, localfile) == ETAG  # HEAD hasn't changed the baseline.
    instance.register_status("downloading", transient=True)

    # The object can change between HEAD and GET. Only the completed GET's tag
    # crosses the worker-result boundary and becomes the new baseline.
    instance.client.get.return_value = http_response(etag='"get-version"')
    result = instance.download(REMOTE, localfile)
    job = asyncio.get_running_loop().create_future()
    job.set_result(pickle.loads(pickle.dumps(result)))
    instance.post_download = Mock()
    await instance._download_done(job, REMOTE, localfile, None)
    instance.post_download.assert_called_once_with(REMOTE, localfile)
    assert instance.src_dump.find_one({"_id": "example"})["download"]["files"][0]["etag"] == '"get-version"'
    instance.register_status("success")

    next_run = LastModifiedHTTPDumper(src_name="example", src_root_folder=instance.src_root_folder)
    monkeypatch.setattr(dumper_module, "get_src_dump", lambda: instance.src_dump)
    next_run.prepare_src_dump()
    next_run.client = Mock(spec=requests.Session)
    next_run.client.head.return_value = http_response(etag='"get-version"')
    assert next_run._check_remote_file(REMOTE, localfile) == (False, '"get-version"')


@pytest.mark.asyncio
async def test_failed_download_does_not_save_a_new_etag(http_dumper):
    instance, localfile = http_dumper
    instance._store_download_metadata(REMOTE, localfile, http_response())
    before = instance.src_dump.find_one({"_id": "example"})

    def interrupted_stream(chunk_size):
        yield b"partial"
        raise requests.ConnectionError("interrupted")

    response = http_response(etag='"incomplete"')
    response.iter_content = interrupted_stream
    instance.client.get.return_value = response

    async def download():
        return instance.download(REMOTE, localfile)

    with pytest.raises(requests.ConnectionError, match="interrupted"):
        await instance._download_done(download(), REMOTE, localfile, None)
    assert instance.src_dump.find_one({"_id": "example"}) == before
    instance.client.head.return_value = http_response()
    assert instance.remote_is_better(REMOTE, localfile) is True


@pytest.mark.parametrize("replacement_etag", [None, '"new"', 'W/"weak"'])
def test_replacement_invalidates_previous_url_and_stores_all_http_tags(http_dumper, replacement_etag):
    instance, localfile = http_dumper
    instance._store_download_metadata(REMOTE, localfile, http_response())
    replacement_url = "https://example.org/data.gz"
    instance._store_download_metadata(
        replacement_url, localfile, http_response(url=replacement_url, etag=replacement_etag)
    )
    assert instance._get_saved_etag(REMOTE, localfile) is None
    assert instance._get_saved_etag(replacement_url, localfile) == replacement_etag
    files = instance.src_dump.find_one({"_id": "example"})["download"]["files"]
    assert len(files) == (0 if replacement_etag is None else 1)


def test_individual_files_survive_status_updates_but_not_a_folder_change(http_dumper):
    instance, localfile = http_dumper
    second_file = localfile.with_name("second.gz")
    second_file.write_bytes(b"second")
    instance._store_download_metadata(REMOTE, localfile, http_response())
    instance._store_download_metadata(REMOTE + "?second", second_file, http_response(etag='"second"'))
    instance.register_status("success")
    assert instance._get_saved_etag(REMOTE, localfile) == ETAG
    assert instance._get_saved_etag(REMOTE + "?second", second_file) == '"second"'
    instance.release = "v2"
    instance.register_status("downloading", transient=True)
    assert "files" not in instance.src_doc["download"]
    assert "files" not in instance.src_dump.find_one({"_id": "example"})["download"]


@pytest.mark.asyncio
async def test_content_disposition_metadata_uses_actual_local_path(http_dumper):
    instance, localfile = http_dumper
    instance.client.get.return_value = http_response(
        headers={"Content-Disposition": 'attachment; filename="actual.gz"'}
    )
    job = asyncio.get_running_loop().create_future()
    job.set_result(pickle.loads(pickle.dumps(instance.download(REMOTE, localfile))))
    await instance._download_done(job, REMOTE, localfile, None)
    actual_file = localfile.with_name("actual.gz")
    assert actual_file.read_bytes() == b"downloaded data"
    assert instance._get_saved_etag(REMOTE, actual_file) == ETAG
    assert instance._get_saved_etag(REMOTE, localfile) is None


@pytest.mark.parametrize("result", [None, "custom download result"])
@pytest.mark.parametrize("dumper_class", [BaseDumper, HTTPDumper])
@pytest.mark.asyncio
async def test_existing_download_hooks_accept_non_http_results(result, dumper_class):
    instance = dumper_class()
    instance.post_download = Mock()
    job = asyncio.get_running_loop().create_future()
    job.set_result(result)
    await instance._download_done(job, "remote", "local", None)
    instance.post_download.assert_called_once_with("remote", "local")


@pytest.mark.asyncio
async def test_metadata_saved_before_custom_post_download_changes_file(http_dumper):
    instance, localfile = http_dumper

    def post_download(remote, local):
        assert instance.src_dump.find_one({"_id": "example"})["download"]["files"][0]["etag"] == ETAG
        localfile.unlink()

    instance.post_download = post_download
    job = asyncio.get_running_loop().create_future()
    job.set_result(http_response())
    await instance._download_done(job, REMOTE, localfile, None)
    assert not localfile.exists()


@pytest.mark.asyncio
async def test_metadata_failure_releases_download_slot(http_dumper):
    instance, localfile = http_dumper
    instance.src_dump.update_one = Mock(side_effect=RuntimeError("metadata write failed"))
    instance.post_download = Mock()
    job = asyncio.get_running_loop().create_future()
    job.set_result(http_response())
    semaphore = asyncio.Semaphore(1)
    await semaphore.acquire()
    with pytest.raises(RuntimeError, match="metadata write failed"):
        await instance._download_done(job, REMOTE, localfile, semaphore)
    assert not semaphore.locked()
    instance.post_download.assert_not_called()


@pytest.mark.parametrize(
    "release,remote_better,should_download", [("v1", False, False), ("v1", True, True), ("v2", False, True)]
)
def test_http_planner_accepts_boolean_override(http_dumper, monkeypatch, release, remote_better, should_download):
    instance, localfile = http_dumper
    monkeypatch.setattr(LastModifiedHTTPDumper, "SRC_URLS", [REMOTE])
    instance.set_release = Mock()
    instance.remote_is_better = Mock(return_value=remote_better)
    instance.release = release

    instance.create_todump_list()

    instance.remote_is_better.assert_called_once_with(REMOTE, str(localfile))
    assert bool(instance.to_dump) is should_download


@pytest.mark.parametrize(
    "release,force,should_download,should_copy",
    [
        ("v1", False, False, False),
        ("v1", True, True, False),
        ("v2", False, False, True),
        ("v0", False, False, True),
        ("v2", True, True, False),
    ],
)
def test_plan_for_matching_etag(http_dumper, monkeypatch, release, force, should_download, should_copy):
    instance, localfile = http_dumper
    instance._store_download_metadata(REMOTE, localfile, http_response())
    instance.client.head.return_value = http_response()
    monkeypatch.setattr(LastModifiedHTTPDumper, "SRC_URLS", [REMOTE])
    instance.set_release = Mock()
    instance.release = release
    instance.create_todump_list(force=force)
    destination = os.path.join(instance.new_data_folder, "data.gz")
    assert instance.to_dump == ([{"remote": REMOTE, "local": destination}] if should_download else [])
    copied_files = [(todo["source"], todo["local"], todo["etag"]) for todo in instance.to_copy]
    assert copied_files == ([(str(localfile), destination, ETAG)] if should_copy else [])


class ThreadJobManager:
    async def defer_to_thread(self, pinfo, func):
        return asyncio.create_task(asyncio.to_thread(func))

    defer_to_process = defer_to_thread


@pytest.mark.parametrize(
    "archive,has_changed_file,check_only",
    [(True, False, False), (True, True, False), (False, False, False), (True, False, True)],
    ids=["copy-only", "mixed", "reuse-in-place", "check-only"],
)
@pytest.mark.asyncio
async def test_dump_reuses_verified_files(http_dumper, monkeypatch, archive, has_changed_file, check_only):
    instance, localfile = http_dumper
    if not archive:
        instance.archive = False
        latest = localfile.parent.rename(localfile.parent.with_name("latest"))
        localfile = latest / localfile.name
        instance.src_doc["download"]["data_folder"] = str(latest)
        instance.src_dump.save(instance.src_doc)
    instance._store_download_metadata(REMOTE, localfile, http_response())
    urls = [REMOTE]
    changed_url = "https://example.s3.amazonaws.com/changed.gz"
    changed_etag = '"new-version"'
    if has_changed_file:
        urls.append(changed_url)
        changed_localfile = localfile.with_name("changed.gz")
        changed_localfile.write_bytes(b"old version")
        instance._store_download_metadata(changed_url, changed_localfile, http_response(url=changed_url))
    monkeypatch.setattr(LastModifiedHTTPDumper, "SRC_URLS", urls)

    def response_for(url, **kwargs):
        return http_response(url=url, etag=ETAG if url == REMOTE else changed_etag)

    instance.client.head.side_effect = response_for
    instance.client.get.side_effect = response_for
    instance.release_client = Mock()
    instance.release = "v2"
    instance.set_release = Mock()
    queue_upload = Mock()
    monkeypatch.setattr(dumper_module, "set_pending_to_upload", queue_upload)
    destination = localfile.parent.parent / ("v2" if archive else "latest") / localfile.name

    def verify_post_dump(**kwargs):
        assert destination.read_bytes() == localfile.read_bytes()
        assert instance._get_saved_etag(REMOTE, destination) == ETAG
        if has_changed_file:
            downloaded = destination.with_name("changed.gz")
            assert downloaded.read_bytes() == b"downloaded data"
            assert instance._get_saved_etag(changed_url, downloaded) == changed_etag

    instance.post_dump = Mock(side_effect=verify_post_dump)
    result = await instance.dump(job_manager=ThreadJobManager(), check_only=check_only)
    saved = instance.src_dump.find_one({"_id": "example"})["download"]
    if check_only:
        assert result == "v2"
        assert saved["release"] == "v1"
        assert not destination.exists()
        instance.client.get.assert_not_called()
        instance.post_dump.assert_not_called()
        queue_upload.assert_not_called()
        return

    assert saved["release"] == "v2"
    assert saved["status"] == "success"
    assert saved["data_folder"] == str(destination.parent)
    assert instance.to_copy == []
    if archive:
        assert not os.path.samefile(localfile, destination)
    if has_changed_file:
        instance.client.get.assert_called_once_with(changed_url, stream=True, headers={})
        assert changed_localfile.read_bytes() == b"old version"
    else:
        instance.client.get.assert_not_called()
    instance.post_dump.assert_called_once()
    queue_upload.assert_called_once_with("example")


def test_failed_copy_leaves_existing_destination_intact(http_dumper, monkeypatch):
    instance, localfile = http_dumper
    destination = localfile.parent.parent / "v2" / localfile.name
    destination.parent.mkdir()
    destination.write_bytes(b"existing file")

    def interrupted_copy(source, temporary_path):
        temporary_path.write_bytes(b"partial copy")
        raise OSError("copy interrupted")

    monkeypatch.setattr(dumper_module.shutil, "copy2", interrupted_copy)
    with pytest.raises(OSError, match="copy interrupted"):
        instance._copy_file(localfile, destination)

    assert destination.read_bytes() == b"existing file"
    assert list(destination.parent.iterdir()) == [destination]

"""
Tests for FTPDumper downloads, including parallel ones on free-threaded workers, where the
downloads run in threads sharing the dumper instead of in processes with a copy of it each.
"""

import asyncio
import ftplib
import logging
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import pytest

import biothings.hub.dataload.dumper as dumper_module
import biothings.utils.manager as manager_module
from biothings.hub.dataload.dumper import FTPDumper, LastModifiedFTPDumper
from biothings.utils.manager import JobManager

REMOTE_MDTM = "20261201051900"
CWD_DIR = "/pub/fake/CURRENT"


class FakeFTP:
    """
    Stands in for ftplib.FTP. Like a real control connection, it carries one transfer at a
    time: a second RETR while one is in progress gets "450 RETR: data transfer in progress",
    as ftp.ncbi.nlm.nih.gov answers.
    """

    connections = []
    # when set (a threading.Barrier), transfers wait for each other, so they overlap
    overlap = None

    def __init__(self, host, timeout=None):
        self.host = host
        self.timeout = timeout
        self.logged_in = False
        self.cwd_dir = None
        self.retrieved = []
        self.transferring = False
        self.closed = False
        self.file = object()  # FTPDumper.need_prepare() looks at it
        self.lock = threading.Lock()
        FakeFTP.connections.append(self)

    def login(self, user="", passwd=""):
        self.logged_in = True

    def cwd(self, path):
        self.cwd_dir = path

    def retrbinary(self, cmd, callback, blocksize=8192, rest=None):
        remote = cmd.split(" ", 1)[1]
        with self.lock:
            if self.closed:
                raise OSError("connection closed")
            if self.transferring:
                raise ftplib.error_temp("450 RETR: data transfer in progress")
            self.transferring = True
        try:
            if remote == "missing.gz":
                raise ftplib.error_perm("550 %s: No such file or directory" % remote)
            if FakeFTP.overlap:
                FakeFTP.overlap.wait(timeout=5)
            callback(("content of %s" % remote).encode())
            self.retrieved.append(remote)
        finally:
            self.transferring = False
        return "226 Transfer complete"

    def sendcmd(self, cmd):
        if self.closed:
            raise OSError("connection closed")
        if cmd.startswith("MDTM "):
            return "213 " + REMOTE_MDTM
        return "200 OK"

    def close(self):
        self.closed = True


@pytest.fixture
def fake_ftp(monkeypatch):
    FakeFTP.connections = []
    FakeFTP.overlap = None
    monkeypatch.setattr(dumper_module, "FTP", FakeFTP)
    yield FakeFTP
    FakeFTP.overlap = None


class FakeFTPDumper(FTPDumper):
    SRC_NAME = "fake_ftp"
    FTP_HOST = "ftp.example.org"
    CWD_DIR = CWD_DIR
    MAX_PARALLEL_DUMP = 2


def make_dumper(klass=FakeFTPDumper):
    dumper = klass()
    # a plain logger, so the dumper doesn't need the hub DB for its own
    dumper._state["logger"] = logging.getLogger("test_ftp_dumper")
    return dumper


def remote_mtime():
    return int(time.mktime(datetime.strptime(REMOTE_MDTM, "%Y%m%d%H%M%S").timetuple()))


def downloading_connections():
    return [conn for conn in FakeFTP.connections if conn.retrieved]


@pytest.mark.asyncio
async def test_parallel_downloads_on_free_threaded_workers(monkeypatch, tmp_path, fake_ftp):
    """
    With free-threaded workers, do_dump()'s parallel downloads (MAX_PARALLEL_DUMP) run in
    threads sharing the dumper: each must use an FTP connection of its own. Sharing one
    failed MyChem's pubchem dumps with "450 RETR: data transfer in progress".
    """
    monkeypatch.setattr(manager_module.config, "HUB_FREE_THREADED_WORKERS", True, raising=False)
    monkeypatch.setattr(sys, "_is_gil_enabled", lambda: False, raising=False)
    monkeypatch.setattr(manager_module.config, "RUN_DIR", str(tmp_path), raising=False)
    fake_ftp.overlap = threading.Barrier(2)
    job_manager = JobManager(asyncio.get_running_loop(), num_workers=2)
    remotes = ["Compound_000000001_000500000.xml.gz", "Compound_000000001_000500000.xml.gz.md5"]
    try:
        assert isinstance(job_manager.process_queue, ThreadPoolExecutor)
        dumper = make_dumper()
        dumper.to_dump = [{"remote": remote, "local": str(tmp_path / "latest" / remote)} for remote in remotes]
        await dumper.do_dump(job_manager=job_manager)
    finally:
        job_manager.process_queue.shutdown(wait=False)
        job_manager.thread_queue.shutdown(wait=False)

    for remote in remotes:
        local = tmp_path / "latest" / remote
        assert local.read_bytes() == ("content of %s" % remote).encode()
        assert int(os.stat(local).st_mtime) == remote_mtime()
    connections = downloading_connections()
    assert sorted(remote for conn in connections for remote in conn.retrieved) == sorted(remotes)
    assert len(connections) == 2, "each download should use a connection of its own"
    assert all(conn.closed for conn in FakeFTP.connections)


def test_download_uses_own_connection_set_up_by_prepare_client(tmp_path, fake_ftp):
    """
    download() leaves self.client alone (used for checks, maybe by another thread), and its own
    connection is still set up by prepare_client(), so a subclass's settings apply to it.
    """

    class KeepaliveDumper(FakeFTPDumper):
        def prepare_client(self):
            super().prepare_client()
            self.client.keepalive = True

    dumper = make_dumper(KeepaliveDumper)
    check_client = dumper.client  # prepared on first access
    local = tmp_path / "data.gz"
    assert dumper.download("data.gz", str(local)) == "213"

    assert local.read_bytes() == b"content of data.gz"
    assert int(os.stat(local).st_mtime) == remote_mtime()
    assert dumper.client is check_client
    assert not check_client.closed and not check_client.retrieved
    (download_conn,) = downloading_connections()
    assert download_conn is not check_client
    assert download_conn.logged_in and download_conn.cwd_dir == CWD_DIR
    assert download_conn.keepalive
    assert download_conn.closed


def test_failed_download_closes_its_connection(tmp_path, fake_ftp):
    dumper = make_dumper()
    with pytest.raises(ftplib.error_perm):
        dumper.download("missing.gz", str(tmp_path / "missing.gz"))
    assert len(FakeFTP.connections) == 1
    assert FakeFTP.connections[0].closed
    assert dumper._state["client"] is None


def test_last_modified_ftp_dumper_download_opens_one_connection(tmp_path, fake_ftp, monkeypatch):
    """LastModifiedFTPDumper.download() doesn't leave a connection behind."""

    class FakeLastModifiedDumper(LastModifiedFTPDumper):
        SRC_NAME = "fake_lastmodified_ftp"
        SRC_URLS = ["ftp://ftp.example.org/pub/fake/CURRENT/data.gz"]

    # the per-URL FTPDumper it creates needs a logger, without the hub DB
    monkeypatch.setattr(FTPDumper, "logger", logging.getLogger("test_ftp_dumper"))
    dumper = FakeLastModifiedDumper()
    local = tmp_path / "data.gz"
    dumper.download(FakeLastModifiedDumper.SRC_URLS[0], str(local))

    assert local.read_bytes() == b"content of data.gz"
    (conn,) = FakeFTP.connections
    assert conn.host == "ftp.example.org" and conn.cwd_dir == "/pub/fake/CURRENT"
    assert conn.retrieved == ["data.gz"] and conn.closed

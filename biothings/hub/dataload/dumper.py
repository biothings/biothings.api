import asyncio
import concurrent.futures
import email.utils
import inspect
import json
import multiprocessing
import os
import os.path
import pprint
import re
import shutil
import stat
import subprocess
import time
from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
from email.message import Message
from ftplib import FTP
from functools import partial
from pathlib import Path
from typing import Any, Callable, Dict, Generator, Iterable, List, Optional, Tuple, Union
from urllib import parse as urlparse

from biothings.utils import serializer

try:
    import docker
    from docker.errors import ImageNotFound, NotFound, NullResource

    docker_avail = True
except ImportError:
    docker_avail = False

try:
    from kubernetes import client as k8s_client, config as k8s_config
    from kubernetes.client.rest import ApiException as K8sApiException
    from urllib3.exceptions import HTTPError as UrllibHTTPError

    kubernetes_avail = True
except ImportError:
    kubernetes_avail = False

import requests

from biothings import config as btconfig
from biothings.hub import DUMPER_CATEGORY, UPLOADER_CATEGORY, renderer as job_renderer
from biothings.hub.dataload.manager import BaseSourceManager, wait_for_sources
from biothings.hub.dataload.uploader import set_pending_to_upload
from biothings.hub.manager import ResourceError
from biothings.utils.common import first_exception, open_anyfile, rmdashfr, timesofar, untarall
from biothings.utils.configuration import ConfigurationError
from biothings.utils.hub_db import get_src_dump
from biothings.utils.loggers import get_logger
from biothings.utils.parsers import docker_source_info_parser, kubernetes_source_info_parser

logging = btconfig.logger


class DumperException(Exception):
    pass


class DockerContainerException(Exception):
    pass


class KubernetesJobException(Exception):
    pass


class BaseDumper:
    # override in subclass accordingly
    SRC_NAME = None
    SRC_ROOT_FOLDER = None  # source folder (without version/dates)

    # Should an upload be triggered after dump ?
    AUTO_UPLOAD = True

    # attribute used to generate data folder path suffix
    # by default, it uses self.release value, which is typically set in self.set_release method
    SUFFIX_ATTR = "release"

    # Max parallel downloads (None = no limit).
    MAX_PARALLEL_DUMP = None
    # waiting time between download (0.0 = no waiting)
    SLEEP_BETWEEN_DOWNLOAD = 0.0

    # keep all release (True) or keep only the latest ?
    ARCHIVE = True

    SCHEDULE = None  # crontab format schedule, if None, won't be scheduled

    DISABLED = False  # True to disable this dumper class

    to_check = []  # list of files to check after dump

    def __init__(self, src_name=None, src_root_folder=None, log_folder=None, archive=None):
        # unpickable attrs, grouped
        self.init_state()
        self.src_name = src_name or self.SRC_NAME
        self.src_root_folder = src_root_folder or self.SRC_ROOT_FOLDER
        self.log_folder = log_folder or btconfig.LOG_FOLDER
        self.archive = archive or self.ARCHIVE
        self.to_dump = []
        self.to_delete: List[Union[str, bytes, os.PathLike]] = (
            []
        )  # populate with list of relative path of files to delete
        self.to_check: List[Tuple[Union[str, bytes, os.PathLike], int]] = (
            self.__class__.to_check
        )  # populate with list of relative path of files and minnumber of filelines to check
        self.release = None
        self.t0 = time.time()
        self.logfile = None
        self.prev_data_folder = None
        self.timestamp = time.strftime("%Y%m%d")
        self.prepared = False
        self.steps = ["dump", "post"]

    def init_state(self):
        self._state = {
            "client": None,
            "src_dump": None,
            "logger": None,
            "src_doc": None,
        }

    # specific setters for attrs that can't be pickled
    # note: we can't use a generic __setattr__ as it collides
    # (infinite recursion) with __getattr__, and we can't use
    # __getattr__ as well as @x.setter required @property(x) to
    # be defined. We'll be explicit there...
    @property
    def client(self):
        if not self._state["client"]:
            try:
                self.prepare_client()
            except Exception as e:
                # if accessed but not ready, then just ignore and return invalid value for a client
                logging.exception("Can't prepare client: %s" % e)
                return None
        return self._state["client"]

    @property
    def src_dump(self):
        if not self._state["src_dump"]:
            self.prepare()
        return self._state["src_dump"]

    @property
    def logger(self):
        if not self._state["logger"]:
            self.prepare()
        return self._state["logger"]

    @property
    def src_doc(self):
        # this one is pickable but it's a lazy load
        # (based on non-pickable src_dump)
        if not self._state["src_doc"]:
            self.prepare()
        return self._state["src_doc"]

    @client.setter
    def client(self, value):
        self._state["client"] = value

    @src_dump.setter
    def src_dump(self, value):
        self._state["src_dump"] = value

    @logger.setter
    def logger(self, value):
        self._state["logger"] = value

    @src_doc.setter
    def src_doc(self, value):
        self._state["src_doc"] = value

    def create_todump_list(self, force=False, **kwargs):
        """Fill self.to_dump list with dict("remote":remote_path,"local":local_path)
        elements. This is the todo list for the dumper. It's a good place to
        check whether needs to be downloaded. If 'force' is True though, all files
        will be considered for download"""
        raise NotImplementedError("Define in subclass")

    def prepare_client(self):
        """do initialization to make the client ready to dump files"""
        raise NotImplementedError("Define in subclass")

    def need_prepare(self):
        """check whether some prepare step should executed
        before running dump"""

    def release_client(self):
        """Do whatever necessary (like closing network connection)
        to "release" the client"""
        raise NotImplementedError("Define in subclass")

    def remote_is_better(self, remotefile, localfile):
        """Compared to local file, check if remote file is worth downloading.
        (like either bigger or newer for instance)"""
        raise NotImplementedError("Define in subclass")

    def download(self, remotefile, localfile):
        """
        Download "remotefile' to local location defined by 'localfile'
        Return relevant information about remotefile (depends on the actual client)
        """
        raise NotImplementedError("Define in subclass")

    def post_download(self, remotefile, localfile):
        """Placeholder to add a custom process once a file is downloaded.
        This is a good place to check file's integrity. Optional"""
        pass

    def post_dump_delete_files(self):
        """
        Delete files after dump

        Invoke this method in post_dump to synchronously delete
        the list of paths stored in `self.to_delete`, in order.

        Non-recursive. If directories need to be removed, build the list such that
        files residing in the directory are removed first and then the directory.
        (Hint: see `os.walk(dir, topdown=False)`)
        """
        base_dir: str = os.path.realpath(self.new_data_folder)
        self.logger.debug("Only delete files under %s", base_dir)
        # assume this path is good
        for rel_file_name in self.to_delete:
            delete_path = os.path.realpath(os.path.join(base_dir, rel_file_name))  # figure out the full path
            self.logger.debug("%s is %s", rel_file_name, delete_path)
            common_path = os.path.commonpath((base_dir, delete_path))
            self.logger.debug("Calculated common prefix path: %s", common_path)
            if common_path != base_dir or delete_path == base_dir:
                raise RuntimeError("Attempting to delete something outside the download " "directory")
            try:
                s = os.stat(delete_path)
                self.logger.debug("stat(%s): %s", delete_path, s)
            except FileNotFoundError:
                self.logger.warning("Cannot delete %s (%s), does not exist", rel_file_name, delete_path)
                continue
            # there is a race condition but the effects are limited
            if stat.S_ISREG(s.st_mode):
                self.logger.info("Deleting regular file %s (%s)", rel_file_name, delete_path)
                try:
                    os.unlink(delete_path)
                except Exception as e:
                    self.logger.exception("Failed to delete regular file")
                    raise e
            elif stat.S_ISDIR(s.st_mode):
                self.logger.info("Deleting directory %s (%s)", rel_file_name, delete_path)
                try:
                    os.rmdir(delete_path)
                except Exception as e:
                    self.logger.exception("Failed to delete directory")
                    raise e
            else:
                raise RuntimeError(
                    f"{rel_file_name} ({delete_path}) is not " "a regular file or directory, cannot delete"
                )
        self.to_delete = []  # reset the list in case

    def post_dump_sanity_check(self):
        """
        Checks the state of the
        resource after it has been dumped. Optional.
        """
        base_dir: str = os.path.realpath(self.new_data_folder)
        self.logger.debug("Only check files under %s", base_dir)
        # assume this path is good
        for rel_file in self.to_check:
            rel_file_name = rel_file[0]  # relative path
            check_number = rel_file[1]  # number of lines or number files in directory
            check_path = os.path.realpath(os.path.join(base_dir, rel_file_name))
            self.logger.debug("%s is %s", rel_file_name, check_path)
            common_path = os.path.commonpath((base_dir, check_path))
            self.logger.debug("Calculated common prefix path: %s", common_path)
            if common_path != base_dir:
                raise RuntimeError("Attempting to check something outside the download " "directory")
            try:
                s = os.stat(check_path)
                self.logger.debug("stat(%s): %s", check_path, s)
            except FileNotFoundError:
                self.logger.warning("Cannot check %s (%s), does not exist", rel_file_name, check_path)
                continue
            if stat.S_ISREG(s.st_mode):
                self.logger.info("Checking regular file %s (%s)", rel_file_name, check_path)
                with open_anyfile(check_path) as f:
                    lines = sum(1 for _ in f)
                    self.logger.debug(
                        "File %s has %d lines. Checking minimum requirement of %d lines",
                        rel_file_name,
                        lines,
                        check_number,
                    )
                    if lines < check_number:
                        self.logger.error(
                            "File %s has less than %d lines",
                            rel_file_name,
                            check_number,
                        )
                        raise RuntimeError(f"File {rel_file_name} has less than {check_number} lines")
            elif stat.S_ISDIR(s.st_mode):
                self.logger.info("Checking directory %s (%s)", rel_file_name, check_path)
                try:
                    dir_files = os.listdir(check_path)
                    dir_length = len(dir_files)
                    self.logger.debug(
                        "Directory %s has %d files. Checking minimum requirement of %d files",
                        rel_file_name,
                        dir_length,
                        check_number,
                    )
                    if dir_length < check_number:
                        self.logger.error(
                            "Directory %s has less than %d files",
                            rel_file_name,
                            check_number,
                        )
                        raise RuntimeError(f"Directory {rel_file_name} has less than {check_number} files")
                except Exception as e:
                    self.logger.exception("Failed to check directory")
                    raise e
            else:
                raise RuntimeError(
                    f"{rel_file_name} ({check_path}) is not " "a regular file or directory, cannot check"
                )

    def post_dump(self, *args, **kwargs):
        """
        Placeholder to add a custom process once the whole resource
        has been dumped. Optional.
        """
        self.post_dump_sanity_check()

    def setup_log(self):
        log_folder = os.path.join(btconfig.LOG_FOLDER, "dataload") if btconfig.LOG_FOLDER else None
        self.logger, self.logfile = get_logger("dump_%s" % self.src_name, log_folder=log_folder)

    def prepare(self):
        if self.prepared:
            return
        self.prepare_src_dump()
        self.setup_log()
        self.prepared = True

    def __getstate__(self):
        """
        Blank _state and the prepared flag for pickling.

        do_dump() defers download() to a worker process, which pickles self, and
        _state holds an unpicklable mongo client. The worker rebuilds what it needs
        on first use through the lazy properties, which only run while prepared is
        False.
        """
        state = self.__dict__.copy()
        state["_state"] = dict.fromkeys(self._state)
        state["prepared"] = False
        return state

    def prepare_src_dump(self):
        # Mongo side
        self.src_dump = get_src_dump()
        self.src_doc = self.src_dump.find_one({"_id": self.src_name}) or {}

    def register_status(self, status, transient=False, dry_run=False, **extra):
        src_doc = deepcopy(self.src_doc)
        try:
            # if status is "failed" and depending on where it failed,
            # we may not be able to get the new_data_folder (if dumper didn't reach
            # the release information for instance). Default to current if failing
            data_folder = self.new_data_folder
        except DumperException:
            data_folder = self.current_data_folder
        release = getattr(self, self.__class__.SUFFIX_ATTR)
        if release is None:
            # it has not been set by the dumper before while exploring
            # remote site. maybe we're just running post step ?
            # back-compatibility; use "release" at root level if not found under "download"
            release = src_doc.get("download", {}).get("release") or src_doc.get("release")
            self.logger.error("No release set, assuming: data_folder: %s, release: %s" % (data_folder, release))
        # make sure to remove old "release" field to get back on track
        for field in ["release", "data_folder"]:
            if src_doc.get(field):
                self.logger.warning("Found '%s'='%s' at root level, convert to new format" % (field, src_doc[field]))
                src_doc.pop(field)

        current_download_info = {
            "_id": self.src_name,
            "download": {
                "release": release,
                "data_folder": data_folder,
                "logfile": self.logfile,
                "started_at": datetime.now().astimezone(),
                "status": status,
            },
        }
        # Update last success download time.
        if status == "success":
            # If current status is success, we will get the current's started_at
            last_success = current_download_info["download"]["started_at"]
        else:
            # If failed, we will get the last_success from the last download instead.
            last_download_info = src_doc.setdefault("download", {})
            last_success = last_download_info.get("last_success", None)
            if not last_success and last_download_info.get("status") == "success":
                # If last_success from the last download doesn't exist or is None, and last
                # download's status is success, the last download's started_at will be used.
                last_success = last_download_info.get("started_at")
        if last_success:
            current_download_info["download"]["last_success"] = last_success

        src_doc.update(current_download_info)

        # only register time when it's a final state
        if transient:
            src_doc["download"]["pid"] = os.getpid()
        else:
            src_doc["download"]["time"] = timesofar(self.t0)
        if "download" in extra:
            src_doc["download"].update(extra["download"])
        else:
            src_doc.update(extra)

        # when dry run, we should not change the src_doc, and src_dump
        if not dry_run:
            self.src_doc = deepcopy(src_doc)
            self.src_dump.save(src_doc)

    async def dump(self, steps=None, force=False, job_manager=None, check_only=False, **kwargs):
        """
        Dump (ie. download) resource as needed
        this should be called after instance creation
        'force' argument will force dump, passing this to
        create_todump_list() method.
        """
        # signature says it's optional but for now it's not...
        assert job_manager
        # check what to do
        self.steps = steps or self.steps
        if isinstance(self.steps, str):
            self.steps = [self.steps]
        strargs = "[steps=%s]" % ",".join(self.steps)
        try:
            if "dump" in self.steps:
                pinfo = self.get_pinfo()
                pinfo["step"] = "check"
                # if last download failed (or was interrupted), we want to force the dump again
                try:
                    if self.src_doc["download"]["status"] in ["failed", "downloading"]:
                        self.logger.info("Forcing dump because previous failed (so let's try again)")
                        force = True
                except (AttributeError, KeyError):
                    # no src_doc or no download info
                    pass
                if inspect.iscoroutinefunction(self.create_todump_list):
                    await self.create_todump_list(force=force, job_manager=job_manager, **kwargs)
                else:
                    # checking for a new release can take a while (eg. HTTP requests to a slow
                    # server), run it in a thread so the hub (API, websocket...) isn't blocked meanwhile.
                    # Right away, as before: only downloading waits (eg. for the source's upload to end)
                    check_pinfo = {key: value for key, value in pinfo.items() if key != "__predicates__"}
                    check_pinfo.update(step="check", __skip_check__=True)
                    job = await job_manager.defer_to_thread(
                        check_pinfo, partial(self.create_todump_list, force=force, **kwargs)
                    )
                    await job
                # make sure we release (disconnect) client so we don't keep an open
                # connection for nothing (the client used for checks isn't shared with downloads,
                # which prepare their own client, in the process they run in)
                self.release_client()
                if self.to_dump:
                    if check_only:
                        self.logger.info(
                            "New release available, '%s', %s file(s) to download" % (self.release, len(self.to_dump)),
                            extra={"notify": True},
                        )
                        return self.release
                    # mark the download starts
                    self.register_status("downloading", transient=True)
                    await self.do_dump(job_manager=job_manager)
                else:
                    # if nothing to dump, don't do post process
                    self.logger.debug("Nothing to dump", extra={"notify": True})
                    return "Nothing to dump"
            if "post" in self.steps:
                pinfo = self.get_pinfo()
                pinfo["step"] = "post_dump"
                # for some reason (like maintaining object's state between pickling).
                # we can't use process there. Need to use thread to maintain that state without
                # building an unmaintainable monster
                job = await job_manager.defer_to_thread(pinfo, partial(self.post_dump, job_manager=job_manager))
                await job
                # set it to success at the very end
                self.register_status("success")
                if self.__class__.AUTO_UPLOAD:
                    set_pending_to_upload(self.src_name)
                self.logger.info("success %s" % strargs, extra={"notify": True})
        except (KeyboardInterrupt, Exception) as e:
            self.logger.error("Error while dumping source: %s" % e)
            import traceback

            self.logger.error(traceback.format_exc())
            self.register_status("failed", download={"err": str(e), "tb": traceback.format_exc()})
            self.logger.error("failed %s: %s" % (strargs, e), extra={"notify": True})
            raise
        finally:
            if self.client:
                self.release_client()

    def mark_success(self, dry_run=True):
        """
        Mark the datasource as successful dumped.
        It's useful in case the datasource is unstable, and need to be manually downloaded.
        """
        self.register_status("success", dry_run=dry_run)
        self.logger.info("Done!")
        result = {
            "_id": self.src_doc["_id"],
            "download": self.src_doc["download"],
        }
        return result

    def get_predicates(self):
        """
        Return a list of predicates (functions returning true/false, as in math logic)
        which instructs/dictates if job manager should start a job (process/thread)
        """

        def no_corresponding_uploader_running(job_manager):
            """
            Don't download data if the associated uploader is running
            """
            return (
                len(
                    [
                        j
                        for j in job_manager.jobs.values()
                        if j["source"].split(".")[0] == self.src_name and j["category"] == UPLOADER_CATEGORY
                    ]
                )
                == 0
            )

        return [no_corresponding_uploader_running]

    def get_pinfo(self):
        """
        Return dict containing information about the current process
        (used to report in the hub)
        """
        pinfo = {
            "category": DUMPER_CATEGORY,
            "source": self.src_name,
            "step": None,
            "description": None,
        }
        preds = self.get_predicates()
        if preds:
            pinfo["__predicates__"] = preds
        return pinfo

    @property
    def new_data_folder(self):
        """
        Generate a new data folder path using src_root_folder and
        specified suffix attribute. Also sync current (aka previous) data
        folder previously registeted in database.

        This method typically has to be called in create_todump_list()
        when the dumper actually knows some information about the resource,
        like the actual release.
        """
        if self.archive:
            if getattr(self, self.__class__.SUFFIX_ATTR) is None:  # defined but not set
                # if step is "post" only, it means we didn't even check a new version and we
                # want to run "post" step on current version again
                if self.steps == ["post"]:
                    return (
                        self.current_data_folder
                    )  # FIXME: this causes a recursive error as current_data_folder calls new_data_folder too in some cases
                else:
                    raise DumperException(
                        "Can't generate new data folder, attribute used for suffix (%s) isn't set"
                        % self.__class__.SUFFIX_ATTR
                    )
            suffix = getattr(self, self.__class__.SUFFIX_ATTR)
            return os.path.join(self.src_root_folder, suffix)
        else:
            return os.path.join(self.src_root_folder, "latest")

    @property
    def current_data_folder(self):
        try:
            return self.src_doc.get("download", {}).get("data_folder") or self.new_data_folder
        except DumperException:
            # exception raised from new_data_folder generation, we give up
            return None

    @property
    def current_release(self):
        return self.src_doc.get("download", {}).get("release")

    async def _download_done(self, job, remote, local, max_dump):
        try:
            await job
        except Exception as e:
            self.logger.exception("Error downloading '%s': %s", remote, e)
            raise
        finally:
            if max_dump:
                # release even on failure, so remaining downloads aren't stuck
                max_dump.release()
        self.post_download(remote, local)

    async def do_dump(self, job_manager=None):
        self.logger.info("%d file(s) to download" % len(self.to_dump))
        # should downloads be throttled ?
        max_dump = self.__class__.MAX_PARALLEL_DUMP and asyncio.Semaphore(self.__class__.MAX_PARALLEL_DUMP)
        courtesy_wait = self.__class__.SLEEP_BETWEEN_DOWNLOAD
        try:
            # TaskGroup raises errors as soon as we get them, cancelling the
            # submission loop and remaining downloads:
            # 1. it prevents from launching things for nothing
            # 2. if we gathered errors at the end of the loop *and* if we
            #    had more errors than the queue size, we'd get stuck
            async with asyncio.TaskGroup() as tg:
                for todo in self.to_dump:
                    remote = todo["remote"]
                    local = todo["local"]
                    pinfo = self.get_pinfo()
                    pinfo["step"] = "dump"
                    pinfo["description"] = remote
                    if max_dump:
                        await max_dump.acquire()
                    if courtesy_wait:
                        await asyncio.sleep(courtesy_wait)
                    job = await job_manager.defer_to_process(pinfo, partial(self.download, remote, local))
                    tg.create_task(self._download_done(job, remote, local, max_dump))
        except* Exception as eg:
            raise first_exception(eg) from eg
        self.logger.info("%s successfully downloaded" % self.SRC_NAME)
        self.to_dump = []

    def prepare_local_folders(self, localfile: Union[str, Path]):
        localdir = os.path.dirname(localfile)
        if not os.path.exists(localdir):
            try:
                os.makedirs(localdir)
            except FileExistsError:
                # ignore, might exist now (parallelization occuring...)
                pass


class AssistedDumper:
    """
    Dumper class definition built for the manifest-based
    dumpers. Built entirely through the MetaDumper metaclass
    dumper type.
    """

    DATA_PLUGIN_FOLDER = None


class FTPDumper(BaseDumper):
    FTP_HOST = ""
    CWD_DIR = ""
    FTP_USER = ""
    FTP_PASSWD = ""
    FTP_TIMEOUT = 10 * 60.0  # we want dumper to timout if necessary
    BLOCK_SIZE: Optional[int] = None  # default is still kept at 8KB

    # TODO: should we add a __del__ to make sure to close ftp connection ?
    # ftplib has a context __enter__, but we don't use it that way ("with ...")

    def _get_optimal_buffer_size(self) -> int:
        if self.BLOCK_SIZE is not None:
            return self.BLOCK_SIZE
        # else:
        known_optimal_sizes = {
            "ftp.ncbi.nlm.nih.gov": 33554432,
            # see https://ftp.ncbi.nlm.nih.gov/README.ftp for reason
            # add new ones above
            "DEFAULT": 8192,
        }
        normalized_host = self.FTP_HOST.lower()
        if normalized_host in known_optimal_sizes:
            return known_optimal_sizes[normalized_host]
        else:
            return known_optimal_sizes["DEFAULT"]

    def prepare_client(self):
        # FTP side
        self.client = FTP(self.FTP_HOST, timeout=self.FTP_TIMEOUT)
        self.client.login(self.FTP_USER, self.FTP_PASSWD)
        if self.CWD_DIR:
            self.client.cwd(self.CWD_DIR)

    def need_prepare(self):
        return not self.client or (self.client and not self.client.file)

    def release_client(self):
        assert self.client
        self.client.close()
        self.client = None

    def new_download_client(self):
        """
        Open an FTP connection for one download, set up by prepare_client() (so a subclass's
        settings, eg. keepalive, apply), without touching self.client.

        With free-threaded workers (HUB_FREE_THREADED_WORKERS), do_dump() runs parallel
        downloads (MAX_PARALLEL_DUMP) in threads sharing this dumper, and an FTP control
        connection carries one transfer at a time: sharing self.client failed them with
        "450 RETR: data transfer in progress", and the failing one then closed the connection
        under the others. Worker processes get a copy of the dumper each, with no client
        (released after the checks), so they already opened a connection per download.
        """
        dumper = object.__new__(type(self))
        dumper.__dict__.update(self.__dict__)
        # a state of its own for the client, sharing the rest (logger, src_dump...)
        dumper._state = dict(self._state, client=None)
        dumper.prepare_client()
        return dumper._state["client"]

    def download(self, remotefile, localfile):
        self.prepare_local_folders(localfile)
        self.logger.debug("Downloading '%s' as '%s'" % (remotefile, localfile))
        block_size = self._get_optimal_buffer_size()
        client = self.new_download_client()
        try:
            with open(localfile, "wb") as out_f:
                client.retrbinary(cmd="RETR %s" % remotefile, callback=out_f.write, blocksize=block_size)
            # set the mtime to match remote ftp server
            response = client.sendcmd("MDTM " + remotefile)
            code, lastmodified = response.split()
            # an example: 'last-modified': '20121128150000'
            lastmodified = time.mktime(datetime.strptime(lastmodified, "%Y%m%d%H%M%S").timetuple())
            os.utime(localfile, (lastmodified, lastmodified))
            return code
        except Exception as e:
            self.logger.error("Error while downloading %s: %s" % (remotefile, e))
            raise
        finally:
            client.close()

    def remote_is_better(self, remotefile, localfile):
        """'remotefile' is relative path from current working dir (CWD_DIR),
        'localfile' is absolute path"""
        try:
            res = os.stat(localfile)
        except FileNotFoundError:
            # no local file, remote is always better
            return True
        local_lastmodified = int(res.st_mtime)
        self.logger.info("Getting modification time for '%s'" % remotefile)
        response = self.client.sendcmd("MDTM " + remotefile)
        code, remote_lastmodified = response.split()
        remote_lastmodified = int(time.mktime(datetime.strptime(remote_lastmodified, "%Y%m%d%H%M%S").timetuple()))

        if remote_lastmodified > local_lastmodified:
            self.logger.debug(
                "Remote file '%s' is newer (remote: %s, local: %s)"
                % (remotefile, remote_lastmodified, local_lastmodified)
            )
            return True
        local_size = res.st_size
        self.client.sendcmd("TYPE I")
        response = self.client.sendcmd("SIZE " + remotefile)
        code, remote_size = map(int, response.split())
        if remote_size > local_size:
            self.logger.debug(
                "Remote file '%s' is bigger (remote: %s, local: %s)" % (remotefile, remote_size, local_size)
            )
            return True
        self.logger.debug("'%s' is up-to-date, no need to download" % remotefile)
        return False


class LastModifiedBaseDumper(BaseDumper):
    """
    Use SRC_URLS as a list of URLs to download and
    implement create_todump_list() according to that list.
    Shoud be used in parallel with a dumper talking the
    actual underlying protocol
    """

    SRC_URLS = []  # must be overridden in subclass

    def set_release(self):
        """
        Set self.release attribute as the last-modified datetime found in
        the last SRC_URLs element (so releae is the datetime of the last file
        to download)
        """
        raise NotImplementedError("Implement me in sub-class")

    def create_todump_list(self, force=False):
        assert isinstance(self.__class__.SRC_URLS, List), "SRC_URLS should be a list"
        assert self.__class__.SRC_URLS, "SRC_URLS list is empty"
        self.set_release()  # so we can generate new_data_folder
        for src_url in self.__class__.SRC_URLS:
            filename = os.path.basename(src_url)
            new_localfile = os.path.join(self.new_data_folder, filename)
            try:
                current_localfile = os.path.join(self.current_data_folder, filename)
            except TypeError:
                # current data folder doesn't even exist
                current_localfile = new_localfile

            remote_better = self.remote_is_better(src_url, current_localfile)
            if force or current_localfile is None or remote_better:
                new_localfile = os.path.join(self.new_data_folder, filename)
                self.to_dump.append({"remote": src_url, "local": new_localfile})


class LastModifiedFTPDumper(LastModifiedBaseDumper):
    """
    SRC_URLS containing a list of URLs pointing to files to download,
    use FTP's MDTM command to check whether files should be downloaded
    The release is generated from the last file's MDTM in SRC_URLS, and
    formatted according to RELEASE_FORMAT.
    See also LastModifiedHTTPDumper, working the same way but for HTTP
    protocol.
    Note: this dumper is a wrapper over FTPDumper, one URL will give
    one FTPDumper instance.
    """

    RELEASE_FORMAT = "%Y-%m-%d"

    def prepare_client(self):
        pass

    def release_client(self):
        pass

    def get_client_for_url(self, url, prepare=True):
        """
        An FTPDumper for url's host and folder, with a connection when prepare is True (its
        download() opens a connection of its own, so download() here doesn't prepare one)
        """
        split = urlparse.urlsplit(url)
        klass = type(
            "dynftpdumper",
            (FTPDumper,),
            {
                "FTP_HOST": split.hostname,
                "CWD_DIR": "/".join(split.path.split("/")[:-1]),
                "FTP_USER": split.username or "",
                "FTP_PASSWD": split.password or "",
                "SRC_NAME": self.__class__.SRC_NAME,
                "SRC_ROOT_FOLDER": self.__class__.SRC_ROOT_FOLDER,
            },
        )
        ftpdumper = klass()
        if prepare:
            ftpdumper.prepare_client()
        return ftpdumper

    def get_remote_file(self, url):
        split = urlparse.urlsplit(url)
        remotef = split.path.split("/")[-1]
        return remotef

    def set_release(self):
        url = self.__class__.SRC_URLS[-1]
        ftpdumper = self.get_client_for_url(url)
        remotefile = self.get_remote_file(url)
        response = ftpdumper.client.sendcmd("MDTM " + remotefile)
        code, lastmodified = response.split()
        lastmodified = time.mktime(datetime.strptime(lastmodified, "%Y%m%d%H%M%S").timetuple())
        dt = datetime.fromtimestamp(lastmodified)
        self.release = dt.strftime(self.__class__.RELEASE_FORMAT)
        ftpdumper.release_client()

    def remote_is_better(self, urlremotefile, localfile):
        ftpdumper = self.get_client_for_url(urlremotefile)
        remotefile = self.get_remote_file(urlremotefile)
        isitbetter = ftpdumper.remote_is_better(remotefile, localfile)
        ftpdumper.release_client()
        return isitbetter

    def download(self, urlremotefile, localfile, headers={}):  # noqa: B006
        ftpdumper = self.get_client_for_url(urlremotefile, prepare=False)
        remotefile = self.get_remote_file(urlremotefile)
        return ftpdumper.download(remotefile, localfile)


class HTTPDumper(BaseDumper):
    """
    Dumper using HTTP protocol and "requests" library
    """

    VERIFY_CERT: bool = True
    IGNORE_HTTP_CODE: List[int] = []  # list of HTTP code to ignore in case on non-200 response
    RESOLVE_FILENAME: bool = False  # global trigger to get filenames from headers

    def prepare_client(self) -> None:
        self.client = requests.Session()
        self.client.verify = self.__class__.VERIFY_CERT

    def need_prepare(self) -> bool:
        """
        Have to access the underlying state dictionary because
        accessing the `client` class property while instantiate
        a requests.Session session instance automatically

        If we access the client that way this method will always return
        False as we immediately generated a new requests.Session
        """
        client_state = self._state.get("client", None)
        return not client_state

    def release_client(self) -> None:
        self.client.close()
        self.client = None

    def remote_is_better(self, remotefile: str, localfile: Union[str, Path]) -> bool:
        """
        Determine if remote is better

        Override if necessary.
        """
        return True

    def download(
        self, remoteurl: str, localfile: Union[str, Path], headers: Dict = {}
    ) -> requests.models.Response:  # noqa: B006
        """
        Handles downloading of remote files over HTTP to the local file system
        """
        self.prepare_local_folders(localfile)
        response = self.client.get(remoteurl, stream=True, headers=headers)
        if not response.status_code == 200:
            if response.status_code in self.__class__.IGNORE_HTTP_CODE:
                self.logger.info("Remote URL %s gave http code %s, ignored", remoteurl, response.status_code)
                return None
            else:
                dumper_download_error = (
                    f"Error while downloading '{remoteurl}' "
                    f"(status: {response.status_code}, reason: {response.reason})",
                )
                raise DumperException(dumper_download_error)

        # note: this has to explicit, either on a global (class) level or per file to dump
        if self.__class__.RESOLVE_FILENAME and response.headers.get("content-disposition"):

            # Potential structures for this header
            # https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Content-Disposition
            # Content-Disposition: inline
            # Content-Disposition: attachment
            # Content-Disposition: attachment; filename="file name.jpg"
            # Content-Disposition: attachment; filename*=UTF-8''file%20name.jpg
            #
            # python structure we want: (('attachment', ''), {'filename': 'file.txt'})
            email_message = Message()
            email_message["content-type"] = response.headers["content-disposition"]
            content_disposition_filename = email_message.get_param("filename", failobj=None)
            if content_disposition_filename is not None:
                local_directory = Path(localfile).absolute().resolve().parent
                localfile = str(local_directory.joinpath(content_disposition_filename))  # localfile is an absolute path

        self.logger.debug("Downloading '%s' as '%s'", remoteurl, localfile)

        with open(localfile, "wb") as file_handle:
            for chunk in response.iter_content(chunk_size=512 * 1024):
                if chunk:
                    file_handle.write(chunk)
        return response


class LastModifiedHTTPDumper(HTTPDumper, LastModifiedBaseDumper):
    """
    Given a list of URLs, check Last-Modified header to see
    whether the file should be downloaded. Sub-class should only have
    to declare SRC_URLS. Optionally, another field name can be used instead
    of Last-Modified, but date format must follow RFC 2616. If that header
    doesn't exist, it will always download the data (bypass)
    The release is generated from the last file's Last-Modified in SRC_URLS, and
    formatted according to RELEASE_FORMAT.
    """

    LAST_MODIFIED = "Last-Modified"
    ETAG = "ETag"
    RELEASE_FORMAT = "%Y-%m-%d"
    RESOLVE_FILENAME = True  # resolve by default as this dumper is called

    # with a list of URLs only, without any information
    # about the local filename to store data in

    def remote_is_better(self, remotefile, localfile) -> bool:
        res = self.client.head(remotefile, allow_redirects=True)
        if self.__class__.LAST_MODIFIED not in res.headers:
            self.logger.warning(
                "Header '%s' doesn't exist, defaulting to re-downloading the remote data ..."
                % self.__class__.LAST_MODIFIED
            )
            return True
        # In accordance with RFC 7231
        # The reason we are not using strptime is that it's locale sensitive
        # and changing locale and then changing it back is not thread safe.
        dt_tuple = email.utils.parsedate(res.headers[self.LAST_MODIFIED])
        # this utility function supports more malformed data so using this one
        if dt_tuple[5] == 60:
            _ = List(dt_tuple)
            _[5] = 59
            dt_tuple = tuple(_)
        # deal with potential leap second as defined in the RFC, good enough solution
        dt = datetime(*dt_tuple[:6], tzinfo=timezone.utc)  # HTTP-date is always in UTC
        remote_lastmodified = dt.timestamp()
        try:
            res = os.stat(localfile)
            local_lastmodified = int(res.st_mtime)
        except (FileNotFoundError, TypeError):
            return True  # doesn't even exist, need to dump
        if remote_lastmodified > local_lastmodified:
            self.logger.debug(
                "Remote file '%s' is newer (remote: %s, local: %s)"
                % (remotefile, remote_lastmodified, local_lastmodified)
            )
            return True
        else:
            return False

    def set_release(self):
        url = self.__class__.SRC_URLS[-1]
        res = self.client.head(url, allow_redirects=True)
        for _ in self.__class__.LAST_MODIFIED:
            try:
                remote_dt = datetime.strptime(res.headers[self.__class__.LAST_MODIFIED], "%a, %d %b %Y %H:%M:%S GMT")
                # also set release attr
                self.release = remote_dt.strftime(self.__class__.RELEASE_FORMAT)
            except KeyError:
                # Use entity tag (ETag) as version number. Remove weak ETag prefix.
                # Nginx marks an ETag as weak whenever a response body has been modified (including compression with gzip).
                # See: https://stackoverflow.com/questions/55305687/how-to-address-weak-etags-conversion-by-nginx-on-gzip-compression
                etag = res.headers[self.__class__.ETAG]
                if etag.startswith("W/"):
                    etag = etag[2:]
                self.release = etag.replace('"', "")


class WgetDumper(BaseDumper):
    def create_todump_list(self, force=False, **kwargs):
        """Fill self.to_dump list with dict("remote":remote_path,"local":local_path)
        elements. This is the todo list for the dumper. It's a good place to
        check whether needs to be downloaded. If 'force' is True though, all files
        will be considered for download"""
        raise NotImplementedError("Define in subclass")

    def prepare_client(self):
        """Check if 'wget' executable exists"""
        result = subprocess.run(["type", "wget"], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if result.returncode != 0:
            raise DumperException("Can't find wget executable")

    def need_prepare(self):
        return False

    def release_client(self):
        pass

    def remote_is_better(self, remotefile, localfile):
        return True

    def download(self, remoteurl, localfile):
        self.prepare_local_folders(localfile)
        cmdline = ["wget", remoteurl, "-O", localfile]
        result = subprocess.run(cmdline)
        if result.returncode == 0:
            self.logger.info("Success.")
        else:
            self.logger.error(f"Failed with return code ({result.returncode}).")

    def prepare_local_folders(self, localfile: Union[str, Path]):
        # Ensure the directory for the local file exists
        os.makedirs(os.path.dirname(localfile), exist_ok=True)


class FilesystemDumper(BaseDumper):
    """
    This dumpers works locally and copy (or move) files to datasource folder
    """

    FS_OP = "cp"  # or 'mv' if file needs to be delete from original folder,

    # or 'ln' is a symlink should be created

    def prepare_client(self):
        """Check if 'cp' and 'mv' executable exists..."""
        for cmd in ["cp", "mv", "ln"]:
            ret = os.system("type %s 2>&1 > /dev/null" % cmd)
            if not ret == 0:
                raise DumperException("Can't find '%s' executable" % cmd)

    def need_prepare(self):
        return False

    def release_client(self):
        pass

    def remote_is_better(self, remotefile, localfile):
        res = os.stat(remotefile)
        remote_lastmodified = int(res.st_mtime)
        res = os.stat(localfile)
        local_lastmodified = int(res.st_mtime)
        if remote_lastmodified > local_lastmodified:
            return True
        else:
            return False

    def download(self, remotefile, localfile):
        self.prepare_local_folders(localfile)
        if self.__class__.FS_OP == "ln":
            cmdline = "rm -f %s && ln -s %s %s" % (localfile, remotefile, localfile)
        else:
            cmdline = "%s -f %s %s" % (self.__class__.FS_OP, remotefile, localfile)
        return_code = os.system(cmdline)
        if return_code == 0:
            self.logger.info("Success.")
        else:
            self.logger.error("Failed with return code (%s)." % return_code)


class DummyDumper(BaseDumper):
    """DummyDumper will do nothing...
    (useful for datasources that can't be downloaded anymore
    but still need to be integrated, ie. fill src_dump, etc...)
    """

    def __init__(self, *args, **kwargs):
        # make sure we don't create empty directory each time it's launched
        # so create a non-archiving dumper
        super().__init__(archive=False, *args, **kwargs)
        self.release = ""

    def prepare_client(self):
        self.logger.info("Dummy dumper, will do nothing")
        pass

    async def dump(self, force=False, job_manager=None, *args, **kwargs):
        self.logger.debug("Dummy dumper, nothing to download...")
        self.prepare_local_folders(os.path.join(self.new_data_folder, "dummy_file"))
        # this is the only interesting thing happening here
        pinfo = self.get_pinfo()
        pinfo["step"] = "post_dump"
        job = await job_manager.defer_to_thread(pinfo, partial(self.post_dump, job_manager=job_manager))
        await job
        self.logger.info("Registering success")
        self.register_status("success")
        if self.__class__.AUTO_UPLOAD:
            set_pending_to_upload(self.src_name)
        self.logger.info("success", extra={"notify": True})


class ManualDumper(BaseDumper):
    """
    This dumper will assist user to dump a resource. It will usually expect the files
    to be downloaded first (sometimes there's no easy way to automate this process).
    Once downloaded, a call to dump() will make sure everything is fine in terms of
    files and metadata
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # overide @property, it'll be set manually in this case (ie. not dynamically generated)
        # because it's a manual dumper and user specifies data folder path explicitely
        # (and see below)
        self._new_data_folder = None

    @property
    def new_data_folder(self):
        return self._new_data_folder

    @new_data_folder.setter
    def new_data_folder(self, value):
        self._new_data_folder = value

    def prepare(self):
        self.setup_log()
        if self.prepared:
            return
        self.prepare_src_dump()
        self.prepared = True

    def prepare_client(self):
        self.logger.info("Manual dumper, assuming data will be downloaded manually")

    async def dump(self, path, release=None, force=False, job_manager=None, **kwargs):
        if os.path.isabs(path):
            self.new_data_folder = path
        elif path:
            self.new_data_folder = os.path.join(self.src_root_folder, path)
        else:
            self.new_data_folder = self.src_root_folder
        if release is None:
            # take latest path part, usually it's the release
            self.release = os.path.basename(self.new_data_folder)
        else:
            self.release = release
        # sanity check
        if not os.path.exists(self.new_data_folder):
            raise DumperException("Can't find folder '%s' (did you download data first ?)" % self.new_data_folder)
        if not os.listdir(self.new_data_folder):
            raise DumperException("Directory '%s' is empty (did you download data first ?)" % self.new_data_folder)

        pinfo = self.get_pinfo()
        pinfo["step"] = "post_dump"
        strargs = "[path=%s,release=%s]" % (self.new_data_folder, self.release)
        job = await job_manager.defer_to_thread(pinfo, partial(self.post_dump, job_manager=job_manager))
        await job
        # ok, good to go
        self.register_status("success")
        if self.__class__.AUTO_UPLOAD:
            set_pending_to_upload(self.src_name)
        self.logger.info("success %s" % strargs, extra={"notify": True})
        self.logger.info("Manually dumped resource (data_folder: '%s')" % self.new_data_folder)


class GoogleDriveDumper(HTTPDumper):
    def prepare_client(self):
        # FIXME: this is not very useful...
        super().prepare_client()

    def remote_is_better(self, remotefile, localfile):
        return True

    def get_document_id(self, url):
        pr = urlparse.urlparse(url)
        if "drive.google.com/open" in url or "docs.google.com/uc" in url:
            q = urlparse.parse_qs(pr.query)
            doc_id = q.get("id")
            if not doc_id:
                raise DumperException("Can't extract document ID from URL '%s'" % url)
            return doc_id.pop()
        elif "drive.google.com/file" in url:
            frags = pr.path.split("/")
            ends = ["view", "edit"]
            if frags[-1] in ends:
                doc_id = frags[-2]
                return doc_id
            else:
                raise DumperException("URL '%s' doesn't end with %s, can't extract document ID" % (url, ends))

        raise DumperException("Don't know how to extract document ID from URL '%s'" % url)

    def download(self, remoteurl, localfile):
        """
        remoteurl is a google drive link containing a document ID, such as:
            - https://drive.google.com/open?id=<1234567890ABCDEF>
            - https://drive.google.com/file/d/<1234567890ABCDEF>/view

        It can also be just a document ID
        """
        try:
            from bs4 import BeautifulSoup
        except ImportError:
            raise ImportError('"BeautifulSoup4" is required for GoogleDriveDumper class: pip install beautifulsoup4')
        self.prepare_local_folders(localfile)
        if remoteurl.startswith("http"):
            doc_id = self.get_document_id(remoteurl)
        else:
            doc_id = remoteurl
        self.logger.info("Found document ID: %s" % doc_id)
        # first pass: get download URL with "confirm" code
        dl_url = "https://docs.google.com/uc?id=%s" % doc_id
        res = requests.get(dl_url)
        html = BeautifulSoup(res.text, "html.parser")
        link = html.find("a", {"id": "uc-download-link"})
        if not link:
            raise DumperException("Can't find a download link from '%s': %s" % (dl_url, html))
        href = link.get("href")
        # now build the final GET request, using cookies to simulate browser
        return super().download(
            "https://docs.google.com" + href,
            localfile,
            headers={"cookie": res.headers["set-cookie"]},
        )


class GitDumper(BaseDumper):
    """
    Git dumper gets data from a git repo. Repo is stored in SRC_ROOT_FOLDER
    (without versioning) and then versions/releases are fetched in
    SRC_ROOT_FOLDER/<release>
    """

    GIT_REPO_URL = None
    DEFAULT_BRANCH = None

    def _get_remote_default_branch(self) -> Optional[bytes]:
        # expect bytes to work when invoking commands via subprocess
        # git doesn't really care about the encoding of refnames, it only
        # seems to be limited by the underlying filesystem
        # (don't count on the above statement, it's just an educated guess)
        cmd = ["git", "ls-remote", "--symref", self.GIT_REPO_URL, "HEAD"]
        try:
            # set locale to C so the output may have more reliable format
            result = subprocess.run(cmd, stdout=subprocess.PIPE, timeout=5, check=True, env={"LC_ALL": "C"})  # nosec
            r = re.compile(rb"^ref:\s+refs\/heads\/(.*)\s+HEAD$", flags=re.MULTILINE)
            m = r.match(result.stdout)
            if m is not None:
                return m[1]
        except (TimeoutError, subprocess.CalledProcessError):
            pass
        return None

    def _get_remote_branches(self) -> List[bytes]:
        cmd = ["git", "ls-remote", "--heads", self.GIT_REPO_URL]
        ret = []
        try:
            # set locale to C so the output may have more reliable format
            result = subprocess.run(cmd, stdout=subprocess.PIPE, timeout=5, check=True, env={"LC_ALL": "C"})  # nosec
            # user controls the URL anyways, and we don't use a shell
            # so it is safe
            r = re.compile(rb"^[0-9a-f]{40}\s+refs\/heads\/(.*)$", flags=re.MULTILINE)
            for m in re.findall(r, result.stdout):
                ret.append(m)
        except (TimeoutError, subprocess.CalledProcessError):
            pass
        return ret

    def _get_default_branch(self) -> Union[bytes, str]:
        # pylint: disable=bare-except
        # TODO: check TODO in _pull regarding original exclusive use of
        #  class variable
        # Case 1, default is explicitly set
        if self.DEFAULT_BRANCH is not None:
            return self.DEFAULT_BRANCH
        try:
            # Case 2, remote HEAD exists
            branch = self._get_remote_default_branch()
            if branch is not None:
                return branch
            # Case 3, 'main' exists but not 'master'
            branches = self._get_remote_branches()
            if b"main" in branches and b"master" not in branches:
                return "main"
        except:  # nosec  # noqa
            # fallback anything goes wrong
            pass
        # Case 4, use 'master' for compatibility reasons
        return "master"

    def _clone(self, repourl, localdir):
        self.logger.info("git clone '%s' into '%s'" % (repourl, localdir))
        subprocess.check_call(["git", "clone", repourl, localdir])

    def _pull(self, localdir, commit):
        # fetch+merge
        self.logger.info("git pull data (commit %s) into '%s'" % (commit, localdir))
        old = os.path.abspath(os.curdir)
        try:
            os.chdir(localdir)
            # discard changes, we don't want to activate a conflit resolution session...
            cmd = ["git", "reset", "--hard", "HEAD"]
            subprocess.check_call(cmd)
            # then fetch latest code (local repo, not applied to code base yet)
            cmd = ["git", "fetch", "--all"]
            subprocess.check_call(cmd)
            if commit != "HEAD":
                # first get the latest code from repo
                # (if a newly created branch is avail in remote, we can't check it out)
                self.logger.info("git checkout to commit %s" % commit)
                cmd = ["git", "checkout", commit]
                subprocess.check_call(cmd)
            else:
                # if we were on a detached branch (due to specific commit checkout)
                # we need to make sure to go back to master (re-attach)
                # TODO: figure out why it was originally using the class
                #  variable exclusively. Changed to prefer instance varaibles.
                branch = self._get_default_branch()
                cmd = ["git", "checkout", branch]
                subprocess.check_call(cmd)
            # then merge all remote changes to the current branch
            cmd = ["git", "merge"]
            subprocess.check_call(cmd)
            # and then get the commit hash
            out = subprocess.check_output(["git", "rev-parse", "--short", "HEAD"])
            self.release = f"{commit} {out.decode().strip()}"
        finally:
            os.chdir(old)
        pass

    @property
    def new_data_folder(self):
        # we don't keep release in data folder path
        # as it's a git repo
        return self.src_root_folder

    async def dump(self, release="HEAD", force=False, job_manager=None, **kwargs):
        assert self.__class__.GIT_REPO_URL, "GIT_REPO_URL is not defined"
        # assert self.__class__.ARCHIVE == False, "Git dumper can't keep multiple versions (but can move to a specific commit hash)"
        self.release = release

        def do():
            do_clone = False
            if force:
                # force is also a way to clean and start from scratch
                rmdashfr(self.src_root_folder)
            if not os.path.exists(self.src_root_folder):
                # data folder doesn't even exist, no git files yet, we need to clone
                os.makedirs(self.src_root_folder)
                do_clone = True
            self.register_status("downloading", transient=True)
            if do_clone:
                self._clone(self.__class__.GIT_REPO_URL, self.src_root_folder)
            self._pull(self.src_root_folder, release)

        pinfo = self.get_pinfo()
        job = await job_manager.defer_to_thread(pinfo, partial(do))
        try:
            await job
        except Exception as e:
            self.logger.exception("failed: %s" % e, extra={"notify": True})
            self.register_status("failed", download={"err": str(e)})
            raise
        self.register_status("success")

    def prepare_client(self):
        """Check if 'git' executable exists"""
        ret = os.system("type git 2>&1 > /dev/null")
        if not ret == 0:
            raise DumperException("Can't find 'git' executable")

    def need_prepare(self):
        return True

    def release_client(self):
        pass

    def remote_is_better(self, remotefile, localfile):
        return True

    def download(self, remotefile, localfile):
        self.prepare_local_folders(localfile)
        cmdline = "wget %s -O %s" % (remotefile, localfile)
        return_code = os.system(cmdline)
        if return_code == 0:
            self.logger.info("Success.")
        else:
            self.logger.error("Failed with return code (%s)." % return_code)


class DumperManager(BaseSourceManager):
    SOURCE_CLASS = BaseDumper

    def get_source_ids(self):
        """
        Return displayable list of registered source names (not private)
        > skip private ones starting with __
        > skip those deriving from bt.h.autoupdate.dumper.BiothingsDumper, they're used for autohub
        > and considered internal (note: only one dumper per source, so [0])
        """
        from biothings.hub.autoupdate.dumper import BiothingsDumper

        registered = sorted(
            [
                src
                for src, klasses in self.register.items()
                if not src.startswith("__") and not issubclass(klasses[0], BiothingsDumper)
            ]
        )
        return registered

    def __repr__(self):
        return "<%s [%d registered]: %s>" % (
            self.__class__.__name__,
            len(self.register),
            self.get_source_ids(),
        )

    def clean_stale_status(self):
        # not uysing mongo query capabilities as hub backend could be ES, SQLlite, etc...
        # so manually iterate
        src_dump = get_src_dump()
        srcs = src_dump.find()
        for src in srcs:
            if src.get("download", {}).get("status", None) == "downloading":
                logging.warning("Found stale datasource '%s', marking download status as 'canceled'" % src["_id"])
                src["download"]["status"] = "canceled"
                src_dump.replace_one({"_id": src["_id"]}, src)

    def create_instance(self, klass):
        logging.debug("Creating new %s instance" % klass.__name__)
        inst = klass()
        return inst

    def register_classes(self, klasses):
        for klass in klasses:
            # supersede/monkey-patch klass with potiential existing conf values from DB
            btconfig.supersede(klass)
            if klass.SRC_NAME:
                if len(self.register.get(klass.SRC_NAME, [])) >= 1:
                    raise ResourceError(
                        "Can't register %s for source '%s', dumper already registered: %s"
                        % (klass, klass.SRC_NAME, self.register[klass.SRC_NAME])
                    )
                self.register.setdefault(klass.SRC_NAME, []).append(klass)
            else:
                try:
                    self.register[klass.name] = klass
                except AttributeError as e:
                    logging.error("Can't register class %s: %s" % (klass, e))
                    continue

    def dump_all(self, force=False, raise_on_error=False, **kwargs):
        """
        Run the dumpers of all the data sources, except manual ones. Not the private ones (named
        "__..."), such as the ones pulling new code for the hub's "upgrade" command (see
        biothings.hub.upgrade), nor the ones downloading data releases to install (see
        biothings.hub.autoupdate, "install" command). Unless raise_on_error, a dump failing doesn't
        fail the whole before the others are done: then tells which sources failed (see
        wait_for_sources()).
        """
        from biothings.hub.autoupdate.dumper import BiothingsDumper  # (imports this module)

        jobs = {}
        for src, klasses in self.register.items():
            if src.startswith("__") or (klasses and all(issubclass(klass, BiothingsDumper) for klass in klasses)):
                continue
            jobs[src] = self.dump_src(src, force=force, skip_manual=True, **kwargs)
        return wait_for_sources("dump", jobs, raise_on_error=raise_on_error)

    def dump_src(self, src, force=False, skip_manual=False, schedule=False, check_only=False, **kwargs):
        if self.find_source(src) is None:
            raise DumperException(self.unknown_source(src))
        src = self.find_source(src)  # eg. a data release installed in one environment
        klasses = self.register[src]

        jobs = []
        try:
            for _, klass in enumerate(klasses):
                if getattr(klass, "DISABLED", False):
                    logging.info("Skipping disabled dumper: %s" % klass.__name__)
                    continue
                if issubclass(klass, ManualDumper) and skip_manual:
                    logging.warning("Skip %s, it's a manual dumper" % klass)
                    continue
                crontab = None
                if schedule:
                    if klass.SCHEDULE:
                        crontab = klass.SCHEDULE
                    else:
                        logging.warning("Skipping %s: missing scheduling information", klass.__name__)
                        continue
                job = self.job_manager.submit(
                    partial(
                        self.create_and_dump,
                        klass,
                        force=force,
                        job_manager=self.job_manager,
                        check_only=check_only,
                        **kwargs,
                    ),
                    schedule=crontab,
                )
                jobs.append(job)
            return jobs
        except Exception as e:
            logging.error("Error while dumping '%s': %s" % (src, e))
            raise

    def mark_success(self, src: str, dry_run: bool = True):
        if self.find_source(src) is None:
            raise DumperException(self.unknown_source(src))
        src = self.find_source(src)
        klasses = self.register[src]

        result = []
        for _, klass in enumerate(klasses):
            inst = self.create_instance(klass)
            result.append(inst.mark_success(dry_run=dry_run))
        return result

    def call(self, src, method_name, *args, **kwargs):
        """
        Create a dumper for datasource "src" and call method "method_name" on it,
        with given arguments. Used to create arbitrary calls on a dumper.
        "method_name" within dumper definition must a coroutine.
        """
        if self.find_source(src) is None:
            raise DumperException(self.unknown_source(src))
        src = self.find_source(src)
        klasses = self.register[src]

        jobs = []
        try:
            for _, klass in enumerate(klasses):
                pfunc = partial(self.create_and_call, klass, method_name, *args, **kwargs)
                job = self.job_manager.loop.create_task(pfunc())
                jobs.append(job)
            return jobs
        except Exception as e:
            logging.error("Error while dumping '%s': %s" % (src, e))
            raise

    async def create_and_dump(self, klass, *args, **kwargs):
        inst = self.create_instance(klass)
        res = await inst.dump(*args, **kwargs)
        return res

    async def create_and_call(self, klass, method_name, *args, **kwargs):
        inst = self.create_instance(klass)
        res = await getattr(inst, method_name)(*args, **kwargs)
        return res

    def schedule_all(self, raise_on_error=False, **kwargs):
        """
        Run all dumpers, except manual ones
        """
        errors = {}
        for src in self.register:
            try:
                self.dump_src(src, skip_manual=True, schedule=True, **kwargs)
            except Exception as e:
                errors[src] = e
                if raise_on_error:
                    raise
        if errors:
            logging.warning("Found errors while scheduling:\n%s" % pprint.pformat(errors))
            return errors

    def get_schedule(self, dumper_name):
        """Return the corresponding schedule for dumper_name
        Example result:
        {
            "cron": "0 9 * * *",
            "strdelta": "15h:20m:33s",
        }
        """
        info = None
        for sch in self.job_manager.loop._scheduled:
            if not isinstance(sch, asyncio.TimerHandle):
                continue
            if sch._cancelled:
                continue
            if sch._callback and dumper_name in str(sch._callback):
                info = job_renderer.cron_and_strdelta_info(sch)
                break
        return info

    def source_info(self, source=None):
        src_dump = get_src_dump()
        src_ids = self.get_source_ids()
        if source:
            if source in src_ids:
                src_ids = [source]
            else:
                return None
        res = []
        for _id in src_ids:
            src = src_dump.find_one({"_id": _id}) or {}
            assert len(self.register[_id]) == 1, "Found more than one dumper for source '%s': %s" % (
                _id,
                self.register[_id],
            )
            dumper = self.register[_id][0]
            name = "%s.%s" % (inspect.getmodule(dumper).__name__, dumper.__name__)
            bases = [
                "%s.%s" % (inspect.getmodule(k).__name__, k.__name__) for k in dumper.__bases__ if inspect.getmodule(k)
            ]
            schedule = self.get_schedule(name)
            src.setdefault("download", {})
            src["download"]["dumper"] = {
                "name": name,
                "bases": bases,
                "schedule": schedule,
                "manual": issubclass(dumper, ManualDumper),
                "disabled": getattr(dumper, "DISABLED", False),
            }
            src["name"] = _id
            src["_id"] = _id
            res.append(src)
        if source:
            return res.pop()
        else:
            return res

    def dump_info(self):
        res = {}
        for name, klasses in self.register.items():
            res[name] = [klass.__name__ for klass in klasses]
        return res


class APIDumper(BaseDumper):
    """
    Dump data from APIs

    This will run API calls in a clean process and write its results in
    one or more NDJSON documents.

    Populate the static methods get_document and get_release in your
    subclass, along with other necessary bits common to all dumpers.

    For details on specific parts, read the docstring for individual
    methods.

    An example subclass implementation can be found in the unii data
    source for MyGene.info.
    """

    _CHECK_JOIN_TIMEOUT = 20
    _TARGET_BUFFER_SIZE = 2 << 13  # 16KiB

    def create_todump_list(self, force=False, **kwargs):
        """
        This gets called by method `dump`, to populate self.to_dump
        """
        self.to_dump = [{"remote": "remote", "local": "local"}]
        # TODO: we can have get_release in another process as well
        #  but I don't think it is worth it.
        self.release = self.get_release()

    def remote_is_better(self, remotefile, localfile):
        """
        If there is a simple method to check whether remote is better
        """
        return True

    def download(self, remotefile, localfile):
        """
        Runs helper function in new process to download data

        This is run in a new process by the do_dump coroutine of the
        parent class. Then this will spawn another process that actually
        does all the work. This method is mostly for setting up the
        environment, setting up the the process pool executor to
        correctly use spawn and using concurrent.futures to simply run
        tasks in the new process, and periodically check the status
        of the task.

        Explanation: because this is actually running inside a process
        that forked from a threaded process, the internal state is more
        or less corrupt/broken, see `man 2 fork` for details.
        More discussions are in Slack from some time in 2021 on why it
        has to be forked and why it is broken.

        Caveats: the existing job manager will not know how much memory
        the actual worker process is using.
        """
        if not (remotefile == "remote") and (localfile == "local"):
            raise RuntimeError("This method is not supposed to be" "called outside dump/do_dump")
        wd = os.path.abspath(os.path.realpath(self.new_data_folder))
        os.makedirs(wd, exist_ok=True)
        self.to_dump = []
        mp_context = multiprocessing.get_context("spawn")
        # specifying mp_context is Python 3.7+ only
        executor = ProcessPoolExecutor(
            max_workers=1,
            mp_context=mp_context,
        )

        f = executor.submit(
            _run_api_and_store_to_disk,
            fn=self.get_document,
            buffer_size=self._TARGET_BUFFER_SIZE,
            working_directory=wd,
        )
        # we can schedule shutdown of the executor right now
        # but it has bugs, see below
        self.logger.debug("run_api submitted to executor...")
        ex = None
        while True:
            try:
                _ = f.result(timeout=self._CHECK_JOIN_TIMEOUT)
                self.logger.info("run_api exited successfully")
                break
            except concurrent.futures.TimeoutError:
                self.logger.debug("run_api is still running...")
            except concurrent.futures.CancelledError:
                self.logger.error("run_api has been unexpectedly cancelled...")
            except Exception as e:
                self.logger.warning("run_api exited with exception: %s", e)
                ex = e
                break
        # we could have scheduled the shutdown right after submitting the task
        # but it has some bugs, see https://bugs.python.org/issue39104
        executor.shutdown(wait=True)
        self.logger.info("executor shutdown successfully")
        if ex is not None:
            raise ex

    @staticmethod
    def get_document() -> Generator[Tuple[str, Any], None, None]:
        """
        Get document from API source

        Populate this method to yield documents to be stored on disk. Every
        time you want to save something to disk, do this:
        >>> yield 'name_of_file.ndjson', {'stuff': 'you want saved'}
        While the type definition says Any is accepted, it has to be JSON
        serilizable, so basically Python dictionaries/lists with strings and
        numbers as the most basic elements.

        Later on in your uploader, you can treat the files as NDJSON documents,
        i.e. one JSON document per line.

        It is recommended that you only do the minimal necessary processing in
        this step.

        A default HTTP client is not provided so you get the flexibility of
        choosing your most favorite tool.

        This MUST be a static method or it cannot be properly serialized to
        run in a separate process.

        This method is expected to be blocking (synchronous). However, be sure
        to properly SET TIMEOUTS. You open the resources here in this function
        so you have to deal with properly checking/closing them. If the
        invoker forcefully stops this method, it will leave a mess behind,
        therefore we do not do that.

        You can do a 5 second timeout using the popular requests package by
        doing something like this:
        >>> import requests
        >>> r = requests.get('https://example.org', timeout=5.0)
        You can catch the exception or setup retries. If you cannot handle
        the situation, just raise exceptions or not catch them. APIDumper
        will handle it properly: documents are only saved when the entire
        method completes successfully.
        """
        raise NotImplementedError

    @staticmethod
    def get_release() -> str:
        """
        Get the string for the release information.

        This is run in the main process and thread so it must return quickly.
        This must be populated

        Returns:
            string representing the release.
        """
        raise NotImplementedError

    @property
    def client(self):
        # overides the parent class
        return None

    def prepare_client(self):
        # having the client in the main process is not a good idea anyways
        # for some MongoDB client related things, it does make sense
        # but just closing the connection is not enough to free it from memory
        # and eliminate its threads.
        # The best way to do it is to run spawn a new process and run the client
        # there. Or do some kind of IPC and have the client in one process only.
        raise RuntimeError("prepare_client method of APIDumper and its " "descendents must not be called")

    def release_client(self):
        # dump will always call this method so we have to allow it
        if inspect.stack()[1].function == "dump":
            return
        raise RuntimeError("release_client method of APIDumper and its " "descendents must not be called")

    def need_prepare(self):
        raise RuntimeError("need_prepare method of APIDumper and its " "descendents must not be called")


def _run_api_and_store_to_disk(
    fn: Callable[[], Iterable[Tuple[str, Any]]],
    buffer_size: int,
    working_directory: str,
) -> None:
    """
    Runs an API Callable and Store result as NDJSON

    This is a helper function used by APIDumper and is supposed to be
    run in a separate process.

    It is defined in the module so that it can be serialized. The
    arguments must also be serializable.

    Args:
        fn: Callable (function or static method) that takes no arguments
            or keyword arguments. Must return an Iterable which
            individual items must be tuples. The said tuples must
            contain two elements, the first is a string which is the name
            of the output file, and the second is the object to be saved.
            The object must be JSON serializable.
        buffer_size: target buffer size per file, in bytes. It will always
            be overrun, but will immediately be written to the disk if it
            does overrun. This is so that very large operations will not
            cause out-of-memory errors. It is not for optimizing disk IO
            performance.
        working_directory: absolute path of the working directory. Files
            will be written in the given directory.
    """
    pid = os.getpid()
    ppid = os.getppid()  # TODO: check parent process  # noqa: F841
    if not os.path.isabs(working_directory):
        raise ValueError(f"desired working_directory {working_directory}" f" is not absolute")
    os.chdir(working_directory)
    buffer: Dict[str, bytearray] = {}
    try:
        for filename, obj in fn():
            fn_byte_arr = buffer.setdefault(filename, bytearray())
            fn_byte_arr.extend(serializer.to_json(obj, return_bytes=True) + b"\n")
            if len(fn_byte_arr) >= buffer_size:
                with open(f"{filename}.{pid}", "ab") as f:
                    f.write(fn_byte_arr)
                buffer[filename].clear()
    except Exception as e:
        # cleanup
        for filename in buffer.keys():
            if os.path.exists(filename):
                os.unlink(f"{filename}.{pid}")
        buffer.clear()
        raise e
    for filename, fn_byte_arr in buffer.items():
        with open(f"{filename}.{pid}", "ab") as f:
            f.write(fn_byte_arr)
    for filename in buffer.keys():
        os.rename(src=f"{filename}.{pid}", dst=filename)


class DockerContainerDumper(BaseDumper):
    """
    Start a docker container (typically runs on a different server) to prepare the data file on the remote container,
    and then download this file to the local data source folder.
    This dumper will do the following steps:
    - Booting up a container from provided parameters: image, tag, container_name.
    - The container entrypoint will be override by this long running command: "tail -f /dev/null"
    - When the container_name and image is provided together, the dumper will try to run the container_name.
        If the container with container_name does not exist, the dumper will start a new container from image param,
        and set its name as container_name.
    - Run the dump_command inside this container. This command MUST block the dumper until the data file is completely prepare.
        It will guarantees that the remote file is ready for downloading.
    - Run the get_version_cmd inside this container - if it provided. Set this command out put as self.release.
    - Download the remote file via Docker API, extract the downloaded .tar file.
    - When the downloading is complete:
        - if keep_container=false: Remove the above container after.
        - if keep_container=true: leave this container running.
    - If there are any execption when dump data, the remote container won't be removed, it will help us address the problem.


    These are supported connection types from the Hub server to the remote Docker host server:
        - ssh: Prerequisite: the SSH Key-Based Authentication is configured
        - unix: Local connection
        - http: Use an insecure HTTP connection over a TCP socket
        - https:  Use a secured HTTPS connection using TLS. Prerequisite:
            - The Docker API on the remote server MUST BE secured with TLS
            - A TLS key pair is generated on the Hub server and placed inside the same data plugin folder or the data source folder

    All info about Docker client connection MUST BE defined in the `config.py` file, under the DOCKER_CONFIG key, Ex
    Optional DOCKER_HOST can be used to override the docker connections in any docker dumper regardless of the value of the src_url
    For example, you can set DOCKER_HOST="localhost" for local testing:
        DOCKER_CONFIG = {
            "CONNECTION_NAME_1": {
                "tls_cert_path": "/path/to/cert.pem",
                "tls_key_path": "/path/to/key.pem",
                "client_url": "https://remote-docker-host:port"
            },
            "CONNECTION_NAME_2": {
                "client_url": "ssh://user@remote-docker-host"
            },
            "localhost": {
                "client_url": "unix://var/run/docker.sock"
            }
        }
        DOCKER_HOST = "localhost"

    The data_url should match the following format:
        docker://CONNECTION_NAME?image=DOCKER_IMAGE&tag=TAG&path=/path/to/remote_file&dump_command="this is custom command"&container_name=CONTAINER_NAME&keep_container=true&get_version_cmd="cmd"  # NOQA

    Supported params:
        - image: (Optional) the Docker image name
        - tag: (Optional) the image tag
        - container_name: (Optional) If this param is provided, the `image` param will be discard when dumper run.
        - path: (Required) path to the remote file inside the Docker container.
        - dump_command: (Required) This command will be run inside the Docker container in order to create the remote file.
        - keep_container: (Optional) accepted values: true/false.
            - If keep_container=true, the remote container will be persisted.
            - If keep_container=false, the remote container will be removed in the end of dump step.
            - If omitted, the `keep_container` label of the Docker image decides (see "Container metadata" below).
              An image without that label behaves as keep_container=false.
        - get_version_cmd: (Optional) The custom command for checking release version of local and remote file. Note that:
            - This command must run-able in both local Hub (for checking local file) and remote container (for checking remote file).
            - "{}" MUST exists in the command, it will be replace by the data file path when dumper runs,
                ex: get_version_cmd="md5sum {} | awk '{ print $1 }'" will be run as: md5sum /path/to/remote_file | awk '{ print $1 }' and /path/to/local_file
        - volumes: (Optional) A list of volumes to be mounted to the container. The format is: {"local_path": {"bind": "/path/to/remote/folder"}} or ["local_path:/path/to/remote/folder"]
        - named_volumes: (Optional) A list of named volumes to be created and mounted to the container.
            - Example of using named_volumes in conjuction with volumes
            named_volumes = {"name": "myvolume", "driver":"local", "driver_opts": {"type": "none", "o": "bind", "device": "/path/to/local/folder"}}
            volumes = {"myvolume":{"bind": "/path/to/remote/folder"}}
    Ex:
      - docker://CONNECTION_NAME?image=IMAGE_NAME&tag=IMAGE_TAG&path=/path/to/remote_file(inside the container)&dump_command="run something with output is written to -O /path/to/remote_file (inside the container)"  # NOQA
      - docker://CONNECTION_NAME?container_name=CONTAINER_NAME&path=/path/to/remote_file(inside the container)&dump_command="run something with output is written to -O /path/to/remote_file (inside the container)&keep_container=true&get_version_cmd="md5sum {} | awk '{ print $1 }'"  # NOQA
      - docker://localhost?image=dockstore_dumper&path=/data/dockstore_crawled/data.ndjson&dump_command="/home/biothings/run-dockstore.sh"&keep_container=1
      - docker://localhost?image=dockstore_dumper&tag=latest&path=/data/dockstore_crawled/data.ndjson&dump_command="/home/biothings/run-dockstore.sh"&keep_container=True  # NOQA
      - docker://localhost?image=praqma/network-multitool&tag=latest&path=/tmp/annotations.zip&dump_command="/usr/bin/wget https://s3.pgkb.org/data/annotations.zip -O /tmp/annotations.zip"&keep_container=false&get_version_cmd="md5sum {} | awk '{ print $1 }'"  # NOQA
      - docker://localhost?container_name=<YOUR CONTAINER NAME>&path=/tmp/annotations.zip&dump_command="/usr/bin/wget https://s3.pgkb.org/data/annotations.zip -O /tmp/annotations.zip"&keep_container=true&get_version_cmd="md5sum {} | awk '{ print $1 }'"  # NOQA
      - docker://localhost?image=dockstore_dumper&path=/data/dockstore_crawled/data.ndjson&dump_command="/home/biothings/run-dockstore.sh"&volumes={json.dumps(volumes)}&named_volumes={json.dumps(named_volumes)}

    Container metadata:
    - All above params in the data_url can be pre-config in the Dockerfile by adding LABELs. This config will be used as the fallback of the data_url params:
        The dumper will find those params from both data_url and container metadata.
        If a param does not exist in data_url, dumper will use its value from container metadata (of course if it exist).
    For example:
        ... Dockerfile
        LABEL "path"="/tmp/annotations.zip"
        LABEL "dump_command"="/usr/bin/wget https://s3.pgkb.org/data/annotations.zip -O /tmp/annotations.zip"
        LABEL keep_container="true"
        LABEL desc=test
        LABEL container_name=mydocker
    """

    # the docker client connection name defined in the config file, default is localhost
    DOCKER_CLIENT_URL = None
    # attributes below are defined from either SRC_URLS or docker image LABEL metadata
    DOCKER_IMAGE = None  # should be in the format of <image_name>:<tag>
    CONTAINER_NAME = None
    DUMP_COMMAND = None
    GET_VERSION_CMD = None
    KEEP_CONTAINER = False
    DATA_PATH = None
    VOLUMES = None
    NAMED_VOLUMES = None
    # set to 1 so we don't execute any docker command in parallel
    MAX_PARALLEL_DUMP = 1
    # default timeout to wait for container to start or stop
    # this does not impact the time to run dump_command or get_version_cmd
    # both commands will be run asynchronizely till they finish.
    TIMEOUT = 300
    # record the original container status if it exists before dumper runs
    # we will try to keep the container status as it was before dumper runs
    ORIGINAL_CONTAINER_STATUS = None

    def __init__(self, *args, **kwargs):
        if not docker_avail:
            raise ImportError('"docker" package is required for "DockerContainerDumper" class.')
        super().__init__(*args, **kwargs)
        # the following attributes are specific to DockerContainerDumper
        self.container = None
        self._source_info = {}  # parsed source_info dictionary from the SRC_URL string
        self.image_metadata = {}  # parsed LABEL metadata from the Docker image
        self.volumes = None  # volumes that is created by the NAMED_VOLUMES var

    @property
    def source_config(self):
        if not self._source_info:
            url = self.__class__.SRC_URLS[0]
            self._source_info = docker_source_info_parser(url)
        return self._source_info

    def need_prepare(self):
        if not self.client:
            return True

    def prepare_client(self):
        self.logger.info("Preparing docker client...")
        if not isinstance(self.__class__.SRC_URLS, list):
            raise DumperException("SRC_URLS should be a list")
        elif not self.__class__.SRC_URLS:
            raise DumperException("SRC_URLS list is empty")
        elif len(self.__class__.SRC_URLS) > 1:
            raise DumperException("SRC_URLS list should contain only one source url string")
        if not self._state["client"]:
            if btconfig.DOCKER_HOST:
                docker_connection = btconfig.DOCKER_CONFIG.get(btconfig.DOCKER_HOST)
            else:
                docker_connection = btconfig.DOCKER_CONFIG.get(self.source_config["connection_name"])
            self.DOCKER_CLIENT_URL = docker_connection.get("client_url")
            parsed = urlparse.urlparse(docker_connection.get("client_url"))
            scheme = parsed.scheme
            self.logger.info(f"Prepare the connection to Docker server {self.DOCKER_CLIENT_URL}")
            use_ssh_client = False
            tls_config = None
            if scheme not in ["tcp", "unix", "http", "https", "ssh"]:
                raise DumperException(f"Connection scheme {scheme} is not supported")
            if scheme == "ssh":
                use_ssh_client = True
            if scheme == "https":
                cert_path = docker_connection.get("tls_cert_path")
                key_path = docker_connection.get("tls_key_path")
                if not cert_path or not key_path:
                    raise DumperException("Can not connect to the Docker server, missing cert info")
                tls_config = docker.tls.TLSConfig(client_cert=(cert_path, key_path), verify=False)

            if tls_config:
                client = docker.DockerClient(
                    base_url=self.DOCKER_CLIENT_URL, use_ssh_client=use_ssh_client, tls=tls_config
                )
            else:
                # when not using tls, we need to increase timeout for the client (1 week)
                client = docker.DockerClient(
                    base_url=self.DOCKER_CLIENT_URL, use_ssh_client=use_ssh_client, tls=tls_config, timeout=604800
                )
            if not client.ping():
                raise DumperException("Can not connect to the Docker server!")
            self.logger.info("Connected to Docker server")
            self._state["client"] = client
        # now prepare docker configs, which requires the docker client.
        self.prepare_dumper_params()
        return self._state["client"]

    def release_client(self):
        """Release the docker client connection, called in dump method"""
        if self.client:
            self.client.close()
            self.client = None
            self._state["client"] = None

    def set_dump_command(self):
        self.DUMP_COMMAND = self.source_config.get("dump_command") or self.image_metadata.get("dump_command")
        if not self.DUMP_COMMAND:
            raise DumperException('Missing the require "dump_command" parameter')

    def set_keep_container(self):
        self.KEEP_CONTAINER = (
            self.source_config["keep_container"]
            if "keep_container" in self.source_config
            else self.image_metadata.get("keep_container", "").lower() in {"true", "yes", "1", "y"}
        )

    def set_get_version_cmd(self):
        self.GET_VERSION_CMD = self.source_config.get("get_version_cmd") or self.image_metadata.get("get_version_cmd")

    def set_data_path(self):
        # TODO: we can see if we can support data path provided as a folder, instead a file. In this case, we should download the whole folder
        self.DATA_PATH = self.source_config.get("path") or self.image_metadata.get("path")
        if not self.DATA_PATH:
            raise DumperException('Missing the require "path" parameter')

    def set_volumes(self):
        self.VOLUMES = self.source_config.get("volumes") or self.image_metadata.get("volumes")

    def set_named_volumes(self):
        self.NAMED_VOLUMES = self.source_config.get("named_volumes") or self.image_metadata.get("named_volumes")

    def get_remote_file(self):
        """return the remote file path within the container.
        In most of cases, dump_command should either generate this file or check if it's ready if there is another
        automated pipeline generates this file.
        """
        if not self.DATA_PATH:
            self.set_data_path()
        return self.DATA_PATH

    def prepare_dumper_params(self):
        """
        Read all docker dumper parameters from either the data plugin manifest or the Docker image or container metadata.
        Of course, at least one of docker_image or container_name parameters must be defined in the data plugin manifest first.
        If the parameter is not defined in the data plugin manifest, we will try to read it from the Docker image metadata.
        """
        self.DOCKER_IMAGE = self.source_config["docker_image"]
        self.CONTAINER_NAME = self.source_config["container_name"]
        if not self.DOCKER_IMAGE and not self.CONTAINER_NAME:
            raise DumperException("Either DOCKER_IMAGE or CONTAINER_NAME must be defined in the data plugin manifest")
        # now read the metadata from the Docker image or container, will check the image first, then the container
        if self.DOCKER_IMAGE:
            try:
                image = self.client.images.get(self.DOCKER_IMAGE)
                self.image_metadata = image.labels
            except ImageNotFound:
                raise DumperException(f'The docker image "{self.DOCKER_IMAGE}" is not found')
        elif self.CONTAINER_NAME:
            # when only container is provided, we will try to read the metadata from the container
            try:
                container = self.client.containers.get(self.CONTAINER_NAME)
                self.image_metadata = container.labels
            except NotFound:
                raise DumperException(f'The container "{self.CONTAINER_NAME}" is not found')
        else:
            self.image_metadata = {}

        # Fill dumper parameters if they aren't provided in the data plugin manifest.
        self.set_dump_command()
        self.set_keep_container()
        self.set_get_version_cmd()
        self.set_data_path()
        self.set_volumes()
        self.set_named_volumes()
        if not self.CONTAINER_NAME:
            # when the container_name is not provided in the data plugin manifest,
            # we will check image_metadata to see if it's defined there.
            self.CONTAINER_NAME = self.image_metadata.get("container_name")

    def prepare_remote_container(self):
        """prepare the remote container and set self.container, called in create_todump_list method"""
        if not self.container:
            try:
                self.container = self.client.containers.get(self.CONTAINER_NAME)
                self.ORIGINAL_CONTAINER_STATUS = self.container.status
            except (NotFound, NullResource):
                if self.DOCKER_IMAGE:
                    # create volumes and store in a list for future reference for removal
                    if self.NAMED_VOLUMES:
                        if isinstance(self.NAMED_VOLUMES, list):
                            self.volumes = []
                            for named_volume in self.NAMED_VOLUMES:
                                self.volumes.append(self.client.volumes.create(**named_volume))
                        else:
                            self.volumes = [self.client.volumes.create(**self.NAMED_VOLUMES)]
                    if self.CONTAINER_NAME:
                        self.logger.info(
                            'Can not find an existing container "%s", try to start a new one with this name.',
                            self.CONTAINER_NAME,
                        )
                        self.logger.info(
                            'Start a new container "%s" with a generic ENTRYPOINT: tail -f /dev/null',
                            self.CONTAINER_NAME,
                        )
                        self.container = self.client.containers.run(
                            image=self.DOCKER_IMAGE,
                            name=self.CONTAINER_NAME,
                            entrypoint="tail -f /dev/null",  # create a new container with a never end entrypoint
                            detach=True,
                            auto_remove=False,
                            volumes=self.VOLUMES,
                        )
                    else:
                        self.logger.info("Start a docker container with a generic ENTRYPOINT: tail -f /dev/null")
                        self.container = self.client.containers.run(
                            image=self.DOCKER_IMAGE,
                            entrypoint="tail -f /dev/null",  # create a new container with a never end entrypoint
                            detach=True,
                            auto_remove=False,
                            volumes=self.VOLUMES,
                        )
                        self.CONTAINER_NAME = self.container.name  # record the randomly generated container name

            except Exception as err:
                self.logger.exception(err)
                raise DockerContainerException("Docker APIError when trying to get the container")

            if self.container.status == "paused":
                self.logger.info('Unpause the container "%s" ...', self.CONTAINER_NAME)
                self.container.unpause()
                self.logger.info('The container "%s" is unpaused!', self.CONTAINER_NAME)
            elif self.container.status != "running":
                self.logger.info('Waiting for the container "%s"to run ...', self.CONTAINER_NAME)
                self.container.start()
                self.logger.info('The container "%s" is starting ...', self.CONTAINER_NAME)
            count = 0
            while self.container.status not in ["running", "exited"] and count < self.TIMEOUT:
                count += 1
                self.container.reload()  # Load this object from the server again and update attrs with the new data
                time.sleep(1)
            self.logger.info('The container "%s" is now running!', self.CONTAINER_NAME)
            self.container.reload()
            if self.container.status == "exited":
                raise DockerContainerException(f'The container "{self.CONTAINER_NAME}" exited')

    def set_release(self):
        """call the get_version_cmd to get the releases, called in get_todump_list method.
        if get_version_cmd is not defined, use timestamp as the release.

        This is currently a blocking method, assuming get_version_cmd is a quick command.
        But if necessary, we can make it async in the future.
        """
        _release = None
        if self.GET_VERSION_CMD:
            if self.container and self.container.status == "running":
                # we can't execute the cmd in a stop container
                exit_code, remote_version = self.container.exec_run(["sh", "-c", self.GET_VERSION_CMD])
                if exit_code == 0:
                    # make sure cmd run successfully on the remote
                    # the output of get_version_cmd should be the value returned from set_release method
                    _release = remote_version.decode().strip()
                else:
                    self.logger.error(
                        "Failed to run the provided get_version_cmd. Fallback to timestamp as the release."
                    )
            else:
                self.logger.error(
                    'The container "%s" is not running to run the provided get_version_cmd. Fallback to timestamp as the release.',
                    self.CONTAINER_NAME,
                )
        else:
            self.logger.info("get_version_cmd is not defined. Fallback to timestamp as the release.")
        # if _release is None, use timestamp as the release
        self.release = _release or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def get_remote_lastmodified(self, remote_file):
        """get the last modified time of the remote file within the container using stat command"""
        if not self.CONTAINER_NAME:
            return None  # new fresh container, remote is always better
        try:
            container = self.client.containers.get(self.CONTAINER_NAME)
        except Exception:
            return None  # exception will be caught in the download step

        lastmodified = None
        if container.status == "running":
            docker_cmd = f'stat "{remote_file}" -c "%Y"'
            exit_code, remote_lastmodified_stdout = container.exec_run(["sh", "-c", docker_cmd])
            if exit_code == 0:
                lastmodified = int(remote_lastmodified_stdout.decode().strip())
            else:
                self.logger.error('Could not run "stat" on remote file in get_remote_lastmodified.')
        return lastmodified

    def remote_is_better(self, remote_file, local_file):
        try:
            res = os.stat(local_file)
        except (FileNotFoundError, TypeError):
            return True

        local_lastmodified = int(res.st_mtime)
        remote_lastmodified = self.get_remote_lastmodified(remote_file)
        if local_lastmodified != remote_lastmodified:
            return True
        return False

    def __getstate__(self):
        """
        Also blank the container and volume handles, which hold a live docker client
        and don't survive pickling. The workers running generate_remote_file() and
        download() re-get them in ensure_container(). The container config
        (CONTAINER_NAME, VOLUMES, NAMED_VOLUMES, ...) is plain data and travels.
        """
        state = super().__getstate__()
        state["container"] = None
        state["volumes"] = None
        return state

    def ensure_container(self):
        """
        Get a handle on the container, connecting the docker client first if needed.

        Called by the methods that run in a worker process, generate_remote_file()
        and download(): __getstate__ leaves self.container behind, so they have to
        re-get it.
        """
        if self.need_prepare():
            self.prepare_client()
        if not self.container:
            if not self.CONTAINER_NAME:
                raise DockerContainerException("CONTAINER_NAME is required to reach the container")
            self.container = self.client.containers.get(self.CONTAINER_NAME)
        return self.container

    def generate_remote_file(self):
        """Execute dump_command to generate the remote file, called in create_todump_list method"""
        self.ensure_container()
        if self.DUMP_COMMAND:
            self.logger.info(f"Exec the command: sh -c {self.DUMP_COMMAND}")
            exit_code, output = self.container.exec_run(["sh", "-c", self.DUMP_COMMAND])
            self.logger.debug(output.decode())
            if exit_code != 0:
                remote_file = self.get_remote_file()
                self.logger.error(
                    'Failed to generate "%s", non-zero exit code from custom cmd: %s', remote_file, exit_code
                )
                self.logger.error(output)
                raise DumperException(f"Can not execute the command: {self.DUMP_COMMAND}")
        else:
            raise DockerContainerException("The dump_command parameter is must be defined")

    async def create_todump_list(self, force=False, job_manager=None, **kwargs):
        """
        Create the list of files to dump, called in dump method.
        This method will execute dump_command to generate the remote file in docker container,
        so we define this method as async to make it non-blocking.
        """
        if self.need_prepare():
            self.prepare_client()
        self.prepare_remote_container()
        # set up job to generate remote file
        if job_manager:
            pinfo = self.get_pinfo()
            pinfo["step"] = "check"
            job = await job_manager.defer_to_process(pinfo, partial(self.generate_remote_file))
            await job
        else:
            # otherwise, just run it in the running loop's default executor
            await asyncio.get_running_loop().run_in_executor(None, self.generate_remote_file)
        if self.need_prepare():
            self.prepare_client()

        self.set_release()

        remote_file = self.get_remote_file()
        file_name = os.path.basename(remote_file)
        new_localfile = os.path.join(self.new_data_folder, file_name)
        remote_better = False
        if force:
            remote_better = True
        else:
            try:
                current_local_file = os.path.join(self.current_data_folder, file_name)
            except TypeError:
                # current data folder doesn't even exist
                current_local_file = new_localfile
            if current_local_file:
                remote_better = self.remote_is_better(remote_file, current_local_file)
            else:
                remote_better = True
        if remote_better:
            new_localfile = os.path.join(self.new_data_folder, file_name)
            self.to_dump.append({"remote": remote_file, "local": new_localfile})

    def prepare_local_folders(self, localfile):
        """prepare the local folder for the localfile, called in download method"""
        # the parent method will create the necessary folders
        super().prepare_local_folders(localfile)
        # remove the localfile if it exists
        if os.path.isfile(localfile):
            os.unlink(localfile)

    def download(self, remote_file, local_file):
        # removes local file if exists before downloading remote file to local
        self.prepare_local_folders(local_file)
        # do_dump() defers this to a worker process, which has no container yet
        container = self.ensure_container()
        try:
            # get_archive returns a tar datastream and dict with stat info
            bits, stat = container.get_archive(remote_file, encode_stream=True)
            if stat.get("size", 0) > 0:
                tmp_file = f"{local_file}.tar"
                with open(tmp_file, "wb") as fp:
                    for chunk in bits:
                        fp.write(chunk)
                # untar data files from the tmp_file, the extracted file will have the same last modified date as the original remote file
                # so we don't need to synchronize the local file's lastmodified date.
                untarall(folder=os.path.dirname(local_file), pattern="*.tar")
                os.unlink(tmp_file)  # remove the temp tar file
                self.logger.info('Successfully downloaded file "%s" to "%s"', remote_file, local_file)
            else:
                raise DumperException('Find empty remote file: "{remote_file}"')
        except Exception as ex:
            self.logger.error('Failed to download remote file "%s" with exception: %s', remote_file, ex, exc_info=True)
            raise DumperException(f'Failed to download the remote file"{remote_file}"')

    def delete_or_restore_container(self):
        """Delete the container if it's created by the dumper, or restore it to its original status if it's pre-existing."""
        if self.container:
            if self.ORIGINAL_CONTAINER_STATUS:
                # if self.ORIGINAL_CONTAINER_STATUS is set, the container is pre-existing, we will not remove it
                # regardless of the keep_container parameter, and try to restore it to its original status.
                if not self.KEEP_CONTAINER:
                    self.logger.warning(
                        f'The container is pre-existing, "{self.container.name}", but "keep_container" is set to False. '
                        'We will ignore the "keep_container" setting, and won\'t remove the container.'
                    )
                if self.container.status == self.ORIGINAL_CONTAINER_STATUS:
                    # container is in the original status, do nothing
                    return
                elif self.ORIGINAL_CONTAINER_STATUS == "exited":
                    self.logger.debug(f'Stopping container: "{self.container.name}"')
                    self.container.stop()
                elif self.ORIGINAL_CONTAINER_STATUS == "paused":
                    self.logger.debug(f'Pausing container: "{self.container.name}"')
                    self.container.pause()
                else:
                    self.logger.warning(
                        f'The existing container status, "{self.container.status}", does not match its original status "{self.ORIGINAL_CONTAINER_STATUS}". '
                        "We will not touch it."
                    )
            elif not self.KEEP_CONTAINER:
                self.logger.debug(f"Removing container: {self.container.name}")
                self.container.stop()
                self.container.wait(timeout=self.TIMEOUT)
                self.container.remove(v=True)
                if self.NAMED_VOLUMES:
                    for volume in self.volumes:
                        volume.remove()

    def post_dump(self, *args, **kwargs):
        """Delete container or restore the container status if necessary, called in the dump method after the dump is done (during the "post" step)"""
        super().post_dump(*args, **kwargs)
        self.delete_or_restore_container()


class KubernetesJobDumper(BaseDumper):
    """
    Run a Kubernetes Job to produce a data file, wait for it to finish, then read the
    output from a volume shared by the Hub and the Job's pod (typically a ReadWriteMany PVC).

    Counterpart of DockerContainerDumper. That one execs a command in a remote container
    and pulls the file over the Docker API; this one needs no file transfer. It follows the
    same rules: no retries, no limit on the crawl unless wait_timeout sets one, and a dump that produced
    no new output fails.

    The Job must write the file at `path`. The volume keeps the previous run's file, and a crawler
    can exit 0 after swallowing its own error, so a Job that ends without a new, non-empty file
    fails the dump, with the end of the pod's output in the error.

    A finished Job is deleted after the dump, or after JOB_TTL if the dump did not get that far.
    A Hub restart does not lose a crawl: the next run reattaches to the Job still running.
    Crawls wait in threads of their own, not in the Hub's: at most MAX_PARALLEL_CRAWLS run at once, and the next
    ones start as those end. A running crawl shows in the logs, not in the Hub's list of running jobs. Its source
    has the status "downloading" meanwhile, so an upload of what was dumped before needs to be forced.
    Only one dump per source waits for a crawl: another one started meanwhile has nothing to dump.

    The Hub's ServiceAccount needs these rules in the Job's namespace:
        - batch: jobs: get, list, create, delete. jobs/status: get.
        - core: pods, pods/log: get, list. podtemplates: get.

    The Job's pod spec comes from one of:
        - podtemplate: clone an existing core/v1 PodTemplate. Image, command, resources and
          volumes stay defined there. A PodTemplate never runs on its own, so this
          source's SCHEDULE is the only trigger.
        - podtemplate + image (+ command): clone the PodTemplate, then run this image (and command)
          in its only container. Many sources can then share one PodTemplate that holds what they
          have in common (volumes, resources, secrets) and differ only by image.
        - image (+ command): build a one-off Job from an image, no PodTemplate needed.
    Each of them accepts memory, for a crawler that needs another amount than the others.

    podtemplate can list several names, separated by commas: the first PodTemplate that exists is
    used. A source can then name its own PodTemplate first and a shared one after it, and get its
    own only once it is created:
        podtemplate=dataverse-crawler-template,nde-crawler-template

    The Job is named after the source: <source>-hub-<timestamp>.

    Connections must be defined in config.py under KUBERNETES_CONFIG, Ex:
        KUBERNETES_CONFIG = {
            "in-cluster": {"in_cluster": True},
            "local-dev": {
                "kubeconfig_path": "~/.kube/config",
                "context": "my-context",
            },
        }
    KUBERNETES_HOST overrides the connection named in the src_url (same role as DOCKER_HOST).
    KUBERNETES_JOB_DUMPER_CONFIG replaces the defaults of the constants listed in CONFIGURABLE, Ex:
        KUBERNETES_JOB_DUMPER_CONFIG = {"MAX_PARALLEL_CRAWLS": 10, "START_TIMEOUT": 1800}

    The data_url should match one of:
        k8s://CONNECTION_NAME?namespace=NAMESPACE&podtemplate=POD_TEMPLATE_NAME&path=/path/to/file&wait_timeout=21600&keep_job=false  # NOQA
        k8s://CONNECTION_NAME?namespace=NAMESPACE&podtemplate=OWN_TEMPLATE,SHARED_TEMPLATE&image=IMAGE&tag=TAG&command=["run.sh"]&memory=4Gi&path=/path/to/file  # NOQA
        k8s://CONNECTION_NAME?namespace=NAMESPACE&image=IMAGE&tag=TAG&command=["python","run.py"]&path=/path/to/file  # NOQA

    Supported params:
        - namespace: (Required) namespace of the PodTemplate and the Job.
        - podtemplate: (podtemplate and/or image) PodTemplate to clone the Job from, or a comma-separated
            list of them, first existing one wins.
        - image/tag: (podtemplate and/or image) image to run. tag defaults to "latest". With a podtemplate,
            replaces the image of the PodTemplate's only container.
        - command: (Optional, needs image) JSON list that overrides the image's entrypoint.
        - memory: (Optional) memory of the crawl, a whole number of Mi or Gi, at most MAX_MEMORY_GIB. Sets both
            the request and the limit, so the pod only runs on a node that has it all free. Replaces the memory
            of the PodTemplate's only container and keeps its other resources. A Job already running keeps its own.
        - path: (Required) output file path, as mounted in the Hub's container. A release.txt
            (ISO 8601 timestamp) next to it sets the release. Without one, the release is the UTC time of the dump.
        - start_timeout: (Optional, default 900) seconds for the pod to start running.
        - wait_timeout: (Optional, default none) seconds the crawl may run once its pod started. A crawl that
            takes longer is stopped and fails the dump, so set it well above the longest normal crawl.
            Without it, a crawl that hangs blocks its source until someone deletes the Job.
        - keep_job: (Optional, default false) keep the Job after the dump.

    Ex:
      - k8s://in-cluster?namespace=nde-hub-nonprod&podtemplate=vdj-crawler-template&path=/data/vdj_crawled/data.ndjson
      - k8s://in-cluster?namespace=nde-hub-nonprod&image=biothings/nde-crawler-vdj&tag=latest&command=["venv/bin/python3.10","ndjson.py"]&path=/data/vdj_crawled/data.ndjson  # NOQA
    """

    # Constants below that KUBERNETES_JOB_DUMPER_CONFIG can replace, described in default_config.py
    CONFIGURABLE = (
        "MAX_PARALLEL_CRAWLS",
        "MAX_MEMORY_GIB",
        "START_TIMEOUT",
        "WAIT_TIMEOUT",
        "JOB_TTL",
        "PULL_ERROR_GRACE",
        "OUTPUT_VISIBILITY_TIMEOUT",
        "POLL_INTERVAL",
        "API_ATTEMPTS",
        "LOG_TAIL_LINES",
    )

    # Label on every Job this dumper creates. Used to find the source's running Job.
    JOB_LABEL_KEY = "biothings-hub-dumper-source"

    NAMESPACE = None
    # PodTemplates to try, in order; POD_TEMPLATE_NAME is the one the last Job was cloned from
    POD_TEMPLATE_NAMES = None
    POD_TEMPLATE_NAME = None
    JOB_IMAGE = None
    JOB_COMMAND = None
    JOB_MEMORY = None
    DATA_PATH = None
    # Most memory a k8s:// url may ask for. An autoscaler can buy a machine of any size, so a typo
    # like 400Gi would get one.
    MAX_MEMORY_GIB = 32
    # Seconds the Job's pod has to start running: node provisioning plus image pull.
    # DockerContainerDumper.TIMEOUT plays the same role for container start.
    START_TIMEOUT = 900
    # Seconds the crawl may run once its pod started, then its Job is deleted. None waits as long as
    # it takes, like the Docker exec does: some crawls last hours.
    WAIT_TIMEOUT = None
    # Like DockerContainerDumper, a failed run fails the dump and the next scheduled run tries again.
    BACKOFF_LIMIT = 0
    # Container waiting reasons that never clear on their own: fail at once.
    FATAL_WAITING_REASONS = {"InvalidImageName", "CreateContainerConfigError"}
    # An image pull failure can be a registry hiccup, which clears, or a wrong tag or a missing
    # platform, which does not. Fail if it lasts this many seconds.
    PULL_ERROR_REASONS = {"ErrImagePull", "ImagePullBackOff"}
    PULL_ERROR_GRACE = 300
    # API statuses worth retrying: throttling and server-side errors. A 403 or a 404 will not change.
    TRANSIENT_API_STATUSES = {429, 500, 502, 503, 504}
    API_ATTEMPTS = 5
    # Lines of pod output kept in the logs and in error messages.
    LOG_TAIL_LINES = 200
    POLL_INTERVAL = 5
    # Seconds to wait for the output to become visible once the Job has ended.
    # An NFS client (EFS) can serve cached file attributes for up to 60s.
    OUTPUT_VISIBILITY_TIMEOUT = 65
    KEEP_JOB = False
    # Seconds a finished Job is kept, so a failed crawl can be inspected. Unset when KEEP_JOB.
    JOB_TTL = 72 * 3600
    # One file download at a time. Does not limit Jobs, MAX_PARALLEL_CRAWLS does.
    MAX_PARALLEL_DUMP = 1
    # Crawls that can run at once, for all sources together: a subclass cannot change it for itself.
    MAX_PARALLEL_CRAWLS = 20
    _crawl_threads = None  # created by apply_config
    # Sources with a crawl running or waiting for a thread. Shared by all dumpers.
    _crawling = set()

    def __init__(self, *args, **kwargs):
        if not kubernetes_avail:
            raise ImportError('"kubernetes" package is required for "KubernetesJobDumper" class.')
        super().__init__(*args, **kwargs)
        self.job_name = None  # Job created or reused by this run
        self._source_info = {}  # parsed SRC_URLS[0]

    @classmethod
    def apply_config(cls, settings):
        """
        Replace the class defaults with KUBERNETES_JOB_DUMPER_CONFIG, then create the crawl threads. The values
        become class attributes, so those of a subclass or a k8s:// url still win. Raise on an unknown name or a
        wrong value: otherwise a typo would go unnoticed, or fail a dump hours later.
        """
        for name, value in settings.items():
            if name not in cls.CONFIGURABLE:
                raise ConfigurationError(
                    f'KUBERNETES_JOB_DUMPER_CONFIG: unknown setting "{name}", use one of {", ".join(cls.CONFIGURABLE)}'
                )
            no_limit = name == "WAIT_TIMEOUT" and value is None
            is_whole_number = isinstance(value, int) and not isinstance(value, bool)  # True is an int
            if not no_limit and not (is_whole_number and value > 0):
                raise ConfigurationError(
                    f"KUBERNETES_JOB_DUMPER_CONFIG: {name} must be a whole number above 0, not {value!r}"
                )
            setattr(cls, name, value)
        cls._crawl_threads = concurrent.futures.ThreadPoolExecutor(
            cls.MAX_PARALLEL_CRAWLS, thread_name_prefix="k8s-crawl"
        )

    def init_state(self):
        super().init_state()
        # "client" is BatchV1Api (Jobs). CoreV1Api reads PodTemplates and pod logs. Both share one
        # ApiClient, which owns the connection pool. Kept in _state so __getstate__ blanks them
        # before pickling.
        self._state["core_client"] = None
        self._state["api_client"] = None

    @property
    def core_client(self):
        if not self._state["core_client"]:
            self.prepare_client()
        return self._state["core_client"]

    @property
    def source_config(self):
        if not self._source_info:
            url = self.__class__.SRC_URLS[0]
            self._source_info = kubernetes_source_info_parser(url)
        return self._source_info

    @property
    def SRC_ROOT_FOLDER(self):
        if not self.SRC_NAME:
            raise RuntimeError
        return os.path.join(btconfig.DATA_ARCHIVE_ROOT, self.SRC_NAME)

    def need_prepare(self):
        if not self.client:
            return True

    def prepare_client(self):
        self.logger.info("Preparing Kubernetes client...")
        if not isinstance(self.__class__.SRC_URLS, list):
            raise DumperException("SRC_URLS should be a list")
        elif not self.__class__.SRC_URLS:
            raise DumperException("SRC_URLS list is empty")
        elif len(self.__class__.SRC_URLS) > 1:
            raise DumperException("SRC_URLS list should contain only one source url string")
        if not (self._state["client"] and self._state["core_client"]):
            connection_name = btconfig.KUBERNETES_HOST or self.source_config["connection_name"]
            k8s_connection = btconfig.KUBERNETES_CONFIG.get(connection_name)
            if not k8s_connection:
                raise KubernetesJobException(f'No KUBERNETES_CONFIG entry for connection "{connection_name}"')
            # Load into this dumper's own Configuration. Without client_configuration, the loaders replace
            # the process-wide default, and any API client built later would talk to whichever
            # connection was loaded last.
            configuration = k8s_client.Configuration()
            if k8s_connection.get("in_cluster"):
                k8s_config.load_incluster_config(client_configuration=configuration)
            else:
                k8s_config.load_kube_config(
                    config_file=k8s_connection.get("kubeconfig_path"),
                    context=k8s_connection.get("context"),
                    client_configuration=configuration,
                )
            api_client = k8s_client.ApiClient(configuration)
            self._state["api_client"] = api_client
            self._state["client"] = k8s_client.BatchV1Api(api_client)
            self._state["core_client"] = k8s_client.CoreV1Api(api_client)
        self.prepare_dumper_params()
        return self._state["client"]

    def release_client(self):
        if self._state["api_client"]:
            self._state["api_client"].close()
        self._state["client"] = None
        self._state["core_client"] = None
        self._state["api_client"] = None

    def prepare_dumper_params(self):
        """
        Load the dumper parameters from the parsed k8s:// URL.
        Requires namespace, path, and one of podtemplate or image.
        """
        self.NAMESPACE = self.source_config.get("namespace")
        if not self.NAMESPACE:
            raise DumperException('Missing the required "namespace" parameter')
        self.POD_TEMPLATE_NAMES = self.source_config.get("podtemplate_names") or []
        self.POD_TEMPLATE_NAME = None
        self.JOB_IMAGE = self.source_config.get("job_image")
        if not self.POD_TEMPLATE_NAMES and not self.JOB_IMAGE:
            raise DumperException('Either "podtemplate" or "image" must be defined in the data plugin manifest')
        self.JOB_COMMAND = self.source_config.get("command")
        if self.JOB_COMMAND and not self.JOB_IMAGE:
            raise DumperException('"command" needs "image": without it, the PodTemplate sets the command')
        self.JOB_MEMORY = self._checked_memory(self.source_config.get("memory"))
        self.set_data_path()
        if self.source_config.get("start_timeout"):
            self.START_TIMEOUT = self.source_config["start_timeout"]
        if self.source_config.get("wait_timeout"):
            self.WAIT_TIMEOUT = self.source_config["wait_timeout"]
        if "keep_job" in self.source_config:
            self.KEEP_JOB = self.source_config["keep_job"]

    def _checked_memory(self, memory):
        """
        Return the memory parameter, or None if unset. Raise unless it is a whole number of Mi or Gi within
        MAX_MEMORY_GIB. Kubernetes accepts other forms that are easy to write by mistake: "4" is 4 bytes.
        """
        if memory is None:
            return None
        match = re.fullmatch(r"([1-9][0-9]*)(Mi|Gi)", memory)
        if not match:
            raise DumperException(f'"memory" must be a whole number of Mi or Gi, like 4Gi, not "{memory}"')
        mebibytes = int(match[1]) * (1024 if match[2] == "Gi" else 1)
        if mebibytes > self.MAX_MEMORY_GIB * 1024:
            raise DumperException(f'"memory" is {memory}, over the maximum of {self.MAX_MEMORY_GIB}Gi (MAX_MEMORY_GIB)')
        return memory

    def set_data_path(self):
        self.DATA_PATH = self.source_config.get("path")
        if not self.DATA_PATH:
            raise DumperException('Missing the required "path" parameter')

    def get_remote_file(self):
        if not self.DATA_PATH:
            self.set_data_path()
        return self.DATA_PATH

    def _set_memory(self, container):
        """Set JOB_MEMORY as the request and the limit of the container. Keep its other resources."""
        resources = container.resources or k8s_client.V1ResourceRequirements()
        resources.requests = {**(resources.requests or {}), "memory": self.JOB_MEMORY}
        resources.limits = {**(resources.limits or {}), "memory": self.JOB_MEMORY}
        container.resources = resources

    def _build_job_spec_from_image(self):
        if not self.JOB_IMAGE:
            raise DumperException('"image" must be defined when "podtemplate" is not')
        container = k8s_client.V1Container(
            name=self._dns_label(self.src_name),
            image=self.JOB_IMAGE,
            command=self.JOB_COMMAND,
        )
        if self.JOB_MEMORY:
            self._set_memory(container)
        pod_spec = k8s_client.V1PodSpec(containers=[container], restart_policy="Never")
        template = k8s_client.V1PodTemplateSpec(spec=pod_spec)
        return self._job_spec(template)

    def _job_spec(self, template):
        # The Hub stops a crawl that exceeds WAIT_TIMEOUT itself, and reads its logs first. This deadline makes
        # Kubernetes stop it when the Hub cannot: it is down, or KEEP_JOB forbids the delete. It counts from
        # the creation of the Job, so it includes the time the pod may take to start.
        deadline = None if self.WAIT_TIMEOUT is None else self.START_TIMEOUT + self.WAIT_TIMEOUT
        return k8s_client.V1JobSpec(
            template=template,
            backoff_limit=self.BACKOFF_LIMIT,
            active_deadline_seconds=deadline,
            # post_dump deletes the Job, but it is skipped on failures, check-only runs and "nothing to dump".
            # The TTL controller cleans up after those, and after a Hub restart.
            ttl_seconds_after_finished=None if self.KEEP_JOB else self.JOB_TTL,
        )

    @staticmethod
    def _dns_label(name, limit=63):
        """Return name as a Kubernetes object name: lowercase alphanumerics and "-", at most `limit` long."""
        label = re.sub(r"[^a-z0-9-]+", "-", name.lower()).strip("-")
        return label[:limit].rstrip("-") or "job"

    @staticmethod
    def _api_message(error):
        """Return the API server's reason, or the text of a connection error. str(ApiException) buries the reason."""
        if not isinstance(error, K8sApiException):
            return str(error)
        try:
            return json.loads(error.body)["message"]
        except (TypeError, ValueError, KeyError):
            return error.reason

    def _read_pod_template(self):
        """
        Return the pod template of the first PodTemplate in POD_TEMPLATE_NAMES that exists, with this
        source's image, command and memory if set, adjusted so that a Job accepts it.
        """
        pod_template = None
        for name in self.POD_TEMPLATE_NAMES:
            try:
                pod_template = self.core_client.read_namespaced_pod_template(name, self.NAMESPACE)
            except K8sApiException as e:
                if e.status == 404 and name != self.POD_TEMPLATE_NAMES[-1]:
                    self.logger.info('PodTemplate "%s" not found, trying the next one', name)
                    continue
                tried = ", ".join(f'"{n}"' for n in self.POD_TEMPLATE_NAMES)
                raise KubernetesJobException(
                    f'Cannot read PodTemplate {tried} in namespace "{self.NAMESPACE}": {self._api_message(e)}'
                ) from e
            self.POD_TEMPLATE_NAME = name
            break
        template = pod_template.template
        if self.JOB_IMAGE or self.JOB_MEMORY:
            containers = template.spec.containers or []
            if len(containers) != 1:
                raise KubernetesJobException(
                    f'PodTemplate "{self.POD_TEMPLATE_NAME}" has {len(containers)} containers: '
                    '"image" and "memory" can only be set on a single container'
                )
            if self.JOB_IMAGE:
                containers[0].image = self.JOB_IMAGE
            if self.JOB_COMMAND:
                containers[0].command = self.JOB_COMMAND
            if self.JOB_MEMORY:
                self._set_memory(containers[0])
        # API defaulting stores an omitted restartPolicy as "Always", which Jobs reject with a 422
        if template.spec.restart_policy not in ("Never", "OnFailure"):
            template.spec.restart_policy = "Never"
        return template

    @staticmethod
    def _job_condition(job, kind):
        """Return the Job condition of this type if it is True, else None."""
        for condition in job.status.conditions or []:
            if condition.type == kind and condition.status == "True":
                return condition
        return None

    @classmethod
    def _job_state(cls, job):
        """
        Return "succeeded", "failed" or "running" from the Job conditions.

        Do not read status.failed: it counts failed pods, and a Job that is still
        retrying has some. Only the Failed condition means Kubernetes gave up.
        """
        if cls._job_condition(job, "Complete"):
            return "succeeded"
        if cls._job_condition(job, "Failed"):
            return "failed"
        return "running"

    def _find_active_job(self):
        """
        Return the name of this source's Job that is still running, or None.
        After a Hub restart, the next run waits for that crawl instead of starting a second one.
        """
        label_selector = f"{self.JOB_LABEL_KEY}={self.src_name}"
        jobs = self.client.list_namespaced_job(self.NAMESPACE, label_selector=label_selector)
        for job in jobs.items:
            if self._job_state(job) == "running":
                return job.metadata.name
        return None

    def trigger_job(self):
        """Create a Job for this source, or reuse the one still running."""
        active = self._find_active_job()
        if active:
            self.job_name = active
            self.logger.info('Reusing already-active Job "%s"', self.job_name)
            return
        if self.POD_TEMPLATE_NAMES:
            job_spec = self._job_spec(self._read_pod_template())
        else:
            job_spec = self._build_job_spec_from_image()
        suffix = f"-hub-{int(time.time())}"
        # Named after the source, not the PodTemplate: several sources can share one PodTemplate
        self.job_name = self._dns_label(self.src_name, 63 - len(suffix)) + suffix
        job = k8s_client.V1Job(
            metadata=k8s_client.V1ObjectMeta(
                name=self.job_name,
                labels={self.JOB_LABEL_KEY: self.src_name},
            ),
            spec=job_spec,
        )
        try:
            self.client.create_namespaced_job(self.NAMESPACE, job)
        except K8sApiException as e:
            raise KubernetesJobException(f'Cannot create Job "{self.job_name}": {self._api_message(e)}') from e
        self.logger.info(
            'Created Job "%s" from %s%s%s',
            self.job_name,
            f'PodTemplate "{self.POD_TEMPLATE_NAME}"' if self.POD_TEMPLATE_NAME else "image spec",
            f' with image "{self.JOB_IMAGE}"' if self.POD_TEMPLATE_NAME and self.JOB_IMAGE else "",
            f", {self.JOB_MEMORY} of memory" if self.JOB_MEMORY else "",
        )

    def _call_api(self, func, *args, **kwargs):
        """
        Call the API, retrying the failures that can clear. A crawl can run for hours,
        and one failed poll must not abandon it.
        """
        for attempt in range(1, self.API_ATTEMPTS + 1):
            try:
                return func(*args, **kwargs)
            except (K8sApiException, UrllibHTTPError) as e:
                message = self._api_message(e)
                api_error = isinstance(e, K8sApiException)
                if (api_error and e.status not in self.TRANSIENT_API_STATUSES) or attempt == self.API_ATTEMPTS:
                    raise KubernetesJobException(f"Kubernetes API call failed: {message}") from e
                self.logger.warning(
                    "Kubernetes API call failed (%s), attempt %d of %d", message, attempt, self.API_ATTEMPTS
                )
                time.sleep(self.POLL_INTERVAL)

    def _newest_pod(self):
        """Return the Job's newest pod, the last attempt and the one that explains the outcome, or None."""
        pods = self.core_client.list_namespaced_pod(self.NAMESPACE, label_selector=f"job-name={self.job_name}")
        return max(pods.items, key=lambda p: p.metadata.creation_timestamp, default=None)

    def _tail_pod_logs(self, tail_lines=None):
        try:
            pod = self._newest_pod()
            if pod is None:
                return "(no pod found for job)"
            return self.core_client.read_namespaced_pod_log(
                pod.metadata.name, self.NAMESPACE, tail_lines=tail_lines or self.LOG_TAIL_LINES
            )
        except (K8sApiException, UrllibHTTPError) as e:
            # this text ends up in the error of a failed dump: it must not replace that error
            return f"(could not fetch pod logs: {self._api_message(e)})"

    @staticmethod
    def _waiting_reason(pod):
        """Return the reason a container of the pod is waiting for, or None."""
        for status in (pod and pod.status.container_statuses) or []:
            if status.state and status.state.waiting:
                return status.state.waiting.reason
        return None

    @staticmethod
    def _pod_diagnosis(pod):
        """Return one line on why a pod has not started: its phase, unmet conditions and waiting containers."""
        if pod is None:
            return "no pod was created"
        problems = [f"{c.type}: {c.reason}: {c.message}" for c in pod.status.conditions or [] if c.status != "True"]
        for status in pod.status.container_statuses or []:
            if status.state and status.state.waiting:
                waiting = status.state.waiting
                problems.append(f'container "{status.name}" is waiting: {waiting.reason}: {waiting.message}')
        diagnosis = f'pod "{pod.metadata.name}" is {pod.status.phase}'
        return f"{diagnosis} ({'; '.join(problems)})" if problems else diagnosis

    def _fail_to_start(self, pod, why):
        """Delete the Job, whose pod will not start, and raise. Left alone, the next run would reattach to it."""
        self._delete_job()
        raise KubernetesJobException(f'Job "{self.job_name}" {why}: {self._pod_diagnosis(pod)}')

    def _delete_job(self):
        """
        Delete this run's Job unless KEEP_JOB is set. A failed delete is logged, not raised,
        so it cannot hide the dump's own outcome. For a finished Job the TTL cleans up anyway.
        """
        if not self.job_name or self.KEEP_JOB:
            return
        try:
            self.client.delete_namespaced_job(self.job_name, self.NAMESPACE, propagation_policy="Background")
            self.logger.info('Deleted Job "%s"', self.job_name)
        except (K8sApiException, UrllibHTTPError) as e:
            if not (isinstance(e, K8sApiException) and e.status == 404):
                self.logger.warning('Could not delete Job "%s": %s', self.job_name, self._api_message(e))

    def wait_for_job_completion(self):
        """
        Block until the Job ends. Raise if it fails, if its pod does not start within
        START_TIMEOUT, or if the crawl runs longer than WAIT_TIMEOUT.

        In the last two cases the Job is deleted too, unless KEEP_JOB is set: left running, the next run
        would reattach to it and fail the same way.
        """
        waiting_since = time.monotonic()
        running_since = None
        pull_error_since = None
        while True:
            job = self._call_api(self.client.read_namespaced_job_status, self.job_name, self.NAMESPACE)
            state = self._job_state(job)
            if state == "succeeded":
                # the Job is deleted after the dump, and its logs with it
                self.logger.info('Job "%s" succeeded. Last output:\n%s', self.job_name, self._tail_pod_logs())
                return
            if state == "failed":
                failure = self._job_condition(job, "Failed")
                raise KubernetesJobException(
                    f'Job "{self.job_name}" failed ({failure.reason}): {failure.message}\n{self._tail_pod_logs()}'
                )
            now = time.monotonic()
            if running_since is None:
                pod = self._call_api(self._newest_pod)
                if pod is not None and pod.status.phase != "Pending":
                    running_since = now
                else:
                    reason = self._waiting_reason(pod)
                    if reason in self.PULL_ERROR_REASONS:
                        pull_error_since = now if pull_error_since is None else pull_error_since
                    else:
                        pull_error_since = None
                    if reason in self.FATAL_WAITING_REASONS or (
                        pull_error_since is not None and now - pull_error_since >= self.PULL_ERROR_GRACE
                    ):
                        self._fail_to_start(pod, "cannot start")
                    if now - waiting_since >= self.START_TIMEOUT:
                        self._fail_to_start(pod, f"did not start within {self.START_TIMEOUT}s")
            elif self.WAIT_TIMEOUT is not None and now - running_since >= self.WAIT_TIMEOUT:
                logs = self._tail_pod_logs()  # before the delete, which removes the pod and its logs
                self._delete_job()
                raise KubernetesJobException(f'Job "{self.job_name}" still running after {self.WAIT_TIMEOUT}s\n{logs}')
            time.sleep(self.POLL_INTERVAL)

    def remote_is_better(self, remotefile, localfile):
        raise RuntimeError("KubernetesJobDumper does not use remote_is_better, create_todump_list compares releases")

    @staticmethod
    def _stat_output(path):
        """
        Return (inode, mtime_ns, size) of a file, or None if it is missing.

        Open the file instead of calling stat(): opening makes an NFS client revalidate its
        cached attributes, while stat() can serve stale ones after another pod replaced the file.
        """
        try:
            fd = os.open(path, os.O_RDONLY)
        except FileNotFoundError:
            return None
        try:
            stat_result = os.fstat(fd)
        finally:
            os.close(fd)
        return stat_result.st_ino, stat_result.st_mtime_ns, stat_result.st_size

    def _wait_for_new_output(self, path, before):
        """
        Return once the file at path is non-empty and differs from `before`, its _stat_output
        taken before the Job started. Raise if that does not happen within OUTPUT_VISIBILITY_TIMEOUT.

        A successful Job proves nothing: a crawler can swallow its own error and exit 0, and the
        volume still holds the previous run's file. Any write changes the mtime, and replacing
        the file by rename changes the inode, so an unchanged file was not written by this Job.
        """
        deadline = time.monotonic() + self.OUTPUT_VISIBILITY_TIMEOUT
        while True:
            after = self._stat_output(path)
            if after and after[2] > 0 and (before is None or after[:2] != before[:2]):
                return
            if time.monotonic() >= deadline:
                break
            time.sleep(self.POLL_INTERVAL)
        if after is None:
            problem = "does not exist"
        elif after[2] == 0:
            problem = "is empty"
        else:
            problem = "was not updated"
        raise DumperException(f'Job "{self.job_name}" succeeded but {path} {problem}\n{self._tail_pod_logs()}')

    @staticmethod
    def _release_time(release):
        return datetime.fromisoformat(release.replace("Z", "+00:00"))

    @classmethod
    def _read_release(cls, path):
        """Return the release held by a release.txt, or None if the file is missing. Raise if it is malformed."""
        try:
            with open(path, "r") as fh:
                release = fh.readline(63).strip()
        except FileNotFoundError:
            return None
        try:
            cls._release_time(release)
        except ValueError:
            raise DumperException(f'{path} must hold an ISO 8601 timestamp, found "{release}"') from None
        return release

    def _release_file(self):
        return os.path.join(os.path.dirname(self.get_remote_file()), "release.txt")

    def get_release(self):
        """
        Return the release of the new output as an ISO 8601 timestamp: the one in the release.txt
        next to it, else the current UTC time, as DockerContainerDumper does without a get_version_cmd.
        Override to take it from elsewhere.
        """
        return self._read_release(self._release_file()) or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    async def create_todump_list(self, force=False, job_manager=None, **kwargs):
        """
        Run the Job and queue its output for download, see _crawl. Queue nothing if another dump of this
        source is already doing so: the first of them to finish would delete the Job the others still watch.

        A coroutine, so that dump() does not run it through the job manager. A crawl can last hours, and there
        it would hold one of the threads that every other step of the Hub needs. It would also count as a running
        dumper: an upload of this source would wait for it, and keep all other jobs from starting meanwhile.
        """
        if self.src_name in self._crawling:
            self.logger.warning(
                'Another dump of "%s" is still waiting for its crawl, skipping this one',
                self.src_name,
                extra={"notify": True},
            )
            self.to_dump = []
            return
        if len(self._crawling) >= self.MAX_PARALLEL_CRAWLS:
            self.logger.info(
                '%d crawls are running, "%s" waits for one to end', self.MAX_PARALLEL_CRAWLS, self.src_name
            )
        with self._downloading_status():
            crawl = self._crawl_threads.submit(self._crawl, force)
            self._crawling.add(self.src_name)
            # when the crawl ends, not when this coroutine does: cancelling the dump does not stop a running crawl
            crawl.add_done_callback(lambda _: self._crawling.discard(self.src_name))
            await asyncio.wrap_future(crawl)

    @contextmanager
    def _downloading_status(self):
        """
        Give the source the status "downloading" while its crawl runs, without the error of its last dump. Then put
        its last status back: dump() registers the next one, but none if it only checks or finds nothing new.
        A cancelled dump leaves "canceled", like a Hub restart does.

        Enter it from the event loop, not from the crawl's thread: saving the source notifies the Hub's listeners
        through a queue that is not thread-safe.
        """
        last = self.src_doc.get("download")  # None if the source was never dumped
        info = {key: value for key, value in (last or {}).items() if key not in ("err", "tb", "time")}
        if info.get("status") == "success" and not info.get("last_success"):
            info["last_success"] = info.get("started_at")
        info.update(status="downloading", started_at=datetime.now().astimezone(), logfile=self.logfile, pid=os.getpid())
        self._save_download_info(info)
        try:
            yield
        except asyncio.CancelledError:
            last = {**info, "status": "canceled"}
            raise
        finally:
            self._save_download_info(last)

    def _save_download_info(self, info):
        """Save only the source's download info: an upload may have changed the rest since the dump started."""
        src_doc = self.src_dump.find_one({"_id": self.src_name}) or {"_id": self.src_name}
        if info is None:
            src_doc.pop("download", None)
        else:
            src_doc["download"] = info
        self.src_dump.save(src_doc)
        self.src_doc = src_doc

    def _crawl(self, force):
        """
        Run the Job, then queue its output for download, with the release.txt if the crawler wrote one.
        Queue nothing if the release equals the dumped one. Raise if the Job left no new output,
        or if the new release is older than the dumped one.
        """
        if self.need_prepare():
            self.prepare_client()
        remote_file = self.get_remote_file()
        output_before = self._stat_output(remote_file)
        self.trigger_job()
        self.wait_for_job_completion()
        self._wait_for_new_output(remote_file, output_before)

        next_release = self.get_release()
        if not force and self.current_data_folder:
            existing_release = self._read_release(os.path.join(self.current_data_folder, "release.txt"))
            if existing_release:
                existing_time, next_time = self._release_time(existing_release), self._release_time(next_release)
                if existing_time == next_time:
                    self.to_dump = []
                    return
                if existing_time > next_time:
                    raise DumperException(
                        f"Crawled release {next_release} is older than the dumped release {existing_release}"
                    )

        self.release = next_release
        self.to_dump = []
        release_file = self._release_file()
        if os.path.exists(release_file):
            new_release_file = os.path.join(self.new_data_folder, "release.txt")
            self.to_dump.append({"remote": release_file, "local": os.path.abspath(new_release_file)})
        new_localfile = os.path.join(self.new_data_folder, os.path.basename(remote_file))
        self.to_dump.append({"remote": remote_file, "local": os.path.abspath(new_localfile)})

    def download(self, remotefile, localfile):
        """
        Hard link the file from the shared volume into the release folder, in place of the one a previous
        dump of the same release left there. Copy it, with a warning, if the volume does not allow the link.
        """
        target_dir = os.path.dirname(localfile)
        os.makedirs(target_dir, exist_ok=True)
        if os.path.exists(localfile):
            if os.path.samefile(remotefile, localfile):
                return  # already linked, or path is in the release folder: deleting it could lose the output
            os.unlink(localfile)  # os.link cannot replace a file
        try:
            os.link(remotefile, localfile)
        except OSError as e:
            self.logger.warning('Cannot hard link "%s" (%s), copying it instead', remotefile, e.strerror)
            shutil.copy(remotefile, localfile)

    def post_dump(self, *args, **kwargs):
        """Delete the Job unless KEEP_JOB is set. The clients have no other use after this, so release them."""
        try:
            super().post_dump(*args, **kwargs)
            self._delete_job()
        finally:
            self.release_client()


KubernetesJobDumper.apply_config(btconfig.KUBERNETES_JOB_DUMPER_CONFIG)

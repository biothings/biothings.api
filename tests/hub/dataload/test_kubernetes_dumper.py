"""
Tests for KubernetesJobDumper against fake Kubernetes API clients, so no cluster is needed.

The fakes encode our reading of the Kubernetes API. They check the dumper's logic, not
the API's behavior, which only a real cluster can confirm.
"""

import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

pytest.importorskip("kubernetes")

from biothings.hub.dataload.dumper import KubernetesJobDumper, KubernetesJobException  # noqa: E402


def condition(kind, status="True", reason=None, message=None):
    return SimpleNamespace(type=kind, status=status, reason=reason, message=message)


def make_job(*conditions, name="ark-hub-1", failed=None):
    """A V1Job look-alike. `failed` mirrors status.failed, a pod count the dumper must not trust."""
    status = SimpleNamespace(conditions=list(conditions) or None, failed=failed, succeeded=None)
    return SimpleNamespace(metadata=SimpleNamespace(name=name), status=status)


def make_pod(name, age=0):
    created = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=age)
    return SimpleNamespace(metadata=SimpleNamespace(name=name, creation_timestamp=created))


class FakeBatchApi:
    def __init__(self, polls=(None,)):
        self.jobs = []  # answer of list_namespaced_job
        self.polls = list(polls)  # successive answers of read_namespaced_job_status, the last one repeats
        self.created = []
        self.deleted = []

    def list_namespaced_job(self, namespace, label_selector=None):
        return SimpleNamespace(items=self.jobs)

    def read_namespaced_job_status(self, name, namespace):
        return self.polls.pop(0) if len(self.polls) > 1 else self.polls[0]

    def create_namespaced_job(self, namespace, body):
        self.created.append(body)

    def delete_namespaced_job(self, name, namespace, propagation_policy=None):
        self.deleted.append(name)


class FakeCoreApi:
    def __init__(self, pods=(), logs=None, template=None):
        self.pods = list(pods)
        self.logs = logs or {}
        self.template = template

    def list_namespaced_pod(self, namespace, label_selector=None):
        return SimpleNamespace(items=self.pods)

    def read_namespaced_pod_log(self, name, namespace, tail_lines=None):
        return self.logs[name]

    def read_namespaced_pod_template(self, name, namespace):
        return self.template


class FakeDumper(KubernetesJobDumper):
    SRC_NAME = "ark"
    SRC_URLS = ["k8s://in-cluster?namespace=nde&podtemplate=ark-template&path=/data/ark_crawled/data.ndjson"]
    POLL_INTERVAL = 0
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

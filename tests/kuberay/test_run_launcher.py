"""Tests for `KubeRayRunLauncher`.

Most run without a cluster: `RayJob` entrypoints run as local processes, see `FakeRayJobClient`.
The `in_kubernetes` test launches a run in a real `RayJob`.
"""

import time
from collections.abc import Iterator

import dagster as dg
import pytest
from dagster._core.launcher import LaunchRunContext
from dagster._core.launcher.base import WorkerStatus
from dagster._core.storage.dagster_run import DagsterRunStatus

from dagster_ray.kuberay import KubeRayRunLauncher
from dagster_ray.kuberay.run_launcher import get_ray_job_name
from tests.kuberay.fake_rayjob_client import FakeRayJobClient

NAMESPACE = "test-namespace"
# survives KubeRay's two shell layers only because the run arguments are base64-encoded
SHELL_SENSITIVE = '$HOME `echo backtick` \\ \\\\ \' " \\" \n end'


class MessageConfig(dg.Config):
    message: str


@dg.op
def check_message(config: MessageConfig) -> None:
    assert config.message == SHELL_SENSITIVE, repr(config.message)


@dg.job(tags={"dagster-ray/config": {"ray_job": {"spec": {"backoff_limit": 2}}}})
def message_job():
    check_message()


@dg.op
def sleep_forever() -> None:
    while True:
        time.sleep(1)


@dg.job
def sleeping_job():
    sleep_forever()


@pytest.fixture
def fake_client(monkeypatch: pytest.MonkeyPatch) -> Iterator[type[FakeRayJobClient]]:
    monkeypatch.setattr("dagster_ray.kuberay.run_launcher.RayJobClient", FakeRayJobClient)
    FakeRayJobClient.reset()
    yield FakeRayJobClient
    FakeRayJobClient.reset()


@pytest.fixture
def instance(fake_client: type[FakeRayJobClient]) -> Iterator[dg.DagsterInstance]:
    with dg.instance_for_test(
        overrides={
            "run_launcher": {
                "module": "dagster_ray.kuberay",
                "class": "KubeRayRunLauncher",
                "config": {"kuberay": {"image": "test-image", "ray_job": {"metadata": {"namespace": NAMESPACE}}}},
            }
        }
    ) as instance:
        yield instance


def launch(instance: dg.DagsterInstance, job: dg.JobDefinition, run_config: dict | None = None) -> str:
    run = instance.create_run_for_job(
        job_def=job,
        run_config=run_config,
        # Dagster's run submission does this
        tags=job.tags,
        job_code_origin=dg.reconstructable(job).get_python_origin(),
    )
    instance.run_launcher.launch_run(LaunchRunContext(dagster_run=run, workspace=None))
    return run.run_id


def wait_for_run(
    instance: dg.DagsterInstance, run_id: str, statuses: set[DagsterRunStatus], timeout: float = 60
) -> DagsterRunStatus:
    deadline = time.time() + timeout
    while time.time() < deadline:
        run = instance.get_run_by_id(run_id)
        assert run is not None
        if run.status in statuses:
            return run.status

        health = instance.run_launcher.check_run_worker_health(run)
        if health.status == WorkerStatus.FAILED:
            raise RuntimeError(
                f"run worker failed: {health.msg}\n{instance.run_launcher.get_run_worker_debug_info(run)}"
            )

        time.sleep(0.5)
    raise TimeoutError(f"run {run_id} did not reach {statuses}")


def test_get_ray_job_name_fits_kuberay_limit():
    run_id = "b8f9c1f4-2e5d-4b8a-9f3e-6a1d2c3b4e5f"
    assert get_ray_job_name(run_id) == "dagster-run-b8f9c1f4-2e5d-4b8a-9f3e"
    assert get_ray_job_name(run_id, 123) == "dagster-run-b8f9c1f4-2e5d-4b8a-9f3e-123"
    assert len(get_ray_job_name(run_id, 123)) <= 47


def test_kuberay_run_launcher(instance: dg.DagsterInstance, fake_client: type[FakeRayJobClient]):
    launcher = instance.run_launcher
    assert isinstance(launcher, KubeRayRunLauncher)

    run_id = launch(instance, message_job, {"ops": {"check_message": {"config": {"message": SHELL_SENSITIVE}}}})

    assert (
        wait_for_run(instance, run_id, {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE}) == DagsterRunStatus.SUCCESS
    )

    (ray_job,) = fake_client.ray_jobs.values()
    assert ray_job["metadata"]["name"] == get_ray_job_name(run_id)
    assert ray_job["metadata"]["namespace"] == NAMESPACE
    assert ray_job["metadata"]["labels"]["dagster/run-id"] == run_id
    assert ray_job["spec"]["backoffLimit"] == 2, "the run tag overrides the launcher config"

    run = instance.get_run_by_id(run_id)
    assert run is not None
    # wait for the Ray job to exit after the run finishes
    fake_client.processes[(NAMESPACE, get_ray_job_name(run_id))].wait(timeout=30)
    assert launcher.check_run_worker_health(run).status == WorkerStatus.SUCCESS


def test_kuberay_run_launcher_terminate(instance: dg.DagsterInstance, fake_client: type[FakeRayJobClient]):
    launcher = instance.run_launcher
    run_id = launch(instance, sleeping_job)
    wait_for_run(instance, run_id, {DagsterRunStatus.STARTED})

    run = instance.get_run_by_id(run_id)
    assert run is not None
    assert launcher.check_run_worker_health(run).status == WorkerStatus.RUNNING

    assert launcher.terminate(run_id)
    assert wait_for_run(instance, run_id, {DagsterRunStatus.CANCELED, DagsterRunStatus.FAILURE}) == (
        DagsterRunStatus.CANCELED
    )
    assert not fake_client.ray_jobs
    assert launcher.check_run_worker_health(run).status == WorkerStatus.NOT_FOUND


def test_kuberay_run_launcher_in_kubernetes(postgres_storage: dict, kuberay_launch_config: dict):
    with dg.instance_for_test(
        overrides={
            "storage": postgres_storage,
            "run_launcher": {
                "module": "dagster_ray.kuberay",
                "class": "KubeRayRunLauncher",
                "config": {"kuberay": kuberay_launch_config},
            },
        }
    ) as instance:
        launcher = instance.run_launcher
        run_id = launch(instance, message_job, {"ops": {"check_message": {"config": {"message": SHELL_SENSITIVE}}}})

        status = wait_for_run(instance, run_id, {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE}, timeout=600)
        run = instance.get_run_by_id(run_id)
        assert run is not None
        assert status == DagsterRunStatus.SUCCESS, launcher.get_run_worker_debug_info(run)

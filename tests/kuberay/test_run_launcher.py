"""Tests for `KubeRayRunLauncher`.

Most run without a cluster: `RayJob` entrypoints run as local processes, see `FakeRayJobClient`.
The `in_kubernetes` tests launch runs in real `RayJob`s.
"""

import copy
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime

import dagster as dg
import pytest
import yaml
from dagster._core.launcher import LaunchRunContext
from dagster._core.launcher.base import WorkerStatus
from dagster._core.storage.dagster_run import DagsterRunStatus

from dagster_ray import RayIOManager
from dagster_ray.kuberay import KubeRayRunLauncher, kuberay_executor
from dagster_ray.kuberay.client import RayJobClient
from dagster_ray.kuberay.run_launcher import get_ray_job_name
from tests.kuberay.fake_rayjob_client import FakeRayJobClient
from tests.kuberay.utils import NAMESPACE as RAYJOB_NAMESPACE
from tests.kuberay.utils import ray_jobs_for_run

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


@dg.op
def failing_op() -> None:
    raise RuntimeError("This op failed!")


@dg.job
def failing_job():
    failing_op()


@dg.op
def produce() -> int:
    return 41


@dg.op
def consume(x: int) -> None:
    assert x == 41


@dg.job(executor_def=kuberay_executor, resource_defs={"io_manager": RayIOManager()})
def job_with_kuberay_executor():
    consume(produce())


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
    instance: dg.DagsterInstance,
    run_id: str,
    statuses: set[DagsterRunStatus],
    timeout: float = 60,
    fail_on_worker_failure: bool = True,
) -> DagsterRunStatus:
    """Wait for the run to reach one of `statuses`.

    With `fail_on_worker_failure`, raises as soon as the run worker fails, with its debug info. Disable it when
    the worker is expected to stop first, as after `terminate`.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        run = instance.get_run_by_id(run_id)
        assert run is not None
        if run.status in statuses:
            return run.status

        if not fail_on_worker_failure:
            time.sleep(0.5)
            continue

        health = instance.run_launcher.check_run_worker_health(run)
        if health.status == WorkerStatus.FAILED:
            raise RuntimeError(
                f"run worker failed: {health.msg}\n{instance.run_launcher.get_run_worker_debug_info(run)}"
            )

        time.sleep(0.5)
    run = instance.get_run_by_id(run_id)
    assert run is not None
    raise TimeoutError(
        f"run {run_id} did not reach {statuses}, it is {run.status}.\n"
        f"{instance.run_launcher.get_run_worker_debug_info(run)}"
    )


def run_failure_report(instance: dg.DagsterInstance, run: dg.DagsterRun, rayjob_client: RayJobClient) -> str:
    """Why a run failed: its event log with errors, the status of each of its `RayJob`s, and the pods and logs of
    their submitters, which follow the Ray job's output.

    The worker's `RayJob` status alone says nothing about a failed step.
    """
    lines = ["Run events:"]
    for entry in instance.all_logs(run.run_id):
        event = entry.dagster_event
        kind = event.event_type_value if event is not None else str(entry.level)
        message = event.message if event is not None else entry.user_message
        lines.append(f"{datetime.fromtimestamp(entry.timestamp):%H:%M:%S} {kind} {entry.step_key or ''}: {message}")
        if (error := getattr(event.event_specific_data, "error", None) if event is not None else None) is not None:
            lines.append(error.to_string())

    from kubernetes.client import CoreV1Api

    core_api = CoreV1Api(rayjob_client.api_client)
    for ray_job in ray_jobs_for_run(rayjob_client, run.run_id):
        name = ray_job["metadata"]["name"]
        step_key = ray_job["metadata"]["labels"].get("dagster/step-key", "(run worker)")
        lines.append(f"RayJob {name} {step_key}:\n{yaml.safe_dump(ray_job.get('status') or {})}")
        # a restarted Ray container loses the cluster's jobs, see RAY_POD_RESOURCES
        if cluster := (ray_job.get("status") or {}).get("rayClusterName"):
            for pod in core_api.list_namespaced_pod(RAYJOB_NAMESPACE, label_selector=f"ray.io/cluster={cluster}").items:
                for status in pod.status.container_statuses or []:
                    terminated = status.last_state.terminated if status.last_state else None
                    last = f" last terminated: {terminated.reason} at {terminated.finished_at}" if terminated else ""
                    lines.append(f"Ray pod {pod.metadata.name}/{status.name}: restarts={status.restart_count}{last}")
                    if status.restart_count:
                        try:
                            previous_logs = core_api.read_namespaced_pod_log(
                                pod.metadata.name,
                                RAYJOB_NAMESPACE,
                                container=status.name,
                                previous=True,
                                tail_lines=100,
                            )
                            lines.append(f"Logs before the restart:\n{previous_logs}")
                        except Exception as e:
                            lines.append(f"could not read the logs before the restart: {e}")

    # the kernel's OOM kills name the killed process
    for event in core_api.list_event_for_all_namespaces(field_selector="reason=OOMKilling").items:
        lines.append(f"{event.last_timestamp} OOMKilling {event.involved_object.name}: {event.message}")
        for pod in core_api.list_namespaced_pod(RAYJOB_NAMESPACE, label_selector=f"job-name={name}").items:
            restarts = [status.restart_count for status in pod.status.container_statuses or []]
            lines.append(f"Submitter pod {pod.metadata.name}: phase={pod.status.phase} restarts={restarts}")
            try:
                lines.append(core_api.read_namespaced_pod_log(pod.metadata.name, RAYJOB_NAMESPACE, tail_lines=200))
            except Exception as e:
                lines.append(f"could not read its logs: {e}")

    return "\n".join(lines)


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


@contextmanager
def instance_in_kubernetes(storage: dict, launch_config: dict) -> Iterator[dg.DagsterInstance]:
    """A Dagster instance that launches runs with `KubeRayRunLauncher`, on storage the Ray pods can reach."""
    with dg.instance_for_test(
        overrides={
            "storage": storage,
            "run_launcher": {
                "module": "dagster_ray.kuberay",
                "class": "KubeRayRunLauncher",
                "config": {"kuberay": launch_config},
            },
        }
    ) as instance:
        yield instance


def wait_until(condition: Callable[[], bool], timeout: float, message: str) -> None:
    deadline = time.time() + timeout
    while not condition():
        if time.time() > deadline:
            raise TimeoutError(message)
        time.sleep(1)


def test_kuberay_run_launcher_in_kubernetes(
    postgres_storage: dict, kuberay_launch_config: dict, rayjob_client: RayJobClient
):
    with instance_in_kubernetes(postgres_storage, kuberay_launch_config) as instance:
        run_id = launch(instance, message_job, {"ops": {"check_message": {"config": {"message": SHELL_SENSITIVE}}}})

        status = wait_for_run(instance, run_id, {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE}, timeout=600)
        run = instance.get_run_by_id(run_id)
        assert run is not None
        assert status == DagsterRunStatus.SUCCESS, run_failure_report(instance, run, rayjob_client)


def test_kuberay_run_launcher_failure_in_kubernetes(
    postgres_storage: dict, kuberay_launch_config_on_existing_cluster: dict
):
    with instance_in_kubernetes(postgres_storage, kuberay_launch_config_on_existing_cluster) as instance:
        launcher = instance.run_launcher
        run_id = launch(instance, failing_job)

        status = wait_for_run(instance, run_id, {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE}, timeout=300)
        assert status == DagsterRunStatus.FAILURE

        run = instance.get_run_by_id(run_id)
        assert run is not None
        # the run worker exits with an error code once the run fails
        wait_until(
            lambda: launcher.check_run_worker_health(run).status == WorkerStatus.FAILED,
            timeout=120,
            message=f"the run worker never reported a failure: {launcher.get_run_worker_debug_info(run)}",
        )


def test_kuberay_run_launcher_terminate_in_kubernetes(
    postgres_storage: dict, kuberay_launch_config_on_existing_cluster: dict, rayjob_client: RayJobClient
):
    """Terminating a run deletes its `RayJob`, and the run worker marks the run canceled."""
    with instance_in_kubernetes(postgres_storage, kuberay_launch_config_on_existing_cluster) as instance:
        launcher = instance.run_launcher
        run_id = launch(instance, sleeping_job)
        wait_for_run(instance, run_id, {DagsterRunStatus.STARTED}, timeout=300)

        assert launcher.terminate(run_id)

        status = wait_for_run(
            instance,
            run_id,
            {DagsterRunStatus.CANCELED, DagsterRunStatus.FAILURE},
            timeout=120,
            fail_on_worker_failure=False,
        )
        assert status == DagsterRunStatus.CANCELED

    wait_until(
        lambda: not ray_jobs_for_run(rayjob_client, run_id),
        timeout=120,
        message=f"the RayJob of run {run_id} was not deleted",
    )


def test_kuberay_run_launcher_with_kuberay_executor_in_kubernetes(
    postgres_storage: dict,
    kuberay_launch_config: dict,
    kuberay_launch_config_on_existing_cluster: dict,
    run_worker_service_account: str,
    rayjob_client: RayJobClient,
):
    """The run worker runs in a `RayJob` and launches each step in its own `RayJob`."""
    launcher_config = copy.deepcopy(kuberay_launch_config)
    head_pod_spec = launcher_config["ray_job"]["spec"]["ray_cluster_spec"]["head_group_spec"]["template"]["spec"]
    # the run worker runs on the head node and creates RayJobs with this service account
    head_pod_spec["serviceAccountName"] = run_worker_service_account

    # inside the cluster, the executor uses the in-cluster config instead of the test's kubeconfig
    executor_config = {
        key: value
        for key, value in kuberay_launch_config_on_existing_cluster.items()
        if key not in ("kube_config", "kube_context")
    }

    with instance_in_kubernetes(postgres_storage, launcher_config) as instance:
        run_id = launch(instance, job_with_kuberay_executor, {"execution": {"config": {"kuberay": executor_config}}})

        status = wait_for_run(instance, run_id, {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE}, timeout=600)
        run = instance.get_run_by_id(run_id)
        assert run is not None
        assert status == DagsterRunStatus.SUCCESS, run_failure_report(instance, run, rayjob_client)

    step_keys = {
        ray_job["metadata"]["labels"].get("dagster/step-key") for ray_job in ray_jobs_for_run(rayjob_client, run_id)
    }
    # one RayJob for the run, and one for each step
    assert step_keys == {None, "produce", "consume"}

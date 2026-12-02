"""Tests for `kuberay_executor`.

Most run without a cluster: `RayJob` entrypoints run as local processes, see `FakeRayJobClient`.
The `in_kubernetes` tests run steps in real `RayJob`s.
"""

import copy
import json
import os
from collections.abc import Iterator

import dagster as dg
import pytest

from dagster_ray import RayIOManager
from dagster_ray.kuberay import kuberay_executor
from dagster_ray.kuberay.client import RayJobClient
from tests.kuberay.conftest import PERSISTENT_RAY_CLUSTER_NAME
from tests.kuberay.fake_rayjob_client import FakeRayJobClient
from tests.kuberay.utils import TEST_RAY_RESOURCE, ray_jobs_for_run

NAMESPACE = "test-namespace"
IMAGE = "test-image"


def step_failures(result: dg.JobExecutionResult) -> str:
    """The full message of every step failure, for assertion messages that pytest doesn't truncate."""
    return "\n\n".join(
        f"{event.step_key}: {event.step_failure_data.error.message if event.step_failure_data.error else None}"
        for event in result.get_step_failure_events()
    )


@pytest.fixture
def fake_client(monkeypatch: pytest.MonkeyPatch) -> Iterator[type[FakeRayJobClient]]:
    monkeypatch.setattr("dagster_ray.kuberay.executor.RayJobClient", FakeRayJobClient)
    FakeRayJobClient.reset()
    yield FakeRayJobClient
    FakeRayJobClient.reset()


@pytest.fixture
def dagster_instance() -> Iterator[dg.DagsterInstance]:
    with dg.instance_for_test() as instance:
        yield instance


def run_config(**kuberay_config) -> dict:
    return {
        "execution": {
            "config": {
                "kuberay": {
                    "image": IMAGE,
                    "ray_job": {"metadata": {"namespace": NAMESPACE}},
                    **kuberay_config,
                }
            }
        }
    }


@dg.op
def return_one() -> int:
    assert os.environ["FROM_EXECUTOR"] == "executor"
    assert os.environ["DAGSTER_RUN_STEP_KEY"] == "return_one"
    return 1


@dg.op(
    tags={
        "dagster-ray/config": {
            "num_cpus": 2,
            "runtime_env": {"env_vars": {"FROM_TAG": "1E-5"}},
            "ray_job": {"spec": {"backoff_limit": 3}},
        }
    }
)
def add_one(x: int) -> int:
    # the tag's runtime_env is merged into the executor's
    assert os.environ["FROM_EXECUTOR"] == "executor"
    assert os.environ["FROM_TAG"] == "1E-5"
    return x + 1


@dg.job(executor_def=kuberay_executor)
def my_job():
    add_one(return_one())


@dg.op
def failing_op() -> None:
    raise RuntimeError("This op failed!")


@dg.job(executor_def=kuberay_executor)
def my_failing_job():
    failing_op()


def test_kuberay_executor(fake_client: type[FakeRayJobClient], dagster_instance: dg.DagsterInstance):
    with dg.execute_job(
        job=dg.reconstructable(my_job),
        instance=dagster_instance,
        run_config=run_config(runtime_env={"env_vars": {"FROM_EXECUTOR": "executor"}}),
    ) as result:
        assert result.success, step_failures(result)
        assert result.output_for_node("add_one") == 2

    ray_jobs = {ray_job["metadata"]["labels"]["dagster/step-key"]: ray_job for ray_job in fake_client.ray_jobs.values()}
    assert set(ray_jobs) == {"return_one", "add_one"}

    for step_key, ray_job in ray_jobs.items():
        name = ray_job["metadata"]["name"]
        assert name.startswith("dagster-step-")
        assert len(name) <= 47, "KubeRay rejects longer RayJob names"
        assert ray_job["metadata"]["namespace"] == NAMESPACE
        assert ray_job["metadata"]["labels"]["dagster/run-id"] == result.run_id
        assert ray_job["spec"]["metadata"]["dagster/step-key"] == step_key
        head = ray_job["spec"]["rayClusterSpec"]["headGroupSpec"]
        assert head["template"]["spec"]["containers"][0]["image"] == IMAGE

    assert "entrypointNumCpus" not in ray_jobs["return_one"]["spec"]
    assert ray_jobs["add_one"]["spec"]["entrypointNumCpus"] == 2
    assert ray_jobs["add_one"]["spec"]["backoffLimit"] == 3
    assert ray_jobs["return_one"]["spec"]["backoffLimit"] == 0


def test_kuberay_executor_failing_step(fake_client: type[FakeRayJobClient], dagster_instance: dg.DagsterInstance):
    result = dg.execute_job(
        job=dg.reconstructable(my_failing_job),
        instance=dagster_instance,
        run_config=run_config(),
    )

    assert result.get_failed_step_keys() == {"failing_op"}
    failure = result.get_step_failure_events()[0].step_failure_data.error
    assert failure is not None and failure.cause is not None
    assert "This op failed!" in failure.cause.message


@dg.op(tags={"dagster-ray/config": json.dumps({"memory": 1024})})
def op_with_memory() -> None: ...


@dg.job(executor_def=kuberay_executor)
def job_with_memory():
    op_with_memory()


def test_kuberay_executor_rejects_memory(fake_client: type[FakeRayJobClient], dagster_instance: dg.DagsterInstance):
    result = dg.execute_job(
        job=dg.reconstructable(job_with_memory),
        instance=dagster_instance,
        run_config=run_config(),
    )

    assert not result.success
    assert not fake_client.ray_jobs
    run_failure = next(event for event in result.all_events if event.is_run_failure)
    assert "entrypointMemory" in str(run_failure.event_specific_data)


@dg.op(
    tags={
        "dagster-ray/config": {
            "runtime_env": {"env_vars": {"FROM_TAG": "1E-5"}},
            # the Ray job stays pending unless KubeRay passes this through correctly
            "resources": {TEST_RAY_RESOURCE: 1},
        }
    }
)
def op_in_ray_job() -> None:
    import ray  # noqa: TID253

    assert "KUBERNETES_SERVICE_HOST" in os.environ, "should run in a Ray pod"
    assert os.environ["FROM_TAG"] == "1E-5"
    # the step is the driver of the RayJob's Ray job
    ray.init()
    assert ray.get(ray.remote(lambda: 1).remote()) == 1


@dg.job(executor_def=kuberay_executor)
def job_in_ray_job():
    op_in_ray_job()


def test_kuberay_executor_in_kubernetes(postgres_storage: dict, kuberay_launch_config: dict):
    with dg.instance_for_test(overrides={"storage": postgres_storage}) as instance:
        result = dg.execute_job(
            job=dg.reconstructable(job_in_ray_job),
            instance=instance,
            run_config={"execution": {"config": {"kuberay": kuberay_launch_config}}},
        )
        assert result.success, step_failures(result)

        failing_result = dg.execute_job(
            job=dg.reconstructable(my_failing_job),
            instance=instance,
            run_config={"execution": {"config": {"kuberay": kuberay_launch_config}}},
        )
        assert failing_result.get_failed_step_keys() == {"failing_op"}


def execute_in_kubernetes(
    instance: dg.DagsterInstance, job: dg.JobDefinition, kuberay_config: dict
) -> dg.JobExecutionResult:
    return dg.execute_job(
        job=dg.reconstructable(job),
        instance=instance,
        run_config={"execution": {"config": {"kuberay": kuberay_config}}},
    )


@dg.op
def produce() -> int:
    return 41


@dg.op
def consume(x: int) -> None:
    assert x == 41


@dg.job(executor_def=kuberay_executor, resource_defs={"io_manager": RayIOManager()})
def job_passing_outputs():
    consume(produce())


def test_kuberay_executor_on_existing_cluster_in_kubernetes(
    postgres_storage: dict, kuberay_launch_config_on_existing_cluster: dict, rayjob_client: RayJobClient
):
    """Steps submitted to one `RayCluster` with `clusterSelector` pass outputs through `RayIOManager`."""
    with dg.instance_for_test(overrides={"storage": postgres_storage}) as instance:
        result = execute_in_kubernetes(instance, job_passing_outputs, kuberay_launch_config_on_existing_cluster)
        assert result.success, step_failures(result)

    ray_jobs = ray_jobs_for_run(rayjob_client, result.run_id)
    assert {ray_job["metadata"]["labels"]["dagster/step-key"] for ray_job in ray_jobs} == {"produce", "consume"}
    for ray_job in ray_jobs:
        assert ray_job["status"]["rayClusterName"] == PERSISTENT_RAY_CLUSTER_NAME


@dg.op(retry_policy=dg.RetryPolicy(max_retries=1))
def fails_on_first_attempt(context: dg.OpExecutionContext) -> None:
    if context.retry_number == 0:
        raise RuntimeError("first attempt fails")


@dg.job(executor_def=kuberay_executor)
def job_with_retry():
    fails_on_first_attempt()


def test_kuberay_executor_retries_in_kubernetes(
    postgres_storage: dict, kuberay_launch_config_on_existing_cluster: dict, rayjob_client: RayJobClient
):
    """A retried step gets a new `RayJob`, instead of colliding with the first attempt's."""
    with dg.instance_for_test(overrides={"storage": postgres_storage}) as instance:
        result = execute_in_kubernetes(instance, job_with_retry, kuberay_launch_config_on_existing_cluster)
        assert result.success, step_failures(result)

    names = sorted(ray_job["metadata"]["name"] for ray_job in ray_jobs_for_run(rayjob_client, result.run_id))
    assert len(names) == 2, names
    assert names[1] == f"{names[0]}-1"


@dg.op
def never_starts() -> None:
    raise AssertionError("the RayJob should never start")


@dg.job(executor_def=kuberay_executor)
def job_that_never_starts():
    never_starts()


def test_kuberay_executor_reports_rayjob_failure_in_kubernetes(postgres_storage: dict, kuberay_launch_config: dict):
    """A `RayJob` that fails before its step starts fails the step, with KubeRay's reason."""
    config = copy.deepcopy(kuberay_launch_config)
    spec = config["ray_job"]["spec"]
    # the head pod can't pull its image, so the RayJob hits its deadline while initializing
    spec["ray_cluster_spec"]["head_group_spec"]["template"]["spec"]["containers"][0]["image"] = (
        "registry:5000/dagster-ray:does-not-exist"
    )
    spec["active_deadline_seconds"] = 15

    with dg.instance_for_test(overrides={"storage": postgres_storage}) as instance:
        result = execute_in_kubernetes(instance, job_that_never_starts, config)

    assert result.get_failed_step_keys() == {"never_starts"}
    error = result.get_step_failure_events()[0].step_failure_data.error
    assert error is not None
    assert "DeadlineExceeded" in error.message, error.message

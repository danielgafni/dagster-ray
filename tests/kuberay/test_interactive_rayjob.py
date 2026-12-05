import multiprocessing
import socket
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal, cast
from unittest.mock import MagicMock, PropertyMock, patch

import dagster as dg
import pytest
import ray  # noqa: TID253
from packaging.version import Version
from pydantic import ValidationError
from pytest_kubernetes.providers import AClusterManager

from dagster_ray import RayResource
from dagster_ray._base.cluster_sharing_lock import ClusterSharingLock
from dagster_ray._base.resources import Lifecycle
from dagster_ray.kuberay import (
    KubeRayCluster,
    KubeRayInteractiveJob,
)
from dagster_ray.kuberay.client.rayjob.client import RayJobClient
from dagster_ray.kuberay.configs import ClusterSharing, ClusterSharingHeartbeat, RayClusterSpec
from dagster_ray.kuberay.resources.rayjob import InteractiveRayJobConfig, InteractiveRayJobSpec
from tests.kuberay.conftest import KUBERNETES_CONTEXT, PYTEST_KUBECONFIG, RAYJOB_TIMEOUT, supervised_port_forward
from tests.kuberay.test_configs import idle_termination_spec
from tests.kuberay.utils import NAMESPACE, get_random_free_port, ray_client_server_logs

MIN_KUBERAY_VERSION = "1.3.0"


@pytest.fixture(scope="session")
def rayjob_client(k8s_with_kuberay: AClusterManager) -> RayJobClient:
    return RayJobClient(kube_config=str(k8s_with_kuberay.kubeconfig), kube_context=KUBERNETES_CONTEXT)


def test_instantiate_defaults():
    _ = KubeRayInteractiveJob()


def test_env_vars_injection():
    interactive_rayjob = KubeRayInteractiveJob(
        image="test-image",
        env_vars={
            "RAY_LOG_TO_STDERR": "1",
            "RAY_LOGGING_CONFIG_ENCODING": "JSON",
        },
    )
    interactive_rayjob._name = "test-rayjob"

    k8s_manifest = interactive_rayjob.ray_job.to_k8s(
        image="test-image",
        env_vars=interactive_rayjob.get_env_vars_to_inject(),
    )

    # Check that env_vars are injected into head and worker group specs
    ray_cluster_spec = k8s_manifest["spec"]["rayClusterSpec"]
    head_group_spec = ray_cluster_spec["headGroupSpec"]
    worker_group_specs = ray_cluster_spec.get("workerGroupSpecs", [])

    for group_spec in [head_group_spec, *worker_group_specs]:
        for container in group_spec["template"]["spec"]["containers"]:
            assert {"name": "RAY_LOG_TO_STDERR", "value": "1"} in container["env"], container
            assert {"name": "RAY_LOGGING_CONFIG_ENCODING", "value": "JSON"} in container["env"], container


def test_env_vars_with_debug_flags():
    interactive_rayjob = KubeRayInteractiveJob(
        image="test-image",
        enable_debug_post_mortem=True,
        enable_tracing=True,
        enable_actor_task_logging=True,
    )
    interactive_rayjob._name = "test-rayjob"

    k8s_manifest = interactive_rayjob.ray_job.to_k8s(
        image="test-image",
        env_vars=interactive_rayjob.get_env_vars_to_inject(),
    )

    ray_cluster_spec = k8s_manifest["spec"]["rayClusterSpec"]
    head_group_spec = ray_cluster_spec["headGroupSpec"]
    worker_group_specs = ray_cluster_spec.get("workerGroupSpecs", [])

    for group_spec in [head_group_spec, *worker_group_specs]:
        for container in group_spec["template"]["spec"]["containers"]:
            assert {"name": "RAY_DEBUG_POST_MORTEM", "value": "1"} in container["env"], container
            assert {"name": "RAY_PROFILING", "value": "1"} in container["env"], container
            assert {"name": "RAY_ENABLE_RECORD_ACTOR_TASK_LOGGING", "value": "1"} in container["env"], container


def test_no_lifecycle(dagster_instance: dg.DagsterInstance, rayjob_client: RayJobClient):
    interactive_rayjob = KubeRayInteractiveJob(
        client=rayjob_client, lifecycle=Lifecycle(create=False, wait=False, connect=False)
    )

    @dg.asset
    def my_asset(interactive_rayjob: KubeRayInteractiveJob) -> None:
        return

    dg.materialize(assets=[my_asset], resources={"interactive_rayjob": interactive_rayjob}, instance=dagster_instance)


@pytest.mark.parametrize("cleanup", ["always", "never"])
@pytest.mark.parametrize("wait", [True, False])
def test_cleanup(
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
    k8s_with_kuberay: AClusterManager,
    kuberay_version: str,
    dagster_instance: dg.DagsterInstance,
    rayjob_client: RayJobClient,
    dagster_ray_image: str,
    wait: bool,
    cleanup: Literal["always", "never", "on_exception"],
):
    if Version(kuberay_version) < Version(MIN_KUBERAY_VERSION):
        pytest.skip(f"KubeRay {MIN_KUBERAY_VERSION} is required to use interactive mode with RayJob")

    interactive_rayjob = KubeRayInteractiveJob(
        image=dagster_ray_image,
        client=rayjob_client,
        redis_port=get_random_free_port(),
        ray_job=InteractiveRayJobConfig(
            metadata={"namespace": NAMESPACE},
            spec=InteractiveRayJobSpec(
                ray_cluster_spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=worker_group_specs),
            ),
        ),
        lifecycle=Lifecycle(create=True, wait=wait, connect=False, cleanup=cleanup),
        timeout=RAYJOB_TIMEOUT,
    )

    @dg.asset
    def my_asset(interactive_rayjob: KubeRayInteractiveJob) -> None:
        return

    res = dg.materialize(
        assets=[my_asset],
        resources={"interactive_rayjob": interactive_rayjob},
        instance=dagster_instance,
        raise_on_error=False,
    )

    # Wait for cleanup to complete with retry mechanism
    max_wait_time = 30  # seconds
    wait_interval = 1  # seconds
    start_time = time.time()

    while time.time() - start_time < max_wait_time:
        jobs = rayjob_client.list(
            namespace=interactive_rayjob.namespace, label_selector=f"dagster/run-id={res.run_id}"
        )["items"]

        # Filter out jobs that are being deleted (have deletionTimestamp)
        active_jobs = [job for job in jobs if job.get("metadata", {}).get("deletionTimestamp") is None]

        if cleanup == "always" and len(active_jobs) == 0:
            break
        elif cleanup == "never" and len(active_jobs) == 1:
            break

        time.sleep(wait_interval)

    # Final check
    jobs = rayjob_client.list(namespace=interactive_rayjob.namespace, label_selector=f"dagster/run-id={res.run_id}")[
        "items"
    ]
    active_jobs = [job for job in jobs if job.get("metadata", {}).get("deletionTimestamp") is None]

    if cleanup == "always":
        assert len(active_jobs) == 0, (
            f"Expected 0 active jobs after cleanup, but found {len(active_jobs)} active jobs out of {len(jobs)} total jobs"
        )
    elif cleanup == "never":
        assert len(active_jobs) == 1, (
            f"Expected 1 active job when cleanup is disabled, but found {len(active_jobs)} active jobs out of {len(jobs)} total jobs"
        )


@pytest.mark.parametrize("cleanup", ["always", "on_exception"])
def test_cleanup_on_interrupt(
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
    k8s_with_kuberay: AClusterManager,
    kuberay_version: str,
    dagster_instance: dg.DagsterInstance,
    rayjob_client: RayJobClient,
    cleanup: str,
):
    import json
    import signal
    import subprocess

    if Version(kuberay_version) < Version(MIN_KUBERAY_VERSION):
        pytest.skip(f"KubeRay {MIN_KUBERAY_VERSION} is required to use interactive mode with RayJob")

    # Path to the separate test script
    script_path = str(Path(__file__).parents[1] / "scripts/launch_dagster_run_with_kuberay_interactive_job.py")

    assert Path(script_path).exists()

    # Build command line arguments
    cmd_args = [
        sys.executable,
        script_path,
        "--config-file",
        str(k8s_with_kuberay.kubeconfig),
        "--context",
        KUBERNETES_CONTEXT,
        "--image",
        "invalid-image:nonexistent",  # this will cause the RayJob to hang, we need it to test the interrupt cleanup functionality
        "--redis-port",
        str(get_random_free_port()),
        "--namespace",
        NAMESPACE,
        "--head-group-spec",
        json.dumps(head_group_spec),
        "--worker-group-specs",
        json.dumps(worker_group_specs),
        "--cleanup",
        cleanup,
    ]

    existing_jobs = {job["metadata"]["name"] for job in rayjob_client.list(namespace=NAMESPACE)["items"]}

    # Start the subprocess with stdout capture
    process = subprocess.Popen(cmd_args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    # Wait for the RayJob to get created: by then Dagster handles SIGTERM, while a fixed sleep can
    # interrupt a slow-starting process before that and kill it outright
    deadline = time.time() + 120
    while time.time() < deadline and process.poll() is None:
        jobs = {job["metadata"]["name"] for job in rayjob_client.list(namespace=NAMESPACE)["items"]}
        if jobs - existing_jobs:
            break
        time.sleep(1)
    else:
        process.kill()
        _, stderr = process.communicate()
        pytest.fail(f"The subprocess didn't create a RayJob, stderr:\n{stderr}")

    # Interrupt the process
    process.send_signal(signal.SIGTERM)

    # Wait for process to terminate and capture output
    try:
        stdout, stderr = process.communicate(timeout=30)
    except subprocess.TimeoutExpired:
        process.kill()
        stdout, stderr = process.communicate()

    # Extract run ID from stdout (last line should be the run ID)
    assert stdout, f"Expected to get stdout from the subprocess, stderr:\n{stderr}"
    lines = stdout.strip().split("\n")
    run_id = None
    for line in reversed(lines):
        if line.strip() and "-" in line.strip():  # Run IDs have dashes
            run_id = line.strip()
            break

    assert run_id, f"Expected to get a run ID from subprocess output, got: {stdout}"

    # Wait for cleanup to complete with retry mechanism
    max_wait_time = 30  # seconds
    wait_interval = 1  # seconds
    start_time = time.time()

    while time.time() - start_time < max_wait_time:
        jobs = rayjob_client.list(namespace=NAMESPACE, label_selector=f"dagster/run-id={run_id}")["items"]

        # Filter out jobs that are being deleted (have deletionTimestamp)
        active_jobs = [job for job in jobs if job.get("metadata", {}).get("deletionTimestamp") is None]

        if len(active_jobs) == 0:
            break

        time.sleep(wait_interval)

    # Final verification that RayJob has been cleaned up for this specific run
    final_jobs = rayjob_client.list(namespace=NAMESPACE, label_selector=f"dagster/run-id={run_id}")["items"]
    active_final_jobs = [job for job in final_jobs if job.get("metadata", {}).get("deletionTimestamp") is None]

    # The cleanup should have removed the RayJob created by this test
    assert len(active_final_jobs) == 0, (
        f"RayJob with run-id {run_id} should have been cleaned up, but found {len(active_final_jobs)} active jobs out of {len(final_jobs)} total jobs"
    )

    # Ensure no leftover jobs in case test failed
    try:
        jobs = rayjob_client.list(namespace=NAMESPACE)["items"]
        for job in jobs:
            rayjob_client.delete(job["metadata"]["name"], namespace=NAMESPACE)
    except Exception:
        pass  # Best effort cleanup


@pytest.fixture(scope="session")
def interactive_rayjob_resource(
    rayjob_client: RayJobClient,
    dagster_ray_image: str,
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
    kuberay_version: str,
) -> KubeRayInteractiveJob:
    if Version(kuberay_version) < Version(MIN_KUBERAY_VERSION):
        pytest.skip(f"KubeRay {MIN_KUBERAY_VERSION} is required to use interactive mode with RayJob")

    return KubeRayInteractiveJob(
        image=dagster_ray_image,
        client=rayjob_client,
        ray_job=InteractiveRayJobConfig(
            metadata={"namespace": NAMESPACE},
            spec=InteractiveRayJobSpec(
                ray_cluster_spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=worker_group_specs),
            ),
        ),
        redis_port=get_random_free_port(),
        lifecycle=Lifecycle(connect=False),
        timeout=RAYJOB_TIMEOUT,
    )


@ray.remote
def get_hostname():
    return socket.gethostname()


def ensure_interactive_rayjob_correctness(
    rayjob: KubeRayInteractiveJob,
    k8s_with_kuberay: AClusterManager,
    context: dg.AssetExecutionContext,
):
    with k8s_with_kuberay.port_forwarding(
        target=f"svc/{rayjob.cluster_name}-head-svc",
        source_port=cast(int, rayjob.redis_port),
        target_port=10001,
        namespace=rayjob.namespace,
    ):
        assert rayjob.client.get_status(rayjob.name, rayjob.namespace)["jobDeploymentStatus"] == "Waiting"  # pyright: ignore[reportTypedDictNotRequiredAccess]

        # now we can access the head node
        # hack the _host attribute to point to the port-forwarded address
        rayjob._host = "127.0.0.1"
        try:
            rayjob.connect(context)  # normally this would happen automatically during resource setup
        except Exception as e:
            logs = ray_client_server_logs(k8s_with_kuberay, rayjob.namespace, rayjob.cluster_name)
            raise AssertionError(f"Connecting to Ray failed. Ray Client server logs from the head pod:\n{logs}") from e
        assert rayjob.context is not None

        # Setting `jobId` doesn't make the RayJob Running synchronously: KubeRay needs a reconcile
        # cycle to observe it, another to move the RayJob out of `Waiting`, and only then does it
        # populate `jobStatus` from the dashboard. Sleeping a fixed second races that, so poll.
        job_status = None
        for _ in range(RAYJOB_TIMEOUT):
            job_status = rayjob.client.get_status(rayjob.name, rayjob.namespace).get("jobStatus")
            if job_status == "RUNNING":
                break
            time.sleep(1)

        assert job_status == "RUNNING", job_status

        # make sure a @remote function runs inside the cluster
        # not in localhost
        assert rayjob.cluster_name in ray.get(get_hostname.remote())

        rayjob_description = rayjob.client.get(rayjob.name, namespace=rayjob.namespace)
        assert rayjob_description["metadata"]["labels"]["dagster/run-id"] == context.run_id


def test_interactive_rayjob(
    interactive_rayjob_resource: KubeRayCluster,
    k8s_with_kuberay: AClusterManager,
):
    @dg.asset
    # testing RayResource type annotation too!
    def my_asset(context: dg.AssetExecutionContext, interactive_rayjob: RayResource) -> None:
        # port-forward to the head node
        # because it's not possible to access it otherwise

        assert isinstance(interactive_rayjob, KubeRayInteractiveJob)

        ensure_interactive_rayjob_correctness(
            interactive_rayjob,
            k8s_with_kuberay,
            context,
        )

    dg.materialize_to_memory(
        [my_asset],
        resources={"interactive_rayjob": interactive_rayjob_resource},
    )


def _sharing_job(**kwargs: Any) -> KubeRayInteractiveJob:
    return KubeRayInteractiveJob(cluster_sharing=ClusterSharing(enabled=True), **kwargs)


@pytest.mark.parametrize(
    ("make_resource", "match"),
    [
        # the RayCluster is part of the RayJob, and KubeRay rejects these in a RayJob
        (
            lambda: KubeRayInteractiveJob(
                ray_job=InteractiveRayJobConfig(spec=InteractiveRayJobSpec(ray_cluster_spec=idle_termination_spec()))
            ),
            "does not support idle_termination_options for RayJob",
        ),
        (
            lambda: _sharing_job(
                ray_job=InteractiveRayJobConfig(spec=InteractiveRayJobSpec(cluster_selector={"ray.io/cluster": "x"}))
            ),
            "sets ray_job.spec.cluster_selector to the shared RayCluster",
        ),
        (
            lambda: _sharing_job(ray_job=InteractiveRayJobConfig(spec=InteractiveRayJobSpec(ray_cluster_spec=None))),
            "creates the shared RayCluster from ray_job.spec.ray_cluster_spec",
        ),
        (
            lambda: _sharing_job(ray_job=InteractiveRayJobConfig(spec=InteractiveRayJobSpec(suspend=True))),
            "does not support suspending a RayJob that runs on an existing RayCluster",
        ),
    ],
)
def test_rejects_what_kuberay_rejects(make_resource, match: str) -> None:
    with pytest.raises(ValidationError, match=match):
        make_resource()


def test_cluster_sharing_allows_raycluster_only_options() -> None:
    """With cluster sharing, `ray_cluster_spec` becomes a standalone `RayCluster`, which supports idle termination."""
    _sharing_job(ray_job=InteractiveRayJobConfig(spec=InteractiveRayJobSpec(ray_cluster_spec=idle_termination_spec())))


@pytest.mark.parametrize(
    ("cleanup", "failed", "locked", "deletes_job", "deletes_cluster"),
    [
        ("always", False, False, True, True),
        ("always", False, True, True, False),
        ("on_exception", False, False, False, False),
        ("on_exception", True, False, True, True),
        ("on_exception", True, True, True, False),
        ("never", True, False, False, False),
    ],
)
def test_cluster_sharing_cleanup(
    cleanup: Literal["always", "on_exception", "never"],
    failed: bool,
    locked: bool,
    deletes_job: bool,
    deletes_cluster: bool,
) -> None:
    """The step's `RayJob` follows the cleanup policy, and so does the shared cluster, but only once it's unlocked."""
    resource = _sharing_job(lifecycle=Lifecycle(cleanup=cleanup))
    resource._name = "step-job"
    resource._cluster_name = "shared"
    ray_cluster_client = MagicMock()
    alive_locks = [MagicMock(identifier="other-step")] if locked else []

    with (
        patch.object(KubeRayInteractiveJob, "ray_cluster_client", new_callable=PropertyMock) as ray_cluster_client_prop,
        patch.object(KubeRayInteractiveJob, "delete") as delete_job,
        patch.object(KubeRayInteractiveJob, "get_cluster_sharing_alive_locks", return_value=alive_locks),
    ):
        ray_cluster_client_prop.return_value = ray_cluster_client
        resource.cleanup(MagicMock(), RuntimeError("step failed") if failed else None)

    assert delete_job.called == deletes_job
    if deletes_cluster:
        ray_cluster_client.delete.assert_called_once_with("shared", namespace=resource.namespace)
    else:
        ray_cluster_client.delete.assert_not_called()


# shared clusters are labeled with it, and matched on it, so only the steps of one test share a cluster
SHARING_TEST_LABEL = "dagster-ray/test"

# the steps connect through port-forwarding themselves. The resource's default cleanup policy keeps their RayJobs, so
# the test can check them
SHARED_STEP_LIFECYCLE = Lifecycle(connect=False, cleanup="on_exception")


def _skip_without_cluster_sharing_support(kuberay_version: str) -> None:
    if Version(kuberay_version) < Version(MIN_KUBERAY_VERSION):
        pytest.skip(f"KubeRay {MIN_KUBERAY_VERSION} is required to use interactive mode with RayJob")


def shared_interactive_job(
    image: str, head_group_spec: dict[str, Any], sharing_id: str, **kwargs: Any
) -> KubeRayInteractiveJob:
    """A `KubeRayInteractiveJob` sharing its cluster with the other steps using the same `sharing_id`.

    Its labels match the sharing label, so `kwargs` overriding `cluster_sharing` have to match it too.
    """
    return KubeRayInteractiveJob(
        **{
            "image": image,
            "client": RayJobClient(kube_config=PYTEST_KUBECONFIG, kube_context=KUBERNETES_CONTEXT),
            "ray_job": InteractiveRayJobConfig(
                metadata={"namespace": NAMESPACE, "labels": {SHARING_TEST_LABEL: sharing_id}},
                spec=InteractiveRayJobSpec(
                    ray_cluster_spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=[]),
                    # KubeRay would delete a RayCluster of the RayJob's own right away, but a shared one must stay
                    ttl_seconds_after_finished=0,
                ),
            ),
            "cluster_sharing": ClusterSharing(enabled=True, match_labels={SHARING_TEST_LABEL: sharing_id}),
            "redis_port": get_random_free_port(),
            "timeout": RAYJOB_TIMEOUT,
            **kwargs,
        }
    )


@contextmanager
def connected(rayjob: KubeRayInteractiveJob, context: dg.AssetExecutionContext) -> Iterator[None]:
    """Connect the step to its cluster through port-forwarding, and wait for KubeRay to see its Ray job running."""
    with supervised_port_forward(f"svc/{rayjob.cluster_name}-head-svc", cast(int, rayjob.redis_port), 10001):
        # hack the _host attribute to point to the port-forwarded address
        rayjob._host = "127.0.0.1"
        rayjob.connect(context)  # normally this would happen automatically during resource setup
        _wait_for_job_status(rayjob.client, rayjob.name, "RUNNING")
        # the Ray tasks run in the shared cluster, not here
        assert rayjob.cluster_name in ray.get(get_hostname.remote())
        # the resource disconnects on cleanup, which ends the step's Ray job
        yield


def _wait_for_job_status(client: RayJobClient, name: str, job_status: str) -> None:
    """KubeRay populates `jobStatus` from the Ray dashboard a few reconcile cycles after `jobId` is set."""
    status: dict[str, Any] = {}
    deadline = time.monotonic() + RAYJOB_TIMEOUT
    while time.monotonic() < deadline:
        status = cast(dict[str, Any], client.get_status(name, NAMESPACE))
        if status.get("jobStatus") == job_status:
            return
        time.sleep(1)
    raise AssertionError(f"RayJob {name} never reached jobStatus {job_status}: {status}")


def _assert_runs_on_shared_cluster(rayjob_client: RayJobClient, name: str, cluster_name: str) -> None:
    """The `RayJob` selects the shared cluster instead of creating one."""
    spec = rayjob_client.get(name, namespace=NAMESPACE)["spec"]
    assert spec["clusterSelector"] == {"ray.io/cluster": cluster_name}
    assert "rayClusterSpec" not in spec
    assert rayjob_client.get_status(name, NAMESPACE).get("rayClusterName") == cluster_name


def _shared_cluster(rayjob_client: RayJobClient, sharing_id: str) -> dict[str, Any]:
    (cluster,) = rayjob_client.ray_cluster_client.list(
        namespace=NAMESPACE, label_selector=f"{SHARING_TEST_LABEL}={sharing_id}"
    )["items"]
    assert cluster["metadata"]["labels"]["dagster/cluster-sharing"] == "true"
    return cluster


def test_interactive_rayjob_cluster_sharing(
    k8s_with_kuberay: AClusterManager,
    kuberay_version: str,
    rayjob_client: RayJobClient,
    dagster_ray_image: str,
    head_group_spec: dict[str, Any],
):
    """The second run's step uses the cluster the first one created, and each step gets its own `RayJob`.

    Finishing a `RayJob` doesn't delete the shared cluster, even with `ttlSecondsAfterFinished: 0`.
    """
    _skip_without_cluster_sharing_support(kuberay_version)
    sharing_id = uuid.uuid4().hex[:8]

    @dg.asset
    def my_asset(context: dg.AssetExecutionContext, interactive_rayjob: KubeRayInteractiveJob) -> tuple[str, str]:
        assert rayjob_client.get_status(interactive_rayjob.name, NAMESPACE).get("jobDeploymentStatus") == "Waiting"
        with connected(interactive_rayjob, context):
            pass
        return interactive_rayjob.name, interactive_rayjob.cluster_name

    runs = []
    for _ in range(2):
        resource = shared_interactive_job(
            dagster_ray_image, head_group_spec, sharing_id, lifecycle=SHARED_STEP_LIFECYCLE
        )
        result = dg.materialize([my_asset], resources={"interactive_rayjob": resource})
        runs.append((result.run_id, *result.output_for_node("my_asset")))

    (run_1, job_1, cluster_name), (run_2, job_2, cluster_name_2) = runs
    assert cluster_name_2 == cluster_name, "the second run created a cluster instead of using the shared one"

    cluster = _shared_cluster(rayjob_client, sharing_id)
    assert cluster["metadata"]["name"] == cluster_name
    assert cluster["metadata"]["labels"]["dagster/run-id"] == run_1
    assert {lock.run_id for lock in ClusterSharingLock.parse_all_locks(cluster["metadata"]["annotations"])} == {
        run_1,
        run_2,
    }

    for job in (job_1, job_2):
        _assert_runs_on_shared_cluster(rayjob_client, job, cluster_name)
        # the step disconnected, so its Ray job ended
        _wait_for_job_status(rayjob_client, job, "SUCCEEDED")

    # KubeRay would have deleted the cluster by now if it were the RayJob's
    time.sleep(5)
    assert rayjob_client.ray_cluster_client.get(name=cluster_name, namespace=NAMESPACE)


def _run_concurrent_step(
    barrier: Any, image: str, head_group_spec: dict[str, Any], sharing_id: str
) -> tuple[str, str, str]:
    """Run one step in its own process: a process can only hold one Ray client connection."""

    @dg.asset
    def my_asset(context: dg.AssetExecutionContext, interactive_rayjob: KubeRayInteractiveJob) -> tuple[str, str]:
        with connected(interactive_rayjob, context):
            # both steps are connected, and their RayJobs running, at the same time
            barrier.wait(timeout=RAYJOB_TIMEOUT)
            assert interactive_rayjob.cluster_name in ray.get(get_hostname.remote())
            # neither step disconnects before the other one ran its task
            barrier.wait(timeout=RAYJOB_TIMEOUT)
        return interactive_rayjob.name, interactive_rayjob.cluster_name

    resource = shared_interactive_job(image, head_group_spec, sharing_id, lifecycle=SHARED_STEP_LIFECYCLE)
    result = dg.materialize([my_asset], resources={"interactive_rayjob": resource})
    return result.run_id, *result.output_for_node("my_asset")


def test_interactive_rayjob_cluster_sharing_concurrent_steps(
    k8s_with_kuberay: AClusterManager,
    kuberay_version: str,
    rayjob_client: RayJobClient,
    dagster_ray_image: str,
    head_group_spec: dict[str, Any],
):
    """Two steps starting at the same time create one cluster between them, and run on it at the same time."""
    _skip_without_cluster_sharing_support(kuberay_version)
    sharing_id = uuid.uuid4().hex[:8]

    spawn = multiprocessing.get_context("spawn")
    with spawn.Manager() as manager, spawn.Pool(2) as pool:
        barrier = manager.Barrier(2)  # pyright: ignore[reportAttributeAccessIssue]
        (run_1, job_1, cluster_name), (run_2, job_2, cluster_name_2) = pool.starmap(
            _run_concurrent_step, [(barrier, dagster_ray_image, head_group_spec, sharing_id)] * 2
        )

    assert cluster_name_2 == cluster_name, "the steps ran on different clusters"
    assert job_1 != job_2

    # one of the steps created the cluster, and both locked it
    cluster = _shared_cluster(rayjob_client, sharing_id)
    assert cluster["metadata"]["name"] == cluster_name
    assert cluster["metadata"]["labels"]["dagster/run-id"] in {run_1, run_2}
    assert {lock.run_id for lock in ClusterSharingLock.parse_all_locks(cluster["metadata"]["annotations"])} == {
        run_1,
        run_2,
    }

    for job in (job_1, job_2):
        _assert_runs_on_shared_cluster(rayjob_client, job, cluster_name)


def test_interactive_rayjob_cluster_sharing_cleanup_expired(
    k8s_with_kuberay: AClusterManager,
    kuberay_version: str,
    rayjob_client: RayJobClient,
    dagster_ray_image: str,
    head_group_spec: dict[str, Any],
):
    """Once no lock on the shared cluster is alive, the cleanup policy deletes it along with the step's `RayJob`."""
    _skip_without_cluster_sharing_support(kuberay_version)
    sharing_id = uuid.uuid4().hex[:8]
    resource = shared_interactive_job(
        dagster_ray_image,
        head_group_spec,
        sharing_id,
        lifecycle=Lifecycle(wait=False, cleanup="always"),
        # with a renewal, the lock could still be alive on cleanup
        cluster_sharing=ClusterSharing(
            enabled=True,
            match_labels={SHARING_TEST_LABEL: sharing_id},
            ttl_seconds=0.1,
            heartbeat=ClusterSharingHeartbeat(enabled=False),
        ),
    )

    @dg.asset
    def my_asset(interactive_rayjob: KubeRayInteractiveJob) -> None:
        time.sleep(0.1)

    result = dg.materialize([my_asset], resources={"interactive_rayjob": resource})

    # KubeRay's finalizers remove the objects some time after the deletion
    label_selector = f"dagster/run-id={result.run_id}"
    for client in (rayjob_client, rayjob_client.ray_cluster_client):
        deadline = time.monotonic() + 30
        while active := [
            item["metadata"]["name"]
            for item in client.list(namespace=NAMESPACE, label_selector=label_selector)["items"]
            if item["metadata"].get("deletionTimestamp") is None
        ]:
            assert time.monotonic() < deadline, f"not deleted: {active}"
            time.sleep(1)

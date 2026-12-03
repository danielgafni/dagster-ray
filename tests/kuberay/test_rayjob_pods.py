"""Tests for `RayJobClient.describe_pods`, the pod details in `KubeRayRunLauncher` debug information.

Cluster-free: the Kubernetes API is mocked with real `kubernetes.client` models.
"""

from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock

import pytest

from dagster_ray.kuberay.client import RayJobClient

if TYPE_CHECKING:
    from kubernetes.client import V1ContainerState, V1ContainerStatus, V1Pod, V1PodList

NAMESPACE = "ray"
RAY_JOB = "dagster-run-1234"
CLUSTER = "dagster-run-1234-abcde"
STATUS = {"jobDeploymentStatus": "Running", "jobStatus": "RUNNING", "rayClusterName": CLUSTER}


def oom_killed() -> "V1ContainerState":
    from kubernetes.client import V1ContainerState, V1ContainerStateTerminated

    return V1ContainerState(
        terminated=V1ContainerStateTerminated(
            reason="OOMKilled", exit_code=137, finished_at=datetime(2026, 12, 3, 6, 52, 5, tzinfo=timezone.utc)
        )
    )


def container_status(name: str, restarts: int = 0, last_state: "V1ContainerState | None" = None) -> "V1ContainerStatus":
    from kubernetes.client import V1ContainerStatus

    return V1ContainerStatus(
        name=name, image="img", image_id="id", ready=True, restart_count=restarts, last_state=last_state
    )


def pod(
    name: str, containers: "list[V1ContainerStatus]", node_type: str | None = None, phase: str = "Running"
) -> "V1Pod":
    from kubernetes.client import V1Container, V1ObjectMeta, V1Pod, V1PodSpec, V1PodStatus

    return V1Pod(
        metadata=V1ObjectMeta(name=name, labels={"ray.io/node-type": node_type} if node_type else {}),
        # the Ray container comes first, as in KubeRay's pods
        spec=V1PodSpec(containers=[V1Container(name=c.name) for c in containers]),
        status=V1PodStatus(phase=phase, container_statuses=containers),
    )


def client_with_pods(ray_pods: "list[V1Pod]", submitter_pods: "list[V1Pod]") -> tuple[RayJobClient, MagicMock]:
    from kubernetes.client import V1PodList

    client = RayJobClient(api_client=MagicMock())
    core_api = MagicMock()

    def list_namespaced_pod(namespace: str, label_selector: str) -> "V1PodList":
        assert namespace == NAMESPACE
        pods = {f"ray.io/cluster={CLUSTER}": ray_pods, f"job-name={RAY_JOB}": submitter_pods}[label_selector]
        return V1PodList(items=pods)

    def read_namespaced_pod_log(name: str, namespace: str, **kwargs: Any) -> str:
        when = "before restart" if kwargs["previous"] else "current"
        return f"{name}/{kwargs['container']} {when} logs\n"

    core_api.list_namespaced_pod.side_effect = list_namespaced_pod
    core_api.read_namespaced_pod_log.side_effect = read_namespaced_pod_log
    client._core_v1_api = core_api
    return client, core_api


@pytest.fixture
def submitter() -> "V1Pod":
    return pod("dagster-run-1234-sub", [container_status("ray-job-submitter")], phase="Failed")


def test_describe_pods_explains_an_oom_killed_head(submitter: "V1Pod") -> None:
    """An OOM-killed head loses its Ray jobs, and KubeRay's submitter submits them again: Dagster then sees a second
    run worker and fails the run with a message that doesn't mention the restart."""
    head = pod(
        f"{CLUSTER}-head",
        [container_status("ray-head", restarts=1, last_state=oom_killed()), container_status("autoscaler")],
        node_type="head",
    )
    client, _ = client_with_pods([head], [submitter])

    description = client.describe_pods(RAY_JOB, NAMESPACE, STATUS)

    assert (
        f"Ray pod {CLUSTER}-head, container ray-head: restarts=1, last terminated with OOMKilled (exit code 137)"
        in description
    )
    assert f"{CLUSTER}-head/ray-head before restart logs" in description
    assert f"Ray head of RayCluster {NAMESPACE}/{CLUSTER} restarted" in description
    assert "may have run twice" in description
    # the submitter's logs follow the Ray job, so they hold the run worker's output
    assert "Submitter pod dagster-run-1234-sub: phase=Failed, restarts=0" in description
    assert "dagster-run-1234-sub/None current logs" in description


@pytest.mark.parametrize(
    ("node_type", "restarted"),
    [
        # a sidecar restart doesn't touch Ray
        ("head", "autoscaler"),
        # a worker restart doesn't lose the cluster's jobs
        ("worker", "ray-worker"),
    ],
)
def test_describe_pods_only_warns_about_ray_head_restarts(node_type: str, restarted: str) -> None:
    names = [f"ray-{node_type}", "autoscaler"]
    containers = [container_status(name, restarts=int(name == restarted)) for name in names]
    client, _ = client_with_pods([pod("ray-pod", containers, node_type=node_type)], [])

    description = client.describe_pods(RAY_JOB, NAMESPACE, STATUS)

    assert f"container {restarted}: restarts=1" in description
    assert "restarted, which loses its Ray jobs" not in description


def test_describe_pods_without_a_ray_cluster(submitter: "V1Pod") -> None:
    """Before KubeRay creates the RayCluster, only the submitter can be described."""
    client, core_api = client_with_pods([], [submitter])

    description = client.describe_pods(RAY_JOB, NAMESPACE, {"jobDeploymentStatus": "Initializing"})

    assert description.startswith("Submitter pod dagster-run-1234-sub")
    core_api.list_namespaced_pod.assert_called_once_with(NAMESPACE, label_selector=f"job-name={RAY_JOB}")


def test_describe_pods_without_permission_to_list_pods() -> None:
    """Pod permissions are optional for `KubeRayRunLauncher`, so their absence is reported, not raised."""
    from kubernetes.client import ApiException

    client, core_api = client_with_pods([], [])
    core_api.list_namespaced_pod.side_effect = ApiException(status=403, reason="Forbidden")

    description = client.describe_pods(RAY_JOB, NAMESPACE, STATUS)

    assert description.count("missing `list` permission on `pods`") == 2


def test_describe_pods_without_permission_to_read_logs(submitter: "V1Pod") -> None:
    from kubernetes.client import ApiException

    client, core_api = client_with_pods([], [submitter])
    core_api.read_namespaced_pod_log.side_effect = ApiException(status=403, reason="Forbidden")

    description = client.describe_pods(RAY_JOB, NAMESPACE, STATUS)

    assert "Submitter pod dagster-run-1234-sub" in description
    assert "missing `get` permission on `pods/log`" in description


def test_describe_pods_on_unexpected_errors() -> None:
    client, core_api = client_with_pods([], [])
    core_api.list_namespaced_pod.side_effect = ConnectionError("apiserver unreachable")

    assert "could not be listed: apiserver unreachable" in client.describe_pods(RAY_JOB, NAMESPACE, STATUS)

import copy
import socket
import threading
import time
import warnings
from datetime import datetime, timedelta
from typing import Any, cast
from unittest.mock import MagicMock, call, patch

import dagster as dg
import pytest
import ray  # noqa: TID253
from packaging.version import Version
from pytest_kubernetes.providers import AClusterManager
from tempenv import TemporaryEnvironment

from dagster_ray import Lifecycle, RayResource
from dagster_ray._base.cluster_sharing_lock import ClusterSharingLock
from dagster_ray.configs import DAGSTER_RAY_CLUSTER_EXPIRATION_SECONDS_ENV_VAR
from dagster_ray.kuberay import (
    KubeRayCluster,
    KubeRayClusterClientResource,
    RayClusterConfig,
    cleanup_expired_kuberay_clusters,
)
from dagster_ray.kuberay.client import RayClusterClient
from dagster_ray.kuberay.configs import (
    DEFAULT_AUTOSCALER_OPTIONS,
    MIN_RAY_VERSION_FOR_IDLE_TERMINATION,
    ClusterSharing,
    ClusterSharingHeartbeat,
    IdleTerminationOptions,
    RayClusterSpec,
)
from dagster_ray.kuberay.jobs import delete_kuberay_clusters
from dagster_ray.kuberay.ops import DeleteKubeRayClustersConfig, RayClusterRef
from dagster_ray.kuberay.utils import k8s_service_fqdn
from tests.kuberay.conftest import KUBERNETES_CONTEXT
from tests.kuberay.utils import NAMESPACE, get_random_free_port, ray_client_server_logs
from tests.utils import CodeLocationOrigin  # pyright: ignore[reportAttributeAccessIssue]

TESTING_LABELS = {"dagster/code-location": "test_location"}


def delete_shared_rayclusters(raycluster_client: RayClusterClient | KubeRayClusterClientResource):
    raycluster_client = (
        raycluster_client
        if isinstance(raycluster_client, RayClusterClient)
        else RayClusterClient(kube_config=raycluster_client.kube_config, kube_context=raycluster_client.kube_context)
    )
    from kubernetes.client.exceptions import ApiException

    clusters = raycluster_client.list(namespace=NAMESPACE).get("items", [])
    for cluster in clusters:
        if cluster["metadata"].get("labels", {}).get("dagster/cluster-sharing") == "true":
            try:
                raycluster_client.delete(name=cluster["metadata"]["name"], namespace=cluster["metadata"]["namespace"])
            except ApiException as e:
                # the cluster can be deleted between listing and deleting, e.g. by the previous test's cleanup
                if e.status != 404:
                    raise


@pytest.fixture(scope="session")
def raycluster_client_resource(k8s_with_kuberay: AClusterManager):
    return KubeRayClusterClientResource(kube_config=str(k8s_with_kuberay.kubeconfig), kube_context=KUBERNETES_CONTEXT)


@pytest.fixture(scope="session")
def raycluster_client(k8s_with_kuberay: AClusterManager):
    return RayClusterClient(kube_config=str(k8s_with_kuberay.kubeconfig), kube_context=KUBERNETES_CONTEXT)


@pytest.fixture
def shared_clusters_cleanup(raycluster_client: RayClusterClient):
    delete_shared_rayclusters(raycluster_client)
    yield
    delete_shared_rayclusters(raycluster_client)


def test_instantiate_defaults():
    _ = KubeRayCluster()


@pytest.fixture(scope="session")
def ray_cluster_resource(
    k8s_with_kuberay: AClusterManager,
    raycluster_client_resource: KubeRayClusterClientResource,
    dagster_ray_image: str,
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
) -> KubeRayCluster:
    redis_port = get_random_free_port()

    return KubeRayCluster(
        image=dagster_ray_image,
        # have have to first run port-forwarding with minikube
        # we can only init ray after that
        lifecycle=Lifecycle(connect=False),
        client=raycluster_client_resource,
        ray_cluster=RayClusterConfig(
            metadata={"namespace": NAMESPACE, "labels": TESTING_LABELS},
            spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=worker_group_specs),
        ),
        redis_port=redis_port,
    )


@pytest.fixture(scope="session")
def ray_cluster_resource_skip_cleanup(
    k8s_with_kuberay: AClusterManager,
    dagster_ray_image: str,
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
    raycluster_client_resource: KubeRayClusterClientResource,
) -> KubeRayCluster:
    return KubeRayCluster(
        image=dagster_ray_image,
        # have have to first run port-forwarding with minikube
        # we can only init ray after that
        lifecycle=Lifecycle(
            connect=False,
            cleanup="never",
        ),
        client=raycluster_client_resource,
        ray_cluster=RayClusterConfig(
            metadata={"namespace": NAMESPACE, "labels": TESTING_LABELS},
            spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=worker_group_specs),
        ),
        redis_port=get_random_free_port(),
    )


@pytest.fixture(scope="session")
def ray_cluster_resource_skip_create(
    k8s_with_kuberay: AClusterManager,
    dagster_ray_image: str,
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
    raycluster_client_resource: KubeRayClusterClientResource,
) -> KubeRayCluster:
    return KubeRayCluster(
        image=dagster_ray_image,
        # have have to first run port-forwarding with minikube
        # we can only init ray after that
        lifecycle=Lifecycle(create=False),
        client=raycluster_client_resource,
        ray_cluster=RayClusterConfig(
            metadata={"namespace": NAMESPACE, "labels": TESTING_LABELS},
            spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=worker_group_specs),
        ),
        redis_port=get_random_free_port(),
    )


@pytest.fixture(scope="session")
def ray_cluster_resource_skip_wait(
    k8s_with_kuberay: AClusterManager,
    dagster_ray_image: str,
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
    raycluster_client_resource: KubeRayClusterClientResource,
) -> KubeRayCluster:
    return KubeRayCluster(
        image=dagster_ray_image,
        # have have to first run port-forwarding with minikube
        # we can only init ray after that
        lifecycle=Lifecycle(wait=False),
        client=raycluster_client_resource,
        ray_cluster=RayClusterConfig(
            metadata={"namespace": NAMESPACE, "labels": TESTING_LABELS},
            spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=worker_group_specs),
        ),
        redis_port=get_random_free_port(),
    )


@ray.remote
def get_hostname():
    return socket.gethostname()


def ensure_kuberay_cluster_correctness(
    ray_cluster: KubeRayCluster,
    k8s_with_kuberay: AClusterManager,
    context: dg.AssetExecutionContext,
    created_by_this_run: bool = True,
):
    with k8s_with_kuberay.port_forwarding(
        target=f"svc/{ray_cluster.name}-head-svc",
        source_port=cast(int, ray_cluster.redis_port),
        target_port=10001,
        namespace=ray_cluster.namespace,
    ):
        # now we can access the head node
        # hack the _host attribute to point to the port-forwarded address
        ray_cluster._host = "127.0.0.1"
        try:
            ray_cluster.connect(context)  # normally this would happen automatically during resource setup
        except Exception as e:
            logs = ray_client_server_logs(k8s_with_kuberay, ray_cluster.namespace, ray_cluster.name)
            raise AssertionError(f"Connecting to Ray failed. Ray Client server logs from the head pod:\n{logs}") from e
        assert ray_cluster.context is not None

        # make sure a @remote function runs inside the cluster
        # not in localhost
        assert ray_cluster.name in ray.get(get_hostname.remote())

        if created_by_this_run:
            ray_cluster_description = ray_cluster.client.get(ray_cluster.name, namespace=ray_cluster.namespace)
            assert ray_cluster_description["metadata"]["labels"]["dagster/run-id"] == context.run_id


def test_kuberay_cluster_resource(
    ray_cluster_resource: KubeRayCluster,
    k8s_with_kuberay: AClusterManager,
    raycluster_client: RayClusterClient,
):
    @dg.asset
    # testing RayResource type annotation too!
    def my_asset(context: dg.AssetExecutionContext, ray_cluster: RayResource) -> None:
        # port-forward to the head node
        # because it's not possible to access it otherwise

        assert isinstance(ray_cluster, KubeRayCluster)

        ensure_kuberay_cluster_correctness(
            ray_cluster,
            k8s_with_kuberay,
            context,
        )

    result = dg.materialize_to_memory(
        [my_asset],
        resources={"ray_cluster": ray_cluster_resource},
    )

    # make sure the RayCluster is cleaned up

    assert (
        len(
            raycluster_client.list(
                namespace=ray_cluster_resource.namespace, label_selector=f"dagster/run-id={result.run_id}"
            )["items"]
        )
        == 0
    )


def test_kuberay_cluster_resource_skip_create(
    ray_cluster_resource_skip_create: KubeRayCluster,
    k8s_with_kuberay: AClusterManager,
):
    @dg.asset
    def my_asset(context: dg.AssetExecutionContext, ray_cluster: RayResource) -> None:
        assert isinstance(ray_cluster, KubeRayCluster)

        # call create and wait manually
        ray_cluster.create(context)
        ray_cluster.wait(context)

        ensure_kuberay_cluster_correctness(
            ray_cluster,
            k8s_with_kuberay,
            context,
        )

    dg.materialize_to_memory(
        [my_asset],
        resources={"ray_cluster": ray_cluster_resource_skip_create},
    )


def test_kuberay_cluster_resource_skip_wait(
    ray_cluster_resource_skip_wait: KubeRayCluster,
    k8s_with_kuberay: AClusterManager,
):
    @dg.asset
    def my_asset(context: dg.AssetExecutionContext, ray_cluster: RayResource) -> None:
        assert isinstance(ray_cluster, KubeRayCluster)

        # call wait manually
        ray_cluster.wait(context)

        ensure_kuberay_cluster_correctness(
            ray_cluster,
            k8s_with_kuberay,
            context,
        )

    dg.materialize_to_memory(
        [my_asset],
        resources={"ray_cluster": ray_cluster_resource_skip_wait},
    )


def test_ray_cluster_builder_debug():
    kuberay_cluster = KubeRayCluster(enable_debug_post_mortem=True, image="test")
    kuberay_cluster._cluster_name = "test-cluster"

    ray_cluster_config = kuberay_cluster.ray_cluster.to_k8s(
        env_vars=kuberay_cluster.get_env_vars_to_inject(), labels={"foo": "bar"}, image="test"
    )
    assert ray_cluster_config["metadata"]["labels"]["foo"] == "bar"
    for group_spec in [ray_cluster_config["spec"]["headGroupSpec"], *ray_cluster_config["spec"]["workerGroupSpecs"]]:
        for container in group_spec["template"]["spec"]["containers"]:
            assert {"name": "RAY_DEBUG_POST_MORTEM", "value": "1"} in container["env"], container

    kuberay_cluster = KubeRayCluster(enable_tracing=True)
    kuberay_cluster._cluster_name = "test-cluster"
    ray_cluster_config = kuberay_cluster.ray_cluster.to_k8s(
        env_vars=kuberay_cluster.get_env_vars_to_inject(), image="test"
    )
    for group_spec in [ray_cluster_config["spec"]["headGroupSpec"], *ray_cluster_config["spec"]["workerGroupSpecs"]]:
        for container in group_spec["template"]["spec"]["containers"]:
            assert {"name": "RAY_PROFILING", "value": "1"} in container["env"], container

    kuberay_cluster = KubeRayCluster(enable_actor_task_logging=True)
    kuberay_cluster._cluster_name = "test-cluster"
    ray_cluster_config = kuberay_cluster.ray_cluster.to_k8s(
        env_vars=kuberay_cluster.get_env_vars_to_inject(), image="test"
    )
    kuberay_cluster._cluster_name = "test-cluster"
    for group_spec in [ray_cluster_config["spec"]["headGroupSpec"], *ray_cluster_config["spec"]["workerGroupSpecs"]]:
        for container in group_spec["template"]["spec"]["containers"]:
            assert {"name": "RAY_ENABLE_RECORD_ACTOR_TASK_LOGGING", "value": "1"} in container["env"], container


def test_cleanup_expired_kuberay_clusters_sensor_skip(
    code_location_origin: CodeLocationOrigin,
    dagster_instance: dg.DagsterInstance,
    raycluster_client: RayClusterClient,
    shared_clusters_cleanup,
):
    # run the sensor - it shouldn't request any runs
    context = dg.build_sensor_context(instance=dagster_instance)
    context._code_location_origin = code_location_origin
    for item in cleanup_expired_kuberay_clusters(  # pyright: ignore[reportGeneralTypeIssues,reportOptionalIterable]
        context, raycluster_client=raycluster_client
    ):
        assert isinstance(item, dg.SkipReason)


# TODO: investigate whether this could be reduced without risking on flakiness
TESTING_CLUSTER_EXPIRATION_SECONDS = 10


def test_cleanup_expired_kuberay_clusters_sensor_cluster_sharing_request(
    k8s_with_kuberay: AClusterManager,
    dagster_ray_image: str,
    code_location_origin: CodeLocationOrigin,
    dagster_instance: dg.DagsterInstance,
    raycluster_client_resource: KubeRayClusterClientResource,
    raycluster_client: RayClusterClient,
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
    shared_clusters_cleanup,
):
    # run the sensor - it shouldn't request any runs
    context = dg.build_sensor_context(instance=dagster_instance)
    context._code_location_origin = code_location_origin
    for item in cleanup_expired_kuberay_clusters(  # pyright: ignore[reportGeneralTypeIssues,reportOptionalIterable]
        context, raycluster_client=raycluster_client
    ):
        assert isinstance(item, dg.SkipReason)

    ray_cluster = KubeRayCluster(
        image=dagster_ray_image,
        # have have to first run port-forwarding with minikube
        # we can only init ray after that
        lifecycle=Lifecycle(wait=False),
        client=raycluster_client_resource,
        ray_cluster=RayClusterConfig(
            # dagster/code-location should be added manually since there is no (normal) way to set the code location name for `dg.materialize`
            metadata={"namespace": NAMESPACE, "labels": TESTING_LABELS},
            spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=worker_group_specs),
        ),
        redis_port=get_random_free_port(),
        cluster_sharing=ClusterSharing(enabled=True, ttl_seconds=TESTING_CLUSTER_EXPIRATION_SECONDS),
    )

    @dg.asset
    def my_asset(context: dg.AssetExecutionContext, ray_cluster: RayResource):
        return "Hello, World!"

    res = dg.materialize(assets=[my_asset], resources={"ray_cluster": ray_cluster})
    clusters = raycluster_client.list(
        namespace=ray_cluster.namespace,
        label_selector=f"dagster/run-id={res.run_id}",
    )["items"]

    # cluster should not be cleaned up yet since it has a TTL of 10 seconds
    assert len(clusters) == 1
    cluster = clusters[0]

    assert cluster["metadata"]["labels"].get("dagster/cluster-sharing") == "true"
    assert cluster["metadata"]["labels"].get("dagster/code-location") == "test_location"

    locks = ClusterSharingLock.parse_all_locks(cluster["metadata"]["annotations"])
    assert len(locks) == 1
    lock = locks[0]
    assert lock.ttl_seconds == TESTING_CLUSTER_EXPIRATION_SECONDS
    assert not lock.is_expired

    # wait until the lock expires
    time.sleep((lock.expired_at - datetime.now()).total_seconds() + 0.5)

    assert lock.is_expired

    # run the sensor - it should request a run
    context = dg.build_sensor_context(instance=dagster_instance)
    context._code_location_origin = code_location_origin
    for item in cleanup_expired_kuberay_clusters(  # pyright: ignore[reportGeneralTypeIssues,reportOptionalIterable]
        context, raycluster_client=raycluster_client
    ):
        assert isinstance(item, dg.RunRequest)
        assert (
            item.run_config["ops"]["delete_kuberay_clusters_op"]["config"]["clusters"][0]["name"]
            == cluster["metadata"]["name"]
        )


def test_cleanup_expired_kuberay_clusters_sensor_no_cluster_sharing_request(
    code_location_origin: CodeLocationOrigin,
    dagster_instance: dg.DagsterInstance,
    raycluster_client: RayClusterClient,
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
    dagster_ray_image: str,
    raycluster_client_resource: KubeRayClusterClientResource,
):
    ray_cluster = KubeRayCluster(
        image=dagster_ray_image,
        lifecycle=Lifecycle(wait=False, cleanup="never"),
        client=raycluster_client_resource,
        ray_cluster=RayClusterConfig(
            metadata={"namespace": NAMESPACE, "labels": TESTING_LABELS},
            spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=worker_group_specs),
        ),
        redis_port=get_random_free_port(),
    )

    with TemporaryEnvironment(
        {DAGSTER_RAY_CLUSTER_EXPIRATION_SECONDS_ENV_VAR: str(int(TESTING_CLUSTER_EXPIRATION_SECONDS))}
    ):
        # run the sensor - it shouldn't request any runs
        context = dg.build_sensor_context(instance=dagster_instance)
        context._code_location_origin = code_location_origin
        for item in cleanup_expired_kuberay_clusters(  # pyright: ignore[reportGeneralTypeIssues,reportOptionalIterable]
            context, raycluster_client=raycluster_client
        ):
            assert isinstance(item, dg.SkipReason)

        @dg.asset
        def my_asset(context: dg.AssetExecutionContext, ray_cluster: RayResource):
            return "Hello, World!"

        res = dg.materialize(assets=[my_asset], resources={"ray_cluster": ray_cluster})
        clusters = raycluster_client.list(
            namespace=ray_cluster.namespace,
            label_selector=f"dagster/run-id={res.run_id}",
        )["items"]
        assert len(clusters) == 1
        cluster = clusters[0]

        # run the sensor - it shouldn't request any runs yet
        context = dg.build_sensor_context(instance=dagster_instance)
        context._code_location_origin = code_location_origin
        for item in cleanup_expired_kuberay_clusters(  # pyright: ignore[reportGeneralTypeIssues,reportOptionalIterable]
            context, raycluster_client=raycluster_client
        ):
            assert isinstance(item, dg.SkipReason)

        time.sleep(TESTING_CLUSTER_EXPIRATION_SECONDS)

        # run the sensor - it should request a run
        context = dg.build_sensor_context(instance=dagster_instance)
        context._code_location_origin = code_location_origin
        for item in cleanup_expired_kuberay_clusters(  # pyright: ignore[reportGeneralTypeIssues,reportOptionalIterable]
            context, raycluster_client=raycluster_client
        ):
            assert isinstance(item, dg.RunRequest)
            assert (
                item.run_config["ops"]["delete_kuberay_clusters_op"]["config"]["clusters"][0]["name"]
                == cluster["metadata"]["name"]
            )


def test_cluster_sharing(
    k8s_with_kuberay: AClusterManager,
    dagster_ray_image: str,
    raycluster_client_resource: KubeRayClusterClientResource,
    raycluster_client: RayClusterClient,
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
    dagster_instance: dg.DagsterInstance,
    code_location_origin: CodeLocationOrigin,
    shared_clusters_cleanup,
):
    ray_cluster = KubeRayCluster(
        image=dagster_ray_image,
        # have have to first run port-forwarding with minikube
        # we can only init ray after that
        lifecycle=Lifecycle(wait=False),
        client=raycluster_client_resource,
        ray_cluster=RayClusterConfig(
            metadata={"namespace": NAMESPACE, "labels": TESTING_LABELS},
            spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=worker_group_specs),
        ),
        redis_port=get_random_free_port(),
        cluster_sharing=ClusterSharing(enabled=True),
    )

    @dg.asset
    def my_asset(context: dg.AssetExecutionContext, ray_cluster: RayResource):
        annotations = ray_cluster.get_sharing_lock_annotations(context)
        assert len(list(filter(lambda x: x.startswith(f"dagster/lock-{context.run_id}"), annotations.keys()))) == 1
        return "Hello, World!"

    res = dg.materialize(assets=[my_asset], resources={"ray_cluster": ray_cluster})

    # with cluster sharing enabled the cluster should not be cleaned up
    clusters = raycluster_client.list(
        namespace=ray_cluster.namespace,
        label_selector=f"dagster/run-id={res.run_id}",
    )["items"]
    assert len(clusters) == 1

    cluster = clusters[0]

    assert cluster["metadata"]["labels"].get("dagster/cluster-sharing") == "true"

    locks = ClusterSharingLock.parse_all_locks(cluster["metadata"]["annotations"])
    assert len(locks) == 1
    lock = locks[0]
    assert lock.run_id == res.run_id
    assert lock.created_at + timedelta(seconds=cast(float, lock.ttl_seconds)) > datetime.now()
    assert not lock.is_expired

    # run the sensor - it shouldn't request any runs

    context = dg.build_sensor_context(instance=dagster_instance)
    context._code_location_origin = code_location_origin

    for item in cleanup_expired_kuberay_clusters(context, raycluster_client=raycluster_client):  # pyright: ignore[reportGeneralTypeIssues,reportOptionalIterable]
        assert isinstance(item, dg.SkipReason)

    # run the asset again, it shouldn't create a new RayCluster this time

    res_2 = dg.materialize(assets=[my_asset], resources={"ray_cluster": ray_cluster})

    # the old cluster should still be around and it should contain the new run in one of the lock annotations
    updated_cluster = raycluster_client.list(
        namespace=ray_cluster.namespace,
        label_selector=f"dagster/run-id={res.run_id}",
    )["items"][0]

    assert cluster["metadata"]["labels"] == updated_cluster["metadata"]["labels"]
    locks = ClusterSharingLock.parse_all_locks(updated_cluster["metadata"]["annotations"])
    assert len(locks) == 2
    assert locks[0].run_id != locks[1].run_id

    # the new run should not have any clusters associated with it
    assert (
        len(
            raycluster_client.list(
                namespace=ray_cluster.namespace,
                label_selector=f"dagster/run-id={res_2.run_id}",
            )["items"]
        )
        == 0
    )


def test_cluster_sharing_cleanup_expired(
    dagster_ray_image: str,
    raycluster_client_resource: KubeRayClusterClientResource,
    raycluster_client: RayClusterClient,
    head_group_spec: dict[str, Any],
    worker_group_specs: list[dict[str, Any]],
    shared_clusters_cleanup,
):
    ray_cluster = KubeRayCluster(
        image=dagster_ray_image,
        # have have to first run port-forwarding with minikube
        # we can only init ray after that
        lifecycle=Lifecycle(wait=False),
        client=raycluster_client_resource,
        ray_cluster=RayClusterConfig(
            metadata={"namespace": NAMESPACE, "labels": TESTING_LABELS},
            spec=RayClusterSpec(head_group_spec=head_group_spec, worker_group_specs=worker_group_specs),
        ),
        redis_port=get_random_free_port(),
        cluster_sharing=ClusterSharing(enabled=True, ttl_seconds=0.1),
    )

    @dg.asset
    def my_asset(context: dg.AssetExecutionContext, ray_cluster: RayResource):
        time.sleep(0.1)
        return "Hello, World!"

    res = dg.materialize(assets=[my_asset], resources={"ray_cluster": ray_cluster})
    clusters = raycluster_client.list(
        namespace=ray_cluster.namespace,
        label_selector=f"dagster/run-id={res.run_id}",
    )["items"]

    # cluster should be cleaned up since it's only lock has already expired
    assert len(clusters) == 0


MIN_KUBERAY_VERSION_FOR_IDLE_TERMINATION = "1.8.0"
# how often the Ray Autoscaler checks for idleness, 5 seconds by default
AUTOSCALER_UPDATE_INTERVAL_SECONDS = 1


def _wait_for(predicate, timeout: float, message: str) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(message)
        time.sleep(1)


@pytest.mark.parametrize(
    ("policy", "idle_timeout_seconds"),
    [
        ("Delete", 1),
        # the second step connects to the resumed cluster, which must not be suspended again before it does
        ("Suspend", 10),
    ],
)
def test_cluster_sharing_with_idle_termination(
    policy: str,
    idle_timeout_seconds: int,
    kuberay_version: str,
    ray_version: str,
    dagster_ray_image: str,
    k8s_with_kuberay: AClusterManager,
    raycluster_client_resource: KubeRayClusterClientResource,
    raycluster_client: RayClusterClient,
    head_group_spec: dict[str, Any],
    shared_clusters_cleanup,
):
    """A shared cluster outlives its step, so idle termination is what eventually stops it.

    With `Delete` the Ray Autoscaler deletes the `RayCluster`. With `Suspend` it sets
    `spec.idleSuspend`, and the next step resumes the same cluster.
    """
    if Version(kuberay_version) < Version(MIN_KUBERAY_VERSION_FOR_IDLE_TERMINATION):
        pytest.skip(f"KubeRay {MIN_KUBERAY_VERSION_FOR_IDLE_TERMINATION}+ is required for idle termination")
    if Version(ray_version) < Version(MIN_RAY_VERSION_FOR_IDLE_TERMINATION):
        pytest.skip(f"Ray {MIN_RAY_VERSION_FOR_IDLE_TERMINATION}+ is required for idle termination")

    # the pod spec is shared by the session, so it is copied before setting a short grace period: Ray exits on
    # SIGTERM, and suspension waits for the pods to be gone
    head = copy.deepcopy(head_group_spec)
    head["template"]["spec"]["terminationGracePeriodSeconds"] = 5

    def make_resource(lifecycle: Lifecycle) -> KubeRayCluster:
        return KubeRayCluster(
            image=dagster_ray_image,
            lifecycle=lifecycle,
            client=raycluster_client_resource,
            ray_cluster=RayClusterConfig(
                metadata={"namespace": NAMESPACE, "labels": TESTING_LABELS},
                spec=RayClusterSpec(
                    head_group_spec=head,
                    worker_group_specs=[],
                    ray_version=ray_version,
                    enable_in_tree_autoscaling=True,
                    autoscaler_options={
                        **DEFAULT_AUTOSCALER_OPTIONS,
                        "version": "v2",
                        "env": [
                            {"name": "AUTOSCALER_UPDATE_INTERVAL_S", "value": str(AUTOSCALER_UPDATE_INTERVAL_SECONDS)}
                        ],
                        # the defaults are too small for the v2 autoscaler process
                        "resources": {
                            "limits": {"cpu": "500m", "memory": "512Mi"},
                            "requests": {"cpu": "50m", "memory": "256Mi"},
                        },
                    },
                    idle_termination_options=IdleTerminationOptions(
                        timeout_seconds=idle_timeout_seconds,
                        policy=policy,  # pyright: ignore[reportArgumentType]
                    ),
                ),
            ),
            redis_port=get_random_free_port(),
            cluster_sharing=ClusterSharing(enabled=True),
        )

    @dg.asset
    def my_asset(context: dg.AssetExecutionContext, ray_cluster: RayResource) -> None:
        # a connected Dagster step is a Ray driver, so the cluster is not idle while it runs
        assert isinstance(ray_cluster, KubeRayCluster)
        ensure_kuberay_cluster_correctness(ray_cluster, k8s_with_kuberay, context, created_by_this_run=False)

    @dg.asset
    def create_cluster(ray_cluster: RayResource) -> None:
        pass

    # the first step only creates the shared cluster: with no driver to wait for, idle termination can't race it
    res = dg.materialize(
        [create_cluster], resources={"ray_cluster": make_resource(Lifecycle(wait=False, connect=False))}
    )
    assert res.success

    # the sharing lock is alive, so dagster-ray left the cluster running
    (cluster,) = raycluster_client.list(namespace=NAMESPACE, label_selector=f"dagster/run-id={res.run_id}")["items"]
    name = cluster["metadata"]["name"]
    assert cluster["spec"]["idleTerminationOptions"] == {"timeoutSeconds": idle_timeout_seconds, "policy": policy}

    # includes the cluster starting up, since the step didn't wait for it
    timeout = 180
    if policy == "Delete":
        _wait_for(
            lambda: not raycluster_client.get(name=name, namespace=NAMESPACE),
            timeout,
            f"RayCluster {name} was not deleted after being idle",
        )
        return

    _wait_for(
        lambda: raycluster_client.get(name=name, namespace=NAMESPACE).get("spec", {}).get("idleSuspend") is True,
        timeout,
        f"RayCluster {name} was not suspended after being idle",
    )

    # the next step resumes the suspended cluster and runs Ray tasks on it; it connects from the asset, through
    # port-forwarding
    res_2 = dg.materialize([my_asset], resources={"ray_cluster": make_resource(Lifecycle(connect=False))})
    assert res_2.success
    assert not raycluster_client.list(namespace=NAMESPACE, label_selector=f"dagster/run-id={res_2.run_id}")["items"], (
        "a new cluster was created instead of resuming the suspended one"
    )

    resumed = raycluster_client.get(name=name, namespace=NAMESPACE)
    assert resumed["spec"]["idleSuspend"] is False
    assert {lock.run_id for lock in ClusterSharingLock.parse_all_locks(resumed["metadata"]["annotations"])} == {
        res.run_id,
        res_2.run_id,
    }


def test_delete_kuberay_clusters_job(
    ray_cluster_resource_skip_cleanup: KubeRayCluster,
    k8s_with_kuberay: AClusterManager,
    raycluster_client: RayClusterClient,
):
    @dg.asset
    def my_asset(ray_cluster: RayResource):
        return 42

    result = dg.materialize(
        assets=[my_asset],
        resources={
            "ray_cluster": ray_cluster_resource_skip_cleanup,
        },
    )

    clusters = raycluster_client.list(
        namespace=ray_cluster_resource_skip_cleanup.namespace,
        label_selector=f"dagster/run-id={result.run_id}",
    )["items"]

    assert len(clusters) == 1

    delete_kuberay_clusters.execute_in_process(
        resources={
            "raycluster_client": raycluster_client,
        },
        run_config=dg.RunConfig(
            ops={
                "delete_kuberay_clusters_op": DeleteKubeRayClustersConfig(
                    namespace=ray_cluster_resource_skip_cleanup.namespace,
                    clusters=[
                        RayClusterRef(
                            name=clusters[0]["metadata"]["name"],
                        )
                    ],
                )
            }
        ),
    )

    assert not raycluster_client.list(
        namespace=ray_cluster_resource_skip_cleanup.namespace, label_selector=f"dagster/run-id={result.run_id}"
    )["items"]


READY_STATUS = {
    "state": "ready",
    "endpoints": {
        "dashboard": "8265",
        "client": "10001",
        "metrics": "8080",
        "redis": "6379",
        "serve": "8000",
    },
    "head": {"serviceIP": "10.0.0.1", "serviceName": "mycluster-head-svc"},
}


def test_wait_until_ready_returns_service_name():
    client = RayClusterClient(api_client=MagicMock())
    with patch.object(client, "get_status", return_value=READY_STATUS):
        name, endpoints = client.wait_until_ready("mycluster", "default", timeout=10, poll_interval=0)
    assert name == "mycluster-head-svc"
    assert endpoints["dashboard"] == "8265"


def test_job_submission_client_uses_fqdn():
    client = RayClusterClient(api_client=MagicMock())
    with patch.object(client, "get_status", return_value=READY_STATUS):
        with patch("ray.job_submission.JobSubmissionClient") as mock_jsc:
            mock_jsc.return_value = MagicMock()
            with client.job_submission_client("mycluster", "default"):
                pass
    mock_jsc.assert_called_once_with(
        address=f"http://{k8s_service_fqdn('mycluster-head-svc', 'default')}:8265",
        headers=None,
        verify=True,
        cookies=None,
        metadata=None,
    )


def test_place_sharing_lock_patches_annotation_in_place():
    """Lock renewal re-stamps this step's own annotation via a JSON patch on the same key,
    so it overwrites the lock in place (fresh `created_at`) without touching other steps' locks."""
    resource = MagicMock()
    resource.ray_cluster_name = "dg-test-cluster"
    resource.namespace = "ray"
    lock_key = "dagster/lock-run123-abcd1234"
    lock_value = '{"run_id": "run123"}'
    resource.get_sharing_lock_annotations.return_value = {lock_key: lock_value}

    KubeRayCluster._place_sharing_lock(resource, MagicMock())

    resource.ray_cluster_client.update_json_patch.assert_called_once_with(
        name="dg-test-cluster",
        namespace="ray",
        body=[
            {
                "op": "add",
                # '/' in the annotation key is escaped as '~1' per JSON Pointer
                "path": "/metadata/annotations/dagster~1lock-run123-abcd1234",
                "value": lock_value,
            }
        ],
    )


def test_find_shared_cluster_prefers_running_clusters():
    """Idle-suspended clusters come after running ones, since resuming them takes a cluster startup.
    Clusters suspended via `spec.suspend` are skipped: dagster-ray must not override that."""
    resource = MagicMock()
    resource.namespace = "ray"
    resource.ray_cluster_client.list.return_value = {
        "items": [
            {"metadata": {"name": "suspended"}, "spec": {"suspend": True}},
            # set by the Ray Autoscaler under `idleTerminationOptions.policy: Suspend` (KubeRay 1.8.0)
            {"metadata": {"name": "idle-suspended"}, "spec": {"idleSuspend": True}},
            {"metadata": {"name": "resumed"}, "spec": {"suspend": False, "idleSuspend": False}},
            {"metadata": {"name": "running"}, "spec": {}},
        ]
    }

    found = KubeRayCluster._find_shared_cluster(resource, "dagster/cluster-sharing=true")

    assert [cluster["metadata"]["name"] for cluster in found] == ["resumed", "running", "idle-suspended"]
    resource.ray_cluster_client.list.assert_called_once_with(
        label_selector="dagster/cluster-sharing=true", namespace="ray"
    )


def test_use_existing_cluster_resumes_an_idle_suspended_cluster():
    """The sharing lock goes on first, so the garbage collection sensor can't delete the cluster
    while it resumes. The resume waits for an in-progress suspension to finish: until then the
    status still shows the old head as ready, and `wait` would return on it."""
    resource = MagicMock()
    resource.ray_cluster_name = "shared"
    resource.namespace = "ray"
    resource.timeout = 600.0
    resource.poll_interval = 1.0
    context = MagicMock()

    KubeRayCluster._use_existing_cluster(
        resource, context, {"metadata": {"name": "shared"}, "spec": {"idleSuspend": True}}
    )

    # mock_calls records them all in call order
    relevant = (
        "_set_ray_cluster_name",
        "_place_sharing_lock",
        "ray_cluster_client.wait_until_suspended",
        "ray_cluster_client.update_json_patch",
    )
    assert [c for c in resource.mock_calls if c[0] in relevant] == [
        call._set_ray_cluster_name("shared"),
        call._place_sharing_lock(context),
        call.ray_cluster_client.wait_until_suspended("shared", namespace="ray", timeout=600.0, poll_interval=1.0),
        call.ray_cluster_client.update_json_patch(
            name="shared",
            namespace="ray",
            body=[{"op": "replace", "path": "/spec/idleSuspend", "value": False}],
        ),
    ]


def test_use_existing_cluster_leaves_a_running_cluster_alone():
    resource = MagicMock()

    KubeRayCluster._use_existing_cluster(resource, MagicMock(), {"metadata": {"name": "shared"}, "spec": {}})

    resource._place_sharing_lock.assert_called_once()
    resource.ray_cluster_client.wait_until_suspended.assert_not_called()
    resource.ray_cluster_client.update_json_patch.assert_not_called()


def test_wait_until_suspended_waits_for_the_pods_to_be_gone() -> None:
    """KubeRay keeps reporting `ready` while it deletes the pods, and only sets `suspended` once they are gone."""
    client = RayClusterClient.__new__(RayClusterClient)
    client.get_status = MagicMock(  # type: ignore[method-assign]
        side_effect=[{"state": "ready"}, {"state": "ready"}, {"state": "suspended"}]
    )

    client.wait_until_suspended("shared", "ray", timeout=10, poll_interval=0)

    assert client.get_status.call_count == 3


def test_wait_until_suspended_times_out() -> None:
    client = RayClusterClient.__new__(RayClusterClient)
    client.get_status = MagicMock(return_value={"state": "ready"})  # type: ignore[method-assign]

    with pytest.raises(TimeoutError, match="finish suspending"):
        client.wait_until_suspended("shared", "ray", timeout=0.3, poll_interval=0.1)


def test_renew_sharing_lock_preserves_created_at():
    """Renewals update `heartbeat_at` only: `created_at` always points at the initial lock
    placement, and the annotation key stays the same, so the lock is overwritten in place."""
    resource = KubeRayCluster(cluster_sharing=ClusterSharing(enabled=True))
    context = MagicMock()
    context.run.run_id = "run123"

    with patch.object(KubeRayCluster, "_place_sharing_lock"):
        original = resource.get_sharing_lock(context)
        assert original.heartbeat_at is None

        resource._renew_sharing_lock(context)

        renewed = resource.get_sharing_lock(context)
        assert renewed.heartbeat_at is not None
        assert renewed.created_at == original.created_at
        assert renewed.tag == original.tag


def test_sharing_lock_heartbeat_lifecycle():
    """`on_create` starts the heartbeat (with an immediate renewal) when cluster sharing is
    enabled; `cleanup` stops it."""
    resource = KubeRayCluster(cluster_sharing=ClusterSharing(enabled=True))
    context = MagicMock()

    renewed = threading.Event()
    with (
        patch.object(KubeRayCluster, "_renew_sharing_lock", side_effect=lambda _ctx: renewed.set()),
        patch.object(KubeRayCluster, "get_cluster_sharing_alive_locks", return_value=[]),
    ):
        resource.on_create(context)

        heartbeat = resource._sharing_lock_heartbeat
        assert heartbeat is not None
        assert heartbeat.is_running
        assert renewed.wait(timeout=2), "expected an immediate lock renewal on heartbeat start"

        resource.cleanup(context, None)

        assert resource._sharing_lock_heartbeat is None
        assert not heartbeat.is_running


def test_sharing_lock_heartbeat_can_be_disabled():
    resource = KubeRayCluster(
        cluster_sharing=ClusterSharing(enabled=True, heartbeat=ClusterSharingHeartbeat(enabled=False))
    )
    resource.on_create(MagicMock())
    assert resource._sharing_lock_heartbeat is None


def test_no_sharing_lock_heartbeat_without_cluster_sharing():
    resource = KubeRayCluster()
    resource.on_create(MagicMock())
    assert resource._sharing_lock_heartbeat is None


def _refresh_warnings(**kwargs) -> list[str]:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        ClusterSharing(**kwargs)
    return [str(w.message) for w in caught if "refresh_seconds" in str(w.message)]


@pytest.mark.parametrize(
    "kwargs",
    [
        # default refresh (10) is well below the default ttl (1800)
        dict(enabled=True),
        # exactly 2x headroom is allowed
        dict(enabled=True, ttl_seconds=20, heartbeat=ClusterSharingHeartbeat(refresh_seconds=10)),
        # cluster sharing disabled: the heartbeat never runs, so the ratio is irrelevant
        dict(enabled=False, ttl_seconds=5, heartbeat=ClusterSharingHeartbeat(refresh_seconds=10)),
        # heartbeat disabled: the lock is never renewed, so the ratio is irrelevant
        dict(enabled=True, ttl_seconds=5, heartbeat=ClusterSharingHeartbeat(enabled=False, refresh_seconds=10)),
    ],
)
def test_cluster_sharing_no_warning_with_enough_heartbeat_headroom(kwargs):
    assert _refresh_warnings(**kwargs) == []


def test_cluster_sharing_warns_on_low_heartbeat_headroom():
    """Less than 2x headroom means a single missed renewal can let the lock expire mid-step."""
    warnings_raised = _refresh_warnings(
        enabled=True, ttl_seconds=15, heartbeat=ClusterSharingHeartbeat(refresh_seconds=10)
    )
    assert len(warnings_raised) == 1
    assert "ttl_seconds" in warnings_raised[0]


def test_wait_until_ready_sleeps_while_state_is_missing() -> None:
    """`state` is absent until the controller first writes it, and stays absent for a cluster that
    never gets there. `time.sleep(poll_interval)` sits at the end of the wait loop, so continuing
    without it polls the apiserver flat out for the entire timeout.

    Observed in CI as the apiserver refusing connections partway through a 600s wait: the RayCluster
    stalled with no `state`, and the resulting hot loop took the apiserver down with it.
    """
    client = RayClusterClient.__new__(RayClusterClient)
    client.get_status = MagicMock(return_value={})  # type: ignore[method-assign]  # no `state`
    client._read_head_pod_logs = MagicMock(return_value=None)  # type: ignore[method-assign]

    with pytest.raises(TimeoutError):
        client.wait_until_ready("some-cluster", "ns", timeout=1.0, poll_interval=0.2)

    # one priming call plus ~timeout/poll_interval iterations; unbounded polling ran to thousands
    assert client.get_status.call_count <= 10, client.get_status.call_count

from collections.abc import Mapping

import dagster as dg
from pydantic import Field
from typing_extensions import override

from dagster_ray.configs import Lifecycle
from dagster_ray.kuberay.client import RayClusterClient
from dagster_ray.kuberay.configs import RayClusterConfig
from dagster_ray.kuberay.resources.sharing import ClusterSharingKubeRayResource
from dagster_ray.types import AnyDagsterContext


class KubeRayClusterClientResource(dg.ConfigurableResource[RayClusterClient]):
    """This configurable resource provides a [dagster_ray.kuberay.client.RayClusterClient][]."""

    kube_context: str | None = None
    kube_config: str | None = None

    def create_resource(self, context: dg.InitResourceContext) -> RayClusterClient:
        client = RayClusterClient(
            kube_context=self.kube_context,
            kube_config=self.kube_config,
        )
        return client


class KubeRayCluster(ClusterSharingKubeRayResource):
    """
    Provides a Ray Cluster for Dagster steps.

    It is advised to use [`KubeRayInteractiveJob`][dagster_ray.kuberay.resources.KubeRayInteractiveJob] with KubeRay >= 1.3.0 instead.

    Info:
        Image defaults to `dagster/image` run tag.

    Tip:
        Make sure `ray[full]` is available in the image.
    """

    lifecycle: Lifecycle = Field(
        default_factory=lambda: Lifecycle(cleanup="always"), description="Actions to perform during resource setup."
    )

    ray_cluster: RayClusterConfig = Field(
        default_factory=RayClusterConfig, description="Kubernetes `RayCluster` CR configuration."
    )
    client: dg.ResourceDependency[RayClusterClient] = Field(  # pyright: ignore[reportAssignmentType]
        default_factory=KubeRayClusterClientResource, description="Kubernetes `RayCluster` client"
    )
    log_cluster_conditions: bool = Field(
        default=True,
        description="Whether to log RayCluster conditions while waiting for the RayCluster to become ready. Learn more: [KubeRay docs](https://docs.ray.io/en/latest/cluster/kubernetes/user-guides/observability.html#raycluster-status-conditions).",
    )

    @property
    def host(self) -> str:
        if self._host is None:
            raise ValueError(f"{self.__class__.__name__} not initialized")
        return self._host

    @property
    def name(self) -> str:
        if (name := self.ray_cluster.metadata.get("name")) is not None:
            return name
        if self._name is None:
            raise ValueError(f"{self.__class__.__name__} not initialized")
        return self._name

    @property
    def namespace(self) -> str:
        return self.ray_cluster.namespace

    @property
    @override
    def display_name(self) -> str:
        return (
            f"RayCluster {self.namespace}/{self.name}" if self.created else f"RayCluster in namespace {self.namespace}"
        )

    @property
    @override
    def ray_cluster_client(self) -> RayClusterClient:
        return self.client

    @property
    @override
    def ray_cluster_name(self) -> str:
        return self.name

    @override
    def _set_ray_cluster_name(self, name: str) -> None:
        self._name = name

    def get_image(self, context: AnyDagsterContext) -> str | None:
        assert context.dagster_run is not None
        return self.image or context.dagster_run.tags.get("dagster/image")

    @override
    def create(self, context: AnyDagsterContext):
        assert context.log is not None
        assert context.dagster_run is not None

        name = self.ray_cluster.metadata.get("name") or self._get_step_name(context)
        if self.cluster_sharing.enabled:
            self._get_or_create_shared_cluster(
                context, name, lambda name, annotations: self._create_cluster(context, name, annotations)
            )
        else:
            self._name = name
            self._create_cluster(context, name, annotations={})

    def _create_cluster(self, context: AnyDagsterContext, name: str, annotations: Mapping[str, str]) -> None:
        # Safety measure: don't recreate the cluster for step retries
        if self.client.get(name=name, namespace=self.namespace):
            return

        k8s_manifest = self.ray_cluster.to_k8s(
            image=self.get_image(context),
            labels=self.get_k8s_labels(context),
            annotations=annotations,
            env_vars=self.get_env_vars_to_inject(),
            ray_start_params=self.get_ray_start_params_to_inject(),
        )
        k8s_manifest["metadata"]["name"] = name

        resource = self.client.create(body=k8s_manifest, namespace=self.namespace)
        if not resource:
            raise RuntimeError(f"Couldn't create {self.display_name}")

    @override
    def wait(self, context: AnyDagsterContext):
        assert context.log is not None
        assert context.dagster_run is not None

        self.client.wait_until_ready(
            self.name,
            namespace=self.namespace,
            timeout=self.timeout,
            failure_tolerance_timeout=self.failure_tolerance_timeout,
            poll_interval=self.poll_interval,
            log_cluster_conditions=self.log_cluster_conditions,
        )

        service_name = self.client.get_status(
            name=self.name, namespace=self.namespace, timeout=self.timeout, poll_interval=self.poll_interval
        )[  # pyright: ignore
            "head"
        ]["serviceName"]
        self._host = self.resolve_hostname(service_name, self.namespace)

    @override
    def on_ready(self, context: AnyDagsterContext):
        assert context.log is not None
        msg = f"RayCluster {self.namespace}/{self.name} is ready! Connection command:\n"
        msg += f"kubectl -n {self.namespace} port-forward svc/{self.name}-head-svc 8265:8265 6379:6379 10001:10001"
        context.log.info(msg)

    @override
    def delete(self, context: AnyDagsterContext):
        self.client.delete(self.name, namespace=self.namespace)

    @override
    def cleanup(self, context: AnyDagsterContext, exception: BaseException | None):
        assert context.log is not None
        # stop renewing the sharing lock so it can expire once this step is done
        self._stop_sharing_lock_heartbeat()
        # a shared cluster is only deleted once no step holds a lock on it
        if self.cluster_sharing.enabled and self.created and self._shared_cluster_in_use(context):
            if self.connected and self._context is not None:
                self._context.disconnect()
            self.on_cleanup(context, deleted=False)
            return

        super().cleanup(context, exception)

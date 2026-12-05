from collections.abc import Mapping
from typing import TYPE_CHECKING, ClassVar, Literal

import dagster as dg
from pydantic import Field, PrivateAttr, model_validator
from typing_extensions import Self, override

from dagster_ray.configs import Lifecycle
from dagster_ray.kuberay.client import RayClusterClient, RayJobClient
from dagster_ray.kuberay.configs import (
    ClusterSharing,
    RayClusterConfig,
    RayJobConfig,
    RayJobSpec,
    reject_raycluster_only_options,
)
from dagster_ray.kuberay.resources.sharing import CLUSTER_SHARING_DESCRIPTION, ClusterSharingKubeRayResource
from dagster_ray.kuberay.utils import RAY_CLUSTER_SELECTOR_KEY
from dagster_ray.types import AnyDagsterContext

if TYPE_CHECKING:
    from ray._private.worker import BaseContext as RayBaseContext  # noqa


class KubeRayJobClientResource(dg.ConfigurableResource[RayJobClient]):
    """This configurable resource provides a [dagster_ray.kuberay.client.RayJobClient][]."""

    kube_context: str | None = None
    kube_config: str | None = None

    def create_resource(self, context: dg.InitResourceContext):
        client = RayJobClient(
            kube_context=self.kube_context,
            kube_config=self.kube_config,
        )
        return client


class InteractiveRayJobSpec(RayJobSpec):
    """Same as [`RayJobSpec`][dagster_ray.kuberay.configs.RayJobSpec], but `mode` has to be `InteractiveMode`"""

    submission_mode: Literal["InteractiveMode"] = "InteractiveMode"  # pyright: ignore[reportIncompatibleVariableOverride]

    # with cluster sharing, `ray_cluster_spec` becomes a `RayCluster`, which supports these options, so
    # `KubeRayInteractiveJob` validates them
    _rejects_raycluster_only_options: ClassVar[bool] = False


class InteractiveRayJobConfig(RayJobConfig):
    """Same as [`RayJobConfig`][dagster_ray.kuberay.configs.RayJobConfig], but `spec.submission_mode` mode has to be `InteractiveMode`"""

    spec: InteractiveRayJobSpec = Field(default_factory=InteractiveRayJobSpec)  # pyright: ignore[reportIncompatibleVariableOverride]


class KubeRayInteractiveJob(ClusterSharingKubeRayResource):
    """
    Provides a Ray Job for Dagster steps.

    Is the recommended way to run Ray workloads with automatic cluster management. It creates a Ray Job, connects to it in client mode and sets the `jobId` field. Cleanup is handled by the KubeRay controller or by the resource lifecycle logic.

    With [`cluster_sharing`][dagster_ray.kuberay.configs.ClusterSharing], steps share a `RayCluster` built from
    `ray_job.spec.ray_cluster_spec` instead: each step still gets its own `RayJob`, which runs on the shared
    cluster through `clusterSelector`. See [Cluster Sharing][cluster-sharing].

    Info:
        Image defaults to `dagster/image` run tag.

    Tip:
        Make sure `ray[full]` is available in the image.
    """

    lifecycle: Lifecycle = Field(
        default_factory=lambda: Lifecycle(
            cleanup="on_exception"  # RayJob has it's own lifecycle management so it makes sense to only interfere when the step has been cancelled, otherwise it will be left in Waiting state (see https://github.com/kuberay-project/kuberay/issues/4037)
        ),
        description="Actions to perform during resource setup.",
    )

    ray_job: InteractiveRayJobConfig = Field(
        default_factory=InteractiveRayJobConfig, description="Configuration for the Kubernetes `RayJob` CR"
    )
    client: dg.ResourceDependency[RayJobClient] = Field(  # pyright: ignore[reportAssignmentType]
        default_factory=KubeRayJobClientResource, description="Kubernetes `RayJob` client"
    )

    log_cluster_conditions: bool = Field(
        default=True,
        description="Whether to log `RayCluster` conditions while waiting for the RayCluster to become ready. Learn more: [KubeRay docs](https://docs.ray.io/en/latest/cluster/kubernetes/user-guides/observability.html#raycluster-status-conditions).",
    )
    cluster_sharing: ClusterSharing = Field(  # pyright: ignore[reportIncompatibleVariableOverride]
        default_factory=ClusterSharing,
        description=CLUSTER_SHARING_DESCRIPTION
        + " The shared `RayCluster` is built from `ray_job.spec.ray_cluster_spec`, with the `RayJob` metadata's labels and annotations, and each step's `RayJob` runs on it through `clusterSelector`. Deleting a step's `RayJob` leaves the shared cluster alone.",
    )

    _cluster_name: str | None = PrivateAttr(default=None)
    _ray_cluster_client: RayClusterClient | None = PrivateAttr(default=None)

    @model_validator(mode="after")
    def _validate_ray_cluster_options(self) -> Self:
        """Reject what KubeRay would reject, depending on whether the `RayCluster` is the `RayJob`'s or shared.

        The rejection happens in the controller, so without this the `RayJob` is created and then parked in
        `ValidationFailed`.
        """
        spec = self.ray_job.spec
        if not self.cluster_sharing.enabled:
            # the RayCluster is part of the RayJob, which doesn't support these RayCluster options
            reject_raycluster_only_options(spec.ray_cluster_spec)
            return self

        if spec.ray_cluster_spec is None:
            raise ValueError("Cluster sharing creates the shared RayCluster from ray_job.spec.ray_cluster_spec.")
        if spec.cluster_selector:
            raise ValueError(
                "Cluster sharing sets ray_job.spec.cluster_selector to the shared RayCluster, so it can't be set too."
            )
        if spec.suspend:
            raise ValueError("KubeRay does not support suspending a RayJob that runs on an existing RayCluster.")
        return self

    @property
    @override
    def host(self) -> str:
        if self._host is None:
            raise ValueError(f"{self.__class__.__name__} not initialized")
        return self._host

    @property
    def name(self) -> str:
        if self._name is None:
            raise ValueError(f"{self.__class__.__name__} is not initialized")
        elif (name := self.ray_job.metadata.get("name")) is not None:
            return name
        else:
            return self._name

    @property
    @override
    def namespace(self) -> str:
        return self.ray_job.namespace

    @property
    @override
    def display_name(self) -> str:
        return f"RayJob {self.namespace}/{self.name}" if self.created else f"RayJob in namespace {self.namespace}"

    @property
    def cluster_name(self) -> str:
        if self._cluster_name is None:
            raise ValueError(f"{self.__class__.__name__} not initialized")
        else:
            return self._cluster_name

    @property
    @override
    def ray_cluster_client(self) -> RayClusterClient:
        if self._ray_cluster_client is None:
            self._ray_cluster_client = self.client.ray_cluster_client
        return self._ray_cluster_client

    @property
    @override
    def ray_cluster_name(self) -> str:
        return self.cluster_name

    @override
    def _set_ray_cluster_name(self, name: str) -> None:
        self._cluster_name = name

    @override
    def create(self, context: AnyDagsterContext):
        assert context.log is not None
        assert context.dagster_run is not None

        self._name = self.ray_job.metadata.get("name") or self._get_step_name(context)
        image = self.image or context.dagster_run.tags.get("dagster/image")

        ray_job = self.ray_job
        if self.cluster_sharing.enabled:
            # the shared cluster is named after the step that creates it, like this step's RayJob
            self._get_or_create_shared_cluster(
                context,
                self.name,
                lambda name, annotations: self._create_shared_cluster(context, name, image, annotations),
            )
            # this step's RayJob runs on the shared cluster instead of creating its own
            ray_job = self.ray_job.model_copy(
                update={
                    "spec": self.ray_job.spec.model_copy(
                        update={
                            "ray_cluster_spec": None,
                            "cluster_selector": {RAY_CLUSTER_SELECTOR_KEY: self.cluster_name},
                        }
                    )
                }
            )

        k8s_manifest = ray_job.to_k8s(
            image=image,
            labels=self.get_k8s_labels(context),
            env_vars=self.get_env_vars_to_inject(),
            ray_start_params=self.get_ray_start_params_to_inject(),
        )

        k8s_manifest["metadata"]["name"] = self.name

        if not self.client.get(
            name=self.name,
            namespace=self.namespace,
        ):
            resource = self.client.create(body=k8s_manifest, namespace=self.namespace)

            if not resource:
                raise RuntimeError(f"Couldn't create {self.display_name}")

    def _create_shared_cluster(
        self, context: AnyDagsterContext, name: str, image: str | None, annotations: Mapping[str, str]
    ) -> None:
        # don't recreate the cluster for step retries
        if self.ray_cluster_client.get(name=name, namespace=self.namespace):
            return

        ray_cluster = RayClusterConfig(
            metadata={
                "namespace": self.namespace,
                "labels": self.ray_job.metadata.get("labels", {}),
                "annotations": self.ray_job.metadata.get("annotations", {}),
            },
            spec=self.ray_job.spec.ray_cluster_spec,  # pyright: ignore[reportArgumentType]  # validated to be set
        )
        k8s_manifest = ray_cluster.to_k8s(
            image=image,
            labels=self.get_k8s_labels(context),
            annotations=annotations,
            env_vars=self.get_env_vars_to_inject(),
            ray_start_params=self.get_ray_start_params_to_inject(),
        )
        k8s_manifest["metadata"]["name"] = name

        if not self.ray_cluster_client.create(body=k8s_manifest, namespace=self.namespace):
            raise RuntimeError(f"Couldn't create RayCluster {self.namespace}/{name}")

    @override
    def wait(self, context: AnyDagsterContext):
        assert context.log is not None
        assert context.dagster_run is not None

        self.client.wait_until_ready(
            name=self.name,
            namespace=self.namespace,
            failure_tolerance_timeout=self.failure_tolerance_timeout,
            log_cluster_conditions=self.log_cluster_conditions,
            timeout=self.timeout,
            poll_interval=self.poll_interval,
        )
        self._cluster_name = self.client.get_ray_cluster_name(
            self.name, self.namespace, timeout=self.timeout, poll_interval=self.poll_interval
        )
        service_name = self.client.ray_cluster_client.get_status(
            name=self.cluster_name, namespace=self.namespace, timeout=self.timeout, poll_interval=self.poll_interval
        )[  # pyright: ignore
            "head"
        ]["serviceName"]
        self._host = self.resolve_hostname(service_name, self.namespace)

    @override
    def on_ready(self, context: AnyDagsterContext):
        assert context.log is not None
        verb = "runs on the shared" if self.cluster_sharing.enabled else "has created a"
        msg = f"RayJob {self.namespace}/{self.name} {verb} RayCluster {self.namespace}/{self.cluster_name}! Connection command:\n"
        msg += (
            f"kubectl -n {self.namespace} port-forward svc/{self.cluster_name}-head-svc 8265:8265 6379:6379 10001:10001"
        )
        context.log.info(msg)

    @override
    def connect(self, context: AnyDagsterContext) -> "RayBaseContext":
        """Connect to Ray and set `RayJobSpec.jobId` to bind the client session to the `RayJob` CR. Requires KubeRay 1.3.0.

        This procedure is described in https://github.com/kuberay-project/kuberay/pull/2364
        """
        ray_context = super().connect(context)

        # now point the RayJob at our ray job
        self.client.update_json_patch(
            name=self.name,
            namespace=self.namespace,
            body=[{"op": "replace", "path": "/spec/jobId", "value": self.runtime_job_id}],
        )

        return ray_context

    @override
    def delete(self, context: AnyDagsterContext):
        self.client.delete(self.name, namespace=self.namespace)

    @override
    def cleanup(self, context: AnyDagsterContext, exception: BaseException | None):
        assert context.log is not None
        # stop renewing the sharing lock so it can expire once this step is done
        self._stop_sharing_lock_heartbeat()
        # deleting this step's RayJob leaves the shared cluster alone, so it follows the cleanup policy as usual
        super().cleanup(context, exception)

        # the shared cluster follows the cleanup policy too, but only once no step holds a lock on it
        if not (self.cluster_sharing.enabled and self._cluster_name is not None):
            return
        if self._shared_cluster_in_use(context) or not self._should_delete(exception):
            return
        self.ray_cluster_client.delete(self.cluster_name, namespace=self.namespace)
        context.log.info(
            f'Deleted RayCluster {self.namespace}/{self.cluster_name} according to cleanup policy "{self.lifecycle.cleanup}"'
        )

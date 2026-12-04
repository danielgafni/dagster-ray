from __future__ import annotations

import hashlib
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import cast

from pydantic import Field, PrivateAttr
from typing_extensions import override

from dagster_ray._base.cluster_sharing_lock import ClusterSharingLock, ClusterSharingLockHeartbeat
from dagster_ray.kuberay.client import RayClusterClient
from dagster_ray.kuberay.configs import ClusterSharing
from dagster_ray.kuberay.leader_election import LeaderElection
from dagster_ray.kuberay.resources.base import BaseKubeRayResource
from dagster_ray.kuberay.utils import normalize_k8s_label_values
from dagster_ray.types import AnyDagsterContext
from dagster_ray.utils import get_dagster_run

CLUSTER_SHARING_DESCRIPTION = "Configuration for sharing the `RayCluster` across Dagster steps. Existing clusters matching this configuration will be reused without recreating them. A `dagster/sharing=true` label will be applied to the `RayCluster`, and a `dagster/lock-<run-id>-<step-id>=<lock>` annotation will be placed on the `RayCluster` to mark it as being used by this step. Cleanup will only proceed if the `RayCluster` is not being used by any other steps, therefore cluster sharing should be used in conjunction with [dagster_ray.kuberay.sensors.cleanup_expired_kuberay_clusters][] sensor."


def _is_idle_suspended(cluster: dict) -> bool:
    """Whether the Ray Autoscaler suspended the cluster for idleness (KubeRay 1.8.0+)."""
    return bool(cluster.get("spec", {}).get("idleSuspend"))


class ClusterSharingKubeRayResource(BaseKubeRayResource, ABC):
    """A KubeRay resource whose steps can share a `RayCluster` instead of each getting their own.

    Steps find a running `RayCluster` with matching labels, or elect one of them to create it. Each step marks
    the cluster as in use with a lock annotation, renewed while it runs, and the cluster is only deleted once no
    lock is alive.
    """

    cluster_sharing: ClusterSharing = Field(default_factory=ClusterSharing, description=CLUSTER_SHARING_DESCRIPTION)

    _sharing_lock: ClusterSharingLock | None = PrivateAttr(default=None)
    _sharing_lock_heartbeat: ClusterSharingLockHeartbeat | None = PrivateAttr(default=None)

    @property
    @abstractmethod
    def ray_cluster_client(self) -> RayClusterClient:
        """The client for the `RayCluster` resources."""
        raise NotImplementedError

    @property
    @abstractmethod
    def ray_cluster_name(self) -> str:
        """The name of the `RayCluster` this step uses."""
        raise NotImplementedError

    @abstractmethod
    def _set_ray_cluster_name(self, name: str) -> None:
        """Remember the `RayCluster` this step uses."""
        raise NotImplementedError

    @override
    def get_dagster_tags(self, context: AnyDagsterContext) -> dict[str, str]:
        tags = super().get_dagster_tags(context=context)
        tags.update({"dagster/deployment": self.deployment_name})
        if self.cluster_sharing.enabled:
            tags.update({"dagster/cluster-sharing": "true"})
        return tags

    def get_k8s_labels(self, context: AnyDagsterContext) -> dict[str, str]:
        return normalize_k8s_label_values(self.get_dagster_tags(context))

    def _get_or_create_shared_cluster(
        self, context: AnyDagsterContext, name: str, create: Callable[[str, Mapping[str, str]], None]
    ) -> None:
        """Use a shared cluster matching this step's labels, or create one as `name` with `create(name, annotations)`.

        Steps that find no cluster elect one of them to create it, and the others use the cluster it creates.
        Either way, this step's sharing lock is on the cluster afterwards.
        """
        assert context.log is not None
        assert context.run_id is not None

        label_selector = self.get_sharing_label_selector(context)
        context.log.info(
            f"RayCluster sharing is enabled. Looking for clusters matching label selector: {label_selector}"
        )

        if matching_clusters := self._find_shared_cluster(label_selector):
            cluster = matching_clusters[0]
            context.log.info(
                f"Found {len(matching_clusters)} clusters matching the label selector. "
                f"Using the first one: {cluster['metadata']['name']}"
            )
            self._use_existing_cluster(context, cluster)
            return

        context.log.info("No matching shared clusters found. Using leader election to coordinate cluster creation.")
        lease_name = self._get_lease_name(context)
        leader_election = LeaderElection(
            holder_identity=f"{context.run_id}-{self.resource_uid}",
            api_client=self.ray_cluster_client.api_client,
            lease_duration_seconds=10,
            retry_period_seconds=2.0,
            acquire_timeout_seconds=60.0,
        )
        result = leader_election.acquire_or_wait(
            lease_name=lease_name,
            namespace=self.namespace,
            resource_exists_check=lambda: bool(self._find_shared_cluster(label_selector)),
        )

        if not result.is_leader:
            if matching_clusters := self._find_shared_cluster(label_selector):
                cluster = matching_clusters[0]
                context.log.info(f"Using cluster created by leader: {cluster['metadata']['name']}")
                self._use_existing_cluster(context, cluster)
                return
            context.log.warning(
                "Leader election indicated not leader, but no cluster found. Proceeding to create cluster."
            )

        context.log.info("Won leader election - this step will create the shared cluster.")
        self._set_ray_cluster_name(name)
        # mark the cluster as being used by this step from the start
        create(name, self.get_sharing_lock_annotations(context))

        # the cluster exists now, so the other steps find it without the lease
        try:
            leader_election.release(lease_name, self.namespace)
        except Exception as e:
            # non-fatal: the lease expires on its own
            context.log.debug(f"Failed to release leader election lease: {e}")

    def _find_shared_cluster(self, label_selector: str) -> list[dict]:
        """Find existing shared clusters matching the label selector, running ones first.

        Clusters suspended by the Ray Autoscaler under
        [`idle_termination_options`][dagster_ray.kuberay.configs.IdleTerminationOptions] (`spec.idleSuspend`)
        are included after the running ones: `_use_existing_cluster` resumes them. Clusters suspended via `spec.suspend` are skipped: whoever set it (a user, Kueue)
        meant it, and nothing would resume them for the step.
        """
        clusters = self.ray_cluster_client.list(
            label_selector=label_selector,
            namespace=self.namespace,
        ).get("items", [])
        usable = [cluster for cluster in clusters if not cluster.get("spec", {}).get("suspend")]
        return sorted(usable, key=_is_idle_suspended)

    def _use_existing_cluster(self, context: AnyDagsterContext, cluster: dict) -> None:
        """Mark an existing cluster as being used by this step, resuming it if it was suspended for idleness."""
        assert context.log is not None
        self._set_ray_cluster_name(cluster["metadata"]["name"])
        self._creation_verb = "Using"
        # lock first, so the garbage collection sensor doesn't delete the cluster while it resumes
        self._place_sharing_lock(context)

        if _is_idle_suspended(cluster):
            context.log.info(
                f"RayCluster {self.namespace}/{self.ray_cluster_name} was suspended for idleness. Resuming it."
            )
            self._creation_verb = "Resuming"
            # the suspension may still be in progress, with the old head still in the status
            self.ray_cluster_client.wait_until_suspended(
                self.ray_cluster_name, namespace=self.namespace, timeout=self.timeout, poll_interval=self.poll_interval
            )
            # KubeRay recreates the Ray pods once `idleSuspend` is false; `wait` waits for them
            self.ray_cluster_client.update_json_patch(
                name=self.ray_cluster_name,
                namespace=self.namespace,
                body=[{"op": "replace", "path": "/spec/idleSuspend", "value": False}],
            )

    def _place_sharing_lock(self, context: AnyDagsterContext) -> None:
        """Stamp this step's sharing lock annotation on the cluster.

        Uses a JSON patch so other annotations (including other steps' locks) are preserved,
        while repeated calls overwrite this step's own lock in place.
        """
        lock_annotations = self.get_sharing_lock_annotations(context)
        patch_operations = [
            {
                "op": "add",
                "path": f"/metadata/annotations/{key.replace('/', '~1')}",
                "value": value,
            }
            for key, value in lock_annotations.items()
        ]

        self.ray_cluster_client.update_json_patch(
            name=self.ray_cluster_name,
            namespace=self.namespace,
            body=patch_operations,
        )

    def _get_lease_name(self, context: AnyDagsterContext) -> str:
        """Generate a deterministic lease name for cluster sharing coordination.

        The lease name must be the same for all steps that should share a cluster,
        so it's derived from the sharing label selector (which defines "same cluster" semantics).
        The label selector is sorted to ensure deterministic ordering.
        """
        label_selector = self.get_sharing_label_selector(context)
        # Sort the label selector components for deterministic ordering
        # Label selector format is "key1=value1,key2=value2,..."
        sorted_selector = ",".join(sorted(label_selector.split(",")))
        # Create a short hash of the sorted label selector for the lease name
        selector_hash = hashlib.sha256(sorted_selector.encode()).hexdigest()[:12]
        return f"dagster-ray-{selector_hash}"

    @override
    def on_create(self, context: AnyDagsterContext):
        super().on_create(context)
        if self.cluster_sharing.enabled and self.cluster_sharing.heartbeat.enabled:
            self._start_sharing_lock_heartbeat(context)

    def _start_sharing_lock_heartbeat(self, context: AnyDagsterContext) -> None:
        assert context.log is not None
        self._sharing_lock_heartbeat = ClusterSharingLockHeartbeat(
            renew=lambda: self._renew_sharing_lock(context),
            interval_seconds=self.cluster_sharing.heartbeat.refresh_seconds,
            logger=context.log,
        )
        self._sharing_lock_heartbeat.start()

    def _renew_sharing_lock(self, context: AnyDagsterContext) -> None:
        """Re-stamp this step's lock annotation with a fresh `heartbeat_at`, preserving `created_at`."""
        self._sharing_lock = self.get_sharing_lock(context).renewed()
        self._place_sharing_lock(context)

    def _stop_sharing_lock_heartbeat(self) -> None:
        if self._sharing_lock_heartbeat is not None:
            self._sharing_lock_heartbeat.stop()
            self._sharing_lock_heartbeat = None

    def _shared_cluster_in_use(self, context: AnyDagsterContext) -> bool:
        """Whether any step, this one included, still holds a lock on the shared cluster.

        Called on cleanup, after `_stop_sharing_lock_heartbeat`: a shared cluster may only be deleted once it's
        not in use.
        """
        assert context.log is not None
        # get sharing locks created by this or another Dagster step
        alive_locks = self.get_cluster_sharing_alive_locks(context)
        if alive_locks:
            context.log.info(
                f"Skipping cluster cleanup due to active cluster sharing locks: {', '.join([lock.identifier for lock in alive_locks])}"
            )
        return bool(alive_locks)

    def get_sharing_label_selector(self, context: AnyDagsterContext) -> str:
        """This method combines user-provided label selectors from the sharing config with default (dagster-generated) labels to match on.

        User-provided labels take priority. This method can be overridden to customize cluster sharing behavior.
        """
        labels = self.get_k8s_labels(context)

        dagster_match_labels: dict[str, str] = {}

        if self.cluster_sharing:
            if self.cluster_sharing.match_dagster_labels.cluster_sharing:
                dagster_match_labels["dagster/cluster-sharing"] = "true"
            if self.cluster_sharing.match_dagster_labels.code_location and (
                code_location := labels.get("dagster/code-location")
            ):
                dagster_match_labels["dagster/code-location"] = code_location
            if self.cluster_sharing.match_dagster_labels.resource_key:
                dagster_match_labels["dagster/resource-key"] = labels["dagster/resource-key"]
            if self.cluster_sharing.match_dagster_labels.run_id:
                dagster_match_labels["dagster/run-id"] = labels["dagster/run-id"]
            if self.cluster_sharing.match_dagster_labels.git_sha and (git_sha := labels.get("dagster/git-sha")):
                dagster_match_labels["dagster/git-sha"] = git_sha

        combined_match_labels = {
            **dagster_match_labels,
            **(self.cluster_sharing.match_labels or {}),
        }

        return ",".join([f"{key}={value}" for key, value in combined_match_labels.items()])

    def get_sharing_lock(self, context: AnyDagsterContext) -> ClusterSharingLock:
        """This step's sharing lock. Created once: `created_at` always points at the initial lock placement."""
        lock = self._sharing_lock
        if lock is None:
            run = get_dagster_run(context)
            lock = ClusterSharingLock(
                run_id=run.run_id,
                key=self.resource_uid,
                ttl_seconds=self.cluster_sharing.ttl_seconds,
                created_at=datetime.now(),
            )
            self._sharing_lock = lock
        return lock

    def get_sharing_lock_annotations(self, context: AnyDagsterContext) -> dict[str, str]:
        lock = self.get_sharing_lock(context)
        return {lock.tag: lock.model_dump_json()}

    def get_cluster_sharing_alive_locks(self, context: AnyDagsterContext) -> Sequence[ClusterSharingLock]:
        locks = ClusterSharingLock.parse_all_locks(
            cast(
                dict[str, str],
                self.ray_cluster_client.get(name=self.ray_cluster_name, namespace=self.namespace)
                .get("metadata", {})
                .get("annotations", {}),
            )
        )
        return ClusterSharingLock.get_alive_locks(locks)

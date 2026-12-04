import copy
import json
import os
import warnings
from collections.abc import Mapping
from typing import Any, ClassVar, Literal

import dagster as dg
import yaml
from packaging.version import InvalidVersion, Version
from pydantic import Field, model_validator
from typing_extensions import Self

from dagster_ray.configs import USER_DEFINED_RAY_KEY, RayExecutionConfig, parse_ray_config_tag
from dagster_ray.kuberay.utils import merge_extra_k8s_fields, normalize_k8s_label_values, remove_none_from_dict
from dagster_ray.utils import resolve_env_vars_list

in_k8s = os.environ.get("KUBERNETES_SERVICE_HOST") is not None


DEFAULT_AUTOSCALER_OPTIONS = {
    "upscalingMode": "Default",
    "idleTimeoutSeconds": 60,
    "env": [],
    "envFrom": [],
    "resources": {
        "limits": {"cpu": "50m", "memory": "0.1Gi"},
        "requests": {"cpu": "50m", "memory": "0.1Gi"},
    },
}
DEFAULT_HEAD_GROUP_SPEC = {
    "serviceType": "ClusterIP",
    "rayStartParams": {},
    "metadata": {
        "labels": {},
        "annotations": {},
    },
    "template": {
        "spec": {
            "imagePullSecrets": [],
            "containers": [
                {
                    "volumeMounts": [
                        {"mountPath": "/tmp/ray", "name": "ray-logs"},
                    ],
                    "name": "head",
                    "imagePullPolicy": "Always",
                },
            ],
            "volumes": [
                {"name": "ray-logs", "emptyDir": {}},
            ],
            "affinity": {},
            "tolerations": [],
            "nodeSelector": {},
        },
    },
}
DEFAULT_WORKER_GROUP_SPECS = [
    {
        "groupName": "workers",
        "replicas": 0,
        "minReplicas": 0,
        "maxReplicas": 1,
        "rayStartParams": {},
        "template": {
            "metadata": {"labels": {}, "annotations": {}},
            "spec": {
                "imagePullSecrets": [],
                "containers": [
                    {
                        "volumeMounts": [{"mountPath": "/tmp/ray", "name": "ray-logs"}],
                        "name": "worker",
                        "imagePullPolicy": "Always",
                    }
                ],
                "volumes": [
                    {"name": "ray-logs", "emptyDir": {}},
                ],
                "affinity": {},
                "tolerations": [],
                "nodeSelector": {},
            },
        },
    }
]


MISSING_IMAGE_MESSAGE = "Image is missing from the `RayCluster` spec, from the top-level Dagster resource config, and the Dagster run does not have a `dagster/image` tag. Please use one of these options to specify the image."


# Minimum Ray versions KubeRay enforces for `authOptions` and `idleTerminationOptions`, from `ValidateRayClusterSpec`.
MIN_RAY_VERSION_FOR_TOKEN_AUTH = "2.52.0"
MIN_RAY_VERSION_FOR_K8S_TOKEN_AUTH = "2.55.0"
MIN_RAY_VERSION_FOR_IDLE_TERMINATION = "2.60.0"


class AuthOptions(dg.PermissiveConfig):
    """[AuthOptions](https://kuberay-project.github.io/kuberay/reference/api/#authoptions) for the Ray cluster.

    Every field the CRD supports is meant to be declared here. As an escape hatch for any that is missing, undeclared fields are passed through to the Kubernetes manifest, in either `snake_case` or `camelCase`. See [Extra Spec Fields][extra-spec-fields].
    """

    mode: Literal["token", "disabled"] = "token"
    secret_name: str | None = Field(
        default=None,
        description="Name of the `Secret` holding the authentication token. The `Secret` must have an `auth_token` data key. If set, KubeRay skips generating a per-`RayCluster` token `Secret`. Requires KubeRay 1.6.0.",
    )
    enable_k8s_token_auth: bool | None = Field(
        default=None,
        description=(
            "Delegate authentication to the Kubernetes API server. Sets `RAY_ENABLE_K8S_TOKEN_AUTH=true` on all Ray pods; "
            "the ServiceAccount token mounted into Raylets must be granted the `ray:write` custom verb via RBAC. "
            f"Requires `mode='token'`, Ray {MIN_RAY_VERSION_FOR_K8S_TOKEN_AUTH} or later, and KubeRay 1.6.0, and cannot be "
            "combined with `secret_name` — the token comes from the mounted ServiceAccount rather than a `Secret`. "
            "KubeRay rejects it for `RayJob` and `RayService`, so it cannot be used with "
            "[`KubeRayInteractiveJob`][dagster_ray.kuberay.KubeRayInteractiveJob] — use "
            "[`KubeRayCluster`][dagster_ray.kuberay.KubeRayCluster]."
        ),
    )

    def to_k8s(self) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format"""
        return merge_extra_k8s_fields(
            remove_none_from_dict(
                {
                    "mode": self.mode,
                    "secretName": self.secret_name,
                    "enableK8sTokenAuth": self.enable_k8s_token_auth,
                }
            ),
            self.model_extra,
        )


class RayClusterUpgradeStrategy(dg.PermissiveConfig):
    """[RayClusterUpgradeStrategy](https://kuberay-project.github.io/kuberay/reference/api/#rayclusterupgradestrategy) for the Ray cluster.

    Every field the CRD supports is meant to be declared here. As an escape hatch for any that is missing, undeclared fields are passed through to the Kubernetes manifest, in either `snake_case` or `camelCase`. See [Extra Spec Fields][extra-spec-fields].
    """

    type: Literal["Recreate", "None"] = Field(
        description='Strategy used when upgrading the `RayCluster` pods. `Recreate` deletes all existing pods before creating new ones; the string `"None"` creates no new pods. Note that `"None"` is a KubeRay strategy name, distinct from leaving `upgrade_strategy` itself unset.',
    )

    def to_k8s(self) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format"""
        return merge_extra_k8s_fields(remove_none_from_dict({"type": self.type}), self.model_extra)


class TLSOptions(dg.PermissiveConfig):
    """[TLSOptions](https://kuberay-project.github.io/kuberay/reference/api/#tlsoptions) for the Ray cluster.

    !!! warning "Alpha in KubeRay 1.7.0"
        Requires the operator's TLS feature gate, cert-manager, and Ray 2.55.1 or later.
        Older operators prune the field without an error.

    Every field the CRD supports is meant to be declared here. As an escape hatch for any that is missing, undeclared fields are passed through to the Kubernetes manifest, in either `snake_case` or `camelCase`. See [Extra Spec Fields][extra-spec-fields].
    """

    enabled: bool | None = Field(
        default=None,
        description="Enable mutual TLS between the `RayCluster` pods, issued via cert-manager.",
    )

    def to_k8s(self) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format"""
        return merge_extra_k8s_fields(remove_none_from_dict({"enabled": self.enabled}), self.model_extra)


class NetworkPolicyConfig(dg.PermissiveConfig):
    """[NetworkPolicyConfig](https://kuberay-project.github.io/kuberay/reference/api/#networkpolicyconfig) for the Ray cluster.

    !!! warning "Alpha in KubeRay 1.7.0"
        Requires the operator's network policy feature gate.
        Older operators prune the field without an error.

    Every field the CRD supports is meant to be declared here. As an escape hatch for any that is missing, undeclared fields are passed through to the Kubernetes manifest, in either `snake_case` or `camelCase`. See [Extra Spec Fields][extra-spec-fields].
    """

    mode: str | None = Field(
        default=None,
        description="Network isolation level, one of `DenyAll`, `DenyAllIngress`, or `DenyAllEgress`. All modes allow intra-cluster pod-to-pod traffic. KubeRay defaults it to `DenyAll` when omitted. Typed as `str` because Dagster's config system cannot resolve an optional `Literal`.",
    )
    head: dict[str, Any] | None = Field(
        default=None,
        description="Custom `NetworkPolicyRules` (`ingressRules`/`egressRules`) applied only to the head pod's policy.",
    )
    worker: dict[str, Any] | None = Field(
        default=None,
        description="Custom `NetworkPolicyRules` applied to every worker pod's policy.",
    )
    worker_groups: list[dict[str, Any]] | None = Field(
        default=None,
        description="Per-worker-group `NetworkPolicyRules`, each keyed by its `groupName`.",
    )

    def to_k8s(self) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format"""
        return merge_extra_k8s_fields(
            remove_none_from_dict(
                {
                    "mode": self.mode,
                    "head": self.head,
                    "worker": self.worker,
                    "workerGroups": self.worker_groups,
                }
            ),
            self.model_extra,
        )


class CollectorOptions(dg.PermissiveConfig):
    """[CollectorOptions](https://kuberay-project.github.io/kuberay/reference/api/#collectoroptions) for the history server collector sidecar.

    Every field the CRD supports is meant to be declared here. As an escape hatch for any that is missing, undeclared fields are passed through to the Kubernetes manifest, in either `snake_case` or `camelCase`. See [Extra Spec Fields][extra-spec-fields].
    """

    image: str | None = Field(
        default=None,
        description="Collector container image. Required in KubeRay 1.7.x. From KubeRay 1.8.0 it defaults to the operator's `collectorImage` Helm value, which matches the operator version.",
    )
    image_pull_policy: str | None = None
    resources: dict[str, Any] | None = None
    env: list[dict[str, Any]] | None = None
    security_context: dict[str, Any] | None = Field(
        default=None,
        description="Kubernetes `SecurityContext` for the collector container. Requires KubeRay 1.8.0: older operators prune the field without an error.",
    )

    def to_k8s(self) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format"""
        return merge_extra_k8s_fields(
            remove_none_from_dict(
                {
                    "image": self.image,
                    "imagePullPolicy": self.image_pull_policy,
                    "resources": self.resources,
                    "env": self.env,
                    "securityContext": self.security_context,
                }
            ),
            self.model_extra,
        )


class HistoryServerOptions(dg.PermissiveConfig):
    """[HistoryServerOptions](https://kuberay-project.github.io/kuberay/reference/api/#historyserveroptions) for the Ray cluster.

    !!! warning "Alpha in KubeRay 1.7.0"
        Requires the operator's history server feature gate.
        Older operators prune the field without an error.

    Every field the CRD supports is meant to be declared here. As an escape hatch for any that is missing, undeclared fields are passed through to the Kubernetes manifest, in either `snake_case` or `camelCase`. See [Extra Spec Fields][extra-spec-fields].
    """

    collector_options: CollectorOptions | None = Field(
        default=None,
        description="Configuration for the history server event-collector sidecar injected into the Ray pods.",
    )

    def to_k8s(self) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format"""
        return merge_extra_k8s_fields(
            remove_none_from_dict(
                {
                    "collectorOptions": self.collector_options.to_k8s() if self.collector_options is not None else None,
                }
            ),
            self.model_extra,
        )


class IdleTerminationOptions(dg.PermissiveConfig):
    """[IdleTerminationOptions](https://kuberay-project.github.io/kuberay/reference/api/#idleterminationoptions) for the Ray cluster.

    Once no Ray driver has been connected for `timeout_seconds`, the Ray Autoscaler suspends or deletes the `RayCluster`. A Dagster step connected to the cluster counts as a driver.

    !!! warning "Requires KubeRay 1.8.0"
        Older operators prune the field without an error. KubeRay also requires `enable_in_tree_autoscaling=True`, autoscaler v2 (`autoscaler_options={"version": "v2", ...}`) and `ray_version` 2.60.0 or later; `RayClusterSpec` checks these at config time. KubeRay rejects the field for `RayJob` and `RayService`, so it cannot be used with [`KubeRayInteractiveJob`][dagster_ray.kuberay.KubeRayInteractiveJob]. See [Idle Termination][idle-termination].

    Every field the CRD supports is meant to be declared here. As an escape hatch for any that is missing, undeclared fields are passed through to the Kubernetes manifest, in either `snake_case` or `camelCase`. See [Extra Spec Fields][extra-spec-fields].
    """

    timeout_seconds: int = Field(
        ge=0,
        description="Seconds without a connected Ray driver after which the `RayCluster` is terminated.",
    )
    policy: Literal["Suspend", "Delete"] = Field(
        default="Suspend",
        description="`Suspend` deletes the Ray pods and keeps the `RayCluster` (KubeRay's default). With cluster sharing, [`KubeRayCluster`][dagster_ray.kuberay.KubeRayCluster] resumes it for the next matching step. `Delete` deletes the `RayCluster`.",
    )

    def to_k8s(self) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format"""
        return merge_extra_k8s_fields(
            remove_none_from_dict({"timeoutSeconds": self.timeout_seconds, "policy": self.policy}),
            self.model_extra,
        )


def _head_container_env(head_group_spec: Mapping[str, Any], name: str) -> str | None:
    """The value of `name` in the Ray head container's env, the container KubeRay treats as the Ray container."""
    containers = head_group_spec.get("template", {}).get("spec", {}).get("containers") or [{}]
    return next((var.get("value") for var in containers[0].get("env") or [] if var.get("name") == name), None)


class RayClusterSpec(dg.PermissiveConfig):
    """[RayCluster spec](https://kuberay-project.github.io/kuberay/reference/api/#rayclusterspec) configuration options. A few sensible defaults are provided for convenience.

    Every field the CRD supports is meant to be declared here. As an escape hatch for any that is missing, undeclared fields are passed through to the Kubernetes manifest, in either `snake_case` or `camelCase`. See [Extra Spec Fields][extra-spec-fields].
    """

    suspend: bool | None = None
    managed_by: str | None = None
    autoscaler_options: dict[str, Any] = DEFAULT_AUTOSCALER_OPTIONS
    head_service_annotations: dict[str, str] | None = None
    enable_in_tree_autoscaling: bool = False
    gcs_fault_tolerance_options: dict[str, Any] | None = None
    head_group_spec: dict[str, Any] = DEFAULT_HEAD_GROUP_SPEC
    ray_version: str | None = None
    worker_group_specs: list[dict[str, Any]] = DEFAULT_WORKER_GROUP_SPECS
    auth_options: AuthOptions | None = None
    upgrade_strategy: RayClusterUpgradeStrategy | None = Field(
        default=None,
        description="Scaling policy used when upgrading the `RayCluster`. See [RayClusterUpgradeStrategy](https://kuberay-project.github.io/kuberay/reference/api/#rayclusterupgradestrategy). Requires KubeRay 1.6.0: older operators prune the field without an error.",
    )
    tls_options: TLSOptions | None = Field(
        default=None,
        description="Mutual TLS settings for the `RayCluster`. See [TLSOptions](https://kuberay-project.github.io/kuberay/reference/api/#tlsoptions).",
    )
    network_policy: NetworkPolicyConfig | None = Field(
        default=None,
        description="Network isolation settings for the `RayCluster`. See [NetworkPolicyConfig](https://kuberay-project.github.io/kuberay/reference/api/#networkpolicyconfig).",
    )
    history_server_options: HistoryServerOptions | None = Field(
        default=None,
        description="History server collector sidecar settings for the `RayCluster`. See [HistoryServerOptions](https://kuberay-project.github.io/kuberay/reference/api/#historyserveroptions).",
    )
    idle_termination_options: IdleTerminationOptions | None = Field(
        default=None,
        description="Suspend or delete the `RayCluster` once no Ray driver has been connected for a while. See [IdleTerminationOptions](https://kuberay-project.github.io/kuberay/reference/api/#idleterminationoptions). Requires KubeRay 1.8.0: older operators prune the field without an error.",
    )

    def _require_ray_version(self, feature: str, minimum: str) -> Version:
        """Parse `ray_version`, which KubeRay requires to be set and at least `minimum` for `feature`."""
        if self.ray_version is None:
            raise ValueError(
                f"{feature} requires ray_version to be set (Ray {minimum} or later). Without it KubeRay marks "
                "the RayCluster spec invalid and never reconciles it, so it never reports a status."
            )

        try:
            ray_version = Version(self.ray_version)
        except InvalidVersion:
            raise ValueError(
                f"ray_version {self.ray_version!r} is not a valid version, and {feature} requires KubeRay to parse it."
            ) from None

        if ray_version < Version(minimum):
            raise ValueError(f"{feature} requires Ray {minimum} or later, got ray_version={self.ray_version!r}.")

        return ray_version

    @model_validator(mode="after")
    def _validate_auth_options(self) -> Self:
        """Reject `auth_options` combinations KubeRay refuses, at config time.

        KubeRay validates the `RayCluster` in its controller rather than an admission webhook, so an
        invalid spec is created successfully and then never reconciled — no `.status` is written at
        all. Waiting on such a cluster burns the full timeout and then reports "timed out waiting for
        status", naming the wrong problem entirely. These mirror `ValidateRayClusterSpec` so the real
        reason surfaces immediately.
        """
        if self.auth_options is None:
            return self

        k8s_token_auth = bool(self.auth_options.enable_k8s_token_auth)

        if self.auth_options.mode != "token":
            if k8s_token_auth:
                raise ValueError(
                    "auth_options.enable_k8s_token_auth requires auth_options.mode='token', got "
                    f"mode={self.auth_options.mode!r}."
                )
            return self

        ray_version = self._require_ray_version("auth_options.mode='token'", MIN_RAY_VERSION_FOR_TOKEN_AUTH)

        if k8s_token_auth:
            if self.auth_options.secret_name is not None:
                raise ValueError(
                    "auth_options.enable_k8s_token_auth and auth_options.secret_name are mutually "
                    "exclusive — the token comes from the mounted ServiceAccount, not a Secret."
                )
            if ray_version < Version(MIN_RAY_VERSION_FOR_K8S_TOKEN_AUTH):
                raise ValueError(
                    "auth_options.enable_k8s_token_auth requires Ray "
                    f"{MIN_RAY_VERSION_FOR_K8S_TOKEN_AUTH} or later, got ray_version={self.ray_version!r}."
                )

        return self

    @model_validator(mode="after")
    def _validate_idle_termination_options(self) -> Self:
        """Reject `idle_termination_options` setups KubeRay refuses, at config time.

        Same failure mode as `auth_options`: KubeRay's controller marks the spec invalid and never
        reconciles it. These mirror `validateIdleTermination` from KubeRay 1.8.0.
        """
        if self.idle_termination_options is None:
            return self

        if not self.enable_in_tree_autoscaling:
            raise ValueError("idle_termination_options requires enable_in_tree_autoscaling=True.")

        autoscaler_v2 = self.autoscaler_options.get("version") == "v2" or _head_container_env(
            self.head_group_spec, "RAY_ENABLE_AUTOSCALER_V2"
        ) in ("1", "true")
        if not autoscaler_v2:
            raise ValueError(
                "idle_termination_options requires autoscaler v2. Set autoscaler_options['version'] to 'v2'."
            )

        self._require_ray_version("idle_termination_options", MIN_RAY_VERSION_FOR_IDLE_TERMINATION)

        return self

    def to_k8s(
        self,
        *,
        image: str | None = None,  # is injected into headgroup and workergroups, unless already specified there
        env_vars: Mapping[str, str] | None = None,
        ray_start_params: Mapping[str, str] | None = None,  # added to every group, unless already specified there
    ) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format and inject additional information"""

        # TODO: inject self.redis_port and self.dashboard_port into the RayCluster configuration
        # TODO: auto-apply some tags from dagster-k8s/config

        # deep copies: the injection below mutates nested containers, which must not leak into this config
        head_group_spec = copy.deepcopy(self.head_group_spec)
        worker_group_specs = copy.deepcopy(self.worker_group_specs)

        k8s_env_vars: list[dict[str, Any]] = []

        if env_vars:
            for key, value in env_vars.items():
                k8s_env_vars.append({"name": key, "value": value})

        def update_group_spec(group_spec: dict[str, Any]):
            # TODO: only inject if the container has a `dagster.io/inject-image` annotation or smth
            if group_spec["template"]["spec"]["containers"][0].get("image") is None:
                if image is None:
                    raise ValueError(MISSING_IMAGE_MESSAGE)
                else:
                    group_spec["template"]["spec"]["containers"][0]["image"] = image

            for container in group_spec["template"]["spec"]["containers"]:
                container["env"] = container.get("env", []) + k8s_env_vars

            if ray_start_params:
                group_spec["rayStartParams"] = {**ray_start_params, **(group_spec.get("rayStartParams") or {})}

        update_group_spec(head_group_spec)
        for worker_group_spec in worker_group_specs:
            update_group_spec(worker_group_spec)

        return merge_extra_k8s_fields(
            remove_none_from_dict(
                {
                    "enableInTreeAutoscaling": self.enable_in_tree_autoscaling,
                    "autoscalerOptions": self.autoscaler_options,
                    "headGroupSpec": head_group_spec,
                    "workerGroupSpecs": worker_group_specs,
                    "suspend": self.suspend,
                    "managedBy": self.managed_by,
                    "headServiceAnnotations": self.head_service_annotations,
                    "gcsFaultToleranceOptions": self.gcs_fault_tolerance_options,
                    "rayVersion": self.ray_version,
                    "authOptions": self.auth_options.to_k8s() if self.auth_options is not None else None,
                    "upgradeStrategy": self.upgrade_strategy.to_k8s() if self.upgrade_strategy is not None else None,
                    "tlsOptions": self.tls_options.to_k8s() if self.tls_options is not None else None,
                    "networkPolicy": self.network_policy.to_k8s() if self.network_policy is not None else None,
                    "historyServerOptions": self.history_server_options.to_k8s()
                    if self.history_server_options is not None
                    else None,
                    "idleTerminationOptions": self.idle_termination_options.to_k8s()
                    if self.idle_termination_options is not None
                    else None,
                }
            ),
            self.model_extra,
        )


class RayClusterConfig(dg.Config):
    kind: str = "RayCluster"
    api_version: str = "ray.io/v1"
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Kubernetes metadata, except the name field can be omitted. In this case it will be generated by `dagster-ray`.",
    )
    spec: RayClusterSpec = Field(default_factory=RayClusterSpec)

    @property
    def namespace(self) -> str:
        return self.metadata.get("namespace", "default")

    def to_k8s(
        self,
        *,
        image: str | None = None,  # is injected into headgroup and workergroups, unless already specified there
        labels: Mapping[str, str] | None = None,
        annotations: Mapping[str, str] | None = None,
        env_vars: Mapping[str, str] | None = None,
        ray_start_params: Mapping[str, str] | None = None,  # added to every group, unless already specified there
    ) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format and inject additional information"""

        labels = labels or {}
        annotations = annotations or {}

        return {
            "apiVersion": self.api_version,
            "kind": self.kind,
            "metadata": remove_none_from_dict(
                {
                    "name": self.metadata.get("name"),
                    "labels": {**(self.metadata.get("labels", {}) or {}), **labels},
                    "annotations": {**self.metadata.get("annotations", {}), **annotations},
                }
            ),
            "spec": self.spec.to_k8s(image=image, env_vars=env_vars, ray_start_params=ray_start_params),
        }


def reject_raycluster_only_options(ray_cluster_spec: RayClusterSpec | None) -> None:
    """Raise for the `RayCluster` options KubeRay rejects in a `RayJob`'s `rayClusterSpec`."""
    if ray_cluster_spec is None:
        return

    auth_options = ray_cluster_spec.auth_options
    if auth_options is not None and auth_options.enable_k8s_token_auth:
        raise ValueError(
            "KubeRay does not support auth_options.enable_k8s_token_auth for RayJob and marks the "
            "spec invalid. Use KubeRayCluster, or KubeRayInteractiveJob with cluster sharing, for "
            "Kubernetes-delegated token auth."
        )

    if ray_cluster_spec.idle_termination_options is not None:
        raise ValueError(
            "KubeRay does not support idle_termination_options for RayJob and marks the spec invalid. "
            "Use KubeRayCluster, or KubeRayInteractiveJob with cluster sharing, to terminate idle clusters."
        )


class RayJobSpec(dg.PermissiveConfig):
    """[RayJob spec](https://kuberay-project.github.io/kuberay/reference/api/#rayjobspec) configuration options. A few sensible defaults are provided for convenience.

    Every field the CRD supports is meant to be declared here. As an escape hatch for any that is missing, undeclared fields are passed through to the Kubernetes manifest, in either `snake_case` or `camelCase`. See [Extra Spec Fields][extra-spec-fields].
    """

    active_deadline_seconds: int = 60 * 60 * 24  # 24 hours
    pre_running_deadline_seconds: int | None = Field(
        default=None,
        description="Deadline for the `RayJob` to reach the `Running` state, measured from `.status.startTime`. If it doesn't, KubeRay fails the job with reason `PreRunningDeadlineExceeded`. Useful for reaping jobs stuck in `Initializing` or `Waiting` — for example when the `RayCluster` can never be scheduled. Unset means no deadline. Requires KubeRay 1.6.0: older operators prune the field without an error.",
    )
    backoff_limit: int = 0
    ray_cluster_spec: RayClusterSpec | None = Field(default_factory=RayClusterSpec)
    submitter_pod_template: dict[str, Any] | None = None
    submitter_config: dict[str, Any] | None = None
    metadata: dict[str, Any] | None = None
    cluster_selector: dict[str, str] | None = None
    managed_by: str | None = None
    deletion_strategy: dict[str, Any] | None = Field(
        default=None,
        description="`RayJob` cleanup policy. Unset by default: cleanup is governed by `shutdown_after_job_finishes`, which deletes the `RayCluster` once the job succeeds or fails. Requires KubeRay 1.5.0 (the field was named `deletionPolicy` before that) **and** the `RayJobDeletionPolicy` feature gate — the KubeRay controller fails the `RayJob` with `ValidationFailed` if the gate is off. The gate is alpha in 1.5.x (off by default) and beta in 1.6.x (on by default). See [Deletion Strategy][deletion-strategy].",
    )
    runtime_env_yaml: str | None = None
    job_id: str | None = None
    submission_mode: Literal["K8sJobMode", "HTTPMode", "InteractiveMode", "SidecarMode"] = "K8sJobMode"
    entrypoint_resources: str | None = Field(
        default=None,
        description='Custom resources to reserve for the entrypoint, as a JSON object, e.g. `{"Custom1": 1}`.',
    )
    entrypoint_num_cpus: float | None = None
    entrypoint_num_gpus: float | None = None
    ttl_seconds_after_finished: int | None = 5 * 60  # 5 minutes
    shutdown_after_job_finishes: bool = True
    suspend: bool | None = None

    # whether `ray_cluster_spec` always ends up in the `RayJob`, so the options KubeRay rejects there are invalid
    _rejects_raycluster_only_options: ClassVar[bool] = True

    @model_validator(mode="after")
    def _reject_raycluster_only_options(self) -> Self:
        """KubeRay rejects `enableK8sTokenAuth` and `idleTerminationOptions` for `RayJob` outright rather than ignoring them.

        As with the `RayCluster` checks, the rejection happens in the controller, so without this the
        `RayJob` is created and then parked in `ValidationFailed`.
        """
        if self._rejects_raycluster_only_options:
            reject_raycluster_only_options(self.ray_cluster_spec)
        return self

    @model_validator(mode="after")
    def _reject_entrypoint_memory(self) -> Self:
        """The `RayJob` CRD has no `entrypointMemory` field, so Kubernetes would drop it without an error."""
        if {"entrypoint_memory", "entrypointMemory"} & set(self.model_extra or {}):
            raise ValueError(
                "The `RayJob` CRD has no `entrypointMemory` field, so entrypoint memory can't be reserved. "
                "Use `entrypoint_resources` or the `RayCluster` spec instead."
            )

        return self

    def to_k8s(
        self,
        *,
        image: str | None = None,  # is injected into headgroup and workergroups, unless already specified there
        env_vars: Mapping[str, str] | None = None,
        ray_start_params: Mapping[str, str] | None = None,  # added to every group, unless already specified there
        entrypoint: str | None = None,  # set by `dagster-ray`, so it isn't a config field
    ) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format and inject additional information"""
        return merge_extra_k8s_fields(
            remove_none_from_dict(
                {
                    "entrypoint": entrypoint,
                    "activeDeadlineSeconds": self.active_deadline_seconds,
                    "preRunningDeadlineSeconds": self.pre_running_deadline_seconds,
                    "backoffLimit": self.backoff_limit,
                    "submitterPodTemplate": self.submitter_pod_template,
                    "submitterConfig": self.submitter_config,
                    "metadata": self.metadata,
                    "clusterSelector": self.cluster_selector,
                    "managedBy": self.managed_by,
                    "deletionStrategy": self.deletion_strategy,
                    "runtimeEnvYAML": self.runtime_env_yaml,
                    "jobId": self.job_id,
                    "submissionMode": self.submission_mode,
                    "entrypointResources": self.entrypoint_resources,
                    "entrypointNumCpus": self.entrypoint_num_cpus,
                    "entrypointNumGpus": self.entrypoint_num_gpus,
                    "ttlSecondsAfterFinished": self.ttl_seconds_after_finished,
                    "shutdownAfterJobFinishes": self.shutdown_after_job_finishes,
                    "suspend": self.suspend,
                    "rayClusterSpec": self.ray_cluster_spec.to_k8s(
                        image=image, env_vars=env_vars, ray_start_params=ray_start_params
                    )
                    if self.ray_cluster_spec is not None
                    else None,
                }
            ),
            self.model_extra,
        )


class RayJobConfig(dg.Config):
    kind: str = "RayJob"
    api_version: str = "ray.io/v1"
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Kubernetes metadata, except the name field can be omitted. In this case it will be generated by `dagster-ray`.",
    )
    spec: RayJobSpec = Field(default_factory=RayJobSpec)

    @property
    def namespace(self) -> str:
        return self.metadata.get("namespace", "default")

    def to_k8s(
        self,
        *,
        image: str | None = None,  # is injected into headgroup and workergroups, unless already specified there
        labels: Mapping[str, str] | None = None,
        annotations: Mapping[str, str] | None = None,
        env_vars: Mapping[str, str] | None = None,
        ray_start_params: Mapping[str, str] | None = None,  # added to every group, unless already specified there
        entrypoint: str | None = None,  # set by `dagster-ray`, so it isn't a config field
    ) -> dict[str, Any]:
        """Convert into Kubernetes manifests in camelCase format and inject additional information"""

        labels = labels or {}
        annotations = annotations or {}

        return {
            "apiVersion": self.api_version,
            "kind": self.kind,
            "metadata": remove_none_from_dict(
                {
                    "name": self.metadata.get("name"),
                    "labels": {**(self.metadata.get("labels", {}) or {}), **labels},
                    "annotations": {**self.metadata.get("annotations", {}), **annotations},
                }
            ),
            "spec": self.spec.to_k8s(
                image=image,
                env_vars=env_vars,
                ray_start_params=ray_start_params,
                entrypoint=entrypoint,
            ),
        }


class RayJobLaunchConfig(RayExecutionConfig):
    """How [`kuberay_executor`][dagster_ray.kuberay.executor.kuberay_executor] and [`KubeRayRunLauncher`][dagster_ray.kuberay.run_launcher.KubeRayRunLauncher] build the `RayJob` for a step or a run.

    `runtime_env`, `num_cpus`, `num_gpus` and `resources` take precedence over their `ray_job.spec` equivalents (`runtime_env_yaml`, `entrypoint_num_cpus`, `entrypoint_num_gpus` and `entrypoint_resources`).

    Individual steps (op tags) and runs (run tags) can override any of these fields with the `dagster-ray/config` tag. The tag value is deep-merged into this config: nested dictionaries are merged, lists and other values are replaced.
    """

    ray_job: RayJobConfig = Field(
        default_factory=RayJobConfig,
        description="Configuration for the Kubernetes `RayJob` CR. `metadata.name` and `spec.entrypoint` are set by `dagster-ray`.",
    )
    image: str | None = Field(
        default=None,
        description="Image to inject into the `RayCluster` spec. Defaults to the `dagster/image` run tag, then to the code location image. Images already provided in the `RayCluster` spec won't be overridden.",
    )
    env_vars: list[str] | None = Field(
        default=None,
        description="Environment variables to set for the Dagster process in the Ray job, via its `runtime_env`. Each can be of the form `KEY=VALUE` or just `KEY`, in which case the value is taken from the current process.",
    )

    @model_validator(mode="after")
    def _reject_memory(self) -> Self:
        if self.memory is not None:
            raise ValueError(
                "`memory` can't be reserved for a KubeRay `RayJob` entrypoint: the `RayJob` CRD has no "
                "`entrypointMemory` field. Use `resources` or the `RayCluster` spec instead."
            )
        return self

    @classmethod
    def tag_override_fields(cls) -> frozenset[str]:
        return frozenset(RayJobLaunchConfig.model_fields)

    def with_tag_overrides(self, tags: Mapping[str, str]) -> Self:
        """Deep-merge the `dagster-ray/config` tag, if present, into this config.

        Unlike other `dagster-ray` executors, unknown keys raise: these fields are a superset of theirs, so an
        unknown key is a mistake rather than a key meant for another executor.
        """
        if unknown := set(parse_ray_config_tag(tags)) - self.tag_override_fields():
            raise ValueError(
                f"The `{USER_DEFINED_RAY_KEY}` tag contains unsupported keys: {sorted(unknown)}. "
                f"Supported keys: {sorted(self.tag_override_fields())}"
            )

        return super().with_tag_overrides(tags)

    def build_ray_job(
        self,
        *,
        name: str,
        entrypoint: str,
        labels: Mapping[str, str],
        default_image: str | None,
        env_vars: Mapping[str, str],
    ) -> dict[str, Any]:
        """Build the `RayJob` manifest.

        Args:
            name: `RayJob` name.
            entrypoint: Shell command to run as the Ray job.
            labels: Kubernetes labels for the `RayJob`. Also set as Ray job metadata.
            default_image: Image to use if `image` is not set.
            env_vars: Environment variables required by Dagster. They take precedence over `env_vars` and `runtime_env`.
        """
        k8s_labels = normalize_k8s_label_values(dict(labels))
        manifest = self.ray_job.to_k8s(image=self.image or default_image, labels=k8s_labels, entrypoint=entrypoint)
        manifest["metadata"]["name"] = name
        manifest["metadata"]["namespace"] = self.ray_job.namespace

        spec = manifest["spec"]

        if self.runtime_env is not None:
            runtime_env = copy.deepcopy(self.runtime_env)
        elif self.ray_job.spec.runtime_env_yaml:
            runtime_env = yaml.safe_load(self.ray_job.spec.runtime_env_yaml) or {}
        else:
            runtime_env = {}

        runtime_env["env_vars"] = {
            **runtime_env.get("env_vars", {}),
            **resolve_env_vars_list(self.env_vars),
            **env_vars,
        }
        # quoting every value keeps strings like `1E-5` strings for KubeRay's YAML 1.2 parser
        spec["runtimeEnvYAML"] = yaml.safe_dump(runtime_env, default_style='"')
        spec["metadata"] = {**k8s_labels, **(self.ray_job.spec.metadata or {})}

        if self.num_cpus is not None:
            spec["entrypointNumCpus"] = self.num_cpus
        if self.num_gpus is not None:
            spec["entrypointNumGpus"] = self.num_gpus
        if self.resources is not None:
            spec["entrypointResources"] = json.dumps(self.resources)

        return manifest


class KubeRayLaunchConfig(RayJobLaunchConfig):
    """[`RayJobLaunchConfig`][dagster_ray.kuberay.configs.RayJobLaunchConfig] plus the Kubernetes connection settings."""

    kube_context: str | None = Field(
        default=None, description="Kubernetes context to use. Defaults to the current context, or to in-cluster config."
    )
    kube_config: str | None = Field(
        default=None,
        description="Path to the kubeconfig file. Defaults to the default kubeconfig location, or to in-cluster config.",
    )


class MatchDagsterLabels(dg.Config):
    cluster_sharing: bool = Field(default=True, description="Whether to match on `dagster/cluster-sharing=true` label.")
    code_location: bool = Field(
        default=True,
        description="Whether to match on `dagster/code-location` label. The value will be taken from the current Dagster code location.",
    )
    resource_key: bool = Field(
        default=True,
        description="Whether to match on `dagster/resource-key` label. The value will be taken from the current Dagster resource key.",
    )
    git_sha: bool = Field(
        default=True,
        description="Whether to match on `dagster/git-sha` label. The value will be taken from `DAGSTER_CLOUD_GIT_SHA` environment variable.",
    )  # TODO: we really should have common env vars for this, not just Dagster Plus specific
    run_id: bool = Field(
        default=False,
        description="Whether to match on `dagster/run-id` label. The value will be taken from the current Dagster run ID.",
    )


DEFAULT_CLUSTER_SHARING_TTL_SECONDS = 30 * 60.0


class ClusterSharingHeartbeat(dg.Config):
    """Controls background renewal of the cluster sharing lock while the Dagster step is running.

    Without renewal, the lock expires `ttl_seconds` after step start and the garbage collection
    sensor may delete the cluster while the step is still using it. With renewal, `ttl_seconds`
    can stay short: idle clusters are reaped promptly, active steps survive.

    Each renewal updates the lock's `heartbeat_at` timestamp; `created_at` always points at the
    initial lock placement. A hanging step renews its lock indefinitely — set the
    `dagster/max_runtime` tag on runs to bound step runtime.
    """

    enabled: bool = Field(
        default=True,
        description="Whether to renew the cluster sharing lock in the background while the Dagster step is running.",
    )
    refresh_seconds: float = Field(
        default=10.0,
        description="How often to renew the lock. Must be well below `ClusterSharing.ttl_seconds` — if a renewal is missed, the lock must not have expired yet, or the cluster can be deleted mid-step.",
    )


class ClusterSharing(dg.Config):
    """Defines the strategy for sharing `RayCluster` resources with other Dagster steps.

    By default, the cluster is expected to be created by Dagster during one of the previously executed steps.

    !!!note

        Cluster sharing uses the Kubernetes Lease API (`coordination.k8s.io`) for leader election
        to coordinate cluster creation across parallel steps. The Dagster ServiceAccount must have
        `create`, `get`, and `delete` permissions on `leases` in the `coordination.k8s.io` API group.
    """

    enabled: bool = Field(default=False, description="Whether to enable sharing of RayClusters.")
    match_dagster_labels: MatchDagsterLabels = Field(
        default_factory=MatchDagsterLabels, description="Configuration for matching on Dagster-generated labels."
    )
    match_labels: dict[str, str] | None = Field(
        default=None, description="Additional user-provided labels to match on."
    )
    ttl_seconds: float = Field(
        default=DEFAULT_CLUSTER_SHARING_TTL_SECONDS,
        description="Time to live for the lock placed on the `RayCluster` resource, marking it as in use by the current Dagster step. The lock is renewed periodically while the step is running (see `heartbeat`), so this only needs to cover the gap between renewals.",
    )
    heartbeat: ClusterSharingHeartbeat = Field(
        default_factory=ClusterSharingHeartbeat,
        description="Configuration for background renewal of the cluster sharing lock while the Dagster step is running.",
    )

    @model_validator(mode="after")
    def _warn_on_low_heartbeat_headroom(self) -> Self:
        """Warn on a misconfiguration that would silently reintroduce mid-step deletion.

        The heartbeat renews the lock every `refresh_seconds`; the lock expires `ttl_seconds`
        after the last renewal. If `refresh_seconds` isn't comfortably below `ttl_seconds`, a
        single missed renewal (a slow API call, a paused thread) lets the lock expire while the
        step is still running, and the garbage collection sensor may delete the cluster mid-step.
        We recommend at least 2x headroom.
        """
        if self.enabled and self.heartbeat.enabled and self.heartbeat.refresh_seconds * 2 > self.ttl_seconds:
            warnings.warn(
                f"cluster_sharing.heartbeat.refresh_seconds ({self.heartbeat.refresh_seconds}) should be at most "
                f"half of cluster_sharing.ttl_seconds ({self.ttl_seconds}) so a missed heartbeat can't let the "
                f"lock expire while the step is still running, which would let the garbage collection sensor "
                f"delete the cluster mid-step. Lower refresh_seconds or raise ttl_seconds.",
                stacklevel=2,
            )
        return self

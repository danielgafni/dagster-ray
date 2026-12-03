---
title: "KubeRay API"
description: "API reference for managing Ray clusters on Kubernetes from Dagster through KubeRay."
---

# KubeRay API Reference

KubeRay integration components for running Ray on Kubernetes.  Learn how to use it [here](../tutorial/kuberay.md).

!!! tip "Authentication"
    For connecting to auth-protected Ray clusters, see [Authentication docs](../tutorial/auth.md). Client-mode resources support Ray's [token authentication](https://docs.ray.io/en/latest/ray-core/internals/token-authentication.html) via environment variables. Pipes clients (`PipesKubeRayJobClient`) additionally accept `headers`, `cookies`, and `verify` parameters for HTTP-level authentication.

!!! tip "Custom host resolution"
    Override [`BaseKubeRayResource.resolve_hostname`][dagster_ray.kuberay.resources.base.BaseKubeRayResource.resolve_hostname] to customize how the Ray head service address is constructed (e.g. `name.namespace.company.com` instead of the default in-cluster FQDN).

---

## Client Mode Resources

These resources initialize Ray client connection with a remote cluster.

::: dagster_ray.kuberay.KubeRayInteractiveJob
    options:
      members:
        - "__init__"
        - "lifecycle"
        - "ray_job"
        - "client"
        - "failure_tolerance_timeout"
        - "log_cluster_conditions"


::: dagster_ray.kuberay.KubeRayCluster
    options:
      members:
        - "__init__"
        - "cluster_sharing"
        - "lifecycle"
        - "ray_cluster"
        - "client"
        - "failure_tolerance_timeout"
        - "log_cluster_conditions"

---

## Run Launcher

::: dagster_ray.kuberay.KubeRayRunLauncher
    options:
      members: false

Every `dagster.yaml` field is listed in the [`KubeRayRunLauncher` configuration reference](config-kuberay-run-launcher.md).

---

## Executor

::: dagster_ray.kuberay.kuberay_executor
    options:
      members: null

Every run config field is listed in the [`kuberay_executor` configuration reference](config-kuberay-executor.md).

---

## Pipes

::: dagster_ray.kuberay.PipesKubeRayJobClient
    options:
      members:
        - "__init__"
        - "run"
        - "resolve_hostname"

---

## Configuration and Types

::: dagster_ray.kuberay.configs.RayJobConfig
    options:
      members:
        - "metadata"
        - "spec"
        - "to_k8s"

::: dagster_ray.kuberay.configs.KubeRayLaunchConfig
    options:
      inherited_members: true
      members:
        - "ray_job"
        - "image"
        - "env_vars"
        - "runtime_env"
        - "num_cpus"
        - "num_gpus"
        - "resources"
        - "kube_context"
        - "kube_config"

::: dagster_ray.kuberay.configs.RayJobLaunchConfig
    options:
      members:
        - "with_tag_overrides"
        - "build_ray_job"

::: dagster_ray.kuberay.configs.RayJobSpec
    options:
      members:
        - "entrypoint"
        - "runtime_env"
        - "ray_cluster_spec"
        - "entrypoint_num_cpus"
        - "entrypoint_num_gpus"
        - "entrypoint_resources"
        - "pre_running_deadline_seconds"
        - "to_k8s"

---

::: dagster_ray.kuberay.resources.rayjob.InteractiveRayJobConfig
    options:
      members:
        - "metadata"
        - "spec"
        - "to_k8s"

::: dagster_ray.kuberay.resources.rayjob.InteractiveRayJobSpec
    options:
      inherited_members: true
      members: null

---

::: dagster_ray.kuberay.configs.RayClusterConfig
    options:
      members:
        - "metadata"
        - "spec"
        - "to_k8s"

::: dagster_ray.kuberay.configs.RayClusterSpec
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.AuthOptions
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.RayClusterUpgradeStrategy
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.TLSOptions
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.NetworkPolicyConfig
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.HistoryServerOptions
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.CollectorOptions
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.IdleTerminationOptions
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.MatchDagsterLabels
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.ClusterSharing
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.ClusterSharingHeartbeat
    options:
      inherited_members: true
      members: null

---

::: dagster_ray.kuberay.resources.base.BaseKubeRayResource
    options:
      members:
        - "image"
        - "deployment_name"
        - "poll_interval"
        - "resolve_hostname"

---

## Resources

::: dagster_ray.kuberay.KubeRayJobClientResource
    options:
      members:
        - "__init__"

::: dagster_ray.kuberay.KubeRayClusterClientResource
    options:
      members:
        - "__init__"

---

## Sensors

::: dagster_ray.kuberay.sensors.cleanup_expired_kuberay_clusters

A Dagster sensor that monitors shared `RayCluster` resources created by the current Dagster [code location](https://docs.dagster.io/deployment/code-locations/managing-code-locations-with-definitions) (with a `dagster/code-location=<current-code-location>` label selector) and submits jobs to delete clusters either:
- use [Cluster Sharing](../tutorial/kuberay.md#cluster-sharing) (`dagster/cluster-sharing=true`) and have expired
- are older than `DAGSTER_RAY_CLUSTER_EXPIRATION_SECONDS` (defaults to 4 hours)

By default it monitors the `ray` namespace. This can be configured by setting `DAGSTER_RAY_NAMESPACES` (accepts a comma-separated list of namespaces).

---

## Kubernetes API Clients

Both clients provide `update_json_patch(name, namespace, body)` for RFC 6902 patch operations.
It sends `application/json-patch+json` and returns the updated resource. Kubernetes Python
clients 36 and later use the generated custom-object API; older clients use the legacy API.

::: dagster_ray.kuberay.client.RayClusterClient
    options:
      members:
        - "__init__"
        - "create"
        - "delete"
        - "get"
        - "list"
        - "update"
        - "update_json_patch"

::: dagster_ray.kuberay.client.RayJobClient
    options:
      members:
        - "__init__"
        - "create"
        - "delete"
        - "get"
        - "list"
        - "update"
        - "update_json_patch"
        - "describe_pods"

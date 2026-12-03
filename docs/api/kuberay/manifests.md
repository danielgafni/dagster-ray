---
title: "RayJob and RayCluster"
description: "API reference for the RayJob and RayCluster manifests that dagster-ray creates."
---

# RayJob and RayCluster

The `RayJob` and `RayCluster` manifests that the resources, the run launcher, the executor and the Pipes client create.

## Launch Configuration

The configuration of [`KubeRayRunLauncher`][dagster_ray.kuberay.KubeRayRunLauncher] and [`kuberay_executor`][dagster_ray.kuberay.kuberay_executor] under the `kuberay` key: the `RayJob` they create for each run or step.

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

---

## RayJob

::: dagster_ray.kuberay.configs.RayJobConfig
    options:
      members:
        - "metadata"
        - "spec"
        - "to_k8s"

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

## RayCluster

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

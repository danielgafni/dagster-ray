---
title: "KubeRay Run Launcher and Executor"
description: "API reference for running each Dagster run or step in its own KubeRay RayJob."
---

# KubeRay Run Launcher and Executor

Run each Dagster run or step in its own `RayJob`. Learn how to use them [here](../../tutorial/kuberay.md#kuberay_executor).

## Run Launcher

::: dagster_ray.kuberay.KubeRayRunLauncher
    options:
      # Dagster creates it from `dagster.yaml`, see its configuration reference
      show_signature: false
      members: false

---

## Executor

::: dagster_ray.kuberay.kuberay_executor
    options:
      members: null

---

## Configuration

The run launcher and the executor take the same configuration under the `kuberay` key.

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

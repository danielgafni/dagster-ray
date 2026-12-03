---
title: "KubeRay Executor"
description: "API reference for running each Dagster step in its own KubeRay RayJob."
---

# KubeRay Executor

Run each Dagster step in its own `RayJob`. Learn how to use it [here](../../tutorial/kuberay.md#kuberay_executor).

::: dagster_ray.kuberay.kuberay_executor
    options:
      members: null

---

The configuration under the `kuberay` key is [`KubeRayLaunchConfig`][dagster_ray.kuberay.configs.KubeRayLaunchConfig], shared with [`KubeRayRunLauncher`][dagster_ray.kuberay.KubeRayRunLauncher].

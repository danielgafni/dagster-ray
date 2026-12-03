---
title: "KubeRay Run Launcher"
description: "API reference for running each Dagster run in its own KubeRay RayJob."
---

# KubeRay Run Launcher

Run each Dagster run in its own `RayJob`. Learn how to use it [here](../../tutorial/kuberay.md#kuberayrunlauncher).

::: dagster_ray.kuberay.KubeRayRunLauncher
    options:
      # Dagster creates it from `dagster.yaml`, see its configuration reference
      show_signature: false
      members: false

---

The configuration under the `kuberay` key is [`KubeRayLaunchConfig`][dagster_ray.kuberay.configs.KubeRayLaunchConfig], shared with [`kuberay_executor`][dagster_ray.kuberay.kuberay_executor].

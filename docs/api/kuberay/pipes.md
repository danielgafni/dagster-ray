---
title: "KubeRay Pipes"
description: "API reference for running external scripts as KubeRay RayJobs with Dagster Pipes."
---

# KubeRay Pipes

Run an external script as a `RayJob` and stream its logs and metadata back into Dagster with Dagster Pipes. Learn how to use it [here](../../tutorial/kuberay.md#pipeskuberayjobclient).

::: dagster_ray.kuberay.PipesKubeRayJobClient
    options:
      members:
        - "__init__"
        - "run"
        - "resolve_hostname"

---
title: "Core API"
description: "API reference for running Dagster work on Ray clusters that Dagster doesn't manage."
---

# Core API Reference

Core `dagster-ray` APIs for using external Ray clusters. Learn how to use it [here](../tutorial/external.md).

---

## Ray Resources

`RayResource` can be used to connect to external Ray clusters when provided as a Dagster resource, or as a type annotation (all other Ray resources in `dagster-ray` inherit from `RayResource`)

::: dagster_ray.RayResource
    options:
      members: null

The `LocalRay` can be used to connect to a local Ray cluster.

::: dagster_ray.core.resources.LocalRay
    options:
      members:
        - "host"
        - "ray_address"

---

## Run Launcher

::: dagster_ray.core.run_launcher.RayRunLauncher
    options:
      members:
        - "__init__"

Every `dagster.yaml` field is listed in the [`RayRunLauncher` configuration reference](config-ray-run-launcher.md).

---

### Executor

::: dagster_ray.core.executor.ray_executor
    options:
      members: null

Every run config field is listed in the [`ray_executor` configuration reference](config-ray-executor.md).

---

## Pipes

Run external Ray scripts as Ray jobs while streaming back logs and metadata into Dagster with Dagster Pipes.

::: dagster_ray.core.pipes.PipesRayJobClient
    options:
      members:
        - "__init__"
        - "run"

::: dagster_ray.core.pipes.PipesRayJobMessageReader
    options:
      members:
        - "__init__"

---

## IO Manager

Send data between Dagster steps while they are running inside a Ray cluster.

::: dagster_ray.core.io_manager.RayIOManager
    options:
      members:
        - "__init__"

---

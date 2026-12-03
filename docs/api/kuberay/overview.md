---
title: "KubeRay API"
description: "API reference for managing Ray clusters on Kubernetes from Dagster through KubeRay."
---

# KubeRay API Reference

KubeRay integration components for running Ray on Kubernetes. Learn how to use it [here](../../tutorial/kuberay.md).

- [Resources](resources.md): [`KubeRayInteractiveJob`][dagster_ray.kuberay.KubeRayInteractiveJob] and [`KubeRayCluster`][dagster_ray.kuberay.KubeRayCluster], which create a Ray cluster for a Dagster step and connect to it in client mode, cluster sharing, and the sensor that deletes expired clusters.
- [Run Launcher](run-launcher.md): [`KubeRayRunLauncher`][dagster_ray.kuberay.KubeRayRunLauncher], which runs each Dagster run in its own `RayJob`.
- [Executor](executor.md): [`kuberay_executor`][dagster_ray.kuberay.kuberay_executor], which runs each Dagster step in its own `RayJob`.
- [Pipes](pipes.md): [`PipesKubeRayJobClient`][dagster_ray.kuberay.PipesKubeRayJobClient], which runs an external script as a `RayJob`.
- [RayJob and RayCluster](manifests.md): the `RayJob` and `RayCluster` manifests that all of the above create, and the configuration the run launcher and the executor share.
- [Kubernetes Clients](clients.md): clients for the `RayJob` and `RayCluster` APIs, and the resources that provide them.

!!! tip "Authentication"
    For connecting to auth-protected Ray clusters, see [Authentication docs](../../tutorial/auth.md). Client-mode resources support Ray's [token authentication](https://docs.ray.io/en/latest/ray-core/internals/token-authentication.html) via environment variables. Pipes clients (`PipesKubeRayJobClient`) additionally accept `headers`, `cookies`, and `verify` parameters for HTTP-level authentication.

!!! tip "Custom host resolution"
    Override [`BaseKubeRayResource.resolve_hostname`][dagster_ray.kuberay.resources.base.BaseKubeRayResource.resolve_hostname] to customize how the Ray head service address is constructed (e.g. `name.namespace.company.com` instead of the default in-cluster FQDN).

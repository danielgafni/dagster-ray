---
title: "API Reference"
description: "Reference for the public dagster-ray API, with a page for each module."
---

# API Reference

Complete API documentation for `dagster-ray` components, organized by functionality. Learn how to use `dagster-ray` [here](tutorial/index.md).

# Key Components

## [Core](api/core.md)
- [RayResource](api/core.md#dagster_ray.RayResource)
- [LocalRay](api/core.md#dagster_ray.core.resources.LocalRay)
- [RayRunLauncher](api/core.md#dagster_ray.core.run_launcher.RayRunLauncher)
- [ray_executor](api/core.md#dagster_ray.core.executor.ray_executor)
- [PipesRayJobClient](api/core.md#dagster_ray.core.pipes.PipesRayJobClient)
- [PipesRayJobMessageReader](api/core.md#dagster_ray.core.pipes.PipesRayJobMessageReader)
- [RayIOManager](api/core.md#dagster_ray.core.io_manager.RayIOManager)

## [KubeRay](api/kuberay/overview.md)
- [Resources](api/kuberay/resources.md)
    - [KubeRayInteractiveJob][dagster_ray.kuberay.KubeRayInteractiveJob]
    - [KubeRayCluster][dagster_ray.kuberay.KubeRayCluster]
    - [cleanup_expired_kuberay_clusters][dagster_ray.kuberay.sensors.cleanup_expired_kuberay_clusters]
- [Run Launcher](api/kuberay/run-launcher.md)
    - [KubeRayRunLauncher][dagster_ray.kuberay.KubeRayRunLauncher]
- [Executor](api/kuberay/executor.md)
    - [kuberay_executor][dagster_ray.kuberay.kuberay_executor]
- [Pipes](api/kuberay/pipes.md)
    - [PipesKubeRayJobClient][dagster_ray.kuberay.PipesKubeRayJobClient]
- [RayJob and RayCluster](api/kuberay/manifests.md)
    - [KubeRayLaunchConfig][dagster_ray.kuberay.configs.KubeRayLaunchConfig]
    - [RayJobConfig][dagster_ray.kuberay.configs.RayJobConfig]
    - [RayClusterConfig][dagster_ray.kuberay.configs.RayClusterConfig]
- [Kubernetes Clients](api/kuberay/clients.md)
    - [KubeRayJobClientResource][dagster_ray.kuberay.KubeRayJobClientResource]
    - [KubeRayClusterClientResource][dagster_ray.kuberay.KubeRayClusterClientResource]

## [Configs](api/configs.md)
- [Lifecycle](api/configs.md#dagster_ray.configs.Lifecycle)
- [RayDataExecutionOptions](api/configs.md#dagster_ray.configs.RayDataExecutionOptions)
- [ExecutionOptionsConfig](api/configs.md#dagster_ray.configs.ExecutionOptionsConfig)

## [Types](api/types.md)
- [AnyDagsterContext](api/types.md#dagster_ray.types.AnyDagsterContext)
- [OpOrAssetExecutionContext](api/types.md#dagster_ray.types.OpOrAssetExecutionContext)

---
title: "KubeRay Resources"
description: "API reference for the dagster-ray resources that create a RayJob or RayCluster for a Dagster step and connect to it."
---

# KubeRay Resources

These resources create a Ray cluster for a Dagster step and initialize a Ray client connection to it. Learn how to use them [here](../../tutorial/kuberay.md#kuberayinteractivejob).

## Interactive Jobs

::: dagster_ray.kuberay.KubeRayInteractiveJob
    options:
      members:
        - "__init__"
        - "cluster_sharing"
        - "lifecycle"
        - "ray_job"
        - "client"
        - "failure_tolerance_timeout"
        - "log_cluster_conditions"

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

## Clusters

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

::: dagster_ray.kuberay.configs.ClusterSharing
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.MatchDagsterLabels
    options:
      inherited_members: true
      members: null

::: dagster_ray.kuberay.configs.ClusterSharingHeartbeat
    options:
      inherited_members: true
      members: null

---

## Cleanup Sensor

::: dagster_ray.kuberay.sensors.cleanup_expired_kuberay_clusters

---

## Base Class

::: dagster_ray.kuberay.resources.base.BaseKubeRayResource
    options:
      members:
        - "image"
        - "deployment_name"
        - "poll_interval"
        - "resolve_hostname"

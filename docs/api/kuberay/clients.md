---
title: "Kubernetes Clients"
description: "API reference for the dagster-ray clients of the KubeRay RayJob and RayCluster APIs."
---

# Kubernetes Clients

Clients for the `RayJob` and `RayCluster` APIs, and the Dagster resources that provide them.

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

## Clients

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

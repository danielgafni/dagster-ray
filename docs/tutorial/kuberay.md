---
title: "KubeRay"
description: "Let Dagster create the Ray clusters its steps need on Kubernetes with KubeRay, and remove them when the work is done."
---

# Dagster + KubeRay

This tutorial explains how to use `dagster-ray` with KubeRay to automatically create and manage Ray clusters for Dagster steps.

## Prerequisites

Before getting started, you'll need:

- A Kubernetes cluster with KubeRay Operator installed
- A `kubectl` configured to access your cluster or a kubeconfig file (resources can be configured to use it)
- `dagster-ray` installed with KubeRay support:
  ```bash
  pip install 'dagster-ray[kuberay]'
  ```

## KubeRayInteractiveJob

[`KubeRayInteractiveJob`][dagster_ray.kuberay.KubeRayInteractiveJob] is the recommended way to run Ray workloads with automatic cluster management. It creates a `RayJob`, connects to it in client mode and sets the `jobId` field. Cleanup is handled by the KubeRay controller or by the resource lifecycle logic.


!!! warning

    KubeRay Operator 1.3.0 is required for this feature.

### Basic Example

Here's a simple example that creates a Ray cluster and runs a distributed computation:

```python
import dagster as dg
from dagster_ray.kuberay import KubeRayInteractiveJob, RayResource
import ray


@ray.remote
def sum_of_squares_in_slice(start: int, end: int) -> int:
    return sum(i**2 for i in range(start, end))


@dg.asset
def sum_of_squares(ray_cluster: RayResource) -> int:
    # Split work across workers
    num_workers = 4
    chunk_size = 1000 // num_workers

    futures = [
        sum_of_squares_in_slice.remote(i * chunk_size + 1, (i + 1) * chunk_size + 1)
        for i in range(num_workers)
    ]

    # Sum results from all workers
    return sum(ray.get(futures))


definitions = dg.Definitions(
    assets=[compute_sum_of_squares], resources={"ray_cluster": KubeRayInteractiveJob()}
)
```

!!! note
    `RayResource` is the common interface for all `dagster-ray` Ray resource which can be used as backend-agnostic type annotation

By default, the image will be inherited from the `dagster/image` Run tag. Alternatively, you can specify it using the `image` parameter.

`RayJob`'s `.metadata.name` will be generated automatically if not provided.

### Advanced Configuration

You can customize the Ray cluster configuration:

```python
from dagster_ray.kuberay import KubeRayInteractiveJob
from dagster_ray.kuberay.configs import RayClusterSpec
from dagster_ray.kuberay.resources.rayjob import (
    InteractiveRayJobConfig,
    InteractiveRayJobSpec,
)

ray_cluster = KubeRayInteractiveJob(
    ray_job=InteractiveRayJobConfig(
        metadata={
            "namespace": "my-custom-namespace",
            "labels": {"team": "my-team"},
            "annotations": {"example": "annotation"},
        },
        spec=InteractiveRayJobSpec(
            ttl_seconds_after_finished=3600,
            deletion_strategy={
                "onSuccess": {"policy": "DeleteSelf"},
                "onFailure": {"policy": "DeleteSelf"},
            },
            ray_cluster_spec=RayClusterSpec(
                worker_group_specs=[
                    {
                        "groupName": "workers",
                        "replicas": 0,
                        "minReplicas": 0,
                        "maxReplicas": 10,
                        "rayStartParams": {},
                        "template": {
                            "metadata": {"labels": {}, "annotations": {}},
                            "spec": {
                                "imagePullSecrets": [],
                                "containers": [
                                    {
                                        "volumeMounts": [],
                                        "name": "worker",
                                        "imagePullPolicy": "Always",
                                    }
                                ],
                                "volumes": [],
                                "affinity": {},
                                "tolerations": [],
                                "nodeSelector": {},
                            },
                        },
                    }
                ]
            ),
        ),
    ),
    lifecycle=Lifecycle(cleanup="always"),
    timeout=600.0,
)
```

### Deadlines

`RayJob` has two server-side deadlines. KubeRay enforces them itself, so they still apply when the Dagster step pod dies.

- `active_deadline_seconds` — how long the job may run in total, from `.status.startTime`. Defaults to 24 hours.
- `pre_running_deadline_seconds` — how long the job may take to reach the `Running` state. Unset by default.

    !!! warning

        `pre_running_deadline_seconds` requires KubeRay 1.6.0

`pre_running_deadline_seconds` reaps jobs stuck in `Initializing` or `Waiting` — for example when the `RayCluster` can never be scheduled because the requested resources don't exist in the cluster. Without it, such a job occupies the namespace until `active_deadline_seconds` expires.

```python
from dagster_ray.kuberay.resources.rayjob import InteractiveRayJobSpec

spec = InteractiveRayJobSpec(
    pre_running_deadline_seconds=600,
    active_deadline_seconds=3600,
)
```


Pick a value above the worst-case cluster startup time. A job waiting on autoscaling or scarce GPU capacity can legitimately take a long time to reach `Running`, and the deadline can't tell that apart from being stuck.

### Deletion Strategy

By default `deletion_strategy` is unset and cleanup is governed by `shutdown_after_job_finishes` (`True`), which deletes the `RayCluster` once the job succeeds or fails. This works on every supported KubeRay version.

`deletion_strategy` gives finer control — deleting only workers, keeping a failed cluster around for debugging, or deleting the `RayJob` itself — but it is version- and feature-gate-dependent.

!!! warning

    `deletion_strategy` requires the `RayJobDeletionPolicy` feature gate. If it is disabled, the KubeRay controller does not reject the request — it creates the `RayJob` and then moves it to `jobDeploymentStatus: ValidationFailed`. `dagster-ray` surfaces this as a step failure rather than waiting indefinitely.

=== "KubeRay 1.6.x"

    The feature gate is beta and **enabled by default**, so no operator configuration is needed.

    Prefer `deletionRules` — the legacy `onSuccess`/`onFailure` fields are deprecated and scheduled for removal:

    ```python
    from dagster_ray.kuberay.resources.rayjob import InteractiveRayJobSpec

    spec = InteractiveRayJobSpec(
        # deletionRules is mutually exclusive with both of these
        shutdown_after_job_finishes=False,
        ttl_seconds_after_finished=None,
        deletion_strategy={
            "deletionRules": [
                # keep a failed cluster's head around briefly for debugging
                {
                    "policy": "DeleteWorkers",
                    "condition": {"jobStatus": "FAILED", "ttlSeconds": 100},
                },
                {
                    "policy": "DeleteCluster",
                    "condition": {"jobStatus": "FAILED", "ttlSeconds": 600},
                },
                {
                    "policy": "DeleteCluster",
                    "condition": {"jobStatus": "SUCCEEDED", "ttlSeconds": 0},
                },
            ]
        },
    )
    ```

    Both companion settings are required: `deletionRules` conflicts with `shutdown_after_job_finishes=True`, and `ttl_seconds_after_finished` must be unset whenever `shutdown_after_job_finishes` is `False`.

    Within a single condition, TTLs must be non-decreasing in the order `DeleteWorkers` → `DeleteCluster` → `DeleteSelf`, and each (condition, policy) pair may appear only once. `DeleteWorkers` is not supported when in-tree autoscaling is enabled.

=== "KubeRay 1.5.x"

    The feature gate is alpha and **disabled by default**. Enable it on the operator first, or any `deletion_strategy` you set will fail validation:

    ```bash
    helm upgrade --install kuberay-operator kuberay/kuberay-operator \
      --set featureGates[0].name=RayJobDeletionPolicy \
      --set featureGates[0].enabled=true
    ```

    `deletionRules` is available here too and takes the same form as the 1.6.x example above. If you would rather not enable the gate, leave `deletion_strategy` unset and rely on `shutdown_after_job_finishes`.

=== "KubeRay ≤ 1.4.x"

    Not supported. The field was named `deletionPolicy` and took a different shape before 1.5.0, so anything set via `deletion_strategy` is dropped by the CRD without an error.

    Leave it unset and use `shutdown_after_job_finishes` with `ttl_seconds_after_finished`.

## KubeRayCluster

While [`KubeRayInteractiveJob`][dagster_ray.kuberay.KubeRayInteractiveJob] is recommended for production environments, [`KubeRayCluster`][dagster_ray.kuberay.KubeRayCluster] might be a better alternative for dev environments.

Unlike `KubeRayInteractiveJob`, which can outsource garbage collection to the KubeRay controller, `KubeRayCluster` is entirely responsible for cluster management. This is bad for production environments (may result in dangling `RayCluster` instances if the Dagster step pod fails unexpectedly), but good for dev environments, because it allows `dagster-ray` to implement **cluster sharing**. `KubeRayInteractiveJob` supports cluster sharing too, with the same tradeoff for the shared cluster.

### Cluster Sharing

With cluster sharing, `dagster-ray` can reuse existing `RayCluster` instances left from previous Dagster steps, making `KubeRayCluster` startup immediate.

Therefore, `KubeRayCluster` is a good choice for dev environments as it can speed up iteration cycles and reduce infrastructure costs at the cost of lower job isolation/stability.

Cluster sharing has to be enabled explicitly.

!!! warning "Required Kubernetes Permissions"

    Cluster sharing uses the Kubernetes [Lease](https://kubernetes.io/docs/concepts/architecture/leases/) API (`coordination.k8s.io`) for leader election to prevent multiple parallel steps from creating separate clusters simultaneously. The Dagster `ServiceAccount` must have the following RBAC permissions:

    ```yaml
    apiVersion: rbac.authorization.k8s.io/v1
    kind: Role
    metadata:
      name: dagster-ray-cluster-sharing
    rules:
      - apiGroups: ["coordination.k8s.io"]
        resources: ["leases"]
        verbs: ["create", "get", "delete"]
    ```

```python
from dagster_ray.kuberay import KubeRayCluster
from dagster_ray.kuberay.configs import RayClusterConfig, ClusterSharing

ray_cluster = KubeRayCluster(
    ray_cluster=RayClusterConfig(...),
    cluster_sharing=ClusterSharing(enabled=True, ttl_seconds=3600),
)
```

When enabled, `dagster-ray` will use configured user-provided and dagster-generated labels to select appropriate clusters from the available ones. By default `dagster-ray` will match on the following labels:

- `dagster/cluster-sharing`
- `dagster/code-location`
- `dagster/git-sha`
- `dagster/resource-key`

Each time a cluster is chosen for a step, `dagster-ray` will apply and continuously update a heartbeat lock annotation to the selected cluster to indicate that it's currently in use by the step.
The lock is considered expired once `ttl_seconds` has passed since its last heartbeat and may be deleted by [garbage collection](#raycluster-garbage-collection).

Configuration options for cluster sharing can be found [here][dagster_ray.kuberay.KubeRayCluster.cluster_sharing].

A cluster suspended by [Idle Termination](#idle-termination) is resumed when a step selects it, though running clusters are preferred. A cluster suspended via `spec.suspend` is never reused, since `dagster-ray` doesn't override that setting.

#### With `KubeRayInteractiveJob`

[`KubeRayInteractiveJob`][dagster_ray.kuberay.KubeRayInteractiveJob] shares clusters the same way, with the same `cluster_sharing` options. The shared `RayCluster` is created from `ray_job.spec.ray_cluster_spec`, with the labels and annotations of `ray_job.metadata`. Each step still gets its own `RayJob`, which runs on the shared cluster through [`clusterSelector`](https://kuberay-project.github.io/kuberay/reference/api/#rayjobspec) instead of creating a cluster. So the `RayJob` still tracks the step's Ray job, and its `active_deadline_seconds` applies to the step.

```python
from dagster_ray.kuberay import KubeRayInteractiveJob
from dagster_ray.kuberay.configs import ClusterSharing
from dagster_ray.kuberay.resources.rayjob import InteractiveRayJobConfig

interactive_rayjob = KubeRayInteractiveJob(
    ray_job=InteractiveRayJobConfig(...),
    cluster_sharing=ClusterSharing(enabled=True),
)
```

The shared cluster outlives the `RayJob`s:

- KubeRay never deletes a `RayCluster` selected by `clusterSelector`, so `shutdown_after_job_finishes` and `ttl_seconds_after_finished` only apply to the `RayJob`.
- Each step's `RayJob` follows the resource's [`lifecycle.cleanup`][dagster_ray.configs.Lifecycle] policy. Deleting it leaves the shared cluster alone.
- The shared cluster follows the same policy, but only once no step holds a lock on it. Use [Idle Termination](#idle-termination) or [garbage collection](#raycluster-garbage-collection) to stop it.

`cluster_selector` and `suspend` can't be set together with cluster sharing: `dagster-ray` sets the former, and KubeRay doesn't support the latter for a `RayJob` on an existing cluster. Besides the `RayJob` and Lease permissions, the Dagster `ServiceAccount` needs `list`, `get`, `create`, `patch` and `delete` on `rayclusters` (`ray.io`).

### Idle Termination

!!! warning

    Idle termination requires KubeRay 1.8.0 and Ray 2.60.0. Older operators drop the field without an error.

[`idle_termination_options`][dagster_ray.kuberay.configs.RayClusterSpec.idle_termination_options] makes the Ray Autoscaler suspend or delete a `RayCluster` once no Ray driver has been connected for `timeout_seconds`. A Dagster step connected to the cluster counts as a driver, so this only fires between steps. It suits [Cluster Sharing](#cluster-sharing): shared clusters outlive the steps that use them.

KubeRay requires in-tree autoscaling with autoscaler v2 and `ray_version` 2.60.0 or later. `RayClusterSpec` raises at config time if any is missing. KubeRay rejects the field for `RayJob`, so `KubeRayInteractiveJob` only supports it with [cluster sharing](#with-kuberayinteractivejob), where its cluster is a separate `RayCluster`.

```python
from dagster_ray.kuberay import KubeRayCluster
from dagster_ray.kuberay.configs import (
    DEFAULT_AUTOSCALER_OPTIONS,
    ClusterSharing,
    IdleTerminationOptions,
    RayClusterConfig,
    RayClusterSpec,
)

ray_cluster = KubeRayCluster(
    cluster_sharing=ClusterSharing(enabled=True),
    ray_cluster=RayClusterConfig(
        spec=RayClusterSpec(
            ray_version="2.60.1",
            enable_in_tree_autoscaling=True,
            autoscaler_options={**DEFAULT_AUTOSCALER_OPTIONS, "version": "v2"},
            idle_termination_options=IdleTerminationOptions(timeout_seconds=600, policy="Delete"),
        )
    ),
)
```

`policy` takes two values:

- `Suspend` (KubeRay's default) deletes the Ray pods and keeps the `RayCluster`. With cluster sharing, the next matching step resumes the cluster. It places its sharing lock, sets `spec.idleSuspend` back to `false`, and waits for the Ray pods. A suspended cluster that nothing resumes is deleted by the [garbage collection sensor](#raycluster-garbage-collection) once its sharing locks expire.
- `Delete` deletes the `RayCluster`. The next step creates a new one.

`Suspend` keeps the cluster's name and configuration and frees its compute. Resuming still takes a full cluster startup.

### `RayCluster` Garbage Collection

A `RayCluster` created by `dagster-ray` may become dangling for two reasons:
- the Dagster step process exits unexpectedly (e.g. OOM), missing the change to run cleanup
- if [Cluster Sharing](#cluster-sharing) is used **and** the cluster did not expire at the time of the Dagster step completion


`RayCluster` has no TTL (see the [feature request](https://github.com/kuberay-project/kuberay/issues/4033)). KubeRay 1.8.0 added [Idle Termination](#idle-termination), which only applies to clusters that configure it. For the rest, `dagster-ray` provides a garbage collection Dagster sensor.

```py
import dagster as dg
from dagster_ray.kuberay import cleanup_expired_kuberay_clusters

defs = dg.Definitions(
    sensors=[cleanup_expired_kuberay_clusters],
)
```

The sensor deletes shared clusters once all of their locks have expired — a lock expires when the time since its last heartbeat exceeds the TTL.

!!! tip

    You can configure [run timeouts](https://docs.dagster.io/deployment/execution/run-monitoring#general-run-timeouts) to prevent Dagster steps from hanging indefinitely.

## PipesKubeRayJobClient

[`PipesKubeRayJobClient`][dagster_ray.kuberay.PipesKubeRayJobClient] allows you to submit external Python scripts as Ray jobs with automatic cluster management. This is ideal when you want to decouple your Ray workload from your Dagster orchestration code or Python environment.

### Basic Pipes Example

First, create a Ray script that will run on the cluster:

```python title="ray_workload.py"
# ml_training.py - External Ray script
import ray
from dagster_pipes import open_dagster_pipes


@ray.remote
def train_ml_model(partition_id: int):
    """Dummy ML training function."""
    import time

    time.sleep(1)  # Simulate work
    return {"partition_id": partition_id, "accuracy": 0.95}


def main():
    with open_dagster_pipes() as context:
        context.log.info("Starting distributed ML training")

        # Get configuration from Dagster
        num_partitions = context.get_extra("num_partitions", 4)

        # Submit training jobs
        futures = [train_ml_model.remote(i) for i in range(num_partitions)]
        results = ray.get(futures)

        context.log.info(f"Training complete on {len(results)} partitions")

        accuracy = sum(result["accuracy"] for result in results) / len(results)

        # Report results
        context.report_asset_materialization(
            metadata={"num_partitions": len(results), "accuracy": accuracy},
            data_version="alpha",
        )


if __name__ == "__main__":
    main()
```

Now create a Dagster asset that uses `PipesKubeRayJobClient`:

```python
import dagster as dg
from dagster_ray.kuberay import PipesKubeRayJobClient


class MLTrainingConfig(dg.Config):
    num_partitions: int = 4


@dg.asset
def distributed_computation(
    context: dg.AssetExecutionContext,
    config: MLTrainingConfig,
    ray_pipes_client: PipesKubeRayJobClient,
) -> None:
    """Run distributed computation using Pipes + KubeRay."""

    # Submit the external Ray script
    return ray_pipes_client.run(
        context=context,
        submit_job_params={
            "entrypoint": "python ray_workload.py",
            "runtime_env": {
                "pip": ["dagster-pipes", "torch"],  # (1)!
            },
            "entrypoint_num_cpus": 1.0,
        },
        extras={
            "num_partitions": config.num_partitions,
        },
    )


definitions = dg.Definitions(
    assets=[distributed_computation],
    resources={"ray_pipes_client": PipesKubeRayJobClient()},
)
```

1. :bulb: `dagster-pipes` has to be installed in the remote environment!

When materializing the asset, `PipesKubeRayJobClient` will submit the script as a `RayJob` custom resource, monitor its status, and stream back logs and Dagster metadata.

## kuberay_executor

[`kuberay_executor`][dagster_ray.kuberay.kuberay_executor] runs each Dagster step in its own `RayJob`. The step is the entrypoint of the `RayJob`, so the step runs as the Ray job driver and can use the cluster directly. The executor is the KubeRay version of `k8s_job_executor` from `dagster-k8s`.

By default, KubeRay creates a `RayCluster` for each step and deletes it when the step finishes. To run steps on an existing `RayCluster`, set `ray_job.spec.cluster_selector` and `ray_job.spec.ray_cluster_spec: null`.

!!! warning

    Running on an existing `RayCluster` requires KubeRay 1.5.0 or later. Older versions never submit the `RayJob`, so the step waits until `activeDeadlineSeconds` runs out.

Before you use the executor, make sure that your deployment meets these requirements:

- The image has `dagster-ray[kuberay]` and `ray[default]` installed. The image defaults to the `dagster/image` run tag, then to the code location image.
- The Dagster instance uses storage that the Ray pods can reach, such as Postgres.
- The IO manager uses shared storage. Each step runs in a different pod, so steps can't pass outputs through the local filesystem.
- The process that launches steps can create, get, and delete `rayjobs.ray.io`.

```python
import dagster as dg
from dagster_ray.kuberay import kuberay_executor

executor = kuberay_executor.configured(
    {
        "kuberay": {
            "ray_job": {"metadata": {"namespace": "ray"}},
            "env_vars": ["DAGSTER_PG_PASSWORD"],  # (1)!
        }
    }
)


@dg.asset(
    op_tags={
        "dagster-ray/config": {  # (2)!
            "num_gpus": 1,
            "ray_job": {"spec": {"active_deadline_seconds": 3600}},
        }
    }
)
def my_asset(): ...


defs = dg.Definitions(assets=[my_asset], executor=executor)
```

1. :bulb: The executor sets `DAGSTER_PG_PASSWORD` for the step through the `runtime_env` of the Ray job. A name without a value takes its value from the process that launches the step.
2. :bulb: The tag is deep-merged into the executor config for this step. Nested dictionaries are merged. Lists and other values are replaced.

For all options, see [`KubeRayLaunchConfig`][dagster_ray.kuberay.configs.KubeRayLaunchConfig], or the configuration reference of [`kuberay_executor`][dagster_ray.kuberay.kuberay_executor]. The executor rejects `memory`, because the `RayJob` CRD has no field to reserve entrypoint memory.

KubeRay keeps a `RayJob` after it finishes. To delete finished `RayJob`s, configure a [deletion strategy](#deletion-strategy).

## KubeRayRunLauncher

[`KubeRayRunLauncher`][dagster_ray.kuberay.KubeRayRunLauncher] runs each Dagster run in its own `RayJob`. The run worker is the entrypoint of the `RayJob`. The run launcher is the KubeRay version of `K8sRunLauncher` from `dagster-k8s`.

By default, KubeRay creates a `RayCluster` for each run and deletes it when the run finishes. To run on an existing `RayCluster`, set `ray_job.spec.cluster_selector` and `ray_job.spec.ray_cluster_spec: null`.

!!! warning

    Running on an existing `RayCluster` requires KubeRay 1.5.0 or later. Older versions never submit the `RayJob`, so the run waits until `activeDeadlineSeconds` runs out.

Before you use the run launcher, make sure that your deployment meets these requirements:

- The image has `dagster-ray[kuberay]` and `ray[default]` installed. The image defaults to the `dagster/image` run tag, then to the code location image.
- The Dagster instance uses storage that the Ray pods can reach, such as Postgres.
- The process that launches runs can create, get, and delete `rayjobs.ray.io`.

Configure the run launcher in `dagster.yaml`:

```yaml
run_launcher:
  module: dagster_ray.kuberay
  class: KubeRayRunLauncher
  config:
    kuberay:
      ray_job:
        metadata:
          namespace: ray
      env_vars:
        - DAGSTER_PG_PASSWORD
```

To override the configuration for the runs of one job, set the `dagster-ray/config` tag on the job:

```python
import dagster as dg


@dg.job(tags={"dagster-ray/config": {"num_cpus": 2, "runtime_env": {"pip": ["torch"]}}})
def my_job(): ...
```

The tag is deep-merged into the run launcher config, the same way as for [`kuberay_executor`](#kuberay_executor).

To also run each step in its own `RayJob`, use `kuberay_executor` in the job. The run worker then creates the `RayJob`s for the steps, so the service account of its pod needs permission to create, get, and delete `rayjobs.ray.io`. The run worker runs on the head node, so set the service account in `ray_job.spec.ray_cluster_spec.head_group_spec.template.spec.serviceAccountName`.

For all options, see [`KubeRayLaunchConfig`][dagster_ray.kuberay.configs.KubeRayLaunchConfig], or the configuration reference of [`KubeRayRunLauncher`][dagster_ray.kuberay.KubeRayRunLauncher]. The run launcher rejects `memory`, because the `RayJob` CRD has no field to reserve entrypoint memory.

KubeRay keeps a `RayJob` after it finishes. To delete finished `RayJob`s, configure a [deletion strategy](#deletion-strategy).

### Debugging Failed Run Workers

When run monitoring finds a failed run worker, Dagster shows the run launcher's debug information. Besides the `RayJob` status, it describes the pods behind the `RayJob`:

- each container of the `RayCluster`'s pods, with its restarts, its last termination reason (such as `OOMKilled`), and its logs from before the last restart
- the submitter pods, with the end of their logs. In `K8sJobMode` the submitter follows the Ray job, so its logs include the run worker's output.

A restarted Ray head loses its Ray jobs. KubeRay's submitter then submits the run worker again, and Dagster fails the run because a second run worker started. The debug information says when the Ray head restarted.

Describing the pods needs `get` and `list` on `pods` and `get` on `pods/log` in the `RayJob`'s namespace. Without them, the debug information says which permission is missing.

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: dagster-ray-run-launcher
rules:
  - apiGroups: ["ray.io"]
    resources: ["rayjobs"]
    verbs: ["create", "get", "delete"]
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get", "list"]
  - apiGroups: [""]
    resources: ["pods/log"]
    verbs: ["get"]
```

## Custom Host Resolution

By default, KubeRay resources resolve the Ray head address as an in-cluster FQDN (`<service>.<namespace>.svc.cluster.local`). Override the [`resolve_hostname`][dagster_ray.kuberay.resources.base.BaseKubeRayResource.resolve_hostname] method to customize this, for example when connecting across clusters or through a custom DNS:

```python
from dagster_ray.kuberay import KubeRayInteractiveJob


class MyKubeRayInteractiveJob(KubeRayInteractiveJob):
    def resolve_hostname(self, service_name: str, namespace: str) -> str:
        return f"{service_name}.{namespace}.company.com"
```

## Extra Spec Fields

`RayJobSpec` and `RayClusterSpec` aim to declare every field their `CRD`s support as a typed field.

However, they are also [permissive Dagster configs](https://docs.dagster.io/guides/operate/configuration/advanced-config-types#permissive-schemas), so extra keys will be passed through (useful for setting keys that are not supported by `dagster-ray` yet).

Field names are accepted in either `snake_case` or `camelCase`: for example, setting either `some_new_crd_field` and `someNewCrdField` will both produce `someNewCrdField` in the manifest.

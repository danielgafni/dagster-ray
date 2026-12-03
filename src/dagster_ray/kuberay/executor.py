from __future__ import annotations

import shlex
from collections.abc import Iterator
from typing import Any

import dagster as dg
from dagster._core.definitions.executor_definition import multiple_process_executor_requirements
from dagster._core.definitions.metadata import MetadataValue
from dagster._core.events import DagsterEvent, EngineEventData
from dagster._core.execution.retries import RetryMode, get_retries_config
from dagster._core.execution.tags import get_tag_concurrency_limits_config
from dagster._core.executor.base import Executor
from dagster._core.executor.init import InitExecutorContext
from dagster._core.executor.step_delegating import (
    CheckStepHealthResult,
    StepDelegatingExecutor,
    StepHandler,
    StepHandlerContext,
)
from dagster._utils.merger import merge_dicts

from dagster_ray._base.utils import get_step_job_name, get_step_key
from dagster_ray.kuberay.client import RayJobClient
from dagster_ray.kuberay.client.rayjob.client import describe_ray_job_failure
from dagster_ray.kuberay.configs import KubeRayLaunchConfig, RayJobLaunchConfig

_KUBERAY_EXECUTOR_CONFIG_SCHEMA = merge_dicts(
    {
        "kuberay": dg.Field(
            KubeRayLaunchConfig.to_config_schema().as_field().config_type,
            description="The `RayJob` of each step: its manifest, image, runtime environment and resources.",
        )
    },
    {"retries": get_retries_config(), "tag_concurrency_limits": get_tag_concurrency_limits_config()},
)


@dg.executor(
    name="kuberay",
    config_schema=_KUBERAY_EXECUTOR_CONFIG_SCHEMA,
    requirements=multiple_process_executor_requirements(),
)
def kuberay_executor(init_context: InitExecutorContext) -> Executor:
    """Executes each step in its own KubeRay `RayJob`.

    The `RayJob` runs the step as its entrypoint. By default, KubeRay creates a `RayCluster` for every step and deletes it when the step finishes. Set `ray_job.spec.cluster_selector` and `ray_job.spec.ray_cluster_spec: null` to submit steps to an existing `RayCluster` instead. This requires KubeRay 1.5.0 or later: older versions never submit the `RayJob`, and the step waits until `activeDeadlineSeconds` runs out.

    Configuration is documented in [`KubeRayLaunchConfig`][dagster_ray.kuberay.configs.KubeRayLaunchConfig] and goes under the `kuberay` key. Individual steps can override it with the `dagster-ray/config` op tag.

    Info:
        The image defaults to the `dagster/image` run tag, then to the code location image. It must have `dagster-ray[kuberay]` and `ray[default]` installed.

    Info:
        Steps run in different Ray clusters, so they can't share outputs through the local filesystem or the Ray object store. Use an IO manager backed by shared storage, and a Dagster instance with remote storage (e.g. Postgres) reachable from the Ray pods.

    Info:
        The process running the executor needs permissions to create, get and delete `rayjobs.ray.io` in the target namespace.

    Example:
        Use `kuberay_executor` for the entire code location
        ```python
        import dagster as dg
        from dagster_ray.kuberay import kuberay_executor

        executor = kuberay_executor.configured(
            {
                "kuberay": {
                    "ray_job": {"metadata": {"namespace": "ray"}},
                    "env_vars": ["DAGSTER_PG_PASSWORD"],
                }
            }
        )

        defs = dg.Definitions(..., executor=executor)
        ```

    Example:
        Override configuration for a specific asset
        ```python
        import dagster as dg

        @dg.asset(
            op_tags={
                "dagster-ray/config": {
                    "num_cpus": 2,
                    "ray_job": {"spec": {"active_deadline_seconds": 3600}},
                }
            }
        )
        def my_asset(): ...
        ```
    """
    exc_cfg = init_context.executor_config
    kuberay_cfg = KubeRayLaunchConfig(**exc_cfg["kuberay"])  # type: ignore

    return StepDelegatingExecutor(
        KubeRayStepHandler(
            client=RayJobClient(kube_context=kuberay_cfg.kube_context, kube_config=kuberay_cfg.kube_config),
            config=kuberay_cfg,
        ),
        retries=RetryMode.from_config(exc_cfg["retries"]),  # type: ignore
        max_concurrent=dg._check.opt_int_elem(exc_cfg, "max_concurrent"),
        tag_concurrency_limits=dg._check.opt_list_elem(exc_cfg, "tag_concurrency_limits"),
        should_verify_step=True,
    )


class KubeRayStepHandler(StepHandler):
    """Launches each step as a KubeRay `RayJob`, polls the `RayJob` status for health checks and deletes it on termination."""

    @property
    def name(self) -> str:
        return "KubeRayStepHandler"

    def __init__(self, client: RayJobClient, config: RayJobLaunchConfig):
        super().__init__()
        self.client = client
        self.config = config

    def _get_step_config(self, step_handler_context: StepHandlerContext) -> RayJobLaunchConfig:
        step_key = get_step_key(step_handler_context)
        return self.config.with_tag_overrides(step_handler_context.step_tags[step_key])

    def _get_labels(self, step_handler_context: StepHandlerContext) -> dict[str, str]:
        return {
            **step_handler_context.dagster_run.dagster_execution_info,
            "dagster/step-key": get_step_key(step_handler_context),
        }

    def build_ray_job(self, step_handler_context: StepHandlerContext) -> dict[str, Any]:
        """Build the `RayJob` manifest for the step."""
        run = step_handler_context.dagster_run
        args = step_handler_context.execute_step_args
        step_key = get_step_key(step_handler_context)

        return self._get_step_config(step_handler_context).build_ray_job(
            name=get_step_job_name(step_handler_context),
            # the serialized step arguments are passed with an env var, so the command has no shell-sensitive characters
            entrypoint=shlex.join(args.get_command_args(skip_serialized_namedtuple=True)),
            labels=self._get_labels(step_handler_context),
            default_image=run.tags.get("dagster/image") or args.job_origin.repository_origin.container_image,
            env_vars={
                "DAGSTER_RUN_JOB_NAME": run.job_name,
                "DAGSTER_RUN_STEP_KEY": step_key,
                **{env["name"]: env["value"] for env in args.get_command_env()},
            },
        )

    def launch_step(self, step_handler_context: StepHandlerContext) -> Iterator[DagsterEvent]:
        from kubernetes.client import ApiException

        step_key = get_step_key(step_handler_context)
        name = get_step_job_name(step_handler_context)
        ray_job = self.build_ray_job(step_handler_context)
        namespace = ray_job["metadata"]["namespace"]

        yield DagsterEvent.step_worker_starting(
            step_handler_context.get_step_context(step_key),
            message=f'Executing step "{step_key}" in RayJob {namespace}/{name}.',
            metadata={
                "RayJob": MetadataValue.text(name),
                "Namespace": MetadataValue.text(namespace),
            },
        )

        # don't wait for the RayCluster here: steps are launched one at a time, and health checks report failures
        try:
            self.client.create(body=ray_job, namespace=namespace)
        except ApiException as e:
            if e.status != 409:
                raise

            # e.g. a resumed run re-launching a step: keep following the existing RayJob
            yield DagsterEvent.engine_event(
                step_handler_context.get_step_context(step_key),
                message=f"RayJob {namespace}/{name} already exists, following it instead of creating a new one.",
                event_specific_data=EngineEventData(),
            )

    def check_step_health(self, step_handler_context: StepHandlerContext) -> CheckStepHealthResult:
        step_key = get_step_key(step_handler_context)
        name = get_step_job_name(step_handler_context)
        namespace = self._get_step_config(step_handler_context).ray_job.namespace

        ray_job = self.client.get(name=name, namespace=namespace)

        if not ray_job:
            return CheckStepHealthResult.unhealthy(
                reason=f"RayJob {namespace}/{name} for step {step_key} could not be found."
            )

        if failure := describe_ray_job_failure(name, namespace, ray_job.get("status") or {}):
            return CheckStepHealthResult.unhealthy(reason=failure)

        return CheckStepHealthResult.healthy()

    def terminate_step(self, step_handler_context: StepHandlerContext) -> Iterator[DagsterEvent]:
        from kubernetes.client import ApiException

        step_key = get_step_key(step_handler_context)
        name = get_step_job_name(step_handler_context)
        namespace = self._get_step_config(step_handler_context).ray_job.namespace

        yield DagsterEvent.engine_event(
            step_handler_context.get_step_context(step_key),
            message=f"Deleting RayJob {namespace}/{name} for step",
            event_specific_data=EngineEventData(),
        )

        # KubeRay stops the Ray job before deleting the RayJob, so the step process gets a SIGTERM
        try:
            self.client.delete(name=name, namespace=namespace)
        except ApiException as e:
            if e.status != 404:
                raise

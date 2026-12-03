from __future__ import annotations

import functools
import logging
import sys
from collections.abc import Mapping
from typing import Any

import dagster as dg
import yaml
from dagster._config.config_schema import UserConfigSchema
from dagster._core.events import EngineEventData
from dagster._core.launcher import LaunchRunContext, ResumeRunContext, RunLauncher
from dagster._core.launcher.base import CheckRunHealthResult, WorkerStatus
from dagster._core.storage.dagster_run import DagsterRun, DagsterRunStatus
from dagster._grpc.types import ExecuteRunArgs, ResumeRunArgs
from dagster._serdes import ConfigurableClass, ConfigurableClassData
from dagster._utils.error import serializable_error_info_from_exc_info

from dagster_ray._encoded_command import encode_command
from dagster_ray.kuberay.client import RayJobClient
from dagster_ray.kuberay.client.rayjob.client import describe_ray_job_failure
from dagster_ray.kuberay.configs import KubeRayLaunchConfig


def get_ray_job_name(run_id: str, resume_attempt_number: int | None = None) -> str:
    """`RayJob` name for a run attempt.

    KubeRay limits `RayJob` names to 47 characters, so this keeps the first 23 characters of the run ID: the
    first four groups of the UUID, still unique in practice.
    """
    name = f"dagster-run-{run_id[:23]}"
    return f"{name}-{resume_attempt_number}" if resume_attempt_number else name


class KubeRayRunLauncher(RunLauncher, ConfigurableClass):
    """Launches each Dagster run in its own KubeRay `RayJob`.

    The `RayJob` runs the run worker as its entrypoint. By default, KubeRay creates a `RayCluster` for every run and deletes it when the run finishes. Set `ray_job.spec.cluster_selector` and `ray_job.spec.ray_cluster_spec: null` to submit runs to an existing `RayCluster` instead. This requires KubeRay 1.5.0 or later: older versions never submit the `RayJob`, and the run waits until `activeDeadlineSeconds` runs out.

    Configuration is documented in [`KubeRayLaunchConfig`][dagster_ray.kuberay.configs.KubeRayLaunchConfig] and goes under the `kuberay` key. Individual runs can override it with the `dagster-ray/config` run tag.

    Supports run monitoring, including run worker crash recovery: a resumed run gets a new `RayJob`.

    Info:
        The image defaults to the `dagster/image` run tag, then to the code location image. It must have `dagster-ray` and `ray[default]` installed.

    Info:
        The run worker needs a Dagster instance with remote storage (e.g. Postgres) reachable from the Ray pods.

    Info:
        The process launching runs needs permissions to create, get and delete `rayjobs.ray.io` in the target namespace.
        With `get` and `list` on `pods` and `get` on `pods/log`, the debug information for a failed run worker also
        describes the pods behind its `RayJob`: restarts, `OOMKilled` containers and submitter logs.

    Example:
        Configure via `dagster.yaml`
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

    Example:
        Override settings per job
        ```python
        import dagster as dg

        @dg.job(
            tags={
                "dagster-ray/config": {
                    "num_cpus": 2,
                    "runtime_env": {"pip": ["torch"]},
                }
            }
        )
        def my_job():
            my_op()
        ```
    """

    def __init__(self, inst_data: ConfigurableClassData | None = None, **config: Any):
        self._inst_data = dg._check.opt_inst_param(inst_data, "inst_data", ConfigurableClassData)
        self.config = KubeRayLaunchConfig(**config)
        super().__init__()

    @functools.cached_property
    def client(self) -> RayJobClient:
        return RayJobClient(kube_context=self.config.kube_context, kube_config=self.config.kube_config)

    @property
    def inst_data(self) -> ConfigurableClassData | None:
        return self._inst_data

    @classmethod
    def config_type(cls) -> UserConfigSchema:
        return {
            "kuberay": dg.Field(
                KubeRayLaunchConfig.to_config_schema().as_field().config_type,
                description="The `RayJob` of each run: its manifest, image, runtime environment and resources.",
            )
        }

    @classmethod
    def from_config_value(cls, inst_data: ConfigurableClassData, config_value: Mapping[str, Any]) -> KubeRayRunLauncher:
        return cls(inst_data=inst_data, **config_value["kuberay"])

    @property
    def supports_resume_run(self) -> bool:
        return True

    @property
    def supports_check_run_worker_health(self) -> bool:
        return True

    @property
    def supports_run_worker_crash_recovery(self) -> bool:
        return True

    def _get_namespace(self, run: DagsterRun) -> str:
        return self.config.with_tag_overrides(run.tags).ray_job.namespace

    def _get_current_ray_job_name(self, run: DagsterRun) -> str:
        return get_ray_job_name(run.run_id, self._instance.count_resume_run_attempts(run.run_id))

    def build_ray_job(self, run: DagsterRun, name: str, args: ExecuteRunArgs | ResumeRunArgs) -> dict[str, Any]:
        """Build the `RayJob` manifest for the run."""
        job_origin = dg._check.not_none(run.job_code_origin)

        return self.config.with_tag_overrides(run.tags).build_ray_job(
            name=name,
            # the run arguments are JSON, which KubeRay's two shell layers would mangle
            entrypoint=encode_command(args.get_command_args(), python_executable=job_origin.executable_path),
            labels=run.dagster_execution_info,
            default_image=run.tags.get("dagster/image") or job_origin.repository_origin.container_image,
            env_vars={"DAGSTER_RUN_JOB_NAME": run.job_name},
        )

    def _launch_ray_job(self, run: DagsterRun, name: str, args: ExecuteRunArgs | ResumeRunArgs) -> None:
        ray_job = self.build_ray_job(run, name, args)
        namespace = ray_job["metadata"]["namespace"]

        self._instance.report_engine_event(
            f"Creating RayJob {namespace}/{name}",
            run,
            EngineEventData({"RayJob": name, "Namespace": namespace, "Run ID": run.run_id}),
            cls=self.__class__,
        )

        # don't wait for the RayCluster here: run monitoring reports failures to start
        self.client.create(body=ray_job, namespace=namespace)

        self._instance.report_engine_event(f"RayJob {namespace}/{name} created", run, cls=self.__class__)

    def launch_run(self, context: LaunchRunContext) -> None:
        run = context.dagster_run
        args = ExecuteRunArgs(
            job_origin=dg._check.not_none(run.job_code_origin),
            run_id=run.run_id,
            instance_ref=self._instance.get_ref(),
            set_exit_code_on_failure=True,
        )
        self._launch_ray_job(run, get_ray_job_name(run.run_id), args)

    def resume_run(self, context: ResumeRunContext) -> None:
        run = context.dagster_run
        args = ResumeRunArgs(
            job_origin=dg._check.not_none(run.job_code_origin),
            run_id=run.run_id,
            instance_ref=self._instance.get_ref(),
            set_exit_code_on_failure=True,
        )
        self._launch_ray_job(run, get_ray_job_name(run.run_id, context.resume_attempt_number), args)

    def terminate(self, run_id: str) -> bool:
        from kubernetes.client import ApiException

        dg._check.str_param(run_id, "run_id")
        run = self._instance.get_run_by_id(run_id)

        if not run or run.is_finished:
            return False

        self._instance.report_run_canceling(run)

        name = self._get_current_ray_job_name(run)
        namespace = self._get_namespace(run)

        # KubeRay stops the Ray job before deleting the RayJob, so the run worker gets a SIGTERM and can mark the run canceled
        try:
            self.client.delete(name=name, namespace=namespace)
        except ApiException as e:
            if e.status == 404:
                self._instance.report_engine_event(
                    message=f"Run was not terminated: RayJob {namespace}/{name} was not found.",
                    dagster_run=run,
                    cls=self.__class__,
                )
                return False

            self._instance.report_engine_event(
                message=f"Run was not terminated: failed to delete RayJob {namespace}/{name}.",
                dagster_run=run,
                engine_event_data=EngineEventData.engine_error(serializable_error_info_from_exc_info(sys.exc_info())),
                cls=self.__class__,
            )
            return False

        self._instance.report_engine_event(
            message=f"Run was terminated: deleted RayJob {namespace}/{name}.",
            dagster_run=run,
            cls=self.__class__,
        )
        return True

    def get_run_worker_debug_info(self, run: DagsterRun, include_container_logs: bool | None = True) -> str | None:
        name = self._get_current_ray_job_name(run)
        namespace = self._get_namespace(run)

        try:
            ray_job = self.client.get(name=name, namespace=namespace)
        except Exception:
            logging.exception(f"Error trying to get debug information for RayJob {namespace}/{name}")
            return None

        if not ray_job:
            return f"RayJob {namespace}/{name} was not found."

        status = ray_job.get("status") or {}
        info = f"RayJob {namespace}/{name} status:\n{yaml.safe_dump(status)}\n"
        if include_container_logs is not False and (pods := self.client.describe_pods(name, namespace, status)):
            info += f"{pods}\n\n"
        return info + (
            f"For more information, run `kubectl describe rayjob -n {namespace} {name}` "
            f"or `kubectl logs -n {namespace} job/{name}` in your cluster."
        )

    def check_run_worker_health(self, run: DagsterRun) -> CheckRunHealthResult:
        name = self._get_current_ray_job_name(run)
        namespace = self._get_namespace(run)

        try:
            ray_job = self.client.get(name=name, namespace=namespace)
        except Exception:
            return CheckRunHealthResult(
                WorkerStatus.UNKNOWN, str(serializable_error_info_from_exc_info(sys.exc_info()))
            )

        if not ray_job:
            return CheckRunHealthResult(WorkerStatus.NOT_FOUND, f"RayJob {namespace}/{name} could not be found.")

        status = ray_job.get("status") or {}

        if failure := describe_ray_job_failure(name, namespace, status):
            return CheckRunHealthResult(WorkerStatus.FAILED, failure)

        if status.get("jobStatus") == "SUCCEEDED":
            # the run worker exited without finishing the run
            if run.status in (DagsterRunStatus.STARTED, DagsterRunStatus.CANCELING):
                return CheckRunHealthResult(
                    WorkerStatus.FAILED, f"Run has not completed but the Ray job of RayJob {namespace}/{name} has."
                )
            return CheckRunHealthResult(WorkerStatus.SUCCESS)

        return CheckRunHealthResult(WorkerStatus.RUNNING)

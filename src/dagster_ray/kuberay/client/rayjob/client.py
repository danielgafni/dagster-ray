from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, Literal, TypedDict, cast

from typing_extensions import NotRequired

from dagster_ray.kuberay.client.base import BaseKubeRayClient, load_kubeconfig
from dagster_ray.kuberay.client.raycluster import RayClusterClient, RayClusterStatus
from dagster_ray.kuberay.client.raycluster.client import RayClusterEndpoints

if TYPE_CHECKING:
    from kubernetes.client import ApiClient

GROUP = "ray.io"
VERSION = "v1"
PLURAL = "rayjobs"
KIND = "RayJob"

logger = logging.getLogger(__name__)


class RayJobStatus(TypedDict):
    jobId: NotRequired[str]
    rayJobInfo: NotRequired[dict[str, Any]]
    jobDeploymentStatus: str
    rayClusterName: NotRequired[str]
    rayClusterStatus: NotRequired[RayClusterStatus]
    startTime: NotRequired[str]

    dashboardURL: NotRequired[str]
    endTime: NotRequired[str]
    jobStatus: NotRequired[Literal["PENDING", "RUNNING", "SUCCEEDED", "FAILED", "STOPPED"]]
    message: NotRequired[str]
    # Set by KubeRay when the job fails, e.g. `DeadlineExceeded`,
    # `PreRunningDeadlineExceeded`, `SubmissionFailed`, `AppFailed`, `ValidationFailed`.
    reason: NotRequired[str]
    failed: NotRequired[int]
    succeeded: NotRequired[int]


# `ValidationFailed` means the KubeRay controller rejected the spec — for example a
# `deletionStrategy` set while the `RayJobDeletionPolicy` feature gate is disabled. It is a
# distinct `jobDeploymentStatus` from `Failed` and KubeRay deliberately excludes it from
# `IsJobDeploymentTerminal`, but the RayJob never leaves it, so we must treat it as terminal or
# callers wait forever.
FAILED_JOB_DEPLOYMENT_STATUSES = ("Failed", "ValidationFailed")

# `jobDeploymentStatus` values that imply the `RayCluster` is up and accepting connections. The
# controller only leaves `Initializing` once `RayCluster.Status.State` is `Ready` and it has fetched
# the dashboard URL, so reaching any of these means the cluster is usable.
READY_JOB_DEPLOYMENT_STATUSES = ("Waiting", "Running", "Complete")


def format_job_deployment_failure(name: str, namespace: str, status: RayJobStatus) -> str:
    """Build an error message for a `RayJob` whose deployment has failed.

    Includes KubeRay's `reason`, without which a deadline failure is indistinguishable from any
    other deployment failure.
    """
    if status.get("jobDeploymentStatus") == "ValidationFailed":
        message = f"RayJob {namespace}/{name} was rejected by the KubeRay controller as invalid"
    else:
        message = f"RayJob {namespace}/{name} deployment failed"

    if reason := status.get("reason"):
        message += f" with reason {reason}"

        if reason == "PreRunningDeadlineExceeded":
            message += (
                " — the job did not reach the Running state within "
                "`spec.preRunningDeadlineSeconds`, so its RayCluster likely never became ready"
            )
        elif reason == "DeadlineExceeded":
            message += " — the job did not complete within `spec.activeDeadlineSeconds`"

    if status_message := status.get("message"):
        message += f".\nMessage: {status_message}"

    return message


FAILED_JOB_STATUSES = ("FAILED", "STOPPED")


def describe_ray_job_failure(name: str, namespace: str, status: RayJobStatus | dict[str, Any]) -> str | None:
    """Describe why a `RayJob` failed, or return `None` if it hasn't.

    Covers both a failed deployment (e.g. the `RayCluster` never became ready) and a Ray job that
    failed or was stopped.
    """
    status = cast(RayJobStatus, status)

    if status.get("jobDeploymentStatus") in FAILED_JOB_DEPLOYMENT_STATUSES:
        return format_job_deployment_failure(name, namespace, status)

    if (job_status := status.get("jobStatus")) in FAILED_JOB_STATUSES:
        message = f"Ray job of RayJob {namespace}/{name} is {job_status}"
        if status_message := status.get("message"):
            message += f".\nMessage: {status_message}"
        return message

    return None


class RayJobClient(BaseKubeRayClient[RayJobStatus]):
    def __init__(
        self,
        kube_config: str | None = None,
        kube_context: str | None = None,
        api_client: ApiClient | None = None,
    ) -> None:
        self.kube_config = kube_config
        self.kube_context = kube_context

        # this call must happen BEFORE creating K8s apis
        if api_client is None:
            load_kubeconfig(config_file=kube_config, context=kube_context)

        super().__init__(group=GROUP, version=VERSION, kind=KIND, plural=PLURAL, api_client=api_client)

    def get_ray_cluster_name(self, name: str, namespace: str, timeout: float, poll_interval: float = 1.0) -> str:
        start_time = time.time()
        status = None

        while not time.time() - start_time > timeout:
            status = self.get_status(name, namespace, timeout=timeout, poll_interval=poll_interval)
            if ray_cluster_name := status.get("rayClusterName"):
                return ray_cluster_name

            # A spec the controller rejects never gets a RayCluster at all, so without this we
            # would poll until the timeout and report a missing `rayClusterName` instead of why.
            self.raise_if_deployment_failed(name, namespace, status)

            logger.debug(
                f"RayJob {namespace}/{name} status does not yet contain rayClusterName. "
                f"Current status: {status}. Waiting..."
            )

            time.sleep(poll_interval)

        raise TimeoutError(
            f"Timed out ({timeout:.1f}s) waiting for rayClusterName in RayJob {namespace}/{name} status. "
            f"Last status: {status}"
        )

    def describe_pods(
        self, name: str, namespace: str, status: RayJobStatus | dict[str, Any], tail_lines: int = 50
    ) -> str:
        """Describe the pods behind a `RayJob`, for debugging a Ray job that failed or ran twice.

        Lists the containers of the `RayCluster`'s pods with their restarts and last termination reason (e.g.
        `OOMKilled`), with the logs from before a restart, and the submitter pods with the end of their logs. In
        `K8sJobMode` the submitter follows the Ray job, so its logs hold the job's output.

        A restarted Ray head loses its Ray jobs. KubeRay's submitter then submits the job again, so the entrypoint
        runs twice. The description says so when a head container has restarted.

        Best effort: reading pods needs `get`/`list` on `pods` and `get` on `pods/log`. Without them, or on any other
        error, the description says what it could not read instead of raising.

        Parameters:
            name (str): The name of the `RayJob` resource
            namespace (str): The namespace of the `RayJob` resource
            status (RayJobStatus): The `RayJob` status, which names its `RayCluster`
            tail_lines (int): How many lines of each log to include
        """
        lines: list[str] = []
        status = cast(RayJobStatus, status)

        if cluster := status.get("rayClusterName"):
            lines += self._describe_ray_pods(cluster, namespace, tail_lines)

        # KubeRay names the submitter Job after the RayJob; HTTPMode, SidecarMode and InteractiveMode have none
        for pod in self._list_pods(namespace, f"job-name={name}", lines):
            restarts = sum(c.restart_count for c in pod.status.container_statuses or [])
            lines.append(f"Submitter pod {pod.metadata.name}: phase={pod.status.phase}, restarts={restarts}")
            lines += self._read_logs(pod.metadata.name, namespace, None, tail_lines, previous=False)

        return "\n".join(lines)

    def _describe_ray_pods(self, cluster: str, namespace: str, tail_lines: int) -> list[str]:
        lines: list[str] = []
        head_restarted = False

        for pod in self._list_pods(namespace, f"ray.io/cluster={cluster}", lines):
            is_head = (pod.metadata.labels or {}).get("ray.io/node-type") == "head"
            # KubeRay runs Ray in the first container; the others are sidecars, such as the autoscaler
            ray_container = pod.spec.containers[0].name if pod.spec and pod.spec.containers else None
            for container in pod.status.container_statuses or []:
                line = f"Ray pod {pod.metadata.name}, container {container.name}: restarts={container.restart_count}"
                terminated = container.last_state.terminated if container.last_state else None
                if terminated:
                    line += (
                        f", last terminated with {terminated.reason} (exit code {terminated.exit_code})"
                        f" at {terminated.finished_at}"
                    )
                lines.append(line)

                if container.restart_count:
                    head_restarted |= is_head and container.name == ray_container
                    lines.append(f"Logs of {container.name} before its last restart:")
                    lines += self._read_logs(pod.metadata.name, namespace, container.name, tail_lines, previous=True)

        if head_restarted:
            lines.append(
                f"The Ray head of RayCluster {namespace}/{cluster} restarted, which loses its Ray jobs. KubeRay's "
                "submitter submits a lost job again, so its entrypoint may have run twice."
            )
        return lines

    def _list_pods(self, namespace: str, label_selector: str, lines: list[str]) -> list[Any]:
        """Pods matching `label_selector`, or none, with a note in `lines`, if they can't be listed."""
        from kubernetes.client import ApiException

        try:
            return self._core_v1_api.list_namespaced_pod(namespace, label_selector=label_selector).items  # pyright: ignore[reportAttributeAccessIssue]
        except ApiException as e:
            if e.status == 403:
                lines.append(f"Pods in namespace {namespace} could not be listed: missing `list` permission on `pods`.")
            else:
                lines.append(f"Pods matching {label_selector} could not be listed: {e.status} {e.reason}")
        except Exception as e:
            logger.exception(f"Failed to list pods matching {label_selector} in namespace {namespace}")
            lines.append(f"Pods matching {label_selector} could not be listed: {e}")
        return []

    def _read_logs(self, pod: str, namespace: str, container: str | None, tail_lines: int, previous: bool) -> list[str]:
        from kubernetes.client import ApiException

        try:
            logs = self._core_v1_api.read_namespaced_pod_log(
                pod, namespace, container=container, tail_lines=tail_lines, previous=previous
            )
        except ApiException as e:
            if e.status == 403:
                return [f"Logs of pod {pod} could not be read: missing `get` permission on `pods/log`."]
            return [f"Logs of pod {pod} could not be read: {e.status} {e.reason}"]
        except Exception as e:
            logger.exception(f"Failed to read the logs of pod {namespace}/{pod}")
            return [f"Logs of pod {pod} could not be read: {e}"]
        return [cast(str, logs).rstrip()]

    def get_job_submission_id(
        self, name: str, namespace: str, timeout: float, poll_interval: float = 1.0
    ) -> str | None:
        """Returns the ray job submission ID. It may be missing for mode: InteractiveMode."""
        return self.get_status(name, namespace, timeout=timeout, poll_interval=poll_interval).get("jobId")

    def raise_if_deployment_failed(self, name: str, namespace: str, status: RayJobStatus | None = None) -> None:
        """Raise if the `RayJob` deployment has failed or its spec was rejected.

        `jobDeploymentStatus` is the only place a pre-`Running` failure shows up — the `RayCluster`
        itself may look healthy, or may never be created at all.
        """
        if status is None:
            status = self.get_status(name, namespace)

        if status.get("jobDeploymentStatus") in FAILED_JOB_DEPLOYMENT_STATUSES:
            raise RuntimeError(format_job_deployment_failure(name, namespace, status))

    def wait_until_deployment_ready(
        self,
        name: str,
        namespace: str,
        timeout: float = 600,
        poll_interval: float = 1.0,
    ) -> RayJobStatus:
        """Wait until the `RayJob` reports that its `RayCluster` is up, or fail with the reason why.

        This watches `jobDeploymentStatus` only. It is the sole place a pre-`Running` failure shows
        up — an expired `preRunningDeadlineSeconds` or a spec the controller rejected — none of which
        the `RayCluster` status can express. The `RayCluster` may even look perfectly healthy, or
        never be created at all.

        Parameters:
            name (str): The name of the `RayJob` resource
            namespace (str): The namespace of the `RayJob` resource
            timeout (float): The timeout in seconds to wait for the deployment to become ready.
            poll_interval (float): The interval in seconds to poll the status.

        Returns:
            RayJobStatus: The status once the `RayCluster` is reported ready.
        """
        start_time = time.time()
        status = None

        while time.time() - start_time < timeout:
            status = self.get_status(name, namespace, timeout=timeout, poll_interval=poll_interval)
            self.raise_if_deployment_failed(name, namespace, status)

            if status.get("jobDeploymentStatus") in READY_JOB_DEPLOYMENT_STATUSES:
                return status

            logger.debug(
                f"RayJob {namespace}/{name} deployment status is {status.get('jobDeploymentStatus')}, waiting..."
            )
            time.sleep(poll_interval)

        raise TimeoutError(
            f"Timed out ({timeout:.1f}s) waiting for RayJob {namespace}/{name} to report a ready RayCluster. "
            f"Last status: {status}"
        )

    @property
    def ray_cluster_client(self) -> RayClusterClient:
        return RayClusterClient(
            kube_config=self.kube_config,
            kube_context=self.kube_context,
        )

    def wait_until_ready(
        self,
        name: str,
        namespace: str,
        timeout: float = 600,
        failure_tolerance_timeout: float = 0.0,
        poll_interval: float = 1.0,
        log_cluster_conditions: bool = False,
    ) -> tuple[str, RayClusterEndpoints]:
        """Wait until the RayCluster attached to the RayJob is ready.

        This doesn't necessarily mean that the cluster has already taken a job, just that it is ready to accept connections.

        Waits on the `RayJob` first via
        [`wait_until_deployment_ready`][dagster_ray.kuberay.client.RayJobClient.wait_until_deployment_ready],
        so a failure before the job reaches `Running` surfaces with its reason instead of stalling in
        a `RayCluster` wait that can't see it. The `RayCluster` wait that follows then only resolves
        the head service and endpoints, and returns promptly because the job already reported ready.

        Parameters:
            name (str): The name of the `RayJob` resource
            namespace (str): The namespace of the `RayJob` resource
            timeout (float): The timeout in seconds to wait for the cluster to become ready.
            failure_tolerance_timeout (float): The period in seconds to wait for the cluster to transition out of `failed` state if it reaches it. This state can be transient under certain conditions. With the default value of 0, the first `failed` state appearance will raise an exception immediately.
            poll_interval (float): The interval in seconds to poll the cluster status.
            log_cluster_conditions (bool): Whether to log cluster conditions. See [KubeRay docs](https://docs.ray.io/en/latest/cluster/kubernetes/user-guides/observability.html#raycluster-status-conditions)

        Returns:
            tuple[str, RayClusterEndpoints]: The service name (FQDN-ready) and a dictionary of ports.
        """
        self.wait_until_deployment_ready(name, namespace, timeout=timeout, poll_interval=poll_interval)

        ray_cluster_name = self.get_ray_cluster_name(name, namespace, timeout=timeout, poll_interval=poll_interval)
        ray_cluster_client = self.ray_cluster_client
        ray_cluster_client.wait_until_exists(
            name=ray_cluster_name, namespace=namespace, timeout=timeout, poll_interval=poll_interval
        )
        return ray_cluster_client.wait_until_ready(
            ray_cluster_name,
            namespace=namespace,
            timeout=timeout,
            failure_tolerance_timeout=failure_tolerance_timeout,
            poll_interval=poll_interval,
            log_cluster_conditions=log_cluster_conditions,
        )

    def wait_until_running(
        self,
        name: str,
        namespace: str,
        timeout: float = 600,
        poll_interval: float = 1.0,
        terminate_on_timeout: bool = True,
        port_forward: bool = False,
        log_cluster_conditions: bool = False,
    ) -> bool:
        start_time = time.time()

        while True:
            job_status = self.get_status(name, namespace, timeout, poll_interval)
            status = job_status.get("jobDeploymentStatus")

            if status in ["Running", "Complete"]:
                break

            self.raise_if_deployment_failed(name, namespace, job_status)

            if time.time() - start_time > timeout:
                if terminate_on_timeout:
                    logger.warning(f"Terminating RayJob {namespace}/{name} because of timeout {timeout}s")
                    try:
                        self.terminate(name, namespace, port_forward=port_forward)
                    except Exception as e:
                        logger.warning(
                            f"Failed to gracefully terminate RayJob {namespace}/{name}: {e}, will delete it instead."
                        )
                        self.delete(name, namespace)

                raise TimeoutError(f"Timed out waiting for RayJob {namespace}/{name} to start. Status:\n{status}")

            time.sleep(poll_interval)

        while True:
            status = self.get_status(name, namespace, timeout, poll_interval).get("jobStatus")

            if status:
                break

            if time.time() - start_time > timeout:
                raise TimeoutError(f"Timed out waiting for RayJob {namespace}/{name} to start. Status:\n{status}")

            time.sleep(poll_interval)

        return True

    def _wait_for_job_submission(
        self,
        name: str,
        namespace: str,
        timeout: float = 600,
        poll_interval: float = 1.0,
    ):
        start_time = time.time()

        while True:
            status = self.get_status(name, namespace)
            if status.get("jobDeploymentStatus") in ["Complete", "Failed"]:
                return

            if (job_status := status.get("jobStatus")) is not None:
                if job_status != "PENDING":
                    return

            if time.time() - start_time > timeout:
                raise TimeoutError(f"Timed out waiting for job {name} to start")

            logger.debug(f"RayJob {namespace}/{name} deployment status is {job_status}, waiting for it to start...")

            time.sleep(poll_interval)

    def get_job_logs(
        self,
        name: str,
        namespace: str,
        timeout: float = 60 * 60,
        poll_interval: float = 1.0,
        port_forward: bool = False,
        address: str | None = None,
        headers: dict[str, Any] | None = None,
        verify: str | bool = True,
        cookies: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> str:
        self._wait_for_job_submission(name, namespace, timeout=timeout)
        with self.ray_cluster_client.job_submission_client(
            name=self.get_ray_cluster_name(name, namespace, timeout=timeout, poll_interval=poll_interval),
            namespace=namespace,
            port_forward=port_forward,
            address=address,
            headers=headers,
            verify=verify,
            cookies=cookies,
            metadata=metadata,
        ) as job_submission_client:
            return job_submission_client.get_job_logs(
                job_id=cast(
                    str, self.get_job_submission_id(name, namespace, timeout=timeout, poll_interval=poll_interval)
                )
            )

    def tail_job_logs(
        self,
        name: str,
        namespace: str,
        timeout: float = 60 * 60,
        poll_interval: float = 1.0,
        port_forward: bool = False,
        address: str | None = None,
        headers: dict[str, Any] | None = None,
        verify: str | bool = True,
        cookies: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Iterator[str]:
        import asyncio

        self._wait_for_job_submission(name, namespace, timeout=timeout)
        with self.ray_cluster_client.job_submission_client(
            name=self.get_ray_cluster_name(name, namespace, timeout=timeout, poll_interval=poll_interval),
            namespace=namespace,
            port_forward=port_forward,
            address=address,
            headers=headers,
            verify=verify,
            cookies=cookies,
            metadata=metadata,
        ) as job_submission_client:
            async_tailer = job_submission_client.tail_job_logs(
                job_id=cast(
                    str, self.get_job_submission_id(name, namespace, timeout=timeout, poll_interval=poll_interval)
                )
            )

            # Backward compatible sync generator
            def tail_logs() -> Iterator[str]:
                while True:
                    try:
                        yield asyncio.get_event_loop().run_until_complete(async_tailer.__anext__())  # type: ignore
                    except StopAsyncIteration:
                        break

            yield from tail_logs()

    def terminate(
        self,
        name: str,
        namespace: str,
        timeout: float = 10.0,
        poll_interval: float = 1.0,
        port_forward: bool = False,
        address: str | None = None,
        headers: dict[str, Any] | None = None,
        verify: str | bool = True,
        cookies: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> bool:
        """
        Unlike the .delete method, this won't remove the Kubernetes object, but will instead stop the Ray Job.
        """
        with self.ray_cluster_client.job_submission_client(
            name=self.get_ray_cluster_name(name, namespace, timeout=timeout, poll_interval=poll_interval),
            namespace=namespace,
            port_forward=port_forward,
            address=address,
            headers=headers,
            verify=verify,
            cookies=cookies,
            metadata=metadata,
        ) as job_submission_client:
            job_id = cast(
                str, self.get_job_submission_id(name, namespace, timeout=timeout, poll_interval=poll_interval)
            )

            job_submitted = False

            while not job_submitted:
                jobs = job_submission_client.list_jobs()

                for job in jobs:
                    if job.submission_id == job_id:
                        job_submitted = True
                        break

                logger.debug(
                    f"Trying to terminate job {name}, but it wasn't submitted yet. Waiting for it to be submitted..."
                )
                time.sleep(10)

            return job_submission_client.stop_job(job_id=job_id)

"""A `RayJobClient` stand-in that runs `RayJob` entrypoints as local processes.

Lets the executor and run launcher tests exercise everything up to the Kubernetes API without a
cluster: the manifest, the entrypoint, the env vars in `runtimeEnvYAML`, health checks and
termination.

The entrypoint goes through the same two shells as in KubeRay's `K8sJobMode`: the submitter's
`bash -c`, then `ray job submit`, which re-joins the arguments with `subprocess.list2cmdline` and
hands them to `sh -c` in the Ray job supervisor. Running this file as a script plays the part of
`ray job submit`.
"""

from __future__ import annotations

import os
import shlex
import signal
import subprocess
import sys
from typing import Any

import yaml
from kubernetes.client import ApiException  # noqa: TID253


class FakeRayJobClient:
    # shared by every instance, since the code under test creates its own clients
    ray_jobs: dict[tuple[str, str], dict[str, Any]] = {}
    processes: dict[tuple[str, str], subprocess.Popen] = {}

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        pass

    @classmethod
    def reset(cls) -> None:
        for process in cls.processes.values():
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
            process.wait()
        cls.ray_jobs.clear()
        cls.processes.clear()

    def create(self, body: dict[str, Any], namespace: str) -> dict[str, Any]:
        key = (namespace, body["metadata"]["name"])
        if key in self.ray_jobs:
            raise ApiException(status=409, reason="AlreadyExists")

        runtime_env = yaml.safe_load(body["spec"].get("runtimeEnvYAML") or "{}")
        self.ray_jobs[key] = body
        submit = shlex.join([sys.executable, __file__, "--"])
        self.processes[key] = subprocess.Popen(
            ["bash", "-c", f"{submit} {body['spec']['entrypoint']}"],
            env={**os.environ, **runtime_env.get("env_vars", {})},
            start_new_session=True,
        )
        return body

    def get(self, name: str, namespace: str) -> dict[str, Any]:
        key = (namespace, name)
        if key not in self.ray_jobs:
            return {}

        return_code = self.processes[key].poll()
        if return_code is None:
            status = {"jobDeploymentStatus": "Running", "jobStatus": "RUNNING"}
        elif return_code == 0:
            status = {"jobDeploymentStatus": "Complete", "jobStatus": "SUCCEEDED"}
        else:
            status = {"jobDeploymentStatus": "Failed", "jobStatus": "FAILED", "message": f"exit code {return_code}"}

        return {**self.ray_jobs[key], "status": status}

    def describe_pods(self, name: str, namespace: str, status: dict[str, Any], tail_lines: int = 50) -> str:
        # the entrypoints run as local processes, without pods
        return ""

    def delete(self, name: str, namespace: str) -> None:
        key = (namespace, name)
        if key not in self.ray_jobs:
            raise ApiException(status=404, reason="NotFound")

        # like `ray job stop`, which KubeRay calls before deleting the RayJob
        process = self.processes.pop(key)
        os.killpg(process.pid, signal.SIGTERM)
        process.wait()
        del self.ray_jobs[key]


if __name__ == "__main__":
    # `ray job submit -- <entrypoint>`
    assert sys.argv[1] == "--"
    sys.exit(subprocess.run(subprocess.list2cmdline(sys.argv[2:]), shell=True).returncode)

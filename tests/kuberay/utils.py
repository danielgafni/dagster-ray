import json
import os
import socket
import subprocess
from typing import Any

from pytest_kubernetes.providers import AClusterManager

from dagster_ray.kuberay.client import RayJobClient


def get_random_free_port():
    sock = socket.socket()
    sock.bind(("", 0))
    return sock.getsockname()[1]


# a namespace per test session lets several sessions share one cluster
NAMESPACE = os.getenv("PYTEST_KUBERAY_NAMESPACE", "ray")

# keeps each test Ray pod small, so CI nodes don't run out of CPU; the tests mostly wait on I/O.
# The limit is a whole CPU because `ray start` is single-threaded and starts twice as slow on half a CPU.
# The memory limit leaves room for a run worker or steps next to Ray's own processes on a head: at 2Gi, Ray's memory
# monitor or the kernel killed them in CI (Python 3.14, Ray 2.60). A restarted head loses its jobs, and KubeRay's
# retried submitter then runs the same entrypoint again. Requests stay low, so scheduling is unaffected.
RAY_POD_RESOURCES = {
    "requests": {"cpu": "100m", "memory": "512Mi"},
    "limits": {"cpu": "1", "memory": "4Gi"},
}
# a custom resource every test Ray node has, for tests requesting entrypoint resources
TEST_RAY_RESOURCE = "dagster_test"
# the object store default is 30% of the memory limit.
# `ray start --resources` takes a JSON object. KubeRay puts the value into a shell command as is, so it has to be quoted
RAY_START_PARAMS = {
    "num-cpus": "1",
    "object-store-memory": str(200 * 1024**2),
    "resources": json.dumps(json.dumps({TEST_RAY_RESOURCE: 1})),
}
# KubeRay's default head readiness probe, polled every second instead of every 5 after a 10 second delay
HEAD_READINESS_PROBE = {
    "exec": {
        "command": [
            "bash",
            "-c",
            "wget -T 2 -q -O- http://localhost:52365/api/local_raylet_healthz | grep success"
            " && wget -T 2 -q -O- http://localhost:8265/api/gcs_healthz | grep success",
        ]
    },
    "periodSeconds": 1,
    "timeoutSeconds": 5,
    "failureThreshold": 300,
}


def ray_client_server_logs(k8s: AClusterManager, namespace: str, cluster_name: str) -> str:
    """The head pod's Ray Client server logs and memory counters, which explain why a Ray Client connection failed."""
    # not `k8s.kubectl`: it runs the command through a shell, which mangles the script
    script = (
        "for f in /tmp/ray/session_latest/logs/ray_client_server* /sys/fs/cgroup/memory.events /sys/fs/cgroup/memory.peak; "
        'do echo "==> $f"; tail -n 100 "$f"; done'
    )
    context = ["--context", k8s.context] if k8s.context else []
    result = subprocess.run(
        [
            "kubectl",
            "--kubeconfig",
            str(k8s.kubeconfig),
            *context,
            "exec",
            "-n",
            namespace,
            f"svc/{cluster_name}-head-svc",
            "--",
            "bash",
            "-c",
            script,
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    return result.stdout or f"could not read the Ray Client server logs: {result.stderr}"


def ray_jobs_for_run(client: RayJobClient, run_id: str) -> list[dict[str, Any]]:
    """The `RayJob`s created for a Dagster run, found by their `dagster/run-id` label."""
    return client.list(namespace=NAMESPACE, label_selector=f"dagster/run-id={run_id}").get("items", [])

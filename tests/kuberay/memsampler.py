"""TEMPORARY, to find out why Ray heads are OOM-killed in CI: samples host and k3s memory for the whole session.

`test_zz_memreport.py` reports what it saw.
"""

import json as _mjson
import os
import subprocess as _msp
import threading as _mth
import time as _mtime

import pytest

PYTEST_KUBECONFIG = os.getenv("PYTEST_KUBECONFIG")
KUBERNETES_CONTEXT = "pytest-dagster-ray"

MEM_SAMPLES: list = []
MEM_EVENTS: list = []
_mem_stop = _mth.Event()
_mem_t0 = _mtime.monotonic()


def _meminfo() -> tuple[int, int]:
    vals = {}
    with open("/proc/meminfo") as f:
        for line in f:
            k, v = line.split(":", 1)
            vals[k] = int(v.split()[0]) * 1024
    return vals["MemTotal"], vals["MemAvailable"]


@pytest.fixture(scope="session", autouse=True)
def memory_sampler():
    if PYTEST_KUBECONFIG is None:
        yield
        return

    def kubectl(*args):
        return _msp.run(
            ["kubectl", "--kubeconfig", str(PYTEST_KUBECONFIG), "--context", KUBERNETES_CONTEXT, *args],
            capture_output=True,
            text=True,
            check=True,
            timeout=20,
        ).stdout

    def sample():
        node = None
        seen_restarts: dict = {}
        while not _mem_stop.is_set():
            t = _mtime.monotonic() - _mem_t0
            total, avail = _meminfo()
            row = {"t": t, "host_total": total, "host_avail": avail, "node_ws": -1, "pods": {}}
            try:
                node = node or kubectl("get", "nodes", "-o", "jsonpath={.items[0].metadata.name}")
                s = _mjson.loads(kubectl("get", "--raw", f"/api/v1/nodes/{node}/proxy/stats/summary"))
                row["node_ws"] = s["node"]["memory"].get("workingSetBytes") or 0
                for p in s.get("pods", []):
                    for c in p.get("containers", []):
                        row["pods"][f"{p['podRef']['name']}/{c['name']}"] = (c.get("memory") or {}).get(
                            "workingSetBytes"
                        ) or 0
                pods = _mjson.loads(kubectl("get", "pods", "-A", "-o", "json"))["items"]
                for p in pods:
                    for cs in p.get("status", {}).get("containerStatuses", []) or []:
                        key = f"{p['metadata']['name']}/{cs['name']}"
                        if cs.get("restartCount", 0) > seen_restarts.get(key, 0):
                            seen_restarts[key] = cs["restartCount"]
                            term = (cs.get("lastState") or {}).get("terminated") or {}
                            MEM_EVENTS.append((t, key, cs["restartCount"], term.get("reason"), term.get("finishedAt")))
            except Exception as e:
                row["err"] = str(e)[:150]
            MEM_SAMPLES.append(row)
            _mem_stop.wait(2)

    thread = _mth.Thread(target=sample, daemon=True)
    thread.start()
    yield
    _mem_stop.set()

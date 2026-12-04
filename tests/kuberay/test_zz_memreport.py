# TEMPORARY, to find out why Ray heads are OOM-killed in CI: reports what the session-wide memory sampler in
# conftest.py saw. Fails only if a container restarted or an OOM event was recorded.
from tests.kuberay import memsampler as conftest


def test_zz_memreport() -> None:
    gi, mi = 2**30, 2**20
    samples = conftest.MEM_SAMPLES
    out = [f"MEMREPORT samples={len(samples)}"]
    if samples:
        out.append(f"MEMREPORT host MemTotal={samples[0]['host_total'] / gi:.1f}Gi")
        low = min(samples, key=lambda r: r["host_avail"])
        out.append(
            f"MEMREPORT host min MemAvailable={low['host_avail'] / gi:.2f}Gi at +{low['t']:.0f}s (node ws then {low['node_ws'] / gi:.2f}Gi)"
        )
        peak = max(samples, key=lambda r: r["node_ws"])
        out.append(f"MEMREPORT k3s node peak workingSet={peak['node_ws'] / gi:.2f}Gi at +{peak['t']:.0f}s")
        for t, key, n, reason, fin in conftest.MEM_EVENTS:
            near = min(samples, key=lambda r: abs(r["t"] - t))
            top = sorted(near["pods"].items(), key=lambda kv: -kv[1])[:6]
            out.append(
                f"MEMREPORT RESTART +{t:.0f}s {key} n={n} {reason} {fin} | host_avail={near['host_avail'] / gi:.2f}Gi "
                f"node={near['node_ws'] / gi:.2f}Gi | " + ", ".join(f"{k[-45:]}={v / mi:.0f}Mi" for k, v in top)
            )
        for r in samples[:: max(1, len(samples) // 40)]:
            top = sorted(r["pods"].items(), key=lambda kv: -kv[1])[:3]
            out.append(
                f"MEMREPORT +{r['t']:5.0f}s host_avail={r['host_avail'] / gi:5.2f}Gi node={r['node_ws'] / gi:5.2f}Gi "
                f"npods={len(r['pods'])} | " + ", ".join(f"{k[-40:]}={v / mi:.0f}Mi" for k, v in top)
            )
        peaks: dict = {}
        for r in samples:
            for k, v in r["pods"].items():
                peaks[k] = max(peaks.get(k, 0), v)
        for k, v in sorted(peaks.items(), key=lambda kv: -kv[1])[:12]:
            out.append(f"MEMREPORT peak {v / mi:6.0f}Mi {k}")
    import subprocess

    events = subprocess.run(
        [
            "kubectl",
            "--kubeconfig",
            str(conftest.PYTEST_KUBECONFIG),
            "--context",
            conftest.KUBERNETES_CONTEXT,
            "get",
            "events",
            "-A",
            "-o",
            "custom-columns=REASON:.reason,OBJ:.involvedObject.name,LAST:.lastTimestamp,MSG:.message",
        ],
        capture_output=True,
        text=True,
    ).stdout
    oom_events = [f"MEMREPORT EVENT {line}" for line in events.splitlines() if "OOM" in line or "oom" in line]
    out += oom_events
    # only report when something was killed or restarted, so passing runs stay green
    if conftest.MEM_EVENTS or oom_events:
        raise AssertionError("\n".join(out))

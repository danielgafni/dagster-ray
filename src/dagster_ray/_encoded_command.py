"""Runs a command whose arguments are passed as a single base64 token.

KubeRay's `K8sJobMode` and `SidecarMode` pass a `RayJob` entrypoint through two shells: the submitter's
`bash -c`, then `ray job submit`, which re-joins the arguments with `subprocess.list2cmdline` for the
Ray job supervisor's `sh -c`. `list2cmdline` quotes for Windows, so `sh` mangles `$`, backticks and
backslashes. Dagster's serialized run arguments are JSON and may contain any of them.

A base64 token contains none of these characters and survives both shells unchanged.

Usage: `python -m dagster_ray._encoded_command <token>`, where `<token>` comes from `encode_command`.
"""

from __future__ import annotations

import base64
import json
import os
import shlex
import sys
from collections.abc import Sequence

MODULE = "dagster_ray._encoded_command"


def encode_command(args: Sequence[str], python_executable: str = "python") -> str:
    """Build a shell-safe entrypoint that runs `args` through this module."""
    token = base64.b64encode(json.dumps(list(args)).encode()).decode()
    return shlex.join([python_executable, "-m", MODULE, token])


def decode_command(token: str) -> list[str]:
    return json.loads(base64.b64decode(token.encode()).decode())


def main() -> None:
    if len(sys.argv) != 2:
        sys.exit(f"usage: python -m {MODULE} <base64 token>")

    args = decode_command(sys.argv[1])
    # replace this process, so signals sent by `ray job stop` reach the command directly
    os.execvp(args[0], args)


if __name__ == "__main__":
    main()

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from typing import Any

import dagster as dg
from dagster._config.field_utils import IntEnvVar

from dagster_ray.types import AnyDagsterContext

# yes, `python-client` is actually the KubeRay package name
# https://github.com/kuberay-project/kuberay/issues/2078


def resolve_env_vars_list(env_vars: list[str] | None) -> dict[str, str]:
    res = {}

    if env_vars is not None:
        for env_var in env_vars:
            if "=" in env_var:
                var, value = env_var.split("=", 1)
                res[var] = value
            else:
                if value := os.getenv(env_var):
                    res[env_var] = value

    return res


def _process_dagster_env_vars(config: Any) -> Any:
    # If it's already one of the EnvVar types, return its value
    if isinstance(config, dg.EnvVar | IntEnvVar):
        return config.get_value()

    # If it's exactly {"env": "FOO"}, fetch the value
    if isinstance(config, Mapping) and len(config) == 1 and "env" in config:
        return dg.EnvVar(config["env"]).get_value()

    # If it's a dictionary, recurse into its values
    if isinstance(config, Mapping):
        return {k: _process_dagster_env_vars(v) for k, v in config.items()}

    # If it's a list/tuple, recurse into each element
    if isinstance(config, Sequence) and not isinstance(config, str):
        return [_process_dagster_env_vars(v) for v in config]

    # Otherwise, just return as-is
    return config


def get_current_job_id() -> str:
    import ray

    return ray.get_runtime_context().get_job_id()


def get_dagster_run(context: AnyDagsterContext) -> dg.DagsterRun:
    if isinstance(context, dg.InitResourceContext):
        assert context.dagster_run is not None
        return context.dagster_run
    else:
        return context.run

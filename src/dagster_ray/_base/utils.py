from __future__ import annotations

import hashlib
import random
import string
from typing import TYPE_CHECKING

import dagster as dg
import dagster._check as check

from dagster_ray._base.constants import DEFAULT_DEPLOYMENT_NAME

if TYPE_CHECKING:
    from dagster._core.executor.step_delegating import StepHandlerContext


def get_k8s_object_name(run_id: str, step_key: str | None = None) -> str:
    """Creates a unique (short!) identifier to name k8s objects based on run ID and step key(s).

    K8s Job names are limited to 63 characters, because they are used as labels. For more info, see:

    https://kubernetes.io/docs/concepts/overview/working-with-objects/names/
    """
    check.str_param(run_id, "run_id")
    check.opt_str_param(step_key, "step_key")
    if not step_key:
        letters = string.ascii_lowercase
        step_key = "".join(random.choice(letters) for i in range(20))

    name_hash = hashlib.md5((run_id + step_key).encode("utf-8"))

    return name_hash.hexdigest()[:8]


def get_step_key(step_handler_context: StepHandlerContext) -> str:
    step_keys_to_execute = check.not_none(step_handler_context.execute_step_args.step_keys_to_execute)
    assert len(step_keys_to_execute) == 1, "Launching multiple steps is not currently supported"
    return step_keys_to_execute[0]


def get_step_job_name(step_handler_context: StepHandlerContext) -> str:
    """A short, deterministic name for the Ray job executing a step attempt.

    Unique per run, step and retry attempt, so retries don't collide with the previous attempt.
    """
    step_key = get_step_key(step_handler_context)
    name = f"dagster-step-{get_k8s_object_name(step_handler_context.execute_step_args.run_id, step_key)}"

    if known_state := step_handler_context.execute_step_args.known_state:
        if attempt := known_state.get_retry_state().get_attempt_count(step_key):
            return f"{name}-{attempt}"

    return name


def get_dagster_tags(
    context: dg.InitResourceContext | dg.OpExecutionContext | dg.AssetExecutionContext,
    extra_tags: dict[str, str] | None = None,
) -> dict[str, str]:
    """
    Returns a dictionary with common Dagster tags.
    """
    assert context.dagster_run is not None

    labels: dict[str, str] = {
        "dagster/deployment": DEFAULT_DEPLOYMENT_NAME,  # TODO: this should come from extra_tags,
        **(extra_tags or {}),
    }

    if isinstance(context, dg.InitResourceContext):
        labels.update(
            **context.dagster_run.dagster_execution_info,
        )

        for resource_key, resource_def in context.all_resource_defs.items():
            if resource_def is context.resource_def:
                # inject the resource key used for this KubeRay resource
                # this enables e.g reusing the same `RayCluster` across Dagster steps that require it without recreating the cluster
                labels["dagster/resource-key"] = resource_key
    else:
        labels.update(
            **context.run.dagster_execution_info,
        )

    return labels

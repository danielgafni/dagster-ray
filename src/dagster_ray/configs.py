from __future__ import annotations

import json
import os
import warnings
from collections.abc import Mapping
from typing import Any, Literal

import dagster as dg
from dagster._utils.merger import deep_merge_dicts
from pydantic import Field, model_validator
from typing_extensions import Self

USER_DEFINED_RAY_KEY = "dagster-ray/config"
DAGSTER_RAY_NAMESPACE_ENV_VAR = "DAGSTER_RAY_NAMESPACE"
DAGSTER_RAY_DEFAULT_K8S_NAMESPACE = os.environ.get(DAGSTER_RAY_NAMESPACE_ENV_VAR, "ray")
"""Kubernetes namespace for KubeRay resources that don't set one. Read from `DAGSTER_RAY_NAMESPACE`, defaults to `ray`."""
DAGSTER_RAY_NAMESPACES_ENV_VAR = "DAGSTER_RAY_NAMESPACES"
DAGSTER_RAY_NAMESPACES_DEFAULT_VALUE = DAGSTER_RAY_DEFAULT_K8S_NAMESPACE
DAGSTER_RAY_CLUSTER_EXPIRATION_SECONDS_ENV_VAR = "DAGSTER_RAY_CLUSTER_EXPIRATION_SECONDS"
DAGSTER_RAY_CLUSTER_EXPIRATION_SECONDS_DEFAULT_VALUE = str(4 * 60 * 60)


class Lifecycle(dg.Config):
    create: bool = Field(
        default=True,
        description="Whether to create the resource. If set to `False`, the user can manually call `.create` instead.",
    )
    wait: bool = Field(
        default=True,
        description="Whether to wait for the remote Ray cluster to become ready to accept connections. If set to `False`, the user can manually call `.wait` instead.",
    )
    connect: bool = Field(
        default=True,
        description="Whether to run `ray.init` against the remote Ray cluster. If set to `False`, the user can manually call `.connect` instead.",
    )
    cleanup: Literal["never", "always", "on_exception"] = Field(
        default="always",
        description="Resource cleanup policy. Determines when the resource should be deleted after Dagster step execution or during interruption.",
    )


class RayExecutionConfig(dg.Config):
    runtime_env: dict[str, Any] | None = Field(default=None, description="The runtime environment to use.")
    num_cpus: float | None = Field(default=None, description="The number of CPUs to allocate.")
    num_gpus: float | None = Field(default=None, description="The number of GPUs to allocate.")
    memory: int | None = Field(default=None, description="The amount of memory in bytes to allocate.")
    resources: dict[str, float] | None = Field(default=None, description="Custom resources to allocate.")

    @classmethod
    def tag_override_fields(cls) -> frozenset[str]:
        """Fields the `dagster-ray/config` tag can override."""
        return frozenset(RayExecutionConfig.model_fields)

    def with_tag_overrides(self, tags: Mapping[str, str]) -> Self:
        """Deep-merge the `dagster-ray/config` tag, if present, into this config.

        Tag values take precedence. Nested dictionaries are merged, lists and other values are replaced.
        Keys outside `tag_override_fields` are ignored, so a tag written for another `dagster-ray` executor or run launcher doesn't fail here.
        """
        allowed = self.tag_override_fields()
        overrides = {key: value for key, value in parse_ray_config_tag(tags).items() if key in allowed}
        if not overrides:
            return self
        return self.model_validate(deep_merge_dicts(self.model_dump(), overrides))


def parse_ray_config_tag(tags: Mapping[str, str]) -> dict[str, Any]:
    """The `dagster-ray/config` tag as a dictionary, empty if the tag isn't set."""
    if USER_DEFINED_RAY_KEY not in tags:
        return {}

    value = json.loads(tags[USER_DEFINED_RAY_KEY])
    if not isinstance(value, dict):
        raise ValueError(f"The `{USER_DEFINED_RAY_KEY}` tag must be a JSON object, got: {value!r}")
    return value


class RayJobSubmissionClientConfig(dg.Config):
    address: str | None = Field(default=None, description="The address of the Ray cluster to connect to.")
    metadata: dict[str, str] | None = Field(
        default=None,
        description="""Arbitrary metadata to store along with all jobs. New metadata
            specified per job will be merged with the global metadata provided here
            via a simple dict update.""",
    )
    headers: dict[str, Any] | None = Field(
        default=None,
        description="""Headers to use when sending requests to the HTTP job server, used
            for cases like authentication to a remote cluster.""",
    )
    cookies: dict[str, Any] | None = Field(
        default=None, description="Cookies to use when sending requests to the HTTP job server."
    )


class ExecutionOptionsConfig(dg.Config):
    cpu: int | None = None
    gpu: int | None = None
    object_store_memory: int | None = None


class RayDataExecutionOptions(dg.Config):
    execution_options: ExecutionOptionsConfig = Field(default_factory=ExecutionOptionsConfig)

    cpu_limit: int = 5000
    gpu_limit: int = 0
    verbose_progress: bool = True
    use_polars_sort: bool = Field(
        default=True, description="Sort with Polars in Ray Data. Sets `DataContext.use_polars_sort`."
    )
    use_polars: bool | None = Field(
        default=None,
        description="Deprecated: use `use_polars_sort` instead. If set, it takes precedence over `use_polars_sort`.",
    )

    @model_validator(mode="after")
    def _warn_use_polars_deprecated(self) -> Self:
        if self.use_polars is not None:
            warnings.warn(
                "`RayDataExecutionOptions.use_polars` is deprecated, use `use_polars_sort` instead.",
                DeprecationWarning,
                stacklevel=2,
            )
        return self

    def apply(self):
        """Apply these options to the current Ray Data execution context."""
        import ray
        from ray.data import ExecutionResources

        ctx = ray.data.DataContext.get_current()

        ctx.execution_options.resource_limits = ExecutionResources.for_limits(
            cpu=self.execution_options.cpu,
            gpu=self.execution_options.gpu,
            object_store_memory=self.execution_options.object_store_memory,
        )

        ctx.verbose_progress = self.verbose_progress
        ctx.use_polars_sort = self.use_polars if self.use_polars is not None else self.use_polars_sort

    def apply_remote(self):
        """Apply these options to the Ray Data execution context on a Ray worker."""
        import ray

        @ray.remote
        def apply():
            self.apply()

        ray.get(apply.remote())

import copy
import json
import warnings
from collections.abc import Iterator
from typing import TYPE_CHECKING

import pytest

from dagster_ray.configs import USER_DEFINED_RAY_KEY, RayDataExecutionOptions, RayExecutionConfig
from dagster_ray.core.executor import RayExecutorConfig
from dagster_ray.core.run_launcher import RayLauncherConfig

if TYPE_CHECKING:
    from ray.data import DataContext


def tags(**config) -> dict[str, str]:
    return {USER_DEFINED_RAY_KEY: json.dumps(config)}


def test_tag_overrides_take_precedence():
    config = RayExecutionConfig(
        num_cpus=4,
        num_gpus=1,
        memory=1024,
        resources={"a": 1, "b": 1},
        runtime_env={"env_vars": {"FOO": "executor", "BAR": "executor"}, "pip": ["polars"]},
    )

    overridden = config.with_tag_overrides(
        tags(
            num_cpus=0.5,
            num_gpus=0,
            memory=2048,
            resources={"b": 2},
            runtime_env={"env_vars": {"BAR": "tag"}, "pip": ["torch"]},
        )
    )

    assert overridden.num_cpus == 0.5
    assert overridden.num_gpus == 0, "falsy tag values override too"
    assert overridden.memory == 2048
    # nested dictionaries are merged, lists are replaced
    assert overridden.resources == {"a": 1, "b": 2}
    assert overridden.runtime_env == {"env_vars": {"FOO": "executor", "BAR": "tag"}, "pip": ["torch"]}

    # the original config is left alone, so overrides don't leak into other steps
    assert config.resources == {"a": 1, "b": 1}
    assert config.runtime_env == {"env_vars": {"FOO": "executor", "BAR": "executor"}, "pip": ["polars"]}


def test_tag_overrides_without_tag():
    config = RayExecutionConfig(num_cpus=4)
    assert config.with_tag_overrides({}) is config


def test_tag_overrides_ignore_other_keys():
    """Tags written for `kuberay_executor` work with `ray_executor`, and connection settings can't be overridden."""
    config = RayExecutorConfig(address="ray://head:10001", num_cpus=4)

    overridden = config.with_tag_overrides(tags(num_cpus=1, address="ray://other:10001", ray_job={"spec": {}}))

    assert overridden.num_cpus == 1
    assert overridden.address == "ray://head:10001"


def test_run_launcher_tag_overrides_env_vars():
    config = RayLauncherConfig(env_vars=["FOO=launcher"])
    assert config.with_tag_overrides(tags(env_vars=["FOO=tag"])).env_vars == ["FOO=tag"]


def test_tag_must_be_an_object():
    with pytest.raises(ValueError, match="must be a JSON object"):
        RayExecutionConfig().with_tag_overrides({USER_DEFINED_RAY_KEY: "[]"})


@pytest.fixture
def data_context() -> Iterator["DataContext"]:
    """The current Ray Data context, restored after the test."""
    from ray.data import DataContext

    original = DataContext.get_current()
    DataContext._set_current(copy.deepcopy(original))
    yield DataContext.get_current()
    DataContext._set_current(original)


@pytest.mark.parametrize("use_polars_sort", [True, False])
def test_data_execution_options_set_use_polars_sort(data_context: "DataContext", use_polars_sort: bool):
    options = RayDataExecutionOptions(use_polars_sort=use_polars_sort)

    with warnings.catch_warnings():
        warnings.filterwarnings("error", message=".*use_polars.*")
        options.apply()

    assert data_context.use_polars_sort is use_polars_sort


def test_data_execution_options_use_polars_is_deprecated(data_context: "DataContext"):
    with pytest.warns(DeprecationWarning, match="use `use_polars_sort` instead"):
        options = RayDataExecutionOptions(use_polars=False)

    with warnings.catch_warnings():
        warnings.filterwarnings("error", message=".*use_polars.*")
        options.apply()

    assert data_context.use_polars_sort is False

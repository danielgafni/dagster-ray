from pathlib import Path
from typing import Any, NamedTuple

from dagger import check, function

from dagster_ray_dev.matrix import Matrix, expand

# read at import, so the checks are part of the module's schema
MATRIX = expand((Path(__file__).parent / "test-matrix.toml").read_text())


class MatrixCheck(NamedTuple):
    """A test check generated from test-matrix.toml."""

    # the Python function name, e.g. test_core_py3_14_ray2_60_1_dagster1_13_15
    function_name: str
    # the name `dagger check` selects it by, e.g. test-core-py314-ray2601-dagster11315
    check_name: str
    doc: str
    # the TestJob method that runs it
    run: str
    versions: dict[str, str]
    # whether it is for the latest versions, and so runs by default
    latest: bool


def _names(prefix: str, **versions: str) -> tuple[str, str]:
    parts = [f"{name}{version}" for name, version in versions.items()]
    function_name = "_".join([prefix, *parts]).replace(".", "_")
    # Dagger converts the function name to kebab case, which drops the underscores between digits
    check_name = "-".join([prefix.replace("_", "-"), *parts]).replace(".", "")
    return function_name, check_name


def matrix_checks(matrix: Matrix) -> list[MatrixCheck]:
    """A check per Python, Ray and Dagster combination for the tests outside tests/kuberay, and a check per matrix
    entry for tests/kuberay."""
    checks = []
    latest = matrix.latest
    for py, ray, dagster in dict.fromkeys((v.python, v.ray, v.dagster) for v in matrix.versions):
        checks.append(
            MatrixCheck(
                *_names("test_core", py=py, ray=ray, dagster=dagster),
                doc=f"Run the tests outside tests/kuberay with Python {py}, Ray {ray} and Dagster {dagster}.",
                run="run_core",
                versions={"python_version": py, "ray_version": ray, "dagster_version": dagster},
                latest=(py, ray, dagster) == (latest.python, latest.ray, latest.dagster),
            )
        )
    for v in matrix.versions:
        checks.append(
            MatrixCheck(
                *_names(f"test_kuberay{v.kuberay}", py=v.python, ray=v.ray, dagster=v.dagster),
                doc=f"Run tests/kuberay against KubeRay {v.kuberay}, with Python {v.python}, Ray {v.ray}, Dagster {v.dagster}.",
                run="run_kuberay",
                versions={
                    "python_version": v.python,
                    "ray_version": v.ray,
                    "dagster_version": v.dagster,
                    "kuberay_version": v.kuberay,
                    "kubernetes_version": matrix.kubernetes,
                },
                latest=v == latest,
            )
        )
    return checks


def _add_check(cls: type, matrix_check: MatrixCheck) -> None:
    async def test(self: Any) -> None:
        await getattr(self.test_job(**matrix_check.versions), matrix_check.run)()

    test.__name__ = test.__qualname__ = matrix_check.function_name
    test.__doc__ = matrix_check.doc
    setattr(cls, test.__name__, function(check(test)))


def add_test_checks[T: type](cls: T) -> T:
    """Add the checks from `matrix_checks`.

    Separate checks run on separate Dagger Cloud engines. Run `dagger generate` after changing test-matrix.toml: only
    the checks for the latest versions run by default, and the rest are skipped in dagger.toml.
    """
    for matrix_check in matrix_checks(MATRIX):
        _add_check(cls, matrix_check)
    return cls

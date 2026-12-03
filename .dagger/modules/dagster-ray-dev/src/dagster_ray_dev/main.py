from dagger import check, function, generate, object_type
from dagger_clients.core import Changeset, Directory, Workspace, core

from dagster_ray_dev.compatibility import COMPATIBILITY_MATRIX_PATH, compatibility_matrix
from dagster_ray_dev.default_checks import DAGGER_TOML_PATH, skipped_checks, with_skipped_checks
from dagster_ray_dev.dev_env import REPO_DIR, dev_env, pyright_python_version, ruff_version
from dagster_ray_dev.image import Image
from dagster_ray_dev.kuberay import KuberayCluster
from dagster_ray_dev.pinned_images import pinned_image
from dagster_ray_dev.test_job import TestJob
from dagster_ray_dev.test_matrix import MATRIX, add_test_checks, matrix_checks

# zensical requires Python 3.11+, newer than the oldest Python dagster-ray supports
DOCS_PYTHON_VERSION = "3.14"
# the generated YAML configuration reference pages, see scripts/config_reference.py
CONFIG_REFERENCE_DIR = "docs/api"
CONFIG_REFERENCE_PAGES = "config-*.md"
# what the image and the tests need, so unrelated changes (docs, CI, editor config) keep the build cached
# (scripts: tests/test_config_reference.py tests the docs generator against each Dagster version)
SOURCE_INCLUDE = [
    "src",
    "tests",
    "examples",
    "scripts",
    "pyproject.toml",
    "uv.lock",
    "README.md",
    ".python-version",
]


@object_type
@add_test_checks
class DagsterRayDev:
    source: Directory
    repo: Directory

    @classmethod
    def create(cls, ws: Workspace) -> DagsterRayDev:
        return cls(
            source=ws.directory("/", include=SOURCE_INCLUDE, gitignore=True),
            repo=ws.directory("/", exclude=[".dagger", ".git"], gitignore=True),
        )

    async def _ruff(self, *args: str) -> None:
        await (
            core()
            .container()
            .from_(f"ghcr.io/astral-sh/ruff:{await ruff_version(self.repo)}")
            .with_directory(REPO_DIR, self.repo)
            .with_workdir(REPO_DIR)
            .with_exec(["/ruff", *args])
            .sync()
        )

    @function
    @check
    async def ruff_check(self) -> None:
        """Lint with `ruff check`."""
        await self._ruff("check")

    @function
    @check
    async def ruff_format(self) -> None:
        """Check formatting with `ruff format --check`."""
        await self._ruff("format", "--check")

    @function
    @check
    async def test_kubernetes_client(self) -> None:
        """Check JSON Patch requests across legacy and modern Kubernetes Python clients."""
        runner = dev_env(self.repo, "3.12")
        # Oldest supported client, last legacy API, and both modern API generations.
        # The regular core checks also exercise the version pinned in uv.lock.
        for version in ("20.13.0", "35.0.0", "36.0.0", "37.0.1"):
            runner = await (
                runner
                # Test the client independently of dagster-k8s's version constraints.
                .with_exec(["pip", "install", "--no-deps", f"kubernetes=={version}"])
                .with_exec(["pytest", "tests/test_kuberay_client.py"])
                .sync()
            )

    @function
    @check
    async def typecheck(self) -> None:
        """Type check with basedpyright."""
        python_version = await pyright_python_version(self.repo)
        await dev_env(self.repo, python_version).with_exec(["basedpyright", "--level", "error"]).sync()

    @function
    async def docs(self) -> Directory:
        """The built documentation site."""
        return (
            dev_env(self.repo, DOCS_PYTHON_VERSION, groups=["docs"])
            .with_exec(["zensical", "build", "--strict", "--clean"])
            .directory(f"{REPO_DIR}/site")
        )

    @function
    @check
    async def build_docs(self) -> None:
        """Build the documentation with zensical in strict mode."""
        await (await self.docs()).sync()

    @function
    @check
    async def lint_docs(self) -> None:
        """Check the links of the built documentation with lychee, configured by lychee.toml."""
        await (
            pinned_image("lychee")
            .with_file(f"{REPO_DIR}/lychee.toml", self.repo.file("lychee.toml"))
            .with_directory(f"{REPO_DIR}/site", await self.docs())
            .with_workdir(REPO_DIR)
            .with_exec(["lychee", "site"])
            .sync()
        )

    @function
    @generate
    async def gen_docs(self) -> Changeset:
        """Generate docs/compatibility_matrix.md from pyproject.toml and test-matrix.toml."""
        page = compatibility_matrix(await self.repo.file("pyproject.toml").contents(), MATRIX)
        return self.repo.with_new_file(COMPATIBILITY_MATRIX_PATH, page).changes(self.repo)

    @function
    @generate
    async def gen_config_reference(self) -> Changeset:
        """Generate the YAML configuration reference of the run launchers and executors in docs/api/config-*.md."""
        out = "/tmp/config-reference"
        pages = (
            dev_env(self.repo, DOCS_PYTHON_VERSION, groups=["docs"])
            .with_exec(["python", "scripts/config_reference.py", out])
            .directory(out)
        )
        # replace all the pages, so the page of a removed run launcher or executor goes too
        updated = self.repo.filter(exclude=[f"{CONFIG_REFERENCE_DIR}/{CONFIG_REFERENCE_PAGES}"]).with_directory(
            CONFIG_REFERENCE_DIR, pages
        )
        return updated.changes(self.repo)

    @function
    @generate
    async def gen_default_checks(self) -> Changeset:
        """Skip the test checks for all but the latest versions in test-matrix.toml in dagger.toml."""
        dagger_toml = await self.repo.file(DAGGER_TOML_PATH).contents()
        updated = with_skipped_checks(dagger_toml, skipped_checks(matrix_checks(MATRIX)))
        return self.repo.with_new_file(DAGGER_TOML_PATH, updated).changes(self.repo)

    @function
    def image(
        self,
        python_version: str = "3.13",
        ray_version: str = "2.60.1",
        dagster_version: str = "1.13.15",
    ) -> Image:
        """dagster-ray for one Python, Ray and Dagster version."""
        return Image(
            source=self.source,
            python_version=python_version,
            ray_version=ray_version,
            dagster_version=dagster_version,
        )

    @function
    def kuberay(self, version: str = "1.8.0", kubernetes_version: str = "1.31.9") -> KuberayCluster:
        """A k3s cluster with the KubeRay operator."""
        return KuberayCluster(version=version, kubernetes_version=kubernetes_version)

    @function
    def test_job(
        self,
        python_version: str = "3.13",
        ray_version: str = "2.60.1",
        dagster_version: str = "1.13.15",
        kuberay_version: str = "1.8.0",
        kubernetes_version: str = "1.31.9",
    ) -> TestJob:
        """The test suite for one Python, Ray and Dagster version against one KubeRay version."""
        return TestJob(
            source=self.source,
            python_version=python_version,
            ray_version=ray_version,
            dagster_version=dagster_version,
            kuberay_version=kuberay_version,
            kubernetes_version=kubernetes_version,
        )

    @function
    async def test(
        self,
        python_version: str = "3.13",
        ray_version: str = "2.60.1",
        dagster_version: str = "1.13.15",
        kuberay_version: str = "1.8.0",
    ) -> None:
        """Run the tests for one version combination against KubeRay in k3s. See `test-job run`."""
        await self.test_job(python_version, ray_version, dagster_version, kuberay_version).run()

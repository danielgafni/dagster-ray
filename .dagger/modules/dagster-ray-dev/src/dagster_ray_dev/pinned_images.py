from dagger_clients.core import Container, core

# relative to the module source, .dagger/modules/dagster-ray-dev
IMAGES_DIR = "src/dagster_ray_dev/images"


def pinned_image(name: str) -> Container:
    """The image built from `images/<name>/Dockerfile`, whose base image Renovate keeps current."""
    return core().current_module().source().directory(f"{IMAGES_DIR}/{name}").docker_build()

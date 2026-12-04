"""Tests for scripts/config_reference.py, the griffe extension that adds the configuration reference of the run
launchers and executors to their API reference entries."""

import re
from collections.abc import Iterator
from typing import Any

import dagster as dg
import griffe
import pytest
from dagster._config import ConfigTypeKind
from pydantic import Field

from scripts.config_reference import (
    TARGETS,
    ConfigReferenceExtension,
    Target,
    config_field,
    python_type,
    render_docstring_addition,
    render_parameters,
    render_reference,
)


def _fields(config_type: Any, path: str) -> Iterator[tuple[str, str]]:
    """(section path, field name) of every field in a config type, at any depth."""
    kind = config_type.kind
    if kind in (ConfigTypeKind.NONEABLE, ConfigTypeKind.ARRAY, ConfigTypeKind.MAP):
        suffix = "[]" if kind == ConfigTypeKind.ARRAY else ""
        yield from _fields(config_type.inner_type, path + suffix)
    elif kind == ConfigTypeKind.SCALAR_UNION:
        yield from _fields(config_type.non_scalar_type, path)
    elif kind in (ConfigTypeKind.STRICT_SHAPE, ConfigTypeKind.PERMISSIVE_SHAPE, ConfigTypeKind.SELECTOR):
        # a source type's `{env: ...}` selector is described once per reference, not field by field
        if set(config_type.fields) == {"env"}:
            return
        for name, field in config_type.fields.items():
            yield path, name
            yield from _fields(field.config_type, f"{path}.{name}" if path else name)


def _sections(reference: str) -> dict[str, str]:
    """The body of each section of a reference, by its path ("" for the top level)."""
    sections: dict[str, str] = {}
    for chunk in re.split(r"^    \*\*", reference, flags=re.MULTILINE)[1:]:
        title, _, body = chunk.partition("**")
        # "Top level", "`path`" or "`path`: `ConfigClass`"
        sections["" if title == "Top level" else title.split("`")[1]] = body
    return sections


@pytest.mark.parametrize("target", TARGETS, ids=lambda t: t.name)
def test_every_field_is_documented(target: Target) -> None:
    """Each field of each run launcher and executor is listed in the section of its parent.

    An executor's top-level fields are its parameters instead.
    """
    field = config_field(target.load())
    sections = _sections(render_reference(target, field))
    if target.is_executor:
        sections[""] = render_parameters(field)

    fields = list(_fields(field.config_type, ""))
    assert fields
    for path, name in fields:
        assert path in sections, f"no section for {path!r}"
        assert f"`{name}`" in sections[path] or f"    {name} (" in sections[path], f"{path}.{name} is missing"


class Nested(dg.Config):
    flag: bool = True


class Example(dg.Config):
    """A config class covering the kinds of fields the renderer handles."""

    name: str = Field(description="A name.")
    mode: str = "fast"
    nested: Nested = Nested()
    optional: Nested | None = None
    labels: dict[str, str] = {"a": "b" * 50}
    items: list[Nested] = []
    created: Nested | None = Field(default_factory=Nested)


EXAMPLE_FIELD = dg.Field(
    {
        "example": dg.Field(Example.to_config_schema().as_field().config_type, description="An example."),
        "choice": dg.Selector({"a": int, "b": str}),
    }
)
RUN_LAUNCHER = Target("tests.test_config_reference.ExampleRunLauncher", yaml_module="tests.test_config_reference")
EXECUTOR = Target("tests.test_config_reference.example_executor")


@pytest.fixture
def run_launcher_reference() -> str:
    return render_reference(RUN_LAUNCHER, EXAMPLE_FIELD)


def test_reference_structure(run_launcher_reference: str) -> None:
    # collapsed, so it doesn't push the rest of the page down
    assert run_launcher_reference.startswith('??? info "Configuration reference"\n\n')
    assert (
        "    run_launcher:\n      module: tests.test_config_reference\n      class: ExampleRunLauncher\n"
        "      config:\n        example: ...\n        choice: ...\n"
    ) in run_launcher_reference
    assert (
        "[`StringSource`][dagster.StringSource], [`IntSource`][dagster.IntSource] and "
        '[`BoolSource`][dagster.BoolSource] fields take a value or `{env: ENV_VAR}` (`dg.EnvVar("ENV_VAR")` in Python).'
    ) in run_launcher_reference
    assert "An object named after a `dg.Config` class takes its fields as a `dict` in Python" in run_launcher_reference
    # a labelled section per object, after the one linking to it; labels, not headings, to keep the TOC short
    labels = re.findall(r"^    \*\*(.+)\*\*\n    \{ #(.+) \}$", run_launcher_reference, flags=re.MULTILINE)
    assert labels == [
        ("Top level", "top-level"),
        ("`example`: `Example`", "example"),
        ("`example.nested`: `Nested`", "example.nested"),
        ("`example.optional`: `Nested`", "example.optional"),
        ("`example.items[]`: `Nested`", "example.items-item"),
        ("`example.created`: `Nested`", "example.created"),
        # Dagster's own objects have no class to name them after
        ("`choice`", "choice"),
    ]


# types link to Python's and Dagster's docs through the inventories in zensical.toml, and objects to their section
NONE = "[`None`][None]"
STRING_SOURCE = "[`StringSource`][dagster.StringSource]"


def test_field_items(run_launcher_reference: str) -> None:
    items = {line.split()[1]: line.strip() for line in run_launcher_reference.splitlines() if line.startswith("    - ")}

    assert items["`name`"] == f"- `name` ({STRING_SOURCE}, **required**) – A name."
    # Dagster makes a `dg.Config` field with a default `Noneable`: null means the default
    assert items["`mode`"] == f'- `mode` ({STRING_SOURCE} | {NONE}, default: `"fast"`)'
    # objects are named after their class and link to their section, which lists their fields' defaults
    assert items["`nested`"] == "- `nested` ([`Nested`](#example.nested))"
    assert items["`optional`"] == f"- `optional` ([`Nested`](#example.optional) | {NONE}, default: `null`)"
    assert (
        items["`items`"] == f"- `items` ([`list`][list]\\[[`Nested`](#example.items-item)\\] | {NONE}, default: `[]`)"
    )
    # pydantic's default_factory has no Dagster default, but builds the object from its fields' defaults
    assert items["`created`"] == f"- `created` ([`Nested`](#example.created) | {NONE})"
    assert items["`choice`"] == "- `choice` ([`object`](#choice), **required**)"
    assert items["`a`"] == "- `a` ([`int`][int], **required**)"
    assert "A [`Selector`][dagster.Selector]: set exactly one of these fields." in run_launcher_reference


def test_long_defaults_are_collapsed(run_launcher_reference: str) -> None:
    assert f"- `labels` ([`dict`][dict]\\[[`str`][str], {STRING_SOURCE}\\] | {NONE}, default: below)" in (
        run_launcher_reference
    )
    assert f'    ??? note "Default of `labels`"\n\n        ```yaml\n        a: {"b" * 50}\n        ```' in (
        run_launcher_reference
    )


def test_executor_parameters() -> None:
    """An executor's top-level fields are its parameters, with Python types; the reference starts below them."""
    addition = render_docstring_addition(EXECUTOR, EXAMPLE_FIELD)
    parameters, _, reference = addition.partition("\n\n??? info")
    assert parameters == (
        "Args:\n"
        # `Example.name` has no default, so `example` is required too
        "    example (dict): An example. Required. Fields: [`Example`](#example).\n"
        "    choice (dict): Required. Fields: [`object`](#choice)."
    )
    assert "**Top level**" not in reference
    assert "In run config, they go under `execution.config`." in reference


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        (dg.StringSource, "str"),
        (dg.Noneable(dg.IntSource), "int | None"),
        ([dg.Shape({"a": int})], "list[dict]"),
        (dg.Map(str, float), "dict[str, float]"),
        (dg.Any, "Any"),
        (dg.Enum("E", [dg.EnumValue("x")]), "str"),
    ],
)
def test_python_type(config: Any, expected: str) -> None:
    assert python_type(dg.Field(config).config_type) == expected


def test_extension_documents_executors_as_executor_definitions() -> None:
    """Loaded with the extension, as mkdocstrings does, executors are `ExecutorDefinition`s with parameters."""
    package = griffe.load(
        "dagster_ray",
        search_paths=["src"],
        extensions=griffe.load_extensions(ConfigReferenceExtension()),
        resolve_aliases=True,
    )
    for target in TARGETS:
        obj = package.modules_collection.get_member(target.path)
        assert obj.docstring is not None
        assert 'Configuration reference"' in obj.docstring.value
        if target.is_executor:
            assert isinstance(obj, griffe.Attribute)
            assert isinstance(obj.annotation, griffe.Expr)
            assert str(obj.annotation) == "dg.ExecutorDefinition"
            # resolved through the module's `import dagster as dg`, so it links to Dagster's docs
            assert obj.annotation.canonical_path == "dagster.ExecutorDefinition"
            sections = obj.docstring.parse("google")
            parameters = next(s for s in sections if s.kind == griffe.DocstringSectionKind.parameters)
            assert [p.name for p in parameters.value][:1] in (["ray"], ["kuberay"])
    # the public aliases resolve to the executor definitions too
    assert isinstance(package["kuberay.kuberay_executor"].final_target, griffe.Attribute)

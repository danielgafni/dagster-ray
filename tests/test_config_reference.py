"""Tests for scripts/config_reference.py, which generates the YAML configuration reference in docs/api/config-*.md."""

from collections.abc import Iterator
from typing import Any

import dagster as dg
import pytest
from dagster._config import ConfigTypeKind
from pydantic import Field

from scripts.config_reference import TARGETS, Target, config_field, render_page


def _fields(config_type: Any, path: str) -> Iterator[tuple[str, str]]:
    """(section path, field name) of every field in a config type, at any depth."""
    kind = config_type.kind
    if kind in (ConfigTypeKind.NONEABLE, ConfigTypeKind.ARRAY, ConfigTypeKind.MAP):
        suffix = "[]" if kind == ConfigTypeKind.ARRAY else ""
        yield from _fields(config_type.inner_type, path + suffix)
    elif kind == ConfigTypeKind.SCALAR_UNION:
        yield from _fields(config_type.non_scalar_type, path)
    elif kind in (ConfigTypeKind.STRICT_SHAPE, ConfigTypeKind.PERMISSIVE_SHAPE, ConfigTypeKind.SELECTOR):
        # a source type's `{env: ...}` selector is described once per page, not field by field
        if set(config_type.fields) == {"env"}:
            return
        for name, field in config_type.fields.items():
            yield path, name
            yield from _fields(field.config_type, f"{path}.{name}" if path else name)


@pytest.mark.parametrize("target", TARGETS, ids=lambda t: t.slug)
def test_every_field_is_documented(target: Target) -> None:
    """Each field of each run launcher and executor gets a row in the section of its parent."""
    field = config_field(target.load())
    page = render_page(target, field)
    sections = {"": page.split("## ", 2)[1]}
    for chunk in page.split("\n## ")[1:]:
        heading, _, body = chunk.partition("\n")
        sections[heading.split("`")[1] if "`" in heading else ""] = body

    fields = list(_fields(field.config_type, ""))
    assert fields
    for path, name in fields:
        assert path in sections, f"no section for {path!r}"
        assert f"`{name}`" in sections[path], f"{path}.{name} is missing"


class Nested(dg.Config):
    flag: bool = True


class Example(dg.Config):
    """A config class covering the kinds of fields the renderer handles."""

    name: str = Field(description="A name, `a | b` in code, or c | d outside.")
    mode: str = "fast"
    nested: Nested = Nested()
    optional: Nested | None = None
    labels: dict[str, str] = {"a": "b" * 50}
    items: list[Nested] = []
    created: Nested | None = Field(default_factory=Nested)


@pytest.fixture
def example_page() -> str:
    field = dg.Field({"example": Example.to_config_schema().as_field(), "choice": dg.Selector({"a": int, "b": str})})
    return render_page(Target("example", "tests.test_config_reference.example"), field)


def test_page_structure(example_page: str) -> None:
    assert example_page.startswith('---\ntitle: "example Configuration"\n')
    assert "[`example`][tests.test_config_reference.example] executor configuration" in example_page
    assert "execution:\n  config:\n    example: ...\n    choice: ..." in example_page
    assert "`StringSource`, `IntSource` and `BoolSource` fields take a value or `{env: ENV_VAR}`." in example_page
    # a section per object, after the one linking to it
    headings = [line for line in example_page.splitlines() if line.startswith("## ")]
    assert headings == [
        "## Top level { #top-level }",
        "## `example` { #example }",
        "## `example.nested` { #example.nested }",
        "## `example.optional` { #example.optional }",
        "## `example.items[]` { #example.items-item }",
        "## `example.created` { #example.created }",
        "## `choice` { #choice }",
    ]


def test_field_rows(example_page: str) -> None:
    rows = {line.split(" | ")[0]: line for line in example_page.splitlines() if line.startswith("| ")}

    # pipes outside code would split the cell; inside code, tables keep them
    assert rows["| `name`"] == (
        "| `name` | `StringSource` | **required** | A name, `a | b` in code, or c \\| d outside. |"
    )
    # Dagster makes a `dg.Config` field with a default `Noneable`: null means the default
    assert rows["| `mode`"] == '| `mode` | `StringSource | None` | `"fast"` |  |'
    assert rows["| [`nested`](#example.nested)"].startswith(
        '| [`nested`](#example.nested) | `object` | `{"flag": true}` |'
    )
    assert rows["| [`optional`](#example.optional)"].startswith(
        "| [`optional`](#example.optional) | `object | None` | `null` |"
    )
    assert rows["| [`items`](#example.items-item)"].startswith(
        "| [`items`](#example.items-item) | `list[object] | None` | `[]` |"
    )
    # pydantic's default_factory has no Dagster default, but builds the object from its fields' defaults
    assert rows["| [`created`](#example.created)"].startswith(
        "| [`created`](#example.created) | `object | None` | [its fields' defaults](#example.created) |"
    )
    assert "| [`choice`](#choice) | `object` | **required** |" in rows["| [`choice`](#choice)"]
    assert "Set exactly one of these fields." in example_page


def test_long_defaults_are_collapsed(example_page: str) -> None:
    assert "| `labels` | `dict[str, StringSource] | None` | see below |" in example_page
    assert f'??? note "Default of `labels`"\n\n    ```yaml\n    a: {"b" * 50}\n    ```' in example_page

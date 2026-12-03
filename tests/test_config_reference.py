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
    assert (
        "[`StringSource`][dagster.StringSource], [`IntSource`][dagster.IntSource] and "
        "[`BoolSource`][dagster.BoolSource] fields take a value or `{env: ENV_VAR}`."
    ) in example_page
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


# types link to Python's and Dagster's docs through the inventories in mkdocs.yml, and objects to their section
NONE = "[`None`][None]"
STRING_SOURCE = "[`StringSource`][dagster.StringSource]"


def test_field_rows(example_page: str) -> None:
    rows = {line.split(" | ")[0]: line for line in example_page.splitlines() if line.startswith("| ")}

    # pipes outside code would split the cell; inside code, tables keep them
    assert rows["| `name`"] == (
        f"| `name` | {STRING_SOURCE} | **required** | A name, `a | b` in code, or c \\| d outside. |"
    )
    # Dagster makes a `dg.Config` field with a default `Noneable`: null means the default
    assert rows["| `mode`"] == f'| `mode` | {STRING_SOURCE} \\| {NONE} | `"fast"` |  |'
    assert rows["| `nested`"].startswith('| `nested` | [`object`](#example.nested) | `{"flag": true}` |')
    assert rows["| `optional`"].startswith(f"| `optional` | [`object`](#example.optional) \\| {NONE} | `null` |")
    assert rows["| `items`"].startswith(
        f"| `items` | [`list`][list]\\[[`object`](#example.items-item)\\] \\| {NONE} | `[]` |"
    )
    # pydantic's default_factory has no Dagster default, but builds the object from its fields' defaults
    assert rows["| `created`"].startswith(
        f"| `created` | [`object`](#example.created) \\| {NONE} | [its fields' defaults](#example.created) |"
    )
    assert rows["| `choice`"].startswith("| `choice` | [`object`](#choice) | **required** |")
    assert rows["| `a`"].startswith("| `a` | [`int`][int] | **required** |")
    assert "A [`Selector`][dagster.Selector]: set exactly one of these fields." in example_page


def test_long_defaults_are_collapsed(example_page: str) -> None:
    assert f"| `labels` | [`dict`][dict]\\[[`str`][str], {STRING_SOURCE}\\] \\| {NONE} | see below |" in example_page
    assert f'??? note "Default of `labels`"\n\n    ```yaml\n    a: {"b" * 50}\n    ```' in example_page

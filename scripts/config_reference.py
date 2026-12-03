#!/usr/bin/env python
"""Render the YAML configuration reference of dagster-ray's run launchers and executors.

Each page documents the Dagster config schema of one run launcher or executor: what Dagster validates the YAML against,
so it covers Dagster's own executor options too. Nested objects get a section each.

The Dagger generator `gen-config-reference` runs this and writes the pages to docs/api/config-*.md:

    python scripts/config_reference.py OUTPUT_DIR
"""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

# generated pages are named `{PAGE_PREFIX}{slug}.md`, so the generator can replace them all
PAGE_PREFIX = "config-"
# defaults longer than this go into a collapsible block below their table
MAX_INLINE_DEFAULT = 40
# Types link to their docs with autorefs, through the Python and Dagster inventories in mkdocs.yml. An identifier
# missing from them fails the strict docs build.
# Dagster scalar types that also take `{env: VAR}`, by the key of their scalar type
SOURCE_TYPES = {"String": "StringSource", "Int": "IntSource", "Bool": "BoolSource"}
SCALAR_NAMES = {"String": "str", "Int": "int", "Float": "float", "Bool": "bool"}


def _ref(name: str, identifier: str | None = None) -> str:
    """`name` in code, linked to the docs of `identifier` (default: `name`)."""
    return f"[`{name}`][{identifier or name}]"


def _dagster_ref(name: str) -> str:
    return _ref(name, f"dagster.{name}")


SOURCE_NOTE = (
    f"{_dagster_ref('StringSource')}, {_dagster_ref('IntSource')} and {_dagster_ref('BoolSource')} fields take a value "
    "or `{env: ENV_VAR}`."
)
# separates the members of a union in a table cell, where a bare `|` would end the cell
UNION = r" \| "


@dataclass(frozen=True)
class Target:
    """A run launcher or executor to document."""

    slug: str
    # the import path the API reference documents it under
    path: str
    # the module `dagster.yaml` imports a run launcher from; None for executors
    yaml_module: str | None = None

    @property
    def kind(self) -> str:
        return "executor" if self.yaml_module is None else "run launcher"

    @property
    def module(self) -> str:
        return self.path.rsplit(".", 1)[0]

    @property
    def name(self) -> str:
        return self.path.rsplit(".", 1)[1]

    def load(self) -> Any:
        import importlib

        return getattr(importlib.import_module(self.module), self.name)


TARGETS = [
    Target("ray-run-launcher", "dagster_ray.core.run_launcher.RayRunLauncher", yaml_module="dagster_ray"),
    Target("ray-executor", "dagster_ray.core.executor.ray_executor"),
    Target("kuberay-run-launcher", "dagster_ray.kuberay.KubeRayRunLauncher", yaml_module="dagster_ray.kuberay"),
    Target("kuberay-executor", "dagster_ray.kuberay.kuberay_executor"),
]


def config_field(obj: Any) -> Any:
    """The Dagster config field of a run launcher class or an executor definition."""
    import dagster as dg
    from dagster._config import convert_potential_field
    from dagster._serdes import ConfigurableClass

    if isinstance(obj, dg.ExecutorDefinition):
        return obj.config_schema.as_field()
    if isinstance(obj, type) and issubclass(obj, ConfigurableClass):
        return convert_potential_field(obj.config_type())
    raise TypeError(f"{obj!r} is neither an executor definition nor a ConfigurableClass")


@dataclass(frozen=True)
class Section:
    """A config object: the fields at one path."""

    path: str
    config_type: Any

    @property
    def anchor(self) -> str:
        return self.path.replace("[]", "-item") or "top-level"


def _is_object(config_type: Any) -> bool:
    from dagster._config import ConfigTypeKind

    return config_type.kind in (ConfigTypeKind.STRICT_SHAPE, ConfigTypeKind.PERMISSIVE_SHAPE, ConfigTypeKind.SELECTOR)


def render_type(config_type: Any, path: str) -> tuple[str, list[Section]]:
    """A type as Markdown for a table cell, linked to its docs, and the sections of the objects it contains.

    Objects link to their section on the page.
    """
    from dagster._config import ConfigTypeKind as Kind

    kind = config_type.kind
    if kind == Kind.NONEABLE:
        inner, sections = render_type(config_type.inner_type, path)
        return f"{inner}{UNION}{_ref('None')}", sections
    if kind == Kind.ARRAY:
        inner, sections = render_type(config_type.inner_type, f"{path}[]")
        return rf"{_ref('list')}\[{inner}\]", sections
    if kind == Kind.MAP:
        key, _ = render_type(config_type.key_type, path)
        value, sections = render_type(config_type.inner_type, f"{path}.<{config_type.key_label_name or 'key'}>")
        return rf"{_ref('dict')}\[{key}, {value}\]", sections
    if kind == Kind.SCALAR_UNION:
        scalar, non_scalar = config_type.scalar_type, config_type.non_scalar_type
        if non_scalar.kind == Kind.SELECTOR and set(non_scalar.fields) == {"env"} and scalar.key in SOURCE_TYPES:
            return _dagster_ref(SOURCE_TYPES[scalar.key]), []
        scalar_name, _ = render_type(scalar, path)
        non_scalar_name, sections = render_type(non_scalar, path)
        return f"{scalar_name}{UNION}{non_scalar_name}", sections
    if kind == Kind.ENUM:
        return UNION.join(_code(json.dumps(value.config_value)) for value in config_type.enum_values), []
    if kind == Kind.SCALAR:
        name = SCALAR_NAMES.get(config_type.key)
        return (_ref(name) if name else _code(config_type.key)), []
    if kind == Kind.ANY:
        return _ref("Any", "typing.Any"), []
    if _is_object(config_type):
        if not config_type.fields:
            return _code("{}"), []
        section = Section(path, config_type)
        return f"[`object`](#{section.anchor})", [section]
    raise ValueError(f"unsupported config type kind {kind} at {path}")


def _escape_pipes(text: str) -> str:
    """Escape `|` outside code spans, which would split a table cell. Tables keep code spans whole."""
    parts = re.split(r"(`[^`]*`)", text)
    return "".join(part if part.startswith("`") else part.replace("|", r"\|") for part in parts)


def _code(text: str) -> str:
    fence = "``" if "`" in text else "`"
    return f"{fence}{text}{fence}"


def _default(field: Any) -> Any:
    return json.loads(field.default_value_as_json_str)


def _implied_default(config_type: Any) -> Any:
    """The default of an object, as its fields' own defaults imply. Fields without a default are left out."""
    from dagster._config import ConfigTypeKind

    while config_type.kind == ConfigTypeKind.NONEABLE:
        config_type = config_type.inner_type
    if not _is_object(config_type):
        return None
    return {name: _default(field) for name, field in config_type.fields.items() if field.default_provided}


def render_section(section: Section, root: bool) -> tuple[list[str], list[Section]]:
    """The Markdown for a section, and the sections nested in it."""
    from dagster._config import ConfigTypeKind

    title = "Top level" if root else _code(section.path)
    lines = [f"## {title} {{ #{section.anchor} }}", ""]
    if section.config_type.kind == ConfigTypeKind.SELECTOR:
        lines += [f"A {_dagster_ref('Selector')}: set exactly one of these fields.", ""]
    elif section.config_type.kind == ConfigTypeKind.PERMISSIVE_SHAPE:
        lines += [f"A {_dagster_ref('Permissive')} object: fields not listed here are accepted too.", ""]

    lines += ["| Field | Type | Default | Description |", "|---|---|---|---|"]
    nested: list[Section] = []
    long_defaults: list[tuple[str, Any]] = []
    for name, field in section.config_type.fields.items():
        path = name if root else f"{section.path}.{name}"
        type_name, sections = render_type(field.config_type, path)
        nested += sections

        if field.is_required:
            default_cell = "**required**"
        elif not field.default_provided:
            # A `dg.Config` field with `default_factory`, e.g. `Field(default_factory=RayClusterSpec)`: Dagster records
            # no default, and pydantic builds the object from its fields' defaults.
            implied = _implied_default(field.config_type) is not None
            default_cell = f"[its fields' defaults](#{sections[0].anchor})" if implied and sections else ""
        else:
            default = _default(field)
            inline = json.dumps(default)
            if len(inline) <= MAX_INLINE_DEFAULT:
                default_cell = _code(inline)
            elif sections and default == _implied_default(field.config_type):
                # nothing beyond the defaults its section lists
                default_cell = f"[its fields' defaults](#{sections[0].anchor})"
            else:
                default_cell = "see below"
                long_defaults.append((name, default))

        description = " ".join((field.description or "").split())
        lines.append(f"| {_code(name)} | {type_name} | {default_cell} | {_escape_pipes(description)} |")

    for name, default in long_defaults:
        dumped = yaml.safe_dump(default, sort_keys=False, default_flow_style=False).rstrip()
        lines += ["", f'??? note "Default of {_code(name)}"', "", "    ```yaml"]
        lines += [f"    {line}" if line else "" for line in dumped.splitlines()]
        lines += ["    ```"]

    return [*lines, ""], nested


def _sections(field: Any) -> Iterator[tuple[Section, bool]]:
    """The top-level section, then the nested ones depth-first, so each follows the section that links to it."""
    stack = [(Section("", field.config_type), True)]
    while stack:
        section, root = stack.pop()
        yield section, root
        _, nested = render_section(section, root)
        stack += [(s, False) for s in reversed(nested)]


def _usage(target: Target, root_fields: list[str]) -> str:
    """Where the configuration goes, with its top-level fields."""
    if target.yaml_module is None:
        where = "under `execution.config` in the run config of a job that uses the executor"
        yaml_lines = ["execution:", "  config:"]
    else:
        where = "under `run_launcher.config` in `dagster.yaml`"
        yaml_lines = ["run_launcher:", f"  module: {target.yaml_module}", f"  class: {target.name}", "  config:"]
    yaml_lines += [f"    {name}: ..." for name in root_fields]
    return f"The configuration goes {where}:\n\n```yaml\n" + "\n".join(yaml_lines) + "\n```"


def render_page(target: Target, field: Any = None) -> str:
    """The configuration reference page of `target`, from `field` if given, else from its config schema."""
    if field is None:
        field = config_field(target.load())
    kind = target.kind
    body: list[str] = []
    for section, root in _sections(field):
        lines, _ = render_section(section, root)
        body += lines
    text = "\n".join(body)

    frontmatter = (
        "---\n"
        f'title: "{target.name} Configuration"\n'
        f'description: "The YAML configuration of the {target.name} {kind}: every field, its type and default."\n'
        "---"
    )
    paragraphs = [
        frontmatter,
        "<!-- Generated by `dagger generate` from the Dagster config schema, see scripts/config_reference.py. -->",
        f"# `{target.name}` Configuration",
        f"Every field of the [`{target.name}`][{target.path}] {kind} configuration.",
        _usage(target, list(field.config_type.fields)),
    ]
    if any(source in text for source in SOURCE_TYPES.values()):
        paragraphs.append(SOURCE_NOTE)
    return "\n\n".join([*paragraphs, text.rstrip()]) + "\n"


def main(output_dir: str) -> None:
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    for target in TARGETS:
        (out / f"{PAGE_PREFIX}{target.slug}.md").write_text(render_page(target))


if __name__ == "__main__":
    main(sys.argv[1])

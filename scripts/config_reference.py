"""A griffe extension that documents the configuration of dagster-ray's run launchers and executors.

It renders the Dagster config schema of each run launcher and executor, which is what Dagster validates `dagster.yaml`,
run config and `.configured(...)` against, so it covers Dagster's own executor options too. The schema goes into the API
reference entry of the object, at docs build time:

- An executor is documented as what `@dg.executor` returns, an `ExecutorDefinition`, instead of the decorated function.
  Its top-level config fields become its parameters, with their Python types.
- A collapsible configuration reference lists every field, with a table per nested object.

zensical.toml loads it with the other griffe extensions of mkdocstrings.
"""

from __future__ import annotations

import ast
import importlib
import json
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import griffe
import yaml

# defaults longer than this go into a collapsible block below their table
MAX_INLINE_DEFAULT = 40
# Types link to their docs with autorefs, through the Python and Dagster inventories in zensical.toml. An identifier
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
    'or `{env: ENV_VAR}` (`dg.EnvVar("ENV_VAR")` in Python).'
)
NAMED_OBJECTS_NOTE = (
    "An object named after a `dg.Config` class takes its fields as a `dict` in Python, or a mapping in YAML."
)
UNION = " | "


@dataclass(frozen=True)
class Target:
    """A run launcher or executor to document."""

    # where it's defined, which is where the API reference documents it
    path: str
    # the module `dagster.yaml` imports a run launcher from; None for executors
    yaml_module: str | None = None

    @property
    def is_executor(self) -> bool:
        return self.yaml_module is None

    @property
    def module(self) -> str:
        return self.path.rsplit(".", 1)[0]

    @property
    def name(self) -> str:
        return self.path.rsplit(".", 1)[1]

    def load(self) -> Any:
        return getattr(importlib.import_module(self.module), self.name)


TARGETS = [
    Target("dagster_ray.core.run_launcher.RayRunLauncher", yaml_module="dagster_ray"),
    Target("dagster_ray.core.executor.ray_executor"),
    Target("dagster_ray.kuberay.run_launcher.KubeRayRunLauncher", yaml_module="dagster_ray.kuberay"),
    Target("dagster_ray.kuberay.executor.kuberay_executor"),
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


def _subclasses(cls: type) -> Iterator[type]:
    for subclass in cls.__subclasses__():
        yield subclass
        yield from _subclasses(subclass)


_class_names_cache: dict[frozenset[type], dict[str, str]] = {}


def config_class_names() -> dict[str, str]:
    """The name of the `dg.Config` class behind each config object, by the key of its Dagster config type.

    Dagster's config schema is structural: a `dg.Config` class becomes an anonymous shape, keyed by its fields. Classes
    with the same fields share a key, so those stay unnamed. Covers the classes imported so far, outside of Dagster.
    """
    import dagster as dg

    classes = frozenset(c for c in _subclasses(dg.Config) if c.__module__.split(".")[0] != "dagster")
    if classes not in _class_names_cache:
        names: dict[str, set[str]] = {}
        for cls in classes:
            try:
                key = cls.to_config_schema().as_field().config_type.key
            except Exception:  # noqa: BLE001 -- classes that aren't valid config on their own, e.g. generic bases
                continue
            names.setdefault(key, set()).add(cls.__name__)
        _class_names_cache[classes] = {key: next(iter(n)) for key, n in names.items() if len(n) == 1}
    return _class_names_cache[classes]


@dataclass(frozen=True)
class Section:
    """A config object: the fields at one path."""

    path: str
    config_type: Any

    @property
    def anchor(self) -> str:
        return self.path.replace("[]", "-item") or "top-level"

    @property
    def type_name(self) -> str:
        """The `dg.Config` class it comes from, or `object`."""
        return config_class_names().get(self.config_type.key, "object")

    @property
    def link(self) -> str:
        return f"[`{self.type_name}`](#{self.anchor})"


def _is_object(config_type: Any) -> bool:
    from dagster._config import ConfigTypeKind

    return config_type.kind in (ConfigTypeKind.STRICT_SHAPE, ConfigTypeKind.PERMISSIVE_SHAPE, ConfigTypeKind.SELECTOR)


def render_type(config_type: Any, path: str) -> tuple[str, list[Section]]:
    """A type as Markdown for a table cell, linked to its docs, and the sections of the objects it contains.

    Objects are named after their `dg.Config` class, and link to their section of the reference.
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
        return section.link, [section]
    raise ValueError(f"unsupported config type kind {kind} at {path}")


def python_type(config_type: Any) -> str:
    """A type as a Python annotation: what `.configured(...)` takes. Objects are dicts."""
    from dagster._config import ConfigTypeKind as Kind

    kind = config_type.kind
    if kind == Kind.NONEABLE:
        return f"{python_type(config_type.inner_type)} | None"
    if kind == Kind.ARRAY:
        return f"list[{python_type(config_type.inner_type)}]"
    if kind == Kind.MAP:
        return f"dict[{python_type(config_type.key_type)}, {python_type(config_type.inner_type)}]"
    if kind == Kind.SCALAR_UNION:
        scalar, non_scalar = config_type.scalar_type, config_type.non_scalar_type
        if non_scalar.kind == Kind.SELECTOR and set(non_scalar.fields) == {"env"} and scalar.key in SOURCE_TYPES:
            # `dg.EnvVar` is a `str`
            return python_type(scalar)
        return f"{python_type(scalar)} | {python_type(non_scalar)}"
    if kind == Kind.ENUM:
        return "str"
    if kind == Kind.SCALAR:
        return SCALAR_NAMES.get(config_type.key, "Any")
    if kind == Kind.ANY:
        return "Any"
    if _is_object(config_type):
        return "dict"
    raise ValueError(f"unsupported config type kind {kind}")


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


def _describe(field: Any) -> str:
    return " ".join((field.description or "").split())


def render_section(section: Section, root: bool) -> tuple[list[str], list[Section]]:
    """The Markdown for a section, and the sections nested in it.

    The section is a labelled list in the style of the Parameters section, not a heading and a table: it renders inside
    an API reference entry, where headings would crowd the table of contents and tables don't fit.
    """
    from dagster._config import ConfigTypeKind

    if root:
        title = "Top level"
    elif section.type_name == "object":
        title = _code(section.path)
    else:
        title = f"{_code(section.path)}: {_code(section.type_name)}"
    lines = [f"**{title}**", f"{{ #{section.anchor} }}", ""]
    if section.config_type.kind == ConfigTypeKind.SELECTOR:
        lines += [f"A {_dagster_ref('Selector')}: set exactly one of these fields.", ""]
    elif section.config_type.kind == ConfigTypeKind.PERMISSIVE_SHAPE:
        lines += [f"A {_dagster_ref('Permissive')} object: fields not listed here are accepted too.", ""]

    nested: list[Section] = []
    long_defaults: list[tuple[str, Any]] = []
    for name, field in section.config_type.fields.items():
        path = name if root else f"{section.path}.{name}"
        type_name, sections = render_type(field.config_type, path)
        nested += sections

        if field.is_required:
            default_text = "**required**"
        elif not field.default_provided or _default(field) == _implied_default(field.config_type):
            # Nothing beyond the defaults its section lists, which the type links to. Includes a `dg.Config` field with
            # `default_factory`, e.g. `Field(default_factory=RayClusterSpec)`: Dagster records no default, and pydantic
            # builds the object from its fields' defaults.
            default_text = ""
        else:
            default = _default(field)
            inline = json.dumps(default)
            if len(inline) <= MAX_INLINE_DEFAULT:
                default_text = f"default: {_code(inline)}"
            else:
                default_text = "default: below"
                long_defaults.append((name, default))

        details = ", ".join(part for part in (type_name, default_text) if part)
        description = _describe(field)
        lines.append(f"- {_code(name)} ({details})" + (f" – {description}" if description else ""))

    for name, default in long_defaults:
        dumped = yaml.safe_dump(default, sort_keys=False, default_flow_style=False).rstrip()
        lines += ["", f'??? note "Default of {_code(name)}"', "", "    ```yaml"]
        lines += [f"    {line}" if line else "" for line in dumped.splitlines()]
        lines += ["    ```"]

    return [*lines, ""], nested


def _sections(field: Any, include_root: bool) -> Iterator[tuple[Section, bool]]:
    """The top-level section, then the nested ones depth-first, so each follows the section that links to it."""
    stack = [(Section("", field.config_type), True)]
    while stack:
        section, root = stack.pop()
        if include_root or not root:
            yield section, root
        _, nested = render_section(section, root)
        stack += [(s, False) for s in reversed(nested)]


def render_parameters(field: Any) -> str:
    """The top-level fields as a Google-style `Args:` section, with their Python types."""
    lines = ["Args:"]
    for name, config_field_ in field.config_type.fields.items():
        _, sections = render_type(config_field_.config_type, name)
        parts = [_describe(config_field_)]
        if config_field_.is_required:
            parts.append("Required.")
        elif config_field_.default_provided and _default(config_field_) != _implied_default(config_field_.config_type):
            parts.append(f"Defaults to {_code(json.dumps(_default(config_field_)))}.")
        if sections:
            parts.append(f"Fields: {sections[0].link}.")
        description = " ".join(part for part in parts if part)
        lines.append(f"    {name} ({python_type(config_field_.config_type)}): {description}")
    return "\n".join(lines)


def render_reference(target: Target, field: Any) -> str:
    """A collapsible reference of every config field, for the docstring of `target`.

    An executor's top-level fields are its parameters, so it starts with the objects nested in them.
    """
    if target.is_executor:
        usage = ["The fields of the parameters. In run config, they go under `execution.config`."]
    else:
        yaml_lines = ["run_launcher:", f"  module: {target.yaml_module}", f"  class: {target.name}", "  config:"]
        yaml_lines += [f"    {name}: ..." for name in field.config_type.fields]
        usage = [
            "The configuration goes under `run_launcher.config` in `dagster.yaml`:",
            "",
            "```yaml",
            *yaml_lines,
            "```",
        ]

    body: list[str] = []
    for section, root in _sections(field, include_root=not target.is_executor):
        lines, _ = render_section(section, root)
        body += lines
    if any(source in line for line in body for source in SOURCE_TYPES.values()):
        usage += ["", SOURCE_NOTE]
    usage += ["", NAMED_OBJECTS_NOTE]

    content = [*usage, "", *body]
    indented = [f"    {line}" if line else "" for line in content]
    return "\n".join(['??? info "Configuration reference"', "", *indented]).rstrip()


def render_docstring_addition(target: Target, field: Any) -> str:
    """What the extension appends to the docstring of `target`."""
    parts = [render_parameters(field)] if target.is_executor else []
    return "\n\n".join([*parts, render_reference(target, field)])


def _as_executor_definition(func: griffe.Function) -> griffe.Attribute:
    """The attribute `@dg.executor` turns `func` into, with its docstring and source lines."""
    module = func.module
    # resolve the annotation through the module's own `import dagster as ...`, so it links to Dagster's docs
    dagster_alias = next((alias for alias, path in module.imports.items() if path == "dagster"), None)
    if dagster_alias is None:
        raise ValueError(f"{module.path} must `import dagster` to document {func.name} as an ExecutorDefinition")
    annotation_source = f"{dagster_alias}.ExecutorDefinition"
    annotation = griffe.safe_get_annotation(ast.parse(annotation_source, mode="eval").body, parent=module)
    return griffe.Attribute(
        func.name,
        lineno=func.lineno,
        endlineno=func.endlineno,
        docstring=func.docstring,
        annotation=annotation,
    )


class ConfigReferenceExtension(griffe.Extension):
    """Add the configuration reference to the run launchers and executors in `TARGETS`."""

    def on_package(self, *, pkg: griffe.Module, **kwargs: Any) -> None:
        if pkg.name != "dagster_ray":
            return
        for target in TARGETS:
            obj = pkg.modules_collection.get_member(target.path)
            if obj.docstring is None:
                raise ValueError(f"{target.path} has no docstring to add the configuration reference to")
            obj.docstring.value += "\n\n" + render_docstring_addition(target, config_field(target.load()))
            if target.is_executor:
                if not isinstance(obj, griffe.Function):
                    raise TypeError(f"{target.path} is not the function `@dg.executor` decorates")
                obj.module.set_member(obj.name, _as_executor_definition(obj))

"""A PyYAML safe loader that follows YAML 1.2 core-schema scalar rules.

PyYAML implements YAML 1.1, where bare ``on``/``off``/``yes``/``no`` (and
``y``/``n``) resolve to booleans, ``1:30`` to a sexagesimal integer and
``2026-01-15`` to a date. UMF documents are YAML 1.2, so those must stay
strings; in particular an unquoted ``on:`` mapping key must remain the string
``"on"``.
"""

from __future__ import annotations

import re
from typing import Any

import yaml

_BOOL = re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$")
_INT = re.compile(r"^(?:[-+]?[0-9]+|0o[0-7]+|0x[0-9a-fA-F]+)$")
_FLOAT = re.compile(
    r"^(?:[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)(?:[eE][-+]?[0-9]+)?"
    r"|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$"
)


class Yaml12SafeLoader(yaml.SafeLoader):
    """``yaml.SafeLoader`` with YAML 1.2 core-schema scalars; dates stay strings."""


def _install_resolvers() -> None:
    cls = Yaml12SafeLoader
    # Copy so the base class's resolver table is not mutated.
    cls.yaml_implicit_resolvers = {
        ch: [(tag, rx) for tag, rx in resolvers if tag not in _YAML11_TAGS]
        for ch, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
    }
    cls.add_implicit_resolver("tag:yaml.org,2002:bool", _BOOL, list("tTfF"))
    cls.add_implicit_resolver("tag:yaml.org,2002:int", _INT, list("-+0123456789"))
    cls.add_implicit_resolver("tag:yaml.org,2002:float", _FLOAT, list("-+0123456789."))


_YAML11_TAGS = {
    "tag:yaml.org,2002:bool",
    "tag:yaml.org,2002:int",
    "tag:yaml.org,2002:float",
    "tag:yaml.org,2002:timestamp",
}


def _construct_int(loader: yaml.SafeLoader, node: yaml.Node) -> int:
    text = str(loader.construct_scalar(node))  # type: ignore[arg-type]
    if text[:2] in {"0o", "0x"}:
        return int(text[2:], 8 if text[1] == "o" else 16)
    return int(text)


_install_resolvers()
Yaml12SafeLoader.add_constructor("tag:yaml.org,2002:int", _construct_int)


def safe_load_yaml12(stream: Any) -> Any:
    """Parse YAML text or a stream using YAML 1.2 core-schema scalars."""
    return yaml.load(stream, Loader=Yaml12SafeLoader)  # noqa: S506 - SafeLoader subclass


__all__ = ["Yaml12SafeLoader", "safe_load_yaml12"]

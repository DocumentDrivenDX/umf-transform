# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Check a document's settings against the released ``umf.transform`` schema.

``transform.schema.json`` is the pinned release (see ``tests/schemas/README.md``).
This reads the keywords that schema uses, so the runtime needs no schema library.
The import counts problems before and after the edits, so an edit cannot add one
while an original that already had one still imports.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from importlib import resources
from typing import Any

SCHEMA = json.loads(
    resources.files("umf_transform").joinpath("transform.schema.json").read_text(encoding="utf-8")
)
_TYPES: dict[str, Callable[[Any], bool]] = {
    "object": lambda v: isinstance(v, dict),
    "array": lambda v: isinstance(v, list),
    "string": lambda v: isinstance(v, str),
    "boolean": lambda v: isinstance(v, bool),
    "integer": lambda v: type(v) is int or (isinstance(v, float) and v.is_integer()),
}
Found = Iterator[str]


def _unless(holds: bool, path: str, what: str) -> Found:
    if not holds:
        yield f"{path} {what}"


def _ok(value: Any, schema: Mapping[str, Any]) -> bool:
    return next(problems(value, schema, ""), None) is None


def _members(value: Any, names: Any, schema_of: Callable[[str], Any], path: str) -> Found:
    if isinstance(value, dict):
        for name in names:
            if name in value:
                yield from problems(value[name], schema_of(name), f"{path}.{name}")


def _at_least(value: Any, kind: type, rule: int, path: str) -> Found:
    yield from _unless(not isinstance(value, kind) or len(value) >= rule, path, "is empty")


_CHECKS: dict[str, Callable[[Any, Any, Mapping[str, Any], str], Found]] = {
    "$ref": lambda v, r, s, p: problems(v, SCHEMA["$defs"][r.rsplit("/", 1)[1]], p),
    "type": lambda v, r, s, p: _unless(_TYPES[r](v), p, f"must be of type {r}"),
    "enum": lambda v, r, s, p: _unless(v in r, p, f"must be one of {', '.join(r)}"),
    "const": lambda v, r, s, p: _unless(v == r, p, f"must be {r}"),
    "minLength": lambda v, r, s, p: _at_least(v, str, r, p),
    "minItems": lambda v, r, s, p: _at_least(v, list, r, p),
    "minProperties": lambda v, r, s, p: _at_least(v, dict, r, p),
    "minimum": lambda v, r, s, p: _unless(
        not isinstance(v, int | float) or v >= r, p, f"must be {r} or more"
    ),
    "required": lambda v, r, s, p: (
        f"{p} needs {name}" for name in r if isinstance(v, dict) and name not in v
    ),
    "properties": lambda v, r, s, p: _members(v, r, r.__getitem__, p),
    "additionalProperties": lambda v, r, s, p: _members(
        v,
        set(v) - set(s.get("properties", {})) if isinstance(v, dict) and r is not True else (),
        lambda _: r,
        p,
    ),
    "propertyNames": lambda v, r, s, p: (
        found for name in (v if isinstance(v, dict) else ()) for found in problems(name, r, p)
    ),
    "items": lambda v, r, s, p: (
        found
        for item in (v if isinstance(v, list) else ())
        for found in problems(item, r, f"{p}[]")
    ),
    "not": lambda v, r, s, p: _unless(not _ok(v, r), p, "holds settings that do not belong there"),
    "anyOf": lambda v, r, s, p: _unless(any(_ok(v, o) for o in r), p, "has no setting it needs"),
    "oneOf": lambda v, r, s, p: _unless(
        sum(_ok(v, o) for o in r) == 1, p, "has none of the allowed shapes"
    ),
    "if": lambda v, r, s, p: problems(v, s.get("then" if _ok(v, r) else "else", {}), p),
}


def problems(value: Any, schema: Mapping[str, Any], path: str) -> Found:
    """What is wrong with ``value``, one message per departure from ``schema``."""
    for keyword, rule in schema.items():
        if keyword in _CHECKS:
            yield from _CHECKS[keyword](value, rule, schema, path)


def document_problems(doc: Mapping[str, Any]) -> Counter[str]:
    """Count the departures of every ``umf.transform`` payload in the document."""
    modules = doc.get("modules") or []
    nodes = [(doc, "moduleTransform"), *((m, "moduleTransform") for m in modules)]
    for element in (e for m in modules for e in m.get("elements") or []):
        scope = "moduleTransform" if element.get("kind") == "record" else "elementTransform"
        nodes.append((element, scope))
    found: Counter[str] = Counter()
    for node, scope in nodes:
        payload = (node.get("extensions") or {}).get("umf.transform")
        if payload is not None:
            found.update(problems(payload, SCHEMA["$defs"][scope], "umf.transform"))
    return found

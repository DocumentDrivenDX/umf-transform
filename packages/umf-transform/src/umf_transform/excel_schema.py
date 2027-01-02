# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Check a document's settings against the released ``umf.transform`` schema.

``transform.schema.json`` is the pinned release (see ``tests/schemas/README.md``);
the ``umf-core`` wheel does not ship it. The UMF core evaluates it, through
``umf.schema_validator``, against each payload with the definition for its scope.
The import counts problems before and after the edits, so an edit cannot add one
while an original that already had one still imports.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterator, Mapping
from importlib import resources
from typing import Any

from umf import schema_validator

SCHEMA = json.loads(
    resources.files("umf_transform").joinpath("transform.schema.json").read_text(encoding="utf-8")
)
_VALIDATORS = {
    scope: schema_validator({
        "$schema": SCHEMA["$schema"],
        "$ref": f"#/$defs/{scope}",
        "$defs": SCHEMA["$defs"],
    })
    for scope in ("moduleTransform", "elementTransform")
}


def problems(value: Any, scope: str) -> Iterator[str]:
    """What is wrong with ``value`` as a ``scope`` payload, one message per error."""
    for error in _VALIDATORS[scope].iter_errors(value):
        where = "".join("[]" if isinstance(p, int) else f".{p}" for p in error.absolute_path)
        yield f"umf.transform{where} {error.message}"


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
            found.update(problems(payload, scope))
    return found

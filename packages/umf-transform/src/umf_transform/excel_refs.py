# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""The places where a UMF document refers to modules, elements, and columns.

Renames and removals look only here, so members this package does not know are
never rewritten or searched, even when they are spelled like a reference.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from typing import Any

_TX = ("extensions", "umf.transform")
_EXPECTATIONS = ("extensions", "umf.quality", "expectations")
_SORT_DIRECTION = re.compile(r"\s+(ASC|DESC)(\s+NULLS\s+(FIRST|LAST))?\s*$", re.IGNORECASE)
_NAME_LISTS = (
    ("ingestion", "keyFields"),
    ("ingestion", "partitionBy"),
    ("groupBy",),
    ("survivorship", "partitionBy"),
)
_SORTED_LISTS = (("source", "orderBy"), ("ingestion", "orderBy"), ("survivorship", "orderBy"))
_QUALITY_COLUMNS = ("column", "column_list", "column_A", "column_B")


def get(node: Any, path: tuple[str, ...]) -> Any:
    for key in path:
        if not isinstance(node, Mapping):
            return None
        node = node.get(key)
    return node


def _items(node: Any, *path: str) -> list[Any]:
    value = get(node, path)
    if isinstance(value, list):
        return value
    return [] if value is None else [value]


def _objects(node: Any, *path: str) -> Iterator[dict[str, Any]]:
    return (item for item in _items(node, *path) if isinstance(item, dict))


def nodes(doc: Mapping[str, Any]) -> Iterator[tuple[Any, dict[str, Any], str]]:
    """The document, its modules and elements as ``(module id, node, scope)``."""
    yield None, doc, "module"  # type: ignore[misc]
    for module in _objects(doc, "modules"):
        yield module.get("id"), module, "module"
        for element in _objects(module, "elements"):
            scope = "module" if element.get("kind") == "record" else "element"
            yield module.get("id"), element, scope


def _references(node: dict[str, Any]) -> Iterator[dict[str, Any]]:
    yield from _objects(node, "members")
    for key in _objects(node, "keys"):
        yield from _objects(key, "fields")
    for relationship in _objects(node, "relationships"):
        yield from _objects(relationship, "source")
        yield from _objects(relationship, "target")
    yield from _objects(node, *_TX, "ingestion", "keyFields")
    yield from _objects(node, *_TX, "dependencies")
    for candidate in _objects(node, *_TX, "derivation", "candidates"):
        yield from _objects(candidate, "sourceRef")


def reference_objects(doc: Mapping[str, Any]) -> Iterator[tuple[Any, dict[str, Any]]]:
    """Every object naming a module or element, with the module it is written in."""
    for module_id, node, _ in nodes(doc):
        for reference in _references(node):
            yield module_id, reference


def points_at(written_in: Any, reference: Mapping[str, Any], module_id: Any, element: Any) -> bool:
    return reference.get("element") == element and (
        reference.get("module", written_in) == module_id
    )


def _setting_names(review: Any) -> Iterator[tuple[str, Any]]:
    for node in review.layers:
        ext = get(node, _TX) or {}
        for label, path, member in (
            ("a foreign key", ("foreignKeys",), "column"),
            ("a column override", ("columns",), "name"),
            ("a survivorship rule", ("survivorship", "rules"), "column"),
        ):
            for entry in _items(ext, *path):
                yield label, get(entry, (member,))
        for path in _NAME_LISTS:
            yield ".".join(path), get(ext, path)
        for path in _SORTED_LISTS:
            for item in _items(ext, *path):
                yield (
                    ".".join(path),
                    _SORT_DIRECTION.sub("", item) if isinstance(item, str) else item,
                )


def _relationship_names(review: Any) -> Iterator[tuple[str, Any]]:
    record_id = (review.record or {}).get("id")
    for written_in, node, _ in nodes(review.doc):
        for relationship in _objects(node, "relationships"):
            for end in [*_items(relationship, "source"), *_items(relationship, "target")]:
                if isinstance(end, dict) and points_at(
                    written_in, end, review.module.get("id"), record_id
                ):
                    yield "a relationship", end.get("field")


def _named_values(review: Any) -> Iterator[tuple[str, Any]]:
    """Every member that names columns of the record, as ``(label, value)``."""
    for key in _objects(review.record or {}, "keys"):
        yield "a record key", key.get("fields")
    yield from _relationship_names(review)
    yield from _setting_names(review)
    for node in [*review.layers, *review.fields]:
        for item in _items(node, *_EXPECTATIONS):
            for key in _QUALITY_COLUMNS:
                yield "a quality expectation", get(item, ("kwargs", key))
    for element in review.fields:
        for item in _items(element, *_TX, "derivation", "candidates"):
            yield "a candidate", get(item, ("sourceRef",))


def column_references(review: Any) -> Iterator[tuple[str, str]]:
    """Every structured reference to a column, as ``(label, name or element id)``."""
    for label, value in _named_values(review):
        for item in value if isinstance(value, list) else [value]:
            if isinstance(item, Mapping):
                if item.get("module") not in (None, review.module.get("id")):
                    continue
                item = item.get("element")
            if isinstance(item, str):
                yield label, item


def _expressions(review: Any) -> Iterator[tuple[str, Any]]:
    """The free-text members that may name a column."""
    for node in review.layers:
        ext = get(node, _TX) or {}
        yield "where", ext.get("where")
        for path, member in (
            (("joins",), "on"),
            (("columns",), "expression"),
            (("survivorship", "rules"), "sources"),
            (("survivorship", "rules"), "default"),
        ):
            for entry in _items(ext, *path):
                yield f"{'.'.join(path)}.{member}", get(entry, (member,))
        for path in (("groupBy",), ("ingestion", "exclusionRules")):
            yield ".".join(path), get(ext, path)
        yield "ingestion.postUpsertRules", get(ext, ("ingestion", "postUpsertRules"))
    for element in review.fields:
        ext = get(element, _TX) or {}
        yield "expression", ext.get("expression")
        for member in ("expression", "joinVia"):
            yield f"derivation.{member}", get(ext, ("derivation", member))
        yield "derivation.survivorship", get(ext, ("derivation", "survivorship", "orderBy"))
        for candidate in _items(ext, "derivation", "candidates"):
            yield "a candidate condition", get(candidate, ("condition",))


def mention(review: Any, name: str) -> str | None:
    """Where a reference or expression still says ``name``, if anywhere."""
    for label, value in column_references(review):
        if value == name:
            return label
    word = re.compile(rf"(?<!\w){re.escape(name)}(?!\w)")
    for label, value in _expressions(review):
        items = value if isinstance(value, list) else [value]
        if any(isinstance(item, str) and word.search(item) for item in items):
            return label
    return None

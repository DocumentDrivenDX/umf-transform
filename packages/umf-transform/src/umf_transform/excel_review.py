# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Lossless review workbook: the original document plus the cells that edit it.

The hidden ``Original`` sheet holds the whole document. The other sheets are
views of it. Import builds the same views from the original and applies only the
cells, and the rows, that differ from them.
"""

from __future__ import annotations

import base64
import binascii
import copy
import datetime as dt
import hashlib
import json
import re
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any

from umf_transform.adapter import parse_transform_document
from umf_transform.excel_cells import (
    BOOL,
    DELIMITER,
    FLAGS,
    INT,
    LIST,
    MARKER_PREFIX,
    OBJECT,
    TEXT,
    UNION,
    Kind,
    choice,
    date_text,
    is_empty,
    number_text,
    read_bool,
    safe_text,
    unchanged,
)

FORMAT_VERSION = "2"
WORKBOOK_MARKER = f"umf-transform-review:{FORMAT_VERSION}"
SHEET_ORIGINAL = "Original"
REF_COLUMN = "row_ref"
_CHUNK = 30000
_TX = "umf.transform"
_DQ = "umf.quality"
_TX_PATH = ("extensions", _TX)

_STAGES = ("raw", "ingested", "curated", "gold")
_QUALITY_STAGES = ("raw", "ingested", "curated", "any")
_SEVERITIES = ("info", "warning", "error", "critical")
_KINDS = ("delimited", "parquet", "json", "jdbc")
_MODES = ("append", "overwrite", "merge")
_JOIN_TYPES = ("INNER", "LEFT", "RIGHT", "FULL", "CROSS")
_STRATEGIES = ("first_non_null", "latest", "highest_priority", "coalesce", "custom")
_NULLABILITY = ("required", "absent-allowed", "unspecified")

# Overview rows that are module-level settings: field, kind, path in ``umf.transform``.
MODULE_SETTINGS: tuple[tuple[str, Kind, tuple[str, ...]], ...] = (
    ("stage", choice(_STAGES), ("stage",)),
    ("source_kind", choice(_KINDS), ("source", "kind")),
    ("source_relation", TEXT, ("source", "relation")),
    ("source_location", TEXT, ("source", "location")),
    ("source_pattern", TEXT, ("source", "pattern")),
    ("source_delimiter", DELIMITER, ("source", "delimiter")),
    ("source_header", BOOL, ("source", "header")),
    ("source_encoding", TEXT, ("source", "encoding")),
    ("source_external", BOOL, ("source", "external")),
    ("source_secret_reference", UNION, ("source", "secretReference")),
    ("source_projection", LIST, ("source", "projection")),
    ("source_order_by", LIST, ("source", "orderBy")),
    ("ingestion_mode", choice(_MODES), ("ingestion", "mode")),
    ("ingestion_key_fields", LIST, ("ingestion", "keyFields")),
    ("ingestion_partition_by", LIST, ("ingestion", "partitionBy")),
    ("ingestion_order_by", LIST, ("ingestion", "orderBy")),
    ("ingestion_exclusion_rules", LIST, ("ingestion", "exclusionRules")),
    ("ingestion_post_upsert_rules", LIST, ("ingestion", "postUpsertRules")),
    ("output_format", TEXT, ("output", "format")),
    ("output_schema_name", TEXT, ("output", "schemaName")),
    ("node_id", TEXT, ("nodeId",)),
    ("base_table", TEXT, ("baseTable",)),
    ("base_alias", TEXT, ("baseAlias",)),
    ("where", TEXT, ("where",)),
    ("group_by", LIST, ("groupBy",)),
    ("materialization", TEXT, ("materialization",)),
    ("dependencies", LIST, ("dependencies",)),
    ("survivorship_strategy", TEXT, ("survivorship", "strategy")),
    ("survivorship_partition_by", LIST, ("survivorship", "partitionBy")),
    ("survivorship_order_by", LIST, ("survivorship", "orderBy")),
    ("legacy_table_spec", OBJECT, ("legacyTableSpec",)),
)

# Columns headers that map straight onto one member of the field element.
COLUMN_SETTINGS: tuple[tuple[str, Kind, tuple[str, ...]], ...] = (
    ("cast_format", UNION, (*_TX_PATH, "castFormat")),
    ("fallback_formats", LIST, (*_TX_PATH, "fallbackFormats")),
    ("derivation_expression", UNION, (*_TX_PATH, "derivation", "expression")),
    ("contextual_nullability", FLAGS, ("extensions", _DQ, "contextualNullability")),
    ("description", TEXT, ("description",)),
    ("length", INT, ("facets", "length", "max")),
    ("precision", INT, ("facets", "precision")),
    ("scale", INT, ("facets", "scale")),
    ("source_column", TEXT, (*_TX_PATH, "sourceColumn")),
    ("expression", TEXT, (*_TX_PATH, "expression")),
    ("join_via", UNION, (*_TX_PATH, "derivation", "joinVia")),
    (
        "survivorship_strategy",
        choice(_STRATEGIES),
        (*_TX_PATH, "derivation", "survivorship", "strategy"),
    ),
    ("survivorship_order_by", TEXT, (*_TX_PATH, "derivation", "survivorship", "orderBy")),
    (
        "survivorship_priority_order",
        LIST,
        (*_TX_PATH, "derivation", "survivorship", "priorityOrder"),
    ),
)

OVERVIEW_FIELDS = (
    "document_id",
    "module_id",
    "namespace",
    "record_name",
    "table_name",
    "primary_key",
    *(name for name, _, _ in MODULE_SETTINGS),
)

SHEET_HEADERS: dict[str, tuple[str, ...]] = {
    "Columns": (
        "name",
        "scalar_type",
        "nullability",
        "primary_key",
        "allowed_values",
        "range_min",
        "range_max",
        *(name for name, _, _ in COLUMN_SETTINGS),
    ),
    "Quality": ("id", "expectation_type", "stage", "severity", "kwargs", "description"),
    "Relationships": ("column", "references_table", "references_column", "cross_pipeline"),
    "Joins": ("table", "alias", "join_type", "on"),
    "Overrides": ("name", "source_column", "expression", "cast_format", "fallback_formats"),
    "Candidates": ("column", "source_ref", "priority", "condition"),
    "Survivorship": ("column", "sources", "default"),
    "Keys": ("id", "name", "fields"),
}
REVIEW_SHEETS = ("Overview", *SHEET_HEADERS, SHEET_ORIGINAL)


class _Remove:
    """Marks an emptied cell: the member is to be removed."""


REMOVE = _Remove()


def _get(node: Any, path: tuple[str, ...]) -> Any:
    for key in path:
        if not isinstance(node, Mapping):
            return None
        node = node.get(key)
    return node


def _set(node: dict[str, Any], path: tuple[str, ...], value: Any) -> None:
    for key in path[:-1]:
        node = node.setdefault(key, {})
        if not isinstance(node, dict):
            msg = f"cannot set {'.'.join(path)}: {key!r} is not an object in the original"
            raise ValueError(msg)
    node[path[-1]] = value


def _delete(node: dict[str, Any], path: tuple[str, ...]) -> None:
    """Delete a member and the objects this leaves empty, keeping ``extensions``."""
    chain = [node]
    for key in path[:-1]:
        child = chain[-1].get(key)
        if not isinstance(child, dict):
            return
        chain.append(child)
    if path[-1] not in chain[-1]:
        return
    del chain[-1][path[-1]]
    for depth in range(len(path) - 1, 0, -1):
        if chain[depth] or path[depth - 1] == "extensions":
            break
        del chain[depth - 1][path[depth - 1]]


@dataclass
class Cell:
    shown: Any
    kind: Kind
    write: Callable[[Any], None]


def _member(node: dict[str, Any], path: tuple[str, ...], kind: Kind, default: Any = None) -> Cell:
    """A cell bound to one member of ``node``."""
    value = _get(node, path)

    def write(new: Any) -> None:
        if new is REMOVE:
            _delete(node, path)
        else:
            _set(node, path, new)

    return Cell(kind.show(default if value is None else value), kind, write)


@dataclass
class ListRef:
    """A list somewhere in the document, created on demand."""

    node: dict[str, Any]
    path: tuple[str, ...]

    @property
    def key(self) -> tuple[int, tuple[str, ...]]:
        return id(self.node), self.path

    def items(self) -> list[Any]:
        value = _get(self.node, self.path)
        return value if isinstance(value, list) else []

    def replace(self, items: list[Any]) -> None:
        if items:
            _set(self.node, self.path, items)
        elif self.items():
            _delete(self.node, self.path)


@dataclass
class Row:
    ref: str
    cells: dict[str, Cell]
    item: Any
    owner: ListRef


class _Document:
    """One module of a document and its Overview cells."""

    def __init__(self, doc: dict[str, Any], module_id: str) -> None:
        self.doc = doc
        self.module = next(m for m in doc["modules"] if m.get("id") == module_id)
        elements = [e for e in self.module.get("elements") or [] if isinstance(e, dict)]
        self.record = next((e for e in elements if e.get("kind") == "record"), None)
        by_id = {str(e["id"]): e for e in elements if e.get("id")}
        members = (self.record or {}).get("members") or []
        fields = [by_id.get(str(m.get("element"))) for m in members if isinstance(m, Mapping)]
        self.fields = [f for f in fields if f is not None and f.get("kind") == "field"]
        if not self.fields:
            self.fields = [e for e in elements if e.get("kind") == "field"]
        self.layers = [n for n in (doc, self.module, self.record) if n is not None]

    # -- helpers ---------------------------------------------------------

    def holder(self, key: str) -> dict[str, Any]:
        """The layer whose ``umf.transform`` setting ``key`` is in effect."""
        for node in reversed(self.layers):
            ext = _get(node, _TX_PATH)
            if isinstance(ext, Mapping) and key in ext:
                return node
        return self.module

    def list_of(self, key: str, *rest: str) -> ListRef:
        return ListRef(self.holder(key), (*_TX_PATH, key, *rest))

    def field_name(self, element: Mapping[str, Any]) -> str:
        return str(element.get("name") or element.get("id"))

    def field_named(self, name: str) -> dict[str, Any]:
        for element in self.fields:
            if self.field_name(element) == name:
                return element
        msg = f"unknown column {name!r}"
        raise ValueError(msg)

    def record_label(self) -> str:
        node = self.record or self.module
        return str(node.get("name") or node.get("id"))

    def table_name(self) -> str:
        ext = {}
        for node in self.layers:
            ext.update(_get(node, _TX_PATH) or {})
        return str(
            _get(ext, ("output", "tableName"))
            or ext.get("tableName")
            or self.record_label().lower()
        )

    def primary_key_entry(self) -> dict[str, Any] | None:
        keys = [k for k in (self.record or {}).get("keys") or [] if isinstance(k, dict)]
        return next((k for k in keys if k.get("primary")), keys[0] if keys else None)

    def key_names(self, key: Mapping[str, Any]) -> list[str]:
        by_id = {str(f.get("id")): f for f in self.fields}
        names = []
        for ref in key.get("fields") or []:
            element = str(ref.get("element")) if isinstance(ref, Mapping) else str(ref)
            found = by_id.get(element)
            names.append(self.field_name(found) if found is not None else element)
        return names

    def key_refs(self, names: list[Any], old: Mapping[str, Any]) -> list[Any]:
        previous = dict(zip(self.key_names(old), old.get("fields") or [], strict=False))
        return [
            previous.get(name)
            or {"module": self.module["id"], "element": self.field_named(str(name))["id"]}
            for name in names
        ]

    # -- Overview --------------------------------------------------------

    def overview(self) -> dict[str, Cell]:
        module = self.module
        cells = {
            "document_id": Cell(TEXT.show(self.doc.get("id")), TEXT, self._set_document_id),
            "module_id": Cell(TEXT.show(module.get("id")), TEXT, self._set_module_id),
            "namespace": _member(module, ("namespace",), TEXT),
            "record_name": Cell(TEXT.show(self.record_label()), TEXT, self._set_record_name),
            "table_name": _member(
                self.holder("output"), (*_TX_PATH, "output", "tableName"), TEXT, self.table_name()
            ),
        }
        primary = self.primary_key_entry()
        names = self.key_names(primary) if primary else None
        cells["primary_key"] = Cell(LIST.show(names), LIST, lambda _: None)
        for name, kind, path in MODULE_SETTINGS:
            default = "ingested" if name == "stage" else None
            cells[name] = _member(self.holder(path[0]), (*_TX_PATH, *path), kind, default)
        return cells

    def _set_document_id(self, value: Any) -> None:
        if value is REMOVE:
            msg = "document_id cannot be empty"
            raise ValueError(msg)
        self.doc["id"] = value

    def _set_module_id(self, value: Any) -> None:
        if value is REMOVE or any(m.get("id") == value for m in self.doc["modules"]):
            msg = "module_id cannot be empty or the same as another module"
            raise ValueError(msg)
        old = self.module["id"]
        for node in _walk_objects(self.doc):
            if node.get("module") == old:
                node["module"] = value
        self.module["id"] = value

    def _set_record_name(self, value: Any) -> None:
        if value is REMOVE or self.record is None:
            msg = "record_name cannot be empty, and needs a record to rename"
            raise ValueError(msg)
        self._rename_element(self.record, value)

    def _rename_element(self, element: dict[str, Any], name: str) -> None:
        old_id = element.get("id")
        follows = old_id == element.get("name", old_id)
        element["name"] = name
        if not follows or old_id == name:
            return
        if any(e.get("id") == name for e in self.module.get("elements") or [] if e is not element):
            msg = f"{name!r} is already the id of another element"
            raise ValueError(msg)
        element["id"] = name
        for node in _walk_objects(self.doc):
            if node.get("element") == old_id and node.get("module") in (None, self.module["id"]):
                node["element"] = name


class Review(_Document):
    """The editable views of one document. Writing a cell changes ``doc``."""

    def column_cells(self, element: dict[str, Any]) -> dict[str, Cell]:
        primary = self.primary_key_entry()
        name = self.field_name(element)
        cells = {
            "name": Cell(TEXT.show(name), TEXT, lambda _: None),
            "scalar_type": _member(element, ("scalarType",), TEXT, "string"),
            "nullability": _member(
                element, ("nullability",), choice(_NULLABILITY), "absent-allowed"
            ),
            "primary_key": Cell(
                bool(primary) and name in self.key_names(primary), BOOL, lambda _: None
            ),
            "allowed_values": _allowed_cell(element),
            "range_min": _range_cell(element, "min"),
            "range_max": _range_cell(element, "max"),
        }
        for header, kind, path in COLUMN_SETTINGS:
            cells[header] = _member(element, path, kind)
        return cells

    def _members_by_element(self) -> dict[str, Any]:
        members = (self.record or {}).get("members") or []
        return {str(m.get("element")): m for m in members if isinstance(m, Mapping)}

    def column_list(self) -> ListRef:
        """The list whose order is the order of the columns."""
        by_element = self._members_by_element()
        if self.record is not None and all(str(f.get("id")) in by_element for f in self.fields):
            if by_element:
                return ListRef(self.record, ("members",))
        return ListRef(self.module, ("elements",))

    def columns(self) -> list[Row]:
        owner = self.column_list()
        items: list[Any] = self.fields
        if owner.path == ("members",):
            by_element = self._members_by_element()
            items = [by_element[str(f["id"])] for f in self.fields]
        return [
            Row(f"col{n}", self.column_cells(element), item, owner)
            for n, (element, item) in enumerate(zip(self.fields, items, strict=True), start=1)
        ]

    def quality(self) -> list[Row]:
        rows: list[Row] = []
        table = self.table_name()
        for node in [*self.layers, *self.fields]:
            column = self.field_name(node) if node.get("kind") == "field" else None
            owner = ListRef(node, ("extensions", _DQ, "expectations"))
            stage = _get(node, ("extensions", _DQ, "stage")) or "ingested"
            for item in owner.items():
                if not isinstance(item, dict):
                    continue
                type_key = next(
                    (
                        k
                        for k in ("expectationType", "type", "expectation_type")
                        if isinstance(item.get(k), str) and item[k]
                    ),
                    None,
                )
                if type_key is None:
                    continue
                shown_id = item.get("id") or f"{table}-exp-{len(rows) + 1:03d}"
                kwargs = dict(item.get("kwargs") or {})
                if column is not None:
                    kwargs.setdefault("column", column)
                cells = {
                    "id": _member(item, ("id",), TEXT, shown_id),
                    "expectation_type": _member(item, (type_key,), TEXT),
                    "stage": _member(item, ("stage",), choice(_QUALITY_STAGES), stage),
                    "severity": _member(item, ("severity",), choice(_SEVERITIES), "error"),
                    "kwargs": _kwargs_cell(item, kwargs, column),
                    "description": _member(item, ("description",), TEXT),
                }
                rows.append(Row(f"q{len(rows) + 1}", cells, item, owner))
        return rows

    def relationships(self) -> list[Row]:
        rows: list[Row] = []
        for node in [n for n in (self.module, self.record) if n is not None]:
            owner = ListRef(node, (*_TX_PATH, "foreignKeys"))
            for item in owner.items():
                if not isinstance(item, dict):
                    continue
                table = "references_table" if "references_table" in item else "referencesTable"
                column = "references_column" if "references_column" in item else "referencesColumn"
                cells = {
                    "column": _member(item, ("column",), TEXT),
                    "references_table": _member(item, (table,), TEXT),
                    "references_column": _member(item, (column,), TEXT),
                    "cross_pipeline": _member(item, ("crossPipeline",), BOOL),
                }
                rows.append(Row(f"fk{len(rows) + 1}", cells, item, owner))
        record_ids = {self.record.get("id"), self.record.get("name")} if self.record else set()
        owner = ListRef(self.module, ("relationships",))
        for item in owner.items():
            sources, targets = _get(item, ("source",)), _get(item, ("target",))
            if not sources or not targets:
                continue
            source, target = sources[0], targets[0]
            if record_ids and source.get("element") not in record_ids:
                continue
            via_ext = "field" not in source and _get(item, (*_TX_PATH, "sourceField"))
            column_cell = (
                _member(item, (*_TX_PATH, "sourceField"), TEXT)
                if via_ext
                else _member(source, ("field",), TEXT)
            )
            cells = {
                "column": column_cell,
                "references_table": _member(
                    target, ("table" if "table" in target else "element",), TEXT
                ),
                "references_column": _member(target, ("field",), TEXT, column_cell.shown),
                "cross_pipeline": Cell(None, BOOL, _no_cross_pipeline),
            }
            rows.append(Row(f"rel{len(rows) + 1}", cells, item, owner))
        return rows

    def _simple_rows(
        self, prefix: str, owner: ListRef, settings: tuple[tuple[str, Kind, str], ...]
    ) -> list[Row]:
        items = [item for item in owner.items() if isinstance(item, dict)]
        return [
            Row(
                f"{prefix}{n}",
                {header: _member(item, (key,), kind) for header, kind, key in settings},
                item,
                owner,
            )
            for n, item in enumerate(items, start=1)
        ]

    def joins(self) -> list[Row]:
        return self._simple_rows("j", self.list_of("joins"), _JOIN_SETTINGS)

    def overrides(self) -> list[Row]:
        return self._simple_rows("o", self.list_of("columns"), _OVERRIDE_SETTINGS)

    def survivorship(self) -> list[Row]:
        return self._simple_rows("s", self.list_of("survivorship", "rules"), _RULE_SETTINGS)

    def candidates(self) -> list[Row]:
        rows: list[Row] = []
        for element in self.fields:
            owner = _candidate_list(element)
            for item in owner.items():
                if not isinstance(item, dict):
                    continue
                row = Row(f"c{len(rows) + 1}", {}, item, owner)
                row.cells = {
                    "column": Cell(
                        TEXT.show(self.field_name(element)), TEXT, self._move_candidate(row)
                    ),
                    "source_ref": _member(item, ("sourceRef",), UNION),
                    "priority": _member(item, ("priority",), INT),
                    "condition": _member(item, ("condition",), TEXT),
                }
                rows.append(row)
        return rows

    def _move_candidate(self, row: Row) -> Callable[[Any], None]:
        def write(value: Any) -> None:
            if value is REMOVE:
                msg = "column cannot be empty"
                raise ValueError(msg)
            target = _candidate_list(self.field_named(value))
            if target.key != row.owner.key:
                row.owner.replace([i for i in row.owner.items() if i is not row.item])
                target.replace([*target.items(), row.item])
                row.owner = target

        return write

    def keys(self) -> list[Row]:
        if self.record is None:
            return []
        owner = ListRef(self.record, ("keys",))
        primary = self.primary_key_entry()
        rows: list[Row] = []
        for item in owner.items():
            if not isinstance(item, dict) or item is primary:
                continue
            names = self.key_names(item)

            def write(value: Any, item: dict[str, Any] = item) -> None:
                if value is REMOVE:
                    item.pop("fields", None)
                else:
                    item["fields"] = self.key_refs(value, item)

            cells = {
                "id": _member(item, ("id",), TEXT),
                "name": _member(item, ("name",), TEXT),
                "fields": Cell(LIST.show(names), LIST, write),
            }
            rows.append(Row(f"k{len(rows) + 1}", cells, item, owner))
        return rows

    def tables(self) -> dict[str, list[Row]]:
        return {
            "Columns": self.columns(),
            "Quality": self.quality(),
            "Relationships": self.relationships(),
            "Joins": self.joins(),
            "Overrides": self.overrides(),
            "Candidates": self.candidates(),
            "Survivorship": self.survivorship(),
            "Keys": self.keys(),
        }


_JOIN_SETTINGS = (
    ("table", TEXT, "table"),
    ("alias", TEXT, "alias"),
    ("join_type", choice(_JOIN_TYPES), "joinType"),
    ("on", TEXT, "on"),
)
_OVERRIDE_SETTINGS = (
    ("name", TEXT, "name"),
    ("source_column", TEXT, "sourceColumn"),
    ("expression", TEXT, "expression"),
    ("cast_format", UNION, "castFormat"),
    ("fallback_formats", LIST, "fallbackFormats"),
)
_RULE_SETTINGS = (
    ("column", TEXT, "column"),
    ("sources", LIST, "sources"),
    ("default", TEXT, "default"),
)


# For each sheet: the cells a new row needs, and the cells that become its members.
_NEW_ROWS: dict[str, tuple[tuple[str, ...], tuple[tuple[str, Kind, str], ...]]] = {
    "Joins": (("table",), _JOIN_SETTINGS),
    "Overrides": (("name",), _OVERRIDE_SETTINGS),
    "Survivorship": (("column",), _RULE_SETTINGS),
    "Candidates": (
        ("column", "source_ref"),
        (
            ("source_ref", UNION, "sourceRef"),
            ("priority", INT, "priority"),
            ("condition", TEXT, "condition"),
        ),
    ),
    "Relationships": (
        ("column", "references_table", "references_column"),
        (
            ("column", TEXT, "column"),
            ("references_table", TEXT, "referencesTable"),
            ("references_column", TEXT, "referencesColumn"),
            ("cross_pipeline", BOOL, "crossPipeline"),
        ),
    ),
    "Keys": (("fields",), (("id", TEXT, "id"), ("name", TEXT, "name"))),
    "Quality": (
        ("expectation_type",),
        (
            ("expectation_type", TEXT, "expectationType"),
            ("id", TEXT, "id"),
            ("kwargs", OBJECT, "kwargs"),
            ("description", TEXT, "description"),
            ("stage", choice(_QUALITY_STAGES), "stage"),
            ("severity", choice(_SEVERITIES), "severity"),
        ),
    ),
}


def _retyped(rows: list[Row], claimed: set[str], name: Any) -> Row | None:
    """A row without a ref that names a column no other row claims is that column."""
    return next((r for r in rows if r.ref not in claimed and r.cells["name"].shown == name), None)


def _no_cross_pipeline(_: Any) -> None:
    msg = "cross_pipeline applies to foreign keys, not to this core relationship"
    raise ValueError(msg)


def _candidate_list(element: dict[str, Any]) -> ListRef:
    return ListRef(element, (*_TX_PATH, "derivation", "candidates"))


def _kwargs_cell(item: dict[str, Any], shown: dict[str, Any], column: str | None) -> Cell:
    def write(value: Any) -> None:
        if value is REMOVE:
            item.pop("kwargs", None)
            return
        # The export added the column of a column-level expectation; do not keep it.
        if column is not None and "column" not in (item.get("kwargs") or {}):
            if value.get("column") == column:
                value = {k: v for k, v in value.items() if k != "column"}
        item["kwargs"] = value

    visible = shown if shown or "kwargs" in item else None
    text = None if visible is None else safe_text(json.dumps(visible, ensure_ascii=False))
    return Cell(text, OBJECT, write)


# -- literals ------------------------------------------------------------

_WRAPPERS = (
    "boolean",
    "integerToken",
    "decimalToken",
    "floatToken",
    "date",
    "time",
    "timestamp",
    "uuid",
    "string",
)
_WRAPPER_OF = {
    "boolean": "boolean",
    "integer": "integerToken",
    "decimal": "decimalToken",
    "float": "floatToken",
    "date": "date",
    "time": "time",
    "timestamp": "timestamp",
    "uuid": "uuid",
}


def _plain(value: Any) -> Any:
    """The value a reviewer sees for a UMF literal."""
    if isinstance(value, Mapping) and len(value) == 1:
        key, inner = next(iter(value.items()))
        if key == "integerToken" and re.fullmatch(r"-?\d+", str(inner)):
            return int(inner)
        if key in _WRAPPERS:
            return inner
    return value


def _cell_text(cell: Any) -> str:
    if isinstance(cell, bool):
        return "true" if cell else "false"
    if isinstance(cell, int | float):
        return number_text(cell)
    if isinstance(cell, dt.date | dt.time):
        return date_text(cell)
    return str(cell).strip()


def _literal(cell: Any, scalar_type: str, old: Any) -> Any:
    """Encode an edited value in the shape the column uses."""
    wrapper = _WRAPPER_OF.get(scalar_type, "string")
    text = _cell_text(cell)
    try:
        if wrapper == "boolean":
            value: Any = read_bool(cell)
        elif wrapper == "integerToken":
            value = str(int(text))
        else:
            if wrapper in {"decimalToken", "floatToken"}:
                float(text)
            elif wrapper == "date":
                dt.date.fromisoformat(text)
            elif wrapper == "time":
                dt.time.fromisoformat(text)
            elif wrapper == "timestamp":
                dt.datetime.fromisoformat(text)
            value = text
    except ValueError as exc:
        msg = f"invalid {scalar_type} value {text!r}"
        raise ValueError(msg) from exc
    if isinstance(old, int | float) and not isinstance(old, bool):
        return int(value) if wrapper == "integerToken" else float(value)
    return {wrapper: value}


def _scalar_type(element: Mapping[str, Any]) -> str:
    return str(element.get("scalarType") or "string").lower()


def _range_cell(element: dict[str, Any], bound: str) -> Cell:
    path = ("facets", "range", bound)
    old = _get(element, path)
    shown = None
    if old is not None:
        plain = _plain(old)
        shown = safe_text(
            json.dumps(plain) if isinstance(plain, bool | dict | list) else str(plain)
        )

    def write(cell: Any) -> None:
        if cell is REMOVE:
            _delete(element, path)
        else:
            _set(element, path, _literal(cell, _scalar_type(element), old))

    return Cell(shown, Kind(str, lambda cell: cell), write)


def _allowed_cell(element: dict[str, Any]) -> Cell:
    old = element.get("allowedValues")
    shown = None
    if isinstance(old, list):
        shown = safe_text(json.dumps([_plain(v) for v in old], ensure_ascii=False))

    def write(value: Any) -> None:
        if value is REMOVE:
            element.pop("allowedValues", None)
            return
        known = {json.dumps(_plain(v), sort_keys=True): v for v in old or []}
        element["allowedValues"] = [
            known[json.dumps(item, sort_keys=True)]
            if json.dumps(item, sort_keys=True) in known
            else item
            if isinstance(item, dict)
            else _literal(item, _scalar_type(element), None)
            for item in value
        ]

    return Cell(shown, LIST, write)


def _walk_objects(node: Any) -> Iterator[dict[str, Any]]:
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from _walk_objects(value)
    elif isinstance(node, list):
        for value in node:
            yield from _walk_objects(value)


# -- export --------------------------------------------------------------


def original_rows(doc: dict[str, Any], module_id: str) -> list[tuple[str, str]]:
    """Rows of the ``Original`` sheet: the document, checksummed and split to fit cells."""
    text = json.dumps(doc)
    if json.loads(text) != doc:
        msg = "the document holds values JSON cannot keep, such as non-string keys or NaN"
        raise ValueError(msg)
    data = text.encode("ascii")
    encoded = base64.b64encode(data).decode("ascii")
    return [
        ("review_format", FORMAT_VERSION),
        ("module_id", base64.b64encode(module_id.encode("utf-8")).decode("ascii")),
        ("sha256", hashlib.sha256(data).hexdigest()),
        *(("document", encoded[i : i + _CHUNK]) for i in range(0, len(encoded), _CHUNK)),
    ]


def review_sheets(
    doc: dict[str, Any], module_id: str
) -> Iterator[tuple[str, tuple[str, ...], list[list[Any]]]]:
    """The visible sheets as ``(title, headers, rows)``."""
    review = Review(doc, module_id)
    overview = review.overview()
    yield "Overview", ("field", "value"), [[n, overview[n].shown] for n in OVERVIEW_FIELDS]
    for title, rows in review.tables().items():
        headers = SHEET_HEADERS[title]
        yield (
            title,
            (*headers, REF_COLUMN),
            [[*(row.cells[h].shown for h in headers), row.ref] for row in rows],
        )


# -- import --------------------------------------------------------------


def _read_original(wb: Any) -> tuple[dict[str, Any], str]:
    if SHEET_ORIGINAL not in wb.sheetnames:
        msg = (
            f"the {SHEET_ORIGINAL!r} sheet is missing or renamed; without it the settings "
            "that have no cell would be lost"
        )
        raise ValueError(msg)
    values: dict[str, list[str]] = {}
    for row in wb[SHEET_ORIGINAL].iter_rows(values_only=True):
        if row and row[0] is not None:
            values.setdefault(str(row[0]), []).append(str(row[1]))
    try:
        if values["review_format"] != [FORMAT_VERSION]:
            msg = f"unsupported review format {values['review_format']}"
            raise ValueError(msg)
        data = base64.b64decode("".join(values["document"]), validate=True)
        if hashlib.sha256(data).hexdigest() != values["sha256"][0]:
            msg = f"the {SHEET_ORIGINAL!r} sheet was changed; export the document again"
            raise ValueError(msg)
        module_id = base64.b64decode(values["module_id"][0]).decode("utf-8")
    except (KeyError, binascii.Error) as exc:
        msg = f"the {SHEET_ORIGINAL!r} sheet is damaged; export the document again"
        raise ValueError(msg) from exc
    return json.loads(data), module_id


def _read_sheet(wb: Any, title: str, headers: tuple[str, ...]) -> list[tuple[int, dict[str, Any]]]:
    """Non-blank rows of a sheet as ``(row number, {header: cell value})``."""
    if title not in wb.sheetnames:
        msg = f"Workbook is missing required sheet(s): {title}"
        raise ValueError(msg)
    raw = list(wb[title].iter_rows())
    found = [str(c.value).strip() if c.value is not None else "" for c in raw[0]] if raw else []
    named = [h for h in found if h]
    if sorted(named) != sorted(headers):
        msg = (
            f"{title}: the header row must hold exactly {', '.join(headers)}; "
            f"found {', '.join(named) or 'nothing'}"
        )
        raise ValueError(msg)
    rows = []
    for number, cells in enumerate(raw[1:], start=2):
        record: dict[str, Any] = {}
        for index, cell in enumerate(cells):
            header = found[index] if index < len(found) else ""
            if cell.data_type == "f":
                msg = (
                    f"{title} row {number}: cell {cell.coordinate} is a formula; to enter text "
                    "that starts with '=', format the cell as Text or type an apostrophe first"
                )
                raise ValueError(msg)
            if cell.data_type == "e":
                msg = f"{title} row {number}: cell {cell.coordinate} holds an error value"
                raise ValueError(msg)
            if header:
                record[header] = cell.value
            elif not is_empty(cell.value):
                msg = f"{title} row {number}: cell {cell.coordinate} is outside the headed columns"
                raise ValueError(msg)
        if any(value is not None and value != "" for value in record.values()):
            rows.append((number, record))
    return rows


def _apply(cell: Cell, value: Any, where: str) -> None:
    """Write ``value`` through ``cell`` if it differs from what was exported."""
    try:
        if unchanged(value, cell.shown):
            return
        if value is None or value == "" or (is_empty(value) and not cell.kind.blank_is_value):
            if cell.shown is None:
                return
            cell.write(REMOVE)
            return
        if isinstance(value, str) and value.startswith(MARKER_PREFIX):
            msg = "a 'kept in workbook' notice cannot be edited; replace all of it or leave it"
            raise ValueError(msg)
        cell.write(cell.kind.read(value))
    except ValueError as exc:
        msg = f"{where}: {exc}"
        raise ValueError(msg) from exc


def _arrange(items: list[Any], desired: list[Any], shown: set[int]) -> list[Any]:
    """Put the listed items in sheet order, leaving items no sheet shows in place."""
    moved = iter([item for item in desired if id(item) in shown])
    result = [
        next(moved) if id(item) in shown else item
        for item in items
        # New items are placed below, next to their neighbours in the sheet.
        if id(item) in shown or not _holds(desired, item)
    ]
    for index, item in enumerate(desired):
        if id(item) in shown:
            continue
        before = next((d for d in reversed(desired[:index]) if _holds(result, d)), None)
        after = next((d for d in desired[index + 1 :] if _holds(result, d)), None)
        if before is not None:
            position = next(i for i, x in enumerate(result) if x is before) + 1
        elif after is not None:
            position = next(i for i, x in enumerate(result) if x is after)
        else:
            position = len(result)
        result.insert(position, item)
    return result


def _holds(items: list[Any], wanted: Any) -> bool:
    return any(item is wanted for item in items)


def _same(row: Row, values: Mapping[str, Any]) -> bool:
    return all(unchanged(values[header], cell.shown) for header, cell in row.cells.items())


class _Import:
    def __init__(self, wb: Any) -> None:
        self.wb = wb
        self.original, self.module_id = _read_original(wb)
        self.doc = copy.deepcopy(self.original)
        self.review = Review(self.doc, self.module_id)
        self.tables = self.review.tables()
        # Columns that existed, by element, and how the Columns sheet left them.
        self.original_fields = list(self.review.fields)
        self.original_names = [self.review.field_name(f) for f in self.original_fields]
        self.renamed: list[tuple[dict[str, Any], str]] = []
        self.removed: list[tuple[dict[str, Any], str]] = []
        self.flagged: list[dict[str, Any]] = []
        self.unflagged: list[dict[str, Any]] = []
        self.overview_cells = self.review.overview()

    def run(self) -> dict[str, Any]:
        self._columns()
        overview = self._read_overview()
        for title, rows in self.tables.items():
            if title != "Columns":
                self._table(title, rows)
        for field, cell in self.overview_cells.items():
            _apply(cell, overview[field], f"Overview, {field}")
        self._primary_key(overview["primary_key"])
        self._check_columns()
        self._declare_vocabularies()
        self._check_result()
        return self.doc

    def _read_overview(self) -> dict[str, Any]:
        values: dict[str, Any] = {}
        for number, row in _read_sheet(self.wb, "Overview", ("field", "value")):
            field = str(row["field"] or "").strip()
            if field not in OVERVIEW_FIELDS or field in values:
                msg = f"Overview row {number}: unknown or repeated field {field!r}"
                raise ValueError(msg)
            values[field] = row["value"]
        missing = [f for f in OVERVIEW_FIELDS if f not in values]
        if missing:
            msg = (
                f"Overview is missing the row(s) {', '.join(missing)}; "
                "empty a value to remove a setting, but keep its row"
            )
            raise ValueError(msg)
        return values

    def _match(self, title: str, rows: list[Row]) -> list[tuple[int, dict[str, Any], Row | None]]:
        """Pair each sheet row with the original row it came from, if any."""
        by_ref = {row.ref: row for row in rows}
        seen: set[str] = set()
        matched = []
        for number, values in _read_sheet(self.wb, title, (*SHEET_HEADERS[title], REF_COLUMN)):
            ref = str(values.pop(REF_COLUMN) or "").strip()
            if ref and (ref not in by_ref or ref in seen):
                msg = (
                    f"{title} row {number}: {REF_COLUMN} {ref!r} is unknown or used twice; "
                    f"empty the {REF_COLUMN} cell of a copied row to add it as a new one"
                )
                raise ValueError(msg)
            if ref:
                seen.add(ref)
            matched.append((number, values, by_ref.get(ref)))
        # A row moved without its hidden ref: every cell still says what one row said.
        for index, (number, values, row) in enumerate(matched):
            if row is None:
                row = next((r for r in rows if r.ref not in seen and _same(r, values)), None)
                if row is not None:
                    seen.add(row.ref)
                    matched[index] = (number, values, row)
        return matched

    def _finish(self, rows: list[Row], kept: list[tuple[Row | None, ListRef, Any]]) -> None:
        """Remove the rows that are gone and put the others in sheet order."""
        survivors = {id(row) for row, _, _ in kept if row is not None}
        for row in rows:
            if id(row) not in survivors:
                row.owner.replace([i for i in row.owner.items() if i is not row.item])
        owners = {owner.key: owner for _, owner, _ in kept}
        shown = {id(row.item) for row in rows}
        for key, owner in owners.items():
            desired = [item for _, o, item in kept if o.key == key]
            owner.replace(_arrange(owner.items(), desired, shown))

    def _table(self, title: str, rows: list[Row]) -> None:
        kept: list[tuple[Row | None, ListRef, Any]] = []
        for number, values, row in self._match(title, rows):
            where = f"{title} row {number}"
            if row is None:
                try:
                    owner, item = self._add_row(title, values, where)
                except ValueError as exc:
                    msg = str(exc) if str(exc).startswith(where) else f"{where}: {exc}"
                    raise ValueError(msg) from exc
            else:
                if any(row.owner.node is element for element, _ in self.removed):
                    msg = f"{where}: its column was removed from Columns; remove this row too"
                    raise ValueError(msg)
                for header, cell in row.cells.items():
                    _apply(cell, values[header], f"{where}, {header}")
                owner, item = row.owner, row.item
            kept.append((row, owner, item))
        self._finish(rows, kept)

    def _add_row(self, title: str, values: dict[str, Any], where: str) -> tuple[ListRef, Any]:
        required, settings = _NEW_ROWS[title]
        empty = [h for h in required if is_empty(values[h])]
        if empty:
            msg = f"{where}: a new row needs {', '.join(empty)}"
            raise ValueError(msg)
        item: dict[str, Any] = {}
        for header, kind, key in settings:
            _apply(_member(item, (key,), kind), values[header], f"{where}, {header}")
        owner = self._new_row_owner(title, values, item)
        owner.replace([*owner.items(), item])
        return owner, item

    def _new_row_owner(self, title: str, values: dict[str, Any], item: dict[str, Any]) -> ListRef:
        """Finish a new item and say which list it joins."""
        review = self.review
        if title == "Candidates":
            return _candidate_list(review.field_named(str(values["column"])))
        if title == "Quality":
            item.setdefault("kwargs", {})
            item.setdefault("stage", "ingested")
            item.setdefault("severity", "error")
            item.setdefault("id", self._new_expectation_id())
            return ListRef(review.module, ("extensions", _DQ, "expectations"))
        if title == "Keys":
            if review.record is None:
                msg = "the module has no record to hold a key"
                raise ValueError(msg)
            item["fields"] = review.key_refs(LIST.read(values["fields"]), {})
            return ListRef(review.record, ("keys",))
        if title == "Relationships":
            return review.list_of("foreignKeys")
        if title == "Survivorship":
            return review.list_of("survivorship", "rules")
        return review.list_of("joins" if title == "Joins" else "columns")

    def _new_expectation_id(self) -> str:
        used = {node.get("id") for node in _walk_objects(self.doc)}
        used.update(row.cells["id"].shown for row in self.tables["Quality"])
        number = 1
        while f"{self.review.table_name()}-exp-{number:03d}" in used:
            number += 1
        return f"{self.review.table_name()}-exp-{number:03d}"

    # -- columns ---------------------------------------------------------

    def _columns(self) -> None:
        review = self.review
        rows = self.tables["Columns"]
        elements = dict(zip((r.ref for r in rows), self.original_fields, strict=True))
        matched = self._match("Columns", rows)
        claimed = {row.ref for _, _, row in matched if row is not None}
        kept: list[tuple[Row | None, ListRef, Any]] = []
        names: set[str] = set()
        owner = review.column_list()
        for number, values, found in matched:
            where = f"Columns row {number}"
            if is_empty(values["name"]):
                msg = f"{where}: a column needs a name"
                raise ValueError(msg)
            _apply(Cell(None, TEXT, lambda _: None), values["name"], f"{where}, name")
            row = found or _retyped(rows, claimed, values["name"])
            if row is None:
                element, item = self._add_column(owner, values, where)
            else:
                claimed.add(row.ref)
                element, item = elements[row.ref], row.item
                self._edit_column(row, element, values, where)
            current = review.field_name(element)
            if current in names:
                msg = f"{where}: the column name {current!r} is used twice"
                raise ValueError(msg)
            names.add(current)
            kept.append((row, owner, item))
        for row in rows:
            if row.ref not in claimed:
                self._remove_column(elements[row.ref])
        self._finish(rows, kept)
        gone = [element for element, _ in self.removed]
        review.fields = [f for f in review.fields if not _holds(gone, f)]

    def _edit_column(
        self, row: Row, element: dict[str, Any], values: dict[str, Any], where: str
    ) -> None:
        if not unchanged(values["name"], row.cells["name"].shown):
            self._rename(element, values["name"], where)
        for header, cell in row.cells.items():
            _apply(cell, values[header], f"{where}, {header}")
        was = row.cells["primary_key"].shown
        if unchanged(values["primary_key"], was):
            return
        now = not is_empty(values["primary_key"]) and BOOL.read(values["primary_key"])
        if now != was:
            (self.flagged if now else self.unflagged).append(element)

    def _add_column(
        self, owner: ListRef, values: dict[str, Any], where: str
    ) -> tuple[dict[str, Any], Any]:
        review = self.review
        module = review.module
        name = str(TEXT.read(values["name"]))
        if any(e.get("id") == name for e in module.get("elements") or []):
            msg = f"{where}: {name!r} is already the id of another element"
            raise ValueError(msg)
        element: dict[str, Any] = {
            "id": name,
            "name": name,
            "kind": "field",
            "scalarType": "string",
            "cardinality": "one",
            "nullability": "absent-allowed",
            "extensions": {},
        }
        for header, cell in review.column_cells(element).items():
            # An empty cell of a new row leaves the default in place.
            if header not in {"name", "primary_key"} and not is_empty(values[header]):
                _apply(cell, values[header], f"{where}, {header}")
        if not is_empty(values["primary_key"]) and BOOL.read(values["primary_key"]):
            self.flagged.append(element)
        module.setdefault("elements", []).append(element)
        review.fields.append(element)
        if owner.path == ("members",):
            member = {"module": module["id"], "element": name}
            review.record["members"].append(member)  # type: ignore[index]
            return element, member
        return element, element

    def _remove_column(self, element: dict[str, Any]) -> None:
        review = self.review
        self.removed.append((element, review.field_name(element)))
        elements = review.module.get("elements") or []
        review.module["elements"] = [e for e in elements if e is not element]
        if review.record is not None and review.record.get("members"):
            review.record["members"] = [
                m
                for m in review.record["members"]
                if not (isinstance(m, Mapping) and m.get("element") == element.get("id"))
            ]

    def _rename(self, element: dict[str, Any], name: str, where: str) -> None:
        """Rename a column that has nothing attached to it; refuse otherwise."""
        old = self.review.field_name(element)
        attached = _attached(element, self.review)
        if attached:
            msg = (
                f"{where}: cannot rename {old!r} to {name!r}; it has settings attached "
                f"({attached}), and they may belong to the old column or the new one. "
                "Rename it in the source document, or delete the row and add a new one"
            )
            raise ValueError(msg)
        self.renamed.append((element, old))
        self.review._rename_element(element, name)

    def _check_columns(self) -> None:
        """Refuse edits that leave a setting naming a column that is gone."""
        names = {self.review.field_name(f) for f in self.review.fields}
        for element, old in self.renamed:
            where = _mention(self.doc, old, skip=element) if old not in names else None
            if where:
                msg = (
                    f"cannot rename {old!r}: {where} still names it; change that too, "
                    "or rename it in the source document"
                )
                raise ValueError(msg)
        gone = {name for _, name in self.removed} - names
        gone_ids = {str(e.get("id")) for e, _ in self.removed} - {
            str(f.get("id")) for f in self.review.fields
        }
        for label, name in _column_references(self.review):
            if name in gone or name in gone_ids:
                msg = f"column {name!r} was removed but {label} still names it"
                raise ValueError(msg)

    # -- primary key and checks -------------------------------------------

    def _wanted_primary_key(self, value: Any) -> list[str] | None:
        """The primary key the edits ask for, or ``None`` when they ask for no change."""
        review = self.review
        shown = self.overview_cells["primary_key"].shown
        edited = not unchanged(value, shown)
        if not (edited or self.flagged or self.unflagged):
            return None
        entry = review.primary_key_entry()
        dropped = {review.field_name(e) for e in self.unflagged}
        flagged = [n for n in (review.key_names(entry) if entry else []) if n not in dropped]
        flagged += [n for e in self.flagged if (n := review.field_name(e)) not in flagged]
        if not edited:
            return flagged
        listed = [] if is_empty(value) else [str(n) for n in LIST.read(value)]
        if (self.flagged or self.unflagged) and set(listed) != set(flagged):
            msg = (
                "Overview primary_key and the Columns primary_key flags disagree; "
                "change only one of them, or make them agree"
            )
            raise ValueError(msg)
        return listed

    def _primary_key(self, value: Any) -> None:
        review = self.review
        listed = self._wanted_primary_key(value)
        if listed is None:
            return
        if review.record is None:
            msg = "the module has no record to hold a primary key"
            raise ValueError(msg)
        entry = review.primary_key_entry()
        keys = review.record.get("keys") or []
        if not listed:
            keys = [k for k in keys if k is not entry]
        elif entry is not None:
            entry["fields"] = review.key_refs(listed, entry)
        else:
            name = f"pk_{review.table_name()}"
            fields = review.key_refs(listed, {})
            keys = [*keys, {"id": name, "name": name, "primary": True, "fields": fields}]
        if keys:
            review.record["keys"] = keys
        else:
            review.record.pop("keys", None)

    def _declare_vocabularies(self) -> None:
        def used(doc: Any) -> set[str]:
            return {
                name
                for node in _walk_objects(doc)
                if isinstance(node.get("extensions"), dict)
                for name in node["extensions"]
            }

        for name, version in ((_TX, "0.2.0"), (_DQ, "0.1.0")):
            if name in used(self.doc) - used(self.original):
                self.doc.setdefault("vocabularies", {}).setdefault(name, {"version": version})

    def _check_result(self) -> None:
        problems = _problems(self.doc) - _problems(self.original)
        if problems:
            msg = f"the edits leave an incomplete document: {'; '.join(sorted(problems))}"
            raise ValueError(msg)
        module_id = self.review.module["id"]
        try:
            parse_transform_document(self.original, module_id=self.module_id)
        except (ValueError, TypeError, KeyError):
            return  # The original was already unreadable; nothing to compare with.
        try:
            parse_transform_document(self.doc, module_id=module_id)
        except (TypeError, KeyError) as exc:
            msg = f"the edited document cannot be read: {exc}"
            raise ValueError(msg) from exc


def _attached(element: Mapping[str, Any], review: Review) -> str | None:
    """Name what belongs to a column beyond the cells of its Columns row."""
    shown = {
        (): {
            "id",
            "name",
            "kind",
            "scalarType",
            "cardinality",
            "nullability",
            "description",
            "allowedValues",
            "facets",
            "extensions",
        },
        ("facets",): {"range", "length", "precision", "scale"},
        ("facets", "range"): {"min", "max"},
        ("facets", "length"): {"max"},
        ("extensions",): {_TX, _DQ},
        _TX_PATH: {"castFormat", "fallbackFormats", "derivation", "expression", "sourceColumn"},
        (*_TX_PATH, "derivation"): {"expression", "joinVia", "survivorship"},
        (*_TX_PATH, "derivation", "survivorship"): {"strategy", "orderBy", "priorityOrder"},
        ("extensions", _DQ): {"contextualNullability"},
    }
    found = []
    for path, known in shown.items():
        node = _get(element, path) if path else element
        if isinstance(node, Mapping):
            found += [".".join((*path, str(k))) for k in node if k not in known]
    if element.get("cardinality", "one") != "one":
        found.append("cardinality")
    element_id = element.get("id")
    own_record = (review.record or {}).get("members") or []
    for node in _walk_objects(review.doc):
        if node.get("element") == element_id and not _holds(own_record, node):
            if node.get("module") in (None, review.module["id"]):
                found.append("a key, candidate, or relationship that refers to it")
                break
    return ", ".join(found) or None


def _mention(doc: Any, name: str, *, skip: Mapping[str, Any], path: str = "") -> str | None:
    """Where the document still says ``name`` as a whole word, if anywhere."""
    if doc is skip:
        return None
    if isinstance(doc, str):
        return path if re.search(rf"(?<!\w){re.escape(name)}(?!\w)", doc) else None
    if isinstance(doc, dict):
        items = [
            (k, v)
            for k, v in doc.items()
            if k not in {"description", "scalarType", "kind", "cardinality", "nullability"}
        ]
    elif isinstance(doc, list):
        items = list(enumerate(doc))
    else:
        return None
    for key, value in items:
        found = _mention(value, name, skip=skip, path=f"{path}.{key}" if path else str(key))
        if found:
            return found
    return None


_COLUMN_LISTS = (
    ("ingestion", "keyFields"),
    ("ingestion", "partitionBy"),
    ("ingestion", "orderBy"),
    ("source", "orderBy"),
    ("groupBy",),
    ("survivorship", "partitionBy"),
    ("survivorship", "orderBy"),
)
_QUALITY_COLUMNS = ("column", "column_list", "column_A", "column_B")


def _referring_values(review: Review) -> Iterator[tuple[str, Any]]:
    """Every member that names columns of the record, as ``(label, value)``."""
    for key in (review.record or {}).get("keys") or []:
        yield "a record key", _get(key, ("fields",))
    for rel in review.module.get("relationships") or []:
        for source in _get(rel, ("source",)) or []:
            if review.record and source.get("element") == review.record.get("id"):
                yield "a relationship", source.get("field")
    yield from _setting_values(review)
    yield from _column_item_values(review)


def _setting_values(review: Review) -> Iterator[tuple[str, Any]]:
    for node in review.layers:
        ext = _get(node, _TX_PATH) or {}
        for label, path, member in (
            ("a foreign key", ("foreignKeys",), "column"),
            ("a column override", ("columns",), "name"),
            ("a survivorship rule", ("survivorship", "rules"), "column"),
        ):
            for entry in _get(ext, path) or []:
                yield label, _get(entry, (member,))
        for path in _COLUMN_LISTS:
            yield ".".join(path), _get(ext, path)


def _column_item_values(review: Review) -> Iterator[tuple[str, Any]]:
    """Quality expectations and derivation candidates."""
    for node in [*review.layers, *review.fields]:
        for item in _get(node, ("extensions", _DQ, "expectations")) or []:
            for key in _QUALITY_COLUMNS:
                yield "a quality expectation", _get(item, ("kwargs", key))
    for element in review.fields:
        for item in _candidate_list(element).items():
            yield "a candidate", _get(item, ("sourceRef",))


def _column_references(review: Review) -> Iterator[tuple[str, str]]:
    """Every structured reference to a column, as ``(label, name)``."""
    for label, value in _referring_values(review):
        for item in value if isinstance(value, list) else [value]:
            if isinstance(item, Mapping):
                if item.get("module") not in (None, review.module["id"]):
                    continue
                item = item.get("element")
            if isinstance(item, str) and item.split():
                yield label, item.split()[0]  # "name DESC" names "name"


_REQUIRED = (
    ("source", ("source",), ("kind",)),
    ("ingestion", ("ingestion",), ("mode",)),
    ("a join", ("joins",), ("table",)),
    ("a column override", ("columns",), ("name",)),
    ("a column override's cast format", ("columns", "castFormat"), ("pattern",)),
    ("a foreign key", ("foreignKeys",), ("column", "referencesTable", "referencesColumn")),
    ("a cast format", ("castFormat",), ("pattern",)),
    ("a fallback format", ("fallbackFormats",), ("pattern",)),
    ("a candidate", ("derivation", "candidates"), ("sourceRef",)),
    ("survivorship", ("derivation", "survivorship"), ("strategy",)),
)


def _at(node: Any, path: tuple[str, ...]) -> Iterator[Mapping[str, Any]]:
    """The objects at ``path``, stepping into every item of a list on the way."""
    if isinstance(node, list):
        for item in node:
            yield from _at(item, path)
    elif isinstance(node, Mapping):
        if not path:
            yield node
        elif path[0] in node:
            yield from _at(node[path[0]], path[1:])


def _problems(doc: Mapping[str, Any]) -> Counter[str]:
    """Count required members that are missing, to catch edits that remove one."""
    found: Counter[str] = Counter()
    for node in _walk_objects(doc):
        ext = _get(node, _TX_PATH)
        if ext is not None:
            if "namespace" in node and "stage" not in ext:
                found["the module's umf.transform needs stage"] += 1
            for label, path, keys in _REQUIRED:
                for item in _at(ext, path):
                    found.update(f"{label} needs {key}" for key in keys if key not in item)
        for item in _get(node, ("extensions", _DQ, "expectations")) or []:
            if not any(item.get(k) for k in ("expectationType", "type", "expectation_type")):
                found["an expectation needs a type"] += 1
    return found


def import_review(wb: Any) -> dict[str, Any]:
    """Apply the edited cells of a review workbook to the document it holds."""
    return _Import(wb).run()

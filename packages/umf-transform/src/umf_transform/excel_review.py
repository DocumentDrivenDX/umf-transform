# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Lossless review workbook: the original document plus the cells that edit it.

The hidden ``Original`` sheet holds the whole document. The other sheets are
views of it. Import builds the same views from the original and applies only the
cells, and the rows, that differ from them. A row belongs to the item its
``row_ref`` names; identity is never guessed from what the row says.
"""

from __future__ import annotations

import base64
import binascii
import copy
import datetime as dt
import hashlib
import json
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, replace
from typing import Any

from umf_transform.adapter import parse_transform_document
from umf_transform.excel_cells import (
    BOOL,
    DELIMITER,
    FLAGS,
    INT,
    LIST,
    MARKER_PREFIX,
    MAX_EXACT,
    OBJECT,
    TEXT,
    UNION,
    Kind,
    choice,
    date_text,
    exact_float,
    is_empty,
    number_text,
    read_bool,
    safe_text,
    unchanged,
)
from umf_transform.excel_refs import column_references, mention, points_at, reference_objects
from umf_transform.excel_shapes import shape_problems

FORMAT_VERSION = "3"
WORKBOOK_MARKER = f"umf-transform-review:{FORMAT_VERSION}"
SHEET_ORIGINAL = "Original"
# Earlier importers require "Overview", so they refuse this workbook.
SHEET_SETTINGS = "Review Overview"
SHEET_README = "Read me"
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
REVIEW_SHEETS = (SHEET_SETTINGS, *SHEET_HEADERS, SHEET_README, SHEET_ORIGINAL)

# The cells that say which item a row is about. A row whose key cells now name a
# different item than its row_ref was most likely sorted without that column.
_KEY_CELLS: dict[str, tuple[str, ...]] = {
    "Columns": ("name",),
    "Quality": ("id",),
    "Relationships": ("column", "references_table", "references_column"),
    "Joins": ("table", "alias"),
    "Overrides": ("name",),
    "Candidates": ("column", "source_ref"),
    "Survivorship": ("column",),
    "Keys": ("id", "name", "fields"),
}

INSTRUCTIONS = (
    "Edit cells. A changed cell wins; an emptied cell removes the setting.",
    "Keep the row_ref column: it says which item a row is.",
    "Sort or filter with the buttons in a table header, or select whole rows. Sorting only "
    "some columns can put hidden settings on the wrong row. The import refuses the cases it "
    "can see, but not one that leaves every row's names in place.",
    "To add a row, leave row_ref empty. To remove one, delete the whole row. Do not do both "
    "on one sheet in one pass: import, then export again.",
    f"Change the primary key on {SHEET_SETTINGS} only.",
    "Extra sheets are ignored. A copy of a review sheet is refused.",
)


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


def _refuse_empty(value: Any) -> None:
    if value is REMOVE:
        msg = "this cannot be emptied"
        raise ValueError(msg)


def _member(
    node: dict[str, Any],
    path: tuple[str, ...],
    kind: Kind,
    default: Any = None,
    *,
    required: bool = False,
) -> Cell:
    """A cell bound to one member of ``node``; a required one cannot be emptied."""
    value = _get(node, path)

    def write(new: Any) -> None:
        if new is REMOVE:
            if required and value is not None:
                _refuse_empty(new)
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
        if not all(isinstance(name, str) for name in names):
            msg = "a key is a list of column names"
            raise ValueError(msg)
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
        _refuse_empty(value)
        self.doc["id"] = value

    def _set_module_id(self, value: Any) -> None:
        _refuse_empty(value)
        if any(m.get("id") == value for m in self.doc["modules"]):
            msg = f"there is already a module {value!r}"
            raise ValueError(msg)
        old = self.module["id"]
        for _, reference in reference_objects(self.doc):
            if reference.get("module") == old:
                reference["module"] = value
        self.module["id"] = value

    def _set_record_name(self, value: Any) -> None:
        _refuse_empty(value)
        if self.record is None:
            msg = "there is no record to rename"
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
        references = [
            reference
            for written_in, reference in reference_objects(self.doc)
            if points_at(written_in, reference, self.module.get("id"), old_id)
        ]
        element["id"] = name
        for reference in references:
            reference["element"] = name


class Review(_Document):
    """The editable views of one document. Writing a cell changes ``doc``."""

    def column_cells(self, element: dict[str, Any]) -> dict[str, Cell]:
        primary = self.primary_key_entry()
        name = self.field_name(element)
        cells = {
            "name": Cell(TEXT.show(name), TEXT, lambda _: None),
            "scalar_type": _member(element, ("scalarType",), TEXT, "string", required=True),
            "nullability": _member(
                element, ("nullability",), choice(_NULLABILITY), "absent-allowed", required=True
            ),
            # A view of the Overview primary_key: checked after the edits, not written.
            "primary_key": Cell(
                BOOL.show(bool(primary) and name in self.key_names(primary)), BOOL, lambda _: None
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
                _member(item, (*_TX_PATH, "sourceField"), TEXT, required=True)
                if via_ext
                else _member(source, ("field",), TEXT, required=True)
            )
            cells = {
                "column": column_cell,
                "references_table": _member(
                    target, ("table" if "table" in target else "element",), TEXT, required=True
                ),
                "references_column": _member(
                    target, ("field",), TEXT, column_cell.shown, required=True
                ),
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
            _refuse_empty(value)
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
                _refuse_empty(value)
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


_PARSERS: dict[str, Callable[[str], object]] = {
    "decimalToken": float,
    "floatToken": float,
    "date": dt.date.fromisoformat,
    "time": dt.time.fromisoformat,
    "timestamp": dt.datetime.fromisoformat,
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


def _cell_text(cell: Any, wrapper: str) -> str:
    """The text of an edited cell, refusing numbers a spreadsheet may have rounded."""
    if isinstance(cell, str):
        return cell.strip()
    if isinstance(cell, bool):
        return "true" if cell else "false"
    if isinstance(cell, dt.date | dt.time):
        return date_text(cell)
    if wrapper in {"integerToken", "floatToken"} and abs(cell) < MAX_EXACT:
        return number_text(cell)
    msg = (
        f"the cell holds a number ({cell}), not text, so digits may have been rounded away; "
        "format the cell as Text and type it again"
    )
    raise ValueError(msg)


def _literal(cell: Any, scalar_type: str, old: Any) -> Any:
    """Encode an edited value in the shape the column uses, without rounding it."""
    wrapper = _WRAPPER_OF.get(scalar_type, "string")
    text = _cell_text(cell, wrapper)
    try:
        if wrapper == "boolean":
            value: Any = read_bool(cell)
        elif wrapper == "integerToken":
            value = str(int(text))
        else:
            _PARSERS.get(wrapper, str)(text)  # Refuse text of the wrong form; keep it as typed.
            value = text
    except ValueError as exc:
        msg = f"invalid {scalar_type} value {text!r}"
        raise ValueError(msg) from exc
    if isinstance(old, int | float) and not isinstance(old, bool):
        plain = _plain_number(text, wrapper, old)
        if plain is not None:
            return plain
    return {wrapper: value}


def _plain_number(text: str, wrapper: str, old: int | float) -> int | float | None:
    """``text`` as the unwrapped number the original used, if one can hold it exactly."""
    if wrapper == "integerToken" or (isinstance(old, int) and re.fullmatch(r"-?\d+", text)):
        return int(text)
    try:
        return exact_float(text)
    except ValueError:
        return None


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
            else _literal(
                item if isinstance(item, str | bool) else repr(item), _scalar_type(element), None
            )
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


def _digest(module_id: str, data: bytes) -> str:
    """Checksum of the whole envelope: format, selected module, and document."""
    envelope = json.dumps([FORMAT_VERSION, module_id]).encode("ascii")
    return hashlib.sha256(envelope + data).hexdigest()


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
        ("sha256", _digest(module_id, data)),
        *(("document", encoded[i : i + _CHUNK]) for i in range(0, len(encoded), _CHUNK)),
    ]


def review_sheets(
    doc: dict[str, Any], module_id: str
) -> Iterator[tuple[str, tuple[str, ...], list[list[Any]]]]:
    """The visible sheets as ``(title, headers, rows)``."""
    review = Review(doc, module_id)
    overview = review.overview()
    yield SHEET_SETTINGS, ("field", "value"), [[n, overview[n].shown] for n in OVERVIEW_FIELDS]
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
        if any(value is not None for value in row):
            values.setdefault(str(row[0]), []).append(str(row[1] if len(row) > 1 else None))
    damaged = f"the {SHEET_ORIGINAL!r} sheet is damaged; export the document again"
    singles = ("review_format", "module_id", "sha256")
    if set(values) != {*singles, "document"} or any(len(values[key]) != 1 for key in singles):
        raise ValueError(damaged)
    if values["review_format"] != [FORMAT_VERSION]:
        msg = f"unsupported review format {values['review_format'][0]!r}"
        raise ValueError(msg)
    try:
        data = base64.b64decode("".join(values["document"]), validate=True)
        module_id = base64.b64decode(values["module_id"][0], validate=True).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError) as exc:
        raise ValueError(damaged) from exc
    if _digest(module_id, data) != values["sha256"][0]:
        msg = f"the {SHEET_ORIGINAL!r} sheet was changed; export the document again"
        raise ValueError(msg)
    return json.loads(data), module_id


def _refuse_copied_sheets(wb: Any) -> None:
    """Edits made in a copy of a review sheet would be dropped, so refuse the copy."""
    for ws in wb.worksheets:
        if ws.title in REVIEW_SHEETS:
            continue
        header = [c for c in next(ws.iter_rows(max_row=1, values_only=True), ()) if c is not None]
        copied = REF_COLUMN in header or any(
            sorted(map(str, header)) == sorted(h) for h in SHEET_HEADERS.values()
        )
        if not copied and header[:2] == ["field", "value"]:
            first = {row[0] for row in ws.iter_rows(min_row=2, values_only=True) if row}
            copied = "module_id" in first
        if copied:
            msg = (
                f"sheet {ws.title!r} is a copy of a review sheet, and edits in it would be "
                "ignored; move them to the original sheet and delete the copy"
            )
            raise ValueError(msg)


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


def _same(row: Row, values: Mapping[str, Any], headers: tuple[str, ...]) -> bool:
    return all(unchanged(values[header], row.cells[header].shown) for header in headers)


def _cross_row(title: str, row: Row, rows: list[Row], values: Mapping[str, Any]) -> Row | None:
    """Another original row that this one now describes better than its own."""
    for headers in (_KEY_CELLS[title], tuple(row.cells)):
        if not _same(row, values, headers):
            other = next((r for r in rows if r is not row and _same(r, values, headers)), None)
            if other is not None:
                return other
    return None


class _Import:
    def __init__(self, wb: Any) -> None:
        self.wb = wb
        _refuse_copied_sheets(wb)
        self.original, self.module_id = _read_original(wb)
        self.doc = copy.deepcopy(self.original)
        self.review = Review(self.doc, self.module_id)
        self.tables = self.review.tables()
        # Columns that existed, by element, and how the Columns sheet left them.
        self.original_fields = list(self.review.fields)
        self.renamed: list[tuple[dict[str, Any], str]] = []
        self.removed: list[tuple[dict[str, Any], str]] = []
        # Columns whose primary_key cell was edited: (element, flag, where).
        self.flags: list[tuple[dict[str, Any], bool, str]] = []
        self.overview_cells = self.review.overview()

    def run(self) -> dict[str, Any]:
        self._columns()
        overview = self._read_overview()
        for title, rows in self.tables.items():
            if title != "Columns":
                self._table(title, rows)
        for field, cell in self.overview_cells.items():
            _apply(cell, overview[field], f"{SHEET_SETTINGS}, {field}")
        self._primary_key(overview["primary_key"])
        self._check_columns()
        self._declare_vocabularies()
        self._check_result()
        return self.doc

    def _read_overview(self) -> dict[str, Any]:
        values: dict[str, Any] = {}
        for number, row in _read_sheet(self.wb, SHEET_SETTINGS, ("field", "value")):
            field = str(row["field"] or "").strip()
            if field not in OVERVIEW_FIELDS or field in values:
                msg = f"{SHEET_SETTINGS} row {number}: unknown or repeated field {field!r}"
                raise ValueError(msg)
            values[field] = row["value"]
        missing = [f for f in OVERVIEW_FIELDS if f not in values]
        if missing:
            msg = (
                f"{SHEET_SETTINGS} is missing the row(s) {', '.join(missing)}; "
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
        self._check_identity(title, rows, matched)
        return matched

    def _check_identity(
        self, title: str, rows: list[Row], matched: list[tuple[int, dict[str, Any], Row | None]]
    ) -> None:
        """Refuse the rows whose item cannot be told: never guess it."""
        kept = {row.ref for _, _, row in matched if row is not None}
        missing = len([row for row in rows if row.ref not in kept])
        for number, values, row in matched:
            if row is None:
                if missing:
                    msg = (
                        f"{title} row {number}: this row has no {REF_COLUMN} while {missing} "
                        "original row(s) are missing, so it may be a new row or an edited one. "
                        f"Restore the {REF_COLUMN}, or remove and add in two passes"
                    )
                    raise ValueError(msg)
                continue
            other = _cross_row(title, row, rows, values)
            if other is not None:
                msg = (
                    f"{title} row {number}: the row has {REF_COLUMN} {row.ref!r} but now "
                    f"describes {other.ref!r}; the cells were probably sorted without "
                    f"{REF_COLUMN}. Sort whole rows, or export again"
                )
                raise ValueError(msg)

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
        for number, values, row in matched:
            where = f"Columns row {number}"
            if row is None:
                element, item = self._add_column(owner, values, where)
            else:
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
        def rename(value: Any) -> None:
            if value is REMOVE:
                msg = "a column needs a name"
                raise ValueError(msg)
            self._rename(element, value)

        # The name comes first, so later cells see the column under its new name.
        cells = {**row.cells, "name": replace(row.cells["name"], write=rename)}
        for header, cell in cells.items():
            _apply(cell, values[header], f"{where}, {header}")
        if not unchanged(values["primary_key"], row.cells["primary_key"].shown):
            self._flag(element, values["primary_key"], where)

    def _flag(self, element: dict[str, Any], value: Any, where: str) -> None:
        try:
            flag = not is_empty(value) and BOOL.read(value)
        except ValueError as exc:
            msg = f"{where}, primary_key: {exc}"
            raise ValueError(msg) from exc
        self.flags.append((element, flag, where))

    def _add_column(
        self, owner: ListRef, values: dict[str, Any], where: str
    ) -> tuple[dict[str, Any], Any]:
        review = self.review
        module = review.module
        names: list[str] = []
        _apply(Cell(None, TEXT, names.append), values["name"], f"{where}, name")
        if not names:
            msg = f"{where}: a column needs a name"
            raise ValueError(msg)
        name = names[0]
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
        if not is_empty(values["primary_key"]):
            self._flag(element, values["primary_key"], where)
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

    def _rename(self, element: dict[str, Any], name: str) -> None:
        """Rename a column that has nothing attached to it; refuse otherwise."""
        old = self.review.field_name(element)
        attached = _attached(element, self.review)
        if attached:
            msg = (
                f"cannot rename {old!r} to {name!r}; it has settings attached ({attached}), "
                "and they may belong to the old column or the new one. Rename it in the "
                "source document"
            )
            raise ValueError(msg)
        self.renamed.append((element, old))
        self.review._rename_element(element, name)

    def _check_columns(self) -> None:
        """Refuse edits that leave a setting naming a column that is gone."""
        names = {self.review.field_name(f) for f in self.review.fields}
        for _, old in self.renamed:
            where = mention(self.review, old) if old not in names else None
            if where:
                msg = (
                    f"cannot rename {old!r}: {where} still names it; change that too, "
                    "or rename it in the source document"
                )
                raise ValueError(msg)
        ids = {str(f.get("id")) for f in self.review.fields}
        gone = {name for _, name in self.removed} | {str(e.get("id")) for e, _ in self.removed}
        for label, name in column_references(self.review):
            if name in gone - names - ids:
                msg = f"column {name!r} was removed but {label} still names it"
                raise ValueError(msg)

    # -- primary key and checks -------------------------------------------

    def _primary_key(self, value: Any) -> None:
        review = self.review
        if not unchanged(value, self.overview_cells["primary_key"].shown):
            listed = [] if is_empty(value) else [str(n) for n in LIST.read(value)]
            self._write_primary_key(listed)
        entry = review.primary_key_entry()
        names = review.key_names(entry) if entry else []
        for element, flag, where in self.flags:
            if flag != (review.field_name(element) in names):
                msg = (
                    f"{where}: the primary_key column only shows the key; change "
                    f"{SHEET_SETTINGS} primary_key instead"
                )
                raise ValueError(msg)

    def _write_primary_key(self, listed: list[str]) -> None:
        review = self.review
        if review.record is None:
            msg = "the module has no record to hold a primary key"
            raise ValueError(msg)
        entry = review.primary_key_entry()
        keys = review.record.get("keys") or []
        if not listed:
            keys = [k for k in keys if k is not entry]
            if keys:
                msg = (
                    f"{SHEET_SETTINGS} primary_key cannot be emptied: the next key would "
                    "become the primary key. Name the key you want"
                )
                raise ValueError(msg)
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
        problems = shape_problems(self.doc) - shape_problems(self.original)
        if problems:
            msg = f"the edits break the document: {'; '.join(sorted(problems))}"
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
    own_record = (review.record or {}).get("members") or []
    if any(
        points_at(written_in, reference, review.module.get("id"), element.get("id"))
        for written_in, reference in reference_objects(review.doc)
        if not _holds(own_record, reference)
    ):
        found.append("a key, candidate, or relationship that refers to it")
    return ", ".join(found) or None


def import_review(wb: Any) -> dict[str, Any]:
    """Apply the edited cells of a review workbook to the document it holds."""
    return _Import(wb).run()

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
import hashlib
import json
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from functools import partial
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
    TEXT_LIST,
    UNION,
    Kind,
    choice,
    delete_path,
    get_path,
    is_empty,
    keep_each,
    literal,
    plain,
    safe_text,
    set_path,
    unchanged,
)
from umf_transform.excel_schema import SCHEMA, document_problems

FORMAT_VERSION = "4"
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
_SOURCE_MODES = ("snapshot", "incremental", "merge")
_JOIN_TYPES = ("INNER", "LEFT", "RIGHT", "FULL", "CROSS")
_STRATEGIES = ("first_non_null", "latest", "highest_priority", "coalesce", "custom")
_NULLABILITY = ("required", "absent-allowed", "unspecified")

# Overview rows that are module-level settings: field, kind, path in ``umf.transform``.
MODULE_SETTINGS: tuple[tuple[str, Kind, tuple[str, ...]], ...] = (
    ("stage", choice(_STAGES), ("stage",)),
    ("role", choice(_STAGES), ("role",)),
    ("layer", choice(_STAGES), ("layer",)),
    ("module_table_name", TEXT, ("tableName",)),
    ("source_kind", choice(_KINDS), ("source", "kind")),
    ("source_mode", choice(_SOURCE_MODES), ("source", "mode")),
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
    ("survivorship_partition_by", TEXT_LIST, ("survivorship", "partitionBy")),
    ("survivorship_order_by", TEXT_LIST, ("survivorship", "orderBy")),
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
_LATER_OVERVIEW_FIELDS = frozenset(("role", "layer", "module_table_name", "source_mode"))

SHEET_HEADERS: dict[str, tuple[str, ...]] = {
    "Columns": (
        "name",
        "scalar_type",
        "nullability",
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

INSTRUCTIONS = (
    "Edit cells. A changed cell wins; an emptied cell removes the setting.",
    "Keep the row_ref column: it says which item a row is.",
    "Sort or filter with the buttons in a table header, or select whole rows. Sorting only "
    "some columns can put hidden settings on the wrong row. The import refuses a changed cell "
    "that holds what another changed row held; make such a swap in two passes.",
    "To add a row, leave row_ref empty. To remove one, delete the whole row. Do not do both "
    "on one sheet in one pass: import, then export again.",
    f"The primary key is on {SHEET_SETTINGS}.",
    "A name or id that is still used anywhere else cannot be renamed or removed here; "
    "change it in the document.",
    "Extra sheets are ignored. A copy of a review sheet is refused.",
)


# Sheets whose cells are members of one object: (header, kind, member).
_ROW_SETTINGS: dict[str, tuple[tuple[str, Kind, str], ...]] = {
    "Relationships": (
        ("column", TEXT, "column"),
        ("references_table", TEXT, "referencesTable"),
        ("references_column", TEXT, "referencesColumn"),
        ("cross_pipeline", BOOL, "crossPipeline"),
    ),
    "Joins": (
        ("table", TEXT, "table"),
        ("alias", TEXT, "alias"),
        ("join_type", choice(_JOIN_TYPES), "joinType"),
        ("on", TEXT, "on"),
    ),
    "Overrides": (
        ("name", TEXT, "name"),
        ("source_column", TEXT, "sourceColumn"),
        ("expression", TEXT, "expression"),
        ("cast_format", UNION, "castFormat"),
        ("fallback_formats", LIST, "fallbackFormats"),
    ),
    "Candidates": (
        ("source_ref", UNION, "sourceRef"),
        ("priority", INT, "priority"),
        ("condition", TEXT, "condition"),
    ),
    "Survivorship": (
        ("column", TEXT, "column"),
        ("sources", TEXT_LIST, "sources"),
        ("default", TEXT, "default"),
    ),
    "Keys": (("id", TEXT, "id"), ("name", TEXT, "name")),
    # For new rows; an existing expectation keeps its own spelling of the type.
    "Quality": (
        ("expectation_type", TEXT, "expectationType"),
        ("id", TEXT, "id"),
        ("kwargs", OBJECT, "kwargs"),
        ("description", TEXT, "description"),
        ("stage", choice(_QUALITY_STAGES), "stage"),
        ("severity", choice(_SEVERITIES), "severity"),
    ),
}
# Members a foreign key may also spell with underscores, as their headers do.
_UNDERSCORE_MEMBERS = ("references_table", "references_column")
# The cells a new row needs; the same cells cannot be emptied.
_REQUIRED: dict[str, tuple[str, ...]] = {
    "Relationships": ("column", "references_table", "references_column"),
    "Joins": ("table",),
    "Overrides": ("name",),
    "Candidates": ("column", "source_ref"),
    "Survivorship": ("column",),
    "Keys": ("fields",),
    "Quality": ("expectation_type",),
}
# Members whose text is a vocabulary word or a free label, never a reference to a name.
_NOT_REFERENCES = frozenset((
    "umf",
    "version",
    "kind",
    "scalarType",
    "cardinality",
    "nullability",
    "stage",
    "role",
    "layer",
    "severity",
    "mode",
    "joinType",
    "strategy",
    "failurePolicy",
    "namespace",
    "tableName",
))


class _Remove:
    """Marks an emptied cell: the member is to be removed."""


REMOVE = _Remove()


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
    value = get_path(node, path)

    def write(new: Any) -> None:
        if new is REMOVE:
            if required and value is not None:
                _refuse_empty(new)
            delete_path(node, path)
        else:
            set_path(node, path, new)

    return Cell(kind.show(default if value is None else value), kind, write)


def _row_cells(title: str, item: dict[str, Any]) -> dict[str, Cell]:
    cells = {}
    for header, kind, key in _ROW_SETTINGS[title]:
        key = header if header in _UNDERSCORE_MEMBERS and header in item else key
        cells[header] = _member(item, (key,), kind, required=header in _REQUIRED.get(title, ()))
    return cells


@dataclass
class ListRef:
    """A list somewhere in the document, created on demand."""

    node: dict[str, Any]
    path: tuple[str, ...]

    @property
    def key(self) -> tuple[int, tuple[str, ...]]:
        return id(self.node), self.path

    def items(self) -> list[Any]:
        value = get_path(self.node, self.path)
        return value if isinstance(value, list) else []

    def replace(self, items: list[Any]) -> None:
        if items:
            set_path(self.node, self.path, items)
        elif self.items():
            delete_path(self.node, self.path)


@dataclass
class Row:
    ref: str
    cells: dict[str, Cell]
    item: Any
    owner: ListRef


def _name(element: Mapping[str, Any]) -> str:
    return str(element.get("name") or element.get("id"))


def _candidate_list(element: dict[str, Any]) -> ListRef:
    return ListRef(element, (*_TX_PATH, "derivation", "candidates"))


def _no_cross_pipeline(_: Any) -> None:
    msg = "cross_pipeline applies to foreign keys, not to this core relationship"
    raise ValueError(msg)


def _kwargs_cell(item: dict[str, Any], column: str | None) -> Cell:
    shown = dict(item.get("kwargs") or {})
    if column is not None:
        shown.setdefault("column", column)

    def write(value: Any) -> None:
        if value is REMOVE:
            item.pop("kwargs", None)
            return
        # The export added the column of a column-level expectation; do not keep it.
        if column is not None and "column" not in (item.get("kwargs") or {}):
            if value.get("column") == column:
                value = {k: v for k, v in value.items() if k != "column"}
        item["kwargs"] = value

    visible = shown or "kwargs" in item
    text = safe_text(json.dumps(shown, ensure_ascii=False)) if visible else None
    return Cell(text, OBJECT, write)


def _scalar_type(element: Mapping[str, Any]) -> str:
    return str(element.get("scalarType") or "string").lower()


def _range_cell(element: dict[str, Any], bound: str) -> Cell:
    path = ("facets", "range", bound)
    old = get_path(element, path)
    shown = None
    if old is not None:
        value = plain(old)
        shown = safe_text(
            json.dumps(value) if isinstance(value, bool | dict | list) else str(value)
        )

    def write(cell: Any) -> None:
        if cell is REMOVE:
            delete_path(element, path)
        else:
            set_path(element, path, literal(cell, _scalar_type(element), old))

    return Cell(shown, Kind(str, lambda cell: cell), write)


def _allowed_cell(element: dict[str, Any]) -> Cell:
    old = element.get("allowedValues")
    entries = [(plain(v), v) for v in old] if isinstance(old, list) else None
    shown = None
    if entries is not None:
        shown = safe_text(json.dumps([value for value, _ in entries], ensure_ascii=False))

    def new_entry(item: Any) -> Any:
        if isinstance(item, dict):
            return item
        text = item if isinstance(item, str | bool) else repr(item)
        return literal(text, _scalar_type(element), None)

    def write(value: Any) -> None:
        if value is REMOVE:
            element.pop("allowedValues", None)
        else:
            element["allowedValues"] = keep_each(entries or [], value, new_entry)

    return Cell(shown, LIST, write)


def _walk_objects(node: Any) -> Iterator[dict[str, Any]]:
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from _walk_objects(value)
    elif isinstance(node, list):
        for value in node:
            yield from _walk_objects(value)


def _property_names(node: Any) -> Iterator[str]:
    for found in _walk_objects(node):
        yield from found.get("properties", {})


# Member names of UMF and the transform schema; any other key may be a name.
_MEMBER_NAMES = frozenset(_property_names(SCHEMA)) | {
    "umf",
    "id",
    "name",
    "kind",
    "type",
    "modules",
    "elements",
    "members",
    "keys",
    "fields",
    "description",
    "extensions",
    "vocabularies",
    _TX,
    _DQ,
}


def _texts(node: Any, path: str, bindings: set[tuple[int, str]]) -> Iterator[tuple[str, str]]:
    """Every string that could use a name, as ``(where, text)``, leaving out ``bindings``."""
    if isinstance(node, str):
        yield path, node
    elif isinstance(node, list):
        for item in node:
            yield from _texts(item, f"{path}[]", bindings)
    elif isinstance(node, dict):
        for key, value in node.items():
            if key not in _MEMBER_NAMES:
                yield path, str(key)
            if key not in _NOT_REFERENCES and (id(node), key) not in bindings:
                yield from _texts(value, f"{path}.{key}" if path else str(key), bindings)


class Review:
    """The editable views of one module of a document. Writing a cell changes ``doc``."""

    def __init__(self, doc: dict[str, Any], module_id: str) -> None:
        self.doc = doc
        self.module = next(m for m in doc["modules"] if m.get("id") == module_id)
        elements = [e for e in self.module.get("elements") or [] if isinstance(e, dict)]
        self.record = next((e for e in elements if e.get("kind") == "record"), None)
        by_id = {str(e["id"]): e for e in elements if e.get("id")}
        members = (self.record or {}).get("members") or []
        fields = [by_id.get(str(m.get("element"))) for m in members if self._is_local(m)]
        self.fields = [f for f in fields if f is not None and f.get("kind") == "field"]
        if not self.fields:
            self.fields = [e for e in elements if e.get("kind") == "field"]
        self.layers = [n for n in (doc, self.module, self.record) if n is not None]
        # Names and ids the edits gave up, as ``(word, what happened)``.
        self.gone: list[tuple[str, str]] = []

    # -- helpers ---------------------------------------------------------

    def _is_local(self, reference: Any) -> bool:
        """True for a reference into this module."""
        if not isinstance(reference, Mapping):
            return False
        return reference.get("module", self.module["id"]) == self.module["id"]

    def holder(self, key: str) -> dict[str, Any]:
        """The layer whose ``umf.transform`` setting ``key`` is in effect."""
        for node in reversed(self.layers):
            ext = get_path(node, _TX_PATH)
            if isinstance(ext, Mapping) and key in ext:
                return node
        return self.module

    def list_of(self, key: str, *rest: str) -> ListRef:
        return ListRef(self.holder(key), (*_TX_PATH, key, *rest))

    def field_named(self, name: str) -> dict[str, Any]:
        for element in self.fields:
            if _name(element) == name:
                return element
        msg = f"unknown column {name!r}"
        raise ValueError(msg)

    def table_name(self) -> str:
        ext: dict[str, Any] = {}
        for node in self.layers:
            ext.update(get_path(node, _TX_PATH) or {})
        return str(
            get_path(ext, ("output", "tableName"))
            or ext.get("tableName")
            or _name(self.record or self.module).lower()
        )

    def primary_key_entry(self) -> dict[str, Any] | None:
        keys = [k for k in (self.record or {}).get("keys") or [] if isinstance(k, dict)]
        return next((k for k in keys if k.get("primary")), keys[0] if keys else None)

    def _key_names(self, key: Mapping[str, Any]) -> list[str]:
        by_id = {str(f.get("id")): f for f in self.fields}
        refs = key.get("fields") or []
        ids = [str(r.get("element")) if isinstance(r, Mapping) else str(r) for r in refs]
        return [_name(by_id[i]) if i in by_id else i for i in ids]

    def key_refs(self, names: list[Any], old: Mapping[str, Any]) -> list[Any]:
        if not all(isinstance(name, str) for name in names):
            msg = "a key is a list of column names"
            raise ValueError(msg)
        kept = list(zip(self._key_names(old), old.get("fields") or [], strict=False))
        return keep_each(
            kept,
            names,
            lambda name: {"module": self.module["id"], "element": self.field_named(name)["id"]},
        )

    def _bindings(self) -> set[tuple[int, str]]:
        """This module's definitions and resolved references, as ``(object id, member)``.

        They say what exists now, so none of them is a use of a name that is gone.
        """
        elements = [e for e in self.module.get("elements") or [] if isinstance(e, dict)]
        ids = {str(e.get("id")) for e in elements}
        found = {(id(self.module), "id")}
        found |= {(id(e), member) for e in elements for member in ("id", "name")}
        for reference in self._own_references():
            if self._is_local(reference) and str(reference.get("element")) in ids:
                found |= {(id(reference), "element"), (id(reference), "module")}
        return found

    def refuse_still_named(self) -> None:
        """Refuse a rename or removal while the old word is used anywhere else."""
        if not self.gone:
            return
        searched = {k: v for k, v in self.doc.items() if k != "id"}
        texts = list(_texts(searched, "", self._bindings()))
        for word, what in self.gone:
            pattern = re.compile(rf"(?<!\w){re.escape(word)}(?!\w)")
            where = next((path for path, text in texts if pattern.search(text)), None)
            if where:
                msg = (
                    f"{what} {word!r}: {where} still names it; change that too, "
                    "or make this change in the document"
                )
                raise ValueError(msg)

    # -- Overview --------------------------------------------------------

    def overview(self) -> dict[str, Cell]:
        module = self.module
        record = _name(self.record or module)
        primary = self.primary_key_entry()
        cells = {
            "document_id": Cell(TEXT.show(self.doc.get("id")), TEXT, self._set_document_id),
            "module_id": Cell(TEXT.show(module.get("id")), TEXT, self._set_module_id),
            "namespace": _member(module, ("namespace",), TEXT),
            "record_name": Cell(TEXT.show(record), TEXT, self._set_record_name),
            "table_name": _member(
                self.holder("output"), (*_TX_PATH, "output", "tableName"), TEXT, self.table_name()
            ),
            "primary_key": Cell(
                LIST.show(self._key_names(primary) if primary else None),
                LIST,
                self._set_primary_key,
            ),
        }
        staged = any(get_path(self.holder(k), (*_TX_PATH, k)) for k in ("stage", "role", "layer"))
        for name, kind, path in MODULE_SETTINGS:
            default = "ingested" if name == "stage" and not staged else None
            cells[name] = _member(self.holder(path[0]), (*_TX_PATH, *path), kind, default)
        return cells

    def _set_document_id(self, value: Any) -> None:
        _refuse_empty(value)
        self.doc["id"] = value

    def _own_references(self) -> list[dict[str, Any]]:
        """The record's members and key fields: what a rename may rewrite."""
        record = self.record or {}
        lists = [
            record.get("members"),
            *(k.get("fields") for k in record.get("keys") or [] if isinstance(k, dict)),
        ]
        return [ref for refs in lists for ref in refs or [] if isinstance(ref, dict)]

    def _set_module_id(self, value: Any) -> None:
        _refuse_empty(value)
        if any(m.get("id") == value for m in self.doc["modules"]):
            msg = f"there is already a module {value!r}"
            raise ValueError(msg)
        old = self.module["id"]
        for reference in self._own_references():
            if reference.get("module") == old:
                reference["module"] = value
        self.module["id"] = value
        self.gone.append((old, "cannot rename module"))

    def _set_record_name(self, value: Any) -> None:
        _refuse_empty(value)
        if self.record is None:
            msg = "there is no record to rename"
            raise ValueError(msg)
        self.rename(self.record, value)

    def rename(self, element: dict[str, Any], name: Any) -> None:
        """Rename an element; its id follows when it was the same as its name."""
        if name is REMOVE:
            msg = "a column needs a name"
            raise ValueError(msg)
        old, old_id = _name(element), element.get("id")
        self.gone.append((old, "cannot rename"))
        element["name"] = name
        if old_id != old:
            return
        if any(e.get("id") == name for e in self.module.get("elements") or [] if e is not element):
            msg = f"{name!r} is already the id of another element"
            raise ValueError(msg)
        element["id"] = name
        for reference in self._own_references():
            if self._is_local(reference) and reference.get("element") == old_id:
                reference["element"] = name

    def _set_primary_key(self, value: Any) -> None:
        if self.record is None:
            msg = "the module has no record to hold a primary key"
            raise ValueError(msg)
        entry = self.primary_key_entry()
        keys = self.record.get("keys") or []
        if value is REMOVE:
            keys = [k for k in keys if k is not entry]
            if keys:
                msg = (
                    "primary_key cannot be emptied: the next key would become the primary "
                    "key. Name the key you want"
                )
                raise ValueError(msg)
        elif entry is not None:
            entry["fields"] = self.key_refs(value, entry)
        else:
            name = f"pk_{self.table_name()}"
            fields = self.key_refs(value, {})
            keys = [*keys, {"id": name, "name": name, "primary": True, "fields": fields}]
        if keys:
            self.record["keys"] = keys
        else:
            self.record.pop("keys", None)

    # -- rows ------------------------------------------------------------

    def column_cells(self, element: dict[str, Any]) -> dict[str, Cell]:
        cells = {
            "name": Cell(TEXT.show(_name(element)), TEXT, partial(self.rename, element)),
            "scalar_type": _member(element, ("scalarType",), TEXT, "string", required=True),
            "nullability": _member(
                element, ("nullability",), choice(_NULLABILITY), "absent-allowed", required=True
            ),
            "allowed_values": _allowed_cell(element),
            "range_min": _range_cell(element, "min"),
            "range_max": _range_cell(element, "max"),
        }
        for header, kind, path in COLUMN_SETTINGS:
            cells[header] = _member(element, path, kind)
        return cells

    def column_list(self) -> ListRef:
        """The list whose order is the order of the columns."""
        members = (self.record or {}).get("members") or []
        listed = {str(m.get("element")) for m in members if self._is_local(m)}
        if listed and all(str(f.get("id")) in listed for f in self.fields):
            return ListRef(self.record, ("members",))  # type: ignore[arg-type]
        return ListRef(self.module, ("elements",))

    def _columns(self) -> list[Row]:
        owner = self.column_list()
        items: list[Any] = self.fields
        if owner.path == ("members",):
            by_id = {str(m.get("element")): m for m in owner.items() if self._is_local(m)}
            items = [by_id[str(f["id"])] for f in self.fields]
        return [
            Row(f"col{n}", self.column_cells(element), item, owner)
            for n, (element, item) in enumerate(zip(self.fields, items, strict=True), start=1)
        ]

    def _quality(self) -> list[Row]:
        rows: list[Row] = []
        table = self.table_name()
        for node in [*self.layers, *self.fields]:
            column = _name(node) if node.get("kind") == "field" else None
            owner = ListRef(node, ("extensions", _DQ, "expectations"))
            stage = get_path(node, ("extensions", _DQ, "stage")) or "ingested"
            for item in owner.items():
                if not isinstance(item, dict):
                    continue
                keys = ("expectationType", "type", "expectation_type")
                type_key = next((k for k in keys if isinstance(item.get(k), str) and item[k]), None)
                if type_key is None:
                    continue
                shown_id = item.get("id") or f"{table}-exp-{len(rows) + 1:03d}"
                cells = {
                    "id": _member(item, ("id",), TEXT, shown_id),
                    "expectation_type": _member(item, (type_key,), TEXT, required=True),
                    "stage": _member(item, ("stage",), choice(_QUALITY_STAGES), stage),
                    "severity": _member(item, ("severity",), choice(_SEVERITIES), "error"),
                    "kwargs": _kwargs_cell(item, column),
                    "description": _member(item, ("description",), TEXT),
                }
                rows.append(Row(f"q{len(rows) + 1}", cells, item, owner))
        return rows

    def _listed(self, title: str, prefix: str, owners: list[ListRef]) -> list[Row]:
        pairs = [(o, item) for o in owners for item in o.items() if isinstance(item, dict)]
        return [
            Row(f"{prefix}{n}", _row_cells(title, item), item, owner)
            for n, (owner, item) in enumerate(pairs, start=1)
        ]

    def _relationships(self) -> list[Row]:
        nodes = [n for n in (self.module, self.record) if n is not None]
        rows = self._listed(
            "Relationships", "fk", [ListRef(n, (*_TX_PATH, "foreignKeys")) for n in nodes]
        )
        record_ids = {self.record.get("id"), self.record.get("name")} if self.record else set()
        owner = ListRef(self.module, ("relationships",))
        number = 0
        for item in owner.items():
            sources, targets = get_path(item, ("source",)), get_path(item, ("target",))
            if not sources or not targets:
                continue
            source, target = sources[0], targets[0]
            if record_ids and source.get("element") not in record_ids:
                continue
            via_ext = "field" not in source and get_path(item, (*_TX_PATH, "sourceField"))
            column_cell = (
                _member(item, (*_TX_PATH, "sourceField"), TEXT, required=True)
                if via_ext
                else _member(source, ("field",), TEXT, required=True)
            )
            table = "table" if "table" in target else "element"
            cells = {
                "column": column_cell,
                "references_table": _member(target, (table,), TEXT, required=True),
                "references_column": _member(
                    target, ("field",), TEXT, column_cell.shown, required=True
                ),
                "cross_pipeline": Cell(None, BOOL, _no_cross_pipeline),
            }
            number += 1
            rows.append(Row(f"rel{number}", cells, item, owner))
        return rows

    def _candidates(self) -> list[Row]:
        rows = self._listed("Candidates", "c", [_candidate_list(f) for f in self.fields])
        for row in rows:
            shown = TEXT.show(_name(row.owner.node))
            row.cells["column"] = Cell(shown, TEXT, partial(self._move_candidate, row))
        return rows

    def _move_candidate(self, row: Row, value: Any) -> None:
        _refuse_empty(value)
        row.owner = _candidate_list(self.field_named(value))

    def _keys(self) -> list[Row]:
        if self.record is None:
            return []
        primary = self.primary_key_entry()
        owner = ListRef(self.record, ("keys",))
        rows = [r for r in self._listed("Keys", "k", [owner]) if r.item is not primary]
        for number, row in enumerate(rows, start=1):

            def write(value: Any, item: dict[str, Any] = row.item) -> None:
                _refuse_empty(value)
                item["fields"] = self.key_refs(value, item)

            row.ref = f"k{number}"
            row.cells["fields"] = Cell(LIST.show(self._key_names(row.item)), LIST, write)
        return rows

    def tables(self) -> dict[str, list[Row]]:
        return {
            "Columns": self._columns(),
            "Quality": self._quality(),
            "Relationships": self._relationships(),
            "Joins": self._listed("Joins", "j", [self.list_of("joins")]),
            "Overrides": self._listed("Overrides", "o", [self.list_of("columns")]),
            "Candidates": self._candidates(),
            "Survivorship": self._listed(
                "Survivorship", "s", [self.list_of("survivorship", "rules")]
            ),
            "Keys": self._keys(),
        }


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


def _refuse_reordered(title: str, cells: list[tuple[str, Any, Any]]) -> None:
    """Refuse changed cells holding what other changed rows of their column held.

    ``cells`` is ``(header, shown, value)`` for every cell of one sheet. Such a
    swap is what sorting without ``row_ref`` leaves, and the settings that have no
    cell would then belong to the wrong rows.
    """
    changed: dict[str, list[tuple[Any, Any]]] = {}
    for header, shown, value in cells:
        if not unchanged(value, shown):
            changed.setdefault(header, []).append((shown, value))
    for header, pairs in changed.items():
        for index, (_, value) in enumerate(pairs):
            others = pairs[:index] + pairs[index + 1 :]
            if any(not is_empty(shown) and unchanged(value, shown) for shown, _ in others):
                msg = (
                    f"{title}, {header}: changed cells hold what other rows held, so they look "
                    f"reordered without {REF_COLUMN}. Move whole rows, make a swap in two "
                    "passes, or change the document"
                )
                raise ValueError(msg)


def _arrange(old: list[Any], desired: list[Any], shown: set[int]) -> list[Any]:
    """``desired`` in sheet order, with the items no sheet shows kept where they were."""
    result = list(desired)
    anchor = -1
    for item in old:
        found = next((i for i, x in enumerate(result) if x is item), None)
        if found is not None:
            anchor = max(anchor, found)
        elif id(item) not in shown:
            anchor += 1
            result.insert(anchor, item)
    return result


class _Import:
    def __init__(self, wb: Any) -> None:
        self.wb = wb
        self.original, self.module_id = _read_original(wb)
        _refuse_copied_sheets(wb)
        self.doc = copy.deepcopy(self.original)
        self.review = Review(self.doc, self.module_id)
        self.tables = self.review.tables()
        self.overview_cells = self.review.overview()
        self.column_owner = self.review.column_list()
        # The element of each Columns row, and the elements whose row is gone.
        refs = (row.ref for row in self.tables["Columns"])
        self.elements = dict(zip(refs, self.review.fields, strict=True))
        self.removed: list[dict[str, Any]] = []

    def run(self) -> dict[str, Any]:
        overview = self._read_overview()
        matched = {title: self._match(title, rows) for title, rows in self.tables.items()}
        _refuse_reordered(
            SHEET_SETTINGS,
            [("value", cell.shown, overview[f]) for f, cell in self.overview_cells.items()],
        )
        for title, found in matched.items():
            _refuse_reordered(
                title,
                [
                    (header, cell.shown, values[header])
                    for _, values, row in found
                    if row is not None
                    for header, cell in row.cells.items()
                ],
            )
        # Columns come first, so the other sheets see them under their new names.
        claimed = {row.ref for _, _, row in matched["Columns"] if row is not None}
        self.removed = [e for ref, e in self.elements.items() if ref not in claimed]
        self._table("Columns", matched.pop("Columns"))
        self._finish_columns()
        for title, found in matched.items():
            self._table(title, found)
        for field, cell in self.overview_cells.items():
            _apply(cell, overview[field], f"{SHEET_SETTINGS}, {field}")
        self.review.refuse_still_named()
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
        for field in _LATER_OVERVIEW_FIELDS - values.keys():
            values[field] = self.overview_cells[field].shown
        missing = [f for f in OVERVIEW_FIELDS if f not in values]
        if missing:
            msg = (
                f"{SHEET_SETTINGS} is missing the row(s) {', '.join(missing)}; "
                "empty a value to remove a setting, but keep its row"
            )
            raise ValueError(msg)
        return values

    def _match(self, title: str, rows: list[Row]) -> list[tuple[int, dict[str, Any], Row | None]]:
        """Pair each sheet row with the original row it came from, never guessing."""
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
            seen.add(ref)
            matched.append((number, values, by_ref.get(ref)))
        missing = len(by_ref.keys() - seen)
        unclaimed = next((number for number, _, row in matched if row is None), None)
        if missing and unclaimed:
            msg = (
                f"{title} row {unclaimed}: this row has no {REF_COLUMN} while {missing} "
                "original row(s) are missing, so it may be a new row or an edited one. "
                f"Restore the {REF_COLUMN}, or remove and add in two passes"
            )
            raise ValueError(msg)
        return matched

    def _table(self, title: str, matched: list[tuple[int, dict[str, Any], Row | None]]) -> None:
        """Apply one sheet: edit, add and remove items, and put them in sheet order."""
        rows = self.tables[title]
        before = [row.owner for row in rows]
        kept: list[tuple[ListRef, Any]] = []
        for number, values, row in matched:
            where = f"{title} row {number}"
            if row is None:
                try:
                    kept.append(self._add_row(title, values, where))
                except ValueError as exc:
                    msg = str(exc) if str(exc).startswith(where) else f"{where}: {exc}"
                    raise ValueError(msg) from exc
                continue
            if title != "Columns" and any(row.owner.node is e for e in self.removed):
                msg = f"{where}: its column was removed from Columns; remove this row too"
                raise ValueError(msg)
            for header, cell in row.cells.items():
                _apply(cell, values[header], f"{where}, {header}")
            kept.append((row.owner, row.item))
        shown = {id(row.item) for row in rows}
        owners = {o.key: o for o in [*before, *(owner for owner, _ in kept)]}
        for key, owner in owners.items():
            desired = [item for o, item in kept if o.key == key]
            owner.replace(_arrange(owner.items(), desired, shown))

    def _finish_columns(self) -> None:
        review = self.review
        names = [_name(f) for f in review.fields if not any(f is e for e in self.removed)]
        twice = next((n for n in names if names.count(n) > 1), None)
        if twice is not None:
            msg = f"Columns: the column name {twice!r} is used twice"
            raise ValueError(msg)
        for element in self.removed:
            words = dict.fromkeys((_name(element), str(element.get("id"))))
            review.gone += [(word, "removed column") for word in words]
            ListRef(review.module, ("elements",)).replace([
                e for e in review.module.get("elements") or [] if e is not element
            ])
            if review.record is not None and review.record.get("members"):
                review.record["members"] = [
                    m
                    for m in review.record["members"]
                    if not (review._is_local(m) and m.get("element") == element.get("id"))
                ]
        review.fields = [f for f in review.fields if not any(f is e for e in self.removed)]

    def _add_row(self, title: str, values: dict[str, Any], where: str) -> tuple[ListRef, Any]:
        required = _REQUIRED.get(title, ("name",))
        empty = [h for h in required if is_empty(values[h])]
        if empty:
            msg = f"{where}: a {'column' if title == 'Columns' else 'new row'} needs "
            raise ValueError(msg + ("a name" if title == "Columns" else ", ".join(empty)))
        if title == "Columns":
            return self._add_column(values, where)
        item: dict[str, Any] = {}
        for header, cell in _row_cells(title, item).items():
            _apply(cell, values[header], f"{where}, {header}")
        owner = self._new_row_owner(title, values, item)
        owner.replace([*owner.items(), item])
        return owner, item

    def _new_row_owner(self, title: str, values: dict[str, Any], item: dict[str, Any]) -> ListRef:
        """Finish a new item and say which list it joins."""
        review = self.review
        if title == "Candidates":
            return _candidate_list(review.field_named(str(values["column"])))
        if title == "Quality":
            for member, default in (("kwargs", {}), ("stage", "ingested"), ("severity", "error")):
                item.setdefault(member, default)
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
        table, number = self.review.table_name(), 1
        while f"{table}-exp-{number:03d}" in used:
            number += 1
        return f"{table}-exp-{number:03d}"

    def _add_column(self, values: dict[str, Any], where: str) -> tuple[ListRef, Any]:
        review = self.review
        module = review.module
        name = TEXT.read(values["name"])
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
            if header != "name" and not is_empty(values[header]):
                _apply(cell, values[header], f"{where}, {header}")
        module.setdefault("elements", []).append(element)
        review.fields.append(element)
        if self.column_owner.path != ("members",):
            return self.column_owner, element
        return self.column_owner, {"module": module["id"], "element": name}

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
        problems = document_problems(self.doc) - document_problems(self.original)
        if problems:
            msg = f"the edits break the document: {'; '.join(sorted(problems))}"
            raise ValueError(msg)
        try:
            parse_transform_document(self.original, module_id=self.module_id)
        except (ValueError, TypeError, KeyError):
            return  # The original was already unreadable; nothing to compare with.
        try:
            parse_transform_document(self.doc, module_id=self.review.module["id"])
        except (TypeError, KeyError) as exc:
            msg = f"the edited document cannot be read: {exc}"
            raise ValueError(msg) from exc


def import_review(wb: Any) -> dict[str, Any]:
    """Apply the edited cells of a review workbook to the document it holds."""
    return _Import(wb).run()

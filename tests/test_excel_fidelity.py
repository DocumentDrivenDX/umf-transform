# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""The Excel review keeps every setting: unchanged in, unchanged out; one edit, one change.

The list of settings comes from the released ``umf.transform`` schema, so a new
setting fails these tests until the fixture uses it and a cell edits it.
"""

from __future__ import annotations

import copy
import datetime as dt
import json
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator
from test_adapter_joins import _summary_doc
from test_backbone_duckdb import _customer_order_summary_doc
from test_compile_e2e import _customers_doc, _orders_doc
from test_conformance import _commerce_summary_doc
from test_excel_roundtrip import _orders_umf_document
from test_ir_and_facts import _keyed_line_items_doc
from test_legacy_migration_and_samples import (
    _DOMAIN_TYPES,
    _legacy_commerce_shipment,
    _legacy_gold_shipment_summary,
    _legacy_with_domain_types,
)

from umf_transform.adapter import parse_transform_document
from umf_transform.excel import REQUIRED_SHEETS, export_umf_to_workbook, import_workbook_to_umf
from umf_transform.legacy_tablespec import convert_legacy_tablespec

openpyxl = pytest.importorskip("openpyxl")

SCHEMA = json.loads(
    (
        Path(__file__).parents[1] / "packages/umf-transform/src/umf_transform/transform.schema.json"
    ).read_text(encoding="utf-8")
)
Doc = dict[str, Any]


# -- the settings, from the schema ---------------------------------------


def _paths(node: Doc, prefix: str) -> set[str]:
    """Every member path the schema names below ``prefix``."""
    if "$ref" in node:
        return _paths(SCHEMA["$defs"][node["$ref"].rsplit("/", 1)[1]], prefix)
    found: set[str] = set()
    for branch in node.get("oneOf", []):
        found |= _paths(branch, prefix)
    for name, child in node.get("properties", {}).items():
        found |= {f"{prefix}.{name}"} | _paths(child, f"{prefix}.{name}")
    if "items" in node:
        found |= _paths(node["items"], f"{prefix}[]")
    return found


SETTING_PATHS = sorted(
    _paths(SCHEMA["$defs"]["moduleTransform"], "module")
    | _paths(SCHEMA["$defs"]["elementTransform"], "element")
)


# -- one document that uses all of them ----------------------------------

_CAST = {
    "pattern": "yyyy-MM-dd",
    "dialect": "spark",
    "version": "3",
    "locale": "en-US",
    "timezone": "UTC",
    "failurePolicy": "reject",
}


def _field(name: str, scalar_type: str = "string", **members: Any) -> Doc:
    return {
        "id": name,
        "name": name,
        "kind": "field",
        "scalarType": scalar_type,
        "cardinality": "one",
        "nullability": "absent-allowed",
        "extensions": {},
        **members,
    }


def _ref(element: str, module: str = "orders") -> Doc:
    return {"module": module, "element": element}


def every_setting_document() -> Doc:
    fields = [
        _field("order_id", nullability="required", description="Order number", x_owner="sales"),
        _field("customer_id", nullability="required"),
        _field(
            "ordered_on",
            "date",
            facets={"range": {"min": {"date": "2024-01-01"}, "minInclusive": True}},
            extensions={
                "umf.transform": {
                    "castFormat": copy.deepcopy(_CAST),
                    "fallbackFormats": [copy.deepcopy(_CAST), "MM/dd/yyyy"],
                    "sourceColumn": "order_date",
                    "expression": "order_date",
                    "x_hint": {"kept": [1, 2.5, None, True]},
                }
            },
        ),
        _field(
            "status",
            allowedValues=[{"string": "00123"}, {"string": "=open"}, {"string": "true"}],
            extensions={
                "umf.quality": {
                    "contextualNullability": {"ingested": True, "curated": False},
                    "expectations": [
                        {"expectationType": "expect_column_values_to_not_be_null", "x_note": "a"}
                    ],
                    "pattern": "^[a-z]+$",
                },
                "umf.other": {"anything": {"nested": []}},
            },
        ),
        _field(
            "amount",
            "decimal",
            facets={
                "precision": 12,
                "scale": 2,
                "range": {"min": {"decimalToken": "0.10"}, "max": {"decimalToken": "99999.99"}},
            },
        ),
        _field("code", facets={"length": {"max": 8, "min": 1}}),
        _field(
            "contact",
            extensions={
                "umf.transform": {
                    "derivation": {
                        "expression": "COALESCE(c.email, o.email)",
                        "candidates": [
                            {
                                "sourceRef": _ref("email", "customers"),
                                "priority": 1,
                                "condition": "c.active",
                                "x_why": "verified",
                            },
                            {"sourceRef": "orders_raw.email", "priority": 2},
                        ],
                        "joinVia": "customer_id",
                        "survivorship": {
                            "strategy": "highest_priority",
                            "orderBy": "updated_at",
                            "priorityOrder": ["customers", "orders_raw"],
                        },
                    }
                }
            },
        ),
    ]
    record = {
        "id": "Orders",
        "name": "Orders",
        "kind": "record",
        "members": [_ref(f["id"]) for f in fields],
        "keys": [
            {"id": "pk_orders", "name": "pk_orders", "primary": True, "fields": [_ref("order_id")]},
            {"id": "uk_code", "name": "uk_code", "fields": [_ref("code")], "x_index": True},
        ],
        "extensions": {},
    }
    transform = {
        "stage": "curated",
        "role": "curated",
        "layer": "curated",
        "tableName": "orders",
        "source": {
            "kind": "delimited",
            "mode": "incremental",
            "location": "s3://example-bucket/orders/",
            "pattern": "orders_*.csv",
            "secretReference": {
                "provider": "vault",
                "scope": "commerce",
                "key": "orders-reader",
                "reference": "vault://commerce/orders-reader",
            },
            "delimiter": "\t",
            "header": True,
            "encoding": "utf-8",
            "projection": ["order_id", {"name": "amount", "as": "total"}],
            "relation": "raw_orders",
            "orderBy": ["_load_ts"],
            "external": False,
        },
        "ingestion": {
            "mode": "merge",
            "keyFields": ["order_id", _ref("customer_id")],
            "exclusionRules": ["status = 'void'", {"rule": "test_orders"}],
            "postUpsertRules": [{"rule": "recount"}],
            "partitionBy": ["ordered_on"],
            "orderBy": ["_load_ts"],
        },
        "dependencies": [
            "customers",
            {"module": "customers", "element": "Customers", "role": "lookup"},
        ],
        "output": {"format": "delta", "tableName": "orders", "schemaName": "curated"},
        "nodeId": "gold_orders",
        "baseTable": "raw_orders_view",
        "baseAlias": "o",
        "joins": [
            {
                "table": "customers",
                "alias": "c",
                "joinType": "LEFT",
                "on": "o.customer_id = c.customer_id",
                "x_cardinality": "n:1",
            },
            {"table": "calendar", "joinType": "CROSS"},
        ],
        "where": "o.amount > 0",
        "groupBy": ["o.order_id", "o.customer_id"],
        "columns": [
            {
                "name": "amount",
                "sourceColumn": "gross",
                "expression": "SUM(o.gross)",
                "castFormat": copy.deepcopy(_CAST),
                "fallbackFormats": ["#", copy.deepcopy(_CAST)],
            }
        ],
        "materialization": "table",
        "foreignKeys": [
            {
                "column": "customer_id",
                "referencesTable": "customers",
                "referencesColumn": "customer_id",
                "crossPipeline": True,
            }
        ],
        "legacyTableSpec": {
            "domainTypes": {"code": "order_code"},
            "domainTypeDefinitions": {"order_code": {"description": "Order code"}},
        },
        "survivorship": {
            "strategy": "coalesce",
            "partitionBy": ["order_id"],
            "orderBy": ["ordered_on"],
            "rules": [{"column": "status", "sources": ["o.status"], "default": "open"}],
        },
        "x_owner": {"team": "commerce", "tags": []},
    }
    return {
        "umf": "0.10.0",
        "id": "urn:example:commerce:every-setting",
        "vocabularies": {
            "umf.transform": {"version": "0.2.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": "orders",
                "namespace": "urn:example:commerce:orders:",
                "description": "",
                "elements": [*fields, record],
                "relationships": [
                    {
                        "id": "placed_by",
                        "source": [{"element": "Orders", "field": "customer_id"}],
                        "target": [{"element": "Customers", "field": "customer_id"}],
                    }
                ],
                "extensions": {
                    "umf.transform": transform,
                    "umf.quality": {
                        "rowCountBetween": {"min": 1},
                        "expectations": [
                            {
                                "id": "orders-rows",
                                "type": "expect_table_row_count_to_be_between",
                                "kwargs": {"min_value": 1},
                                "severity": "warning",
                            },
                            {
                                "id": "amount-positive",
                                "expectationType": "expect_column_values_to_be_between",
                                "kwargs": {"column": "amount", "min_value": 0},
                                "x_ticket": 7,
                            },
                        ],
                    },
                },
            },
            {"id": "shipping", "elements": [_field("carrier")], "x_other": "module"},
        ],
        "x_custom": {"unicode": "café 🚚", "empty": {}, "null": None, "big": 2**70},
    }


# -- workbook helpers ----------------------------------------------------


def _export(tmp_path: Path, doc: Doc) -> Path:
    return export_umf_to_workbook(doc, tmp_path / "review.xlsx")


def _change(path: Path, edit: Callable[[Any], None]) -> Path:
    wb = openpyxl.load_workbook(path)
    edit(wb)
    wb.save(path)
    return path


def _headers(ws: Any) -> list[str]:
    return [c.value for c in ws[1]]


def _row(ws: Any, key: str | None) -> int:
    """The row whose first cell is ``key``."""
    return next(r for r in range(2, ws.max_row + 1) if ws.cell(r, 1).value == key)


def _cell(wb: Any, sheet: str, key: str, column: str) -> Any:
    ws = wb[sheet]
    return ws.cell(_row(ws, key), _headers(ws).index(column) + 1)


def _type(wb: Any, sheet: str, key: str, column: str, value: Any) -> None:
    """What a reviewer does in one cell: text stays text, "=..." becomes a formula."""
    _cell(wb, sheet, key, column).value = value


def _overview(wb: Any, field: str, value: Any) -> None:
    _type(wb, "Review Overview", field, "value", value)


def _add(wb: Any, sheet: str, **values: Any) -> None:
    ws = wb[sheet]
    assert set(values) <= set(_headers(ws))
    ws.append([values.get(h) for h in _headers(ws)])


def _delete(wb: Any, sheet: str, key: str) -> None:
    ws = wb[sheet]
    ws.delete_rows(_row(ws, key))


def _move(wb: Any, sheet: str, key: str, to: int) -> None:
    ws = wb[sheet]
    start = _row(ws, key)
    values = [c.value for c in ws[start]]
    ws.delete_rows(start)
    ws.insert_rows(to)
    for index, value in enumerate(values, start=1):
        ws.cell(to, index).value = value


def _reimport(tmp_path: Path, doc: Doc, *edits: Callable[[Any], None]) -> Doc:
    path = _export(tmp_path, doc)

    def apply(wb: Any) -> None:
        for edit in edits:
            edit(wb)

    return import_workbook_to_umf(_change(path, apply))


def _assert_valid(doc: Doc) -> None:
    validator = Draft202012Validator(SCHEMA)
    for module in doc["modules"]:
        nodes = [module, *module["elements"]]
        for node in nodes:
            payload = node.get("extensions", {}).get("umf.transform")
            if payload is not None:
                validator.validate(payload)


def _module(doc: Doc) -> Doc:
    return doc["modules"][0]


def _tx(doc: Doc) -> Doc:
    return _module(doc)["extensions"]["umf.transform"]


def _element(doc: Doc, name: str) -> Doc:
    return next(e for e in _module(doc)["elements"] if e["id"] == name)


def _derivation(doc: Doc) -> Doc:
    return _element(doc, "contact")["extensions"]["umf.transform"]["derivation"]


# -- unchanged -----------------------------------------------------------

FIXTURES: dict[str, Callable[[], Doc]] = {
    "every setting": every_setting_document,
    "orders": _orders_umf_document,
    "compile customers": _customers_doc,
    "compile orders": _orders_doc,
    "backbone summary": _customer_order_summary_doc,
    "conformance summary": _commerce_summary_doc,
    "keyed line items": lambda: _keyed_line_items_doc([
        {"id": "k", "fields": [{"module": "elsewhere", "element": "missing"}]}
    ]),
    "join": lambda: _summary_doc({"table": "customers", "on": "a = b"}),
    "legacy shipment": lambda: convert_legacy_tablespec(_legacy_commerce_shipment()),
    "legacy gold": lambda: convert_legacy_tablespec(_legacy_gold_shipment_summary()),
    "legacy domain types": lambda: convert_legacy_tablespec(
        _legacy_with_domain_types(), domain_types=_DOMAIN_TYPES
    ),
}


@pytest.mark.parametrize("name", FIXTURES)
def test_unchanged_workbook_returns_the_same_document(tmp_path: Path, name: str) -> None:
    doc = FIXTURES[name]()
    path = _export(tmp_path, doc)
    assert import_workbook_to_umf(path) == doc
    # Saving again with openpyxl changes nothing; LibreOffice is tested separately.
    assert import_workbook_to_umf(_change(path, lambda wb: None)) == doc
    assert openpyxl.load_workbook(path).sheetnames == list(REQUIRED_SHEETS)


def test_every_setting_fixture_covers_the_schema() -> None:
    doc = every_setting_document()
    _assert_valid(doc)
    parse_transform_document(doc)

    def present(node: Any, parts: list[str]) -> bool:
        if not parts:
            return True
        name = parts[0].removesuffix("[]")
        if not isinstance(node, dict) or name not in node:
            return False
        value = node[name]
        if parts[0].endswith("[]"):
            return any(present(item, parts[1:]) for item in value)
        return present(value, parts[1:])

    payloads = [
        (node is _module(doc), node["extensions"]["umf.transform"])
        for node in [_module(doc), *_module(doc)["elements"]]
        if "umf.transform" in node.get("extensions", {})
    ]
    for path in SETTING_PATHS:
        scope, _, rest = path.partition(".")
        parts = rest.split(".")
        assert any(
            present(payload, parts)
            for is_module, payload in payloads
            if is_module == (scope == "module")
        ), path


# -- one cell changes one setting ----------------------------------------


# -- one cell changes one setting ----------------------------------------

Change = tuple[str, str, str, Any, Callable[[Doc], None]]


def _put(target: Callable[[Doc], Any], key: str | int, value: Any) -> Callable[[Doc], None]:
    def change(doc: Doc) -> None:
        target(doc)[key] = value

    return change


def _over(field: str, cell: Any, target: Callable[[Doc], Any], key: str, value: Any) -> Change:
    return ("Review Overview", field, "value", cell, _put(target, key, value))


def _col(
    name: str, column: str, cell: Any, target: Callable[[Doc], Any], key: str, value: Any
) -> Change:
    return ("Columns", name, column, cell, _put(target, key, value))


def _json_cell(
    sheet: str, key: str, column: str, target: Callable[[Doc], Any], member: str | int, value: Any
) -> Change:
    """A structured setting: the reviewer types the whole JSON value."""
    return (sheet, key, column, json.dumps(value), _put(target, member, value))


def _source(doc: Doc) -> Doc:
    return _tx(doc)["source"]


def _ingestion(doc: Doc) -> Doc:
    return _tx(doc)["ingestion"]


def _output(doc: Doc) -> Doc:
    return _tx(doc)["output"]


def _join(doc: Doc) -> Doc:
    return _tx(doc)["joins"][0]


def _override(doc: Doc) -> Doc:
    return _tx(doc)["columns"][0]


def _foreign_key(doc: Doc) -> Doc:
    return _tx(doc)["foreignKeys"][0]


def _ordered(doc: Doc) -> Doc:
    return _element(doc, "ordered_on")["extensions"]["umf.transform"]


def _candidate(doc: Doc) -> Doc:
    return _derivation(doc)["candidates"][0]


def _survivorship(doc: Doc) -> Doc:
    return _derivation(doc)["survivorship"]


def _module_survivorship(doc: Doc) -> Doc:
    return _tx(doc)["survivorship"]


def _first_rule(doc: Doc) -> Doc:
    return _module_survivorship(doc)["rules"][0]


def _rule(column: str, header: str, cell: Any, key: str, value: Any) -> Change:
    return ("Survivorship", column, header, cell, _put(_first_rule, key, value))


def _cast(member: str, value: str) -> Doc:
    return {**_CAST, member: value}


def _secret(member: str) -> Change:
    secret = every_setting_document()["modules"][0]["extensions"]["umf.transform"]["source"]
    return _json_cell(
        "Review Overview",
        "source_secret_reference",
        "value",
        _source,
        "secretReference",
        {**secret["secretReference"], member: "changed"},
    )


_CAST_CHANGES = {
    "pattern": "dd.MM.yyyy",
    "dialect": "ansi",
    "version": "4",
    "locale": "de-DE",
    "timezone": "Europe/Berlin",
    "failurePolicy": "null",
}

EDITS: dict[str, Change] = {
    "module.stage": _over("stage", "gold", _tx, "stage", "gold"),
    "module.role": _over("role", "gold", _tx, "role", "gold"),
    "module.layer": _over("layer", "raw", _tx, "layer", "raw"),
    "module.tableName": _over("module_table_name", "orders_v3", _tx, "tableName", "orders_v3"),
    "module.source": _over("source_kind", "json", _source, "kind", "json"),
    "module.source.mode": _over("source_mode", "snapshot", _source, "mode", "snapshot"),
    "module.source.kind": _over("source_kind", "Parquet", _source, "kind", "parquet"),
    "module.source.location": _over(
        "source_location",
        "s3://example-bucket/new/",
        _source,
        "location",
        "s3://example-bucket/new/",
    ),
    "module.source.pattern": _over("source_pattern", "*.tsv", _source, "pattern", "*.tsv"),
    "module.source.delimiter": _over("source_delimiter", "|", _source, "delimiter", "|"),
    "module.source.header": _over("source_header", "false", _source, "header", False),
    "module.source.encoding": _over("source_encoding", "latin-1", _source, "encoding", "latin-1"),
    "module.source.external": _over("source_external", True, _source, "external", True),
    "module.source.relation": _over("source_relation", "landing", _source, "relation", "landing"),
    "module.source.projection": _over(
        "source_projection", "order_id, status", _source, "projection", ["order_id", "status"]
    ),
    "module.source.orderBy": _over("source_order_by", "a, b", _source, "orderBy", ["a", "b"]),
    "module.source.secretReference": _over(
        "source_secret_reference", "env://ORDERS", _source, "secretReference", "env://ORDERS"
    ),
    **{
        f"module.source.secretReference.{m}": _secret(m)
        for m in ("provider", "scope", "key", "reference")
    },
    "module.ingestion": _over("ingestion_mode", "append", _ingestion, "mode", "append"),
    "module.ingestion.mode": _over("ingestion_mode", "overwrite", _ingestion, "mode", "overwrite"),
    "module.ingestion.keyFields": _over(
        "ingestion_key_fields", "order_id", _ingestion, "keyFields", ["order_id"]
    ),
    **{
        f"module.ingestion.keyFields[].{m}": _json_cell(
            "Review Overview",
            "ingestion_key_fields",
            "value",
            _ingestion,
            "keyFields",
            [_ref("code")],
        )
        for m in ("module", "element")
    },
    "module.ingestion.orderBy": _over("ingestion_order_by", "a", _ingestion, "orderBy", ["a"]),
    "module.ingestion.partitionBy": _over(
        "ingestion_partition_by", "code, status", _ingestion, "partitionBy", ["code", "status"]
    ),
    "module.ingestion.exclusionRules": _over(
        "ingestion_exclusion_rules", "amount < 0", _ingestion, "exclusionRules", ["amount < 0"]
    ),
    "module.ingestion.postUpsertRules": _json_cell(
        "Review Overview",
        "ingestion_post_upsert_rules",
        "value",
        _ingestion,
        "postUpsertRules",
        [{"rule": "vacuum"}],
    ),
    "module.dependencies": _over(
        "dependencies", "customers, items", _tx, "dependencies", ["customers", "items"]
    ),
    **{
        f"module.dependencies[].{m}": _json_cell(
            "Review Overview",
            "dependencies",
            "value",
            _tx,
            "dependencies",
            [{"module": "items", "element": "Items", "role": "base"}],
        )
        for m in ("module", "element", "role")
    },
    "module.output": _over("table_name", "orders_v2", _output, "tableName", "orders_v2"),
    "module.output.tableName": _over("table_name", "o", _output, "tableName", "o"),
    "module.output.format": _over("output_format", "parquet", _output, "format", "parquet"),
    "module.output.schemaName": _over("output_schema_name", "gold", _output, "schemaName", "gold"),
    "module.survivorship": _over(
        "survivorship_strategy", "latest", _module_survivorship, "strategy", "latest"
    ),
    "module.survivorship.strategy": _over(
        "survivorship_strategy", "priority", _module_survivorship, "strategy", "priority"
    ),
    "module.survivorship.partitionBy": _over(
        "survivorship_partition_by", "code", _module_survivorship, "partitionBy", ["code"]
    ),
    "module.survivorship.orderBy": _over(
        "survivorship_order_by", "code", _module_survivorship, "orderBy", ["code"]
    ),
    "module.survivorship.rules": _rule("status", "default", "closed", "default", "closed"),
    "module.survivorship.rules[].column": _rule("status", "column", "code", "column", "code"),
    "module.survivorship.rules[].sources": _rule(
        "status", "sources", "o.status, c.status", "sources", ["o.status", "c.status"]
    ),
    "module.survivorship.rules[].default": _rule(
        "status", "default", "pending", "default", "pending"
    ),
    "module.nodeId": _over("node_id", "gold_orders_2", _tx, "nodeId", "gold_orders_2"),
    "module.baseTable": _over("base_table", "raw_2", _tx, "baseTable", "raw_2"),
    "module.baseAlias": _over("base_alias", "b", _tx, "baseAlias", "b"),
    "module.where": _over("where", "o.amount > 1", _tx, "where", "o.amount > 1"),
    "module.groupBy": _over("group_by", "o.order_id", _tx, "groupBy", ["o.order_id"]),
    "module.materialization": _over("materialization", "view", _tx, "materialization", "view"),
    "module.legacyTableSpec": _json_cell(
        "Review Overview",
        "legacy_table_spec",
        "value",
        _tx,
        "legacyTableSpec",
        {"note": "replaced"},
    ),
    **{
        f"module.legacyTableSpec.{m}": _json_cell(
            "Review Overview",
            "legacy_table_spec",
            "value",
            _tx,
            "legacyTableSpec",
            {m: {"code": "other" if m == "domainTypes" else {}}},
        )
        for m in ("domainTypes", "domainTypeDefinitions")
    },
    "module.joins": ("Joins", "customers", "alias", "cu", _put(_join, "alias", "cu")),
    "module.joins[].table": (
        "Joins",
        "customers",
        "table",
        "buyers",
        _put(_join, "table", "buyers"),
    ),
    "module.joins[].alias": ("Joins", "customers", "alias", "k", _put(_join, "alias", "k")),
    "module.joins[].joinType": (
        "Joins",
        "customers",
        "join_type",
        "inner",
        _put(_join, "joinType", "INNER"),
    ),
    "module.joins[].on": ("Joins", "customers", "on", "o.a = c.a", _put(_join, "on", "o.a = c.a")),
    "module.columns": (
        "Overrides",
        "amount",
        "expression",
        "MAX(o.gross)",
        _put(_override, "expression", "MAX(o.gross)"),
    ),
    "module.columns[].name": (
        "Overrides",
        "amount",
        "name",
        "code",
        _put(_override, "name", "code"),
    ),
    "module.columns[].sourceColumn": (
        "Overrides",
        "amount",
        "source_column",
        "net",
        _put(_override, "sourceColumn", "net"),
    ),
    "module.columns[].expression": (
        "Overrides",
        "amount",
        "expression",
        "1",
        _put(_override, "expression", "1"),
    ),
    "module.columns[].castFormat": (
        "Overrides",
        "amount",
        "cast_format",
        "#.##",
        _put(_override, "castFormat", "#.##"),
    ),
    "module.columns[].fallbackFormats": (
        "Overrides",
        "amount",
        "fallback_formats",
        "a, b",
        _put(_override, "fallbackFormats", ["a", "b"]),
    ),
    **{
        f"module.columns[].castFormat.{m}": _json_cell(
            "Overrides", "amount", "cast_format", _override, "castFormat", _cast(m, v)
        )
        for m, v in _CAST_CHANGES.items()
    },
    **{
        f"module.columns[].fallbackFormats[].{m}": _json_cell(
            "Overrides",
            "amount",
            "fallback_formats",
            _override,
            "fallbackFormats",
            ["#", _cast(m, v)],
        )
        for m, v in _CAST_CHANGES.items()
    },
    "module.foreignKeys": (
        "Relationships",
        "customer_id",
        "references_table",
        "buyers",
        _put(_foreign_key, "referencesTable", "buyers"),
    ),
    "module.foreignKeys[].column": (
        "Relationships",
        "customer_id",
        "column",
        "code",
        _put(_foreign_key, "column", "code"),
    ),
    "module.foreignKeys[].referencesTable": (
        "Relationships",
        "customer_id",
        "references_table",
        "people",
        _put(_foreign_key, "referencesTable", "people"),
    ),
    "module.foreignKeys[].referencesColumn": (
        "Relationships",
        "customer_id",
        "references_column",
        "id",
        _put(_foreign_key, "referencesColumn", "id"),
    ),
    "module.foreignKeys[].crossPipeline": (
        "Relationships",
        "customer_id",
        "cross_pipeline",
        False,
        _put(_foreign_key, "crossPipeline", False),
    ),
    "element.sourceColumn": _col("ordered_on", "source_column", "d", _ordered, "sourceColumn", "d"),
    "element.expression": _col(
        "ordered_on", "expression", "d + 1", _ordered, "expression", "d + 1"
    ),
    "element.castFormat": _col(
        "ordered_on", "cast_format", "dd/MM/yyyy", _ordered, "castFormat", "dd/MM/yyyy"
    ),
    "element.fallbackFormats": _col(
        "ordered_on", "fallback_formats", "yyyyMMdd", _ordered, "fallbackFormats", ["yyyyMMdd"]
    ),
    **{
        f"element.castFormat.{m}": _json_cell(
            "Columns", "ordered_on", "cast_format", _ordered, "castFormat", _cast(m, v)
        )
        for m, v in _CAST_CHANGES.items()
    },
    **{
        f"element.fallbackFormats[].{m}": _json_cell(
            "Columns",
            "ordered_on",
            "fallback_formats",
            _ordered,
            "fallbackFormats",
            [_cast(m, v), "MM/dd/yyyy"],
        )
        for m, v in _CAST_CHANGES.items()
    },
    "element.derivation": _col(
        "contact", "derivation_expression", "o.email", _derivation, "expression", "o.email"
    ),
    "element.derivation.expression": _col(
        "contact", "derivation_expression", "c.email", _derivation, "expression", "c.email"
    ),
    "element.derivation.joinVia": _col(
        "contact", "join_via", "order_id", _derivation, "joinVia", "order_id"
    ),
    "element.derivation.candidates": (
        "Candidates",
        "contact",
        "condition",
        "c.ok",
        _put(_candidate, "condition", "c.ok"),
    ),
    "element.derivation.candidates[].condition": (
        "Candidates",
        "contact",
        "condition",
        "c.live",
        _put(_candidate, "condition", "c.live"),
    ),
    "element.derivation.candidates[].priority": (
        "Candidates",
        "contact",
        "priority",
        "7",
        _put(_candidate, "priority", 7),
    ),
    "element.derivation.candidates[].sourceRef": (
        "Candidates",
        "contact",
        "source_ref",
        "crm.email",
        _put(_candidate, "sourceRef", "crm.email"),
    ),
    **{
        f"element.derivation.candidates[].sourceRef.{m}": _json_cell(
            "Candidates", "contact", "source_ref", _candidate, "sourceRef", _ref("mail", "crm")
        )
        for m in ("module", "element")
    },
    "element.derivation.survivorship": _col(
        "contact", "survivorship_strategy", "latest", _survivorship, "strategy", "latest"
    ),
    "element.derivation.survivorship.strategy": _col(
        "contact", "survivorship_strategy", "coalesce", _survivorship, "strategy", "coalesce"
    ),
    "element.derivation.survivorship.orderBy": _col(
        "contact", "survivorship_order_by", "seen_at", _survivorship, "orderBy", "seen_at"
    ),
    "element.derivation.survivorship.priorityOrder": _col(
        "contact",
        "survivorship_priority_order",
        "a, b",
        _survivorship,
        "priorityOrder",
        ["a", "b"],
    ),
}


def _named(name: str) -> Callable[[Doc], Doc]:
    return lambda doc: _element(doc, name)


def _facet(name: str, facet: str) -> Callable[[Doc], Doc]:
    return lambda doc: _element(doc, name)["facets"][facet]


# Common settings the transform schema does not name.
OTHER_EDITS: dict[str, Change] = {
    "document id": _over("document_id", "urn:example:new", lambda d: d, "id", "urn:example:new"),
    "namespace": _over("namespace", "urn:example:n:", _module, "namespace", "urn:example:n:"),
    "scalar type": _col("code", "scalar_type", "integer", _named("code"), "scalarType", "integer"),
    "nullability": _col(
        "code", "nullability", "required", _named("code"), "nullability", "required"
    ),
    "description": _col(
        "order_id", "description", "Order no.", _named("order_id"), "description", "Order no."
    ),
    "new description": _col("code", "description", "Code", _named("code"), "description", "Code"),
    "length": _col("code", "length", "12", _facet("code", "length"), "max", 12),
    "precision": _col(
        "amount",
        "precision",
        14,
        _named("amount"),
        "facets",
        {**every_setting_document()["modules"][0]["elements"][4]["facets"], "precision": 14},
    ),
    "scale": _col("amount", "scale", "4", lambda d: _element(d, "amount")["facets"], "scale", 4),
    "range min": _col(
        "amount", "range_min", "0.50", _facet("amount", "range"), "min", {"decimalToken": "0.50"}
    ),
    "range max": _col(
        "amount",
        "range_max",
        "500.25",
        _facet("amount", "range"),
        "max",
        {"decimalToken": "500.25"},
    ),
    "date range": _col(
        "ordered_on",
        "range_min",
        dt.datetime(2025, 3, 1),
        _facet("ordered_on", "range"),
        "min",
        {"date": "2025-03-01"},
    ),
    "allowed values": _col(
        "status",
        "allowed_values",
        '["00123", "007"]',
        _named("status"),
        "allowedValues",
        [{"string": "00123"}, {"string": "007"}],
    ),
    "contextual nullability": _col(
        "status",
        "contextual_nullability",
        '{"curated": true}',
        lambda d: _element(d, "status")["extensions"]["umf.quality"],
        "contextualNullability",
        {"curated": True},
    ),
    "secondary key": (
        "Keys",
        "uk_code",
        "fields",
        "code, status",
        _put(lambda d: _element(d, "Orders")["keys"][1], "fields", [_ref("code"), _ref("status")]),
    ),
    "quality severity": (
        "Quality",
        "amount-positive",
        "severity",
        "critical",
        _put(
            lambda d: _module(d)["extensions"]["umf.quality"]["expectations"][1],
            "severity",
            "critical",
        ),
    ),
    "quality type under its own key": (
        "Quality",
        "orders-rows",
        "expectation_type",
        "expect_column_to_exist",
        _put(
            lambda d: _module(d)["extensions"]["umf.quality"]["expectations"][0],
            "type",
            "expect_column_to_exist",
        ),
    ),
    "quality kwargs": (
        "Quality",
        "amount-positive",
        "kwargs",
        '{"column": "amount", "min_value": 5}',
        _put(
            lambda d: _module(d)["extensions"]["umf.quality"]["expectations"][1],
            "kwargs",
            {"column": "amount", "min_value": 5},
        ),
    ),
}


def _check_one_change(tmp_path: Path, change: Change) -> None:
    sheet, key, column, cell, mutate = change
    doc = every_setting_document()
    expected = copy.deepcopy(doc)
    mutate(expected)
    result = _reimport(tmp_path, doc, lambda wb: _type(wb, sheet, key, column, cell))
    assert result == expected
    _assert_valid(result)


def test_every_setting_has_an_edit() -> None:
    assert sorted(EDITS) == SETTING_PATHS


@pytest.mark.parametrize("path", SETTING_PATHS)
def test_editing_one_setting_changes_only_it(tmp_path: Path, path: str) -> None:
    _check_one_change(tmp_path, EDITS[path])


@pytest.mark.parametrize("name", OTHER_EDITS)
def test_editing_one_other_cell_changes_only_it(tmp_path: Path, name: str) -> None:
    _check_one_change(tmp_path, OTHER_EDITS[name])


def test_core_relationship_cells_edit_the_relationship(tmp_path: Path) -> None:
    doc = every_setting_document()

    def edit(wb: Any) -> None:
        ws = wb["Relationships"]
        assert ws.cell(3, _headers(ws).index("row_ref") + 1).value.startswith("rel")
        ws.cell(3, _headers(ws).index("references_table") + 1).value = "Buyers"

    expected = copy.deepcopy(doc)
    _module(expected)["relationships"][0]["target"][0]["element"] = "Buyers"
    assert _reimport(tmp_path, doc, edit) == expected


# -- rows ----------------------------------------------------------------


def _refused(tmp_path: Path, doc: Doc, match: str, *edits: Callable[[Any], None]) -> None:
    with pytest.raises(ValueError, match=match):
        _reimport(tmp_path, doc, *edits)


def _simple_document() -> Doc:
    """Three columns with nothing attached beyond what their rows show."""
    fields = [
        _field("order_id", nullability="required"),
        _field("note", description="Free text", facets={"length": {"max": 80}}),
        _field("total", "decimal"),
    ]
    record = {
        "id": "Orders",
        "name": "Orders",
        "kind": "record",
        "members": [_ref(f["id"]) for f in fields],
        "extensions": {},
    }
    return {
        "umf": "0.10.0",
        "id": "urn:example:commerce:simple",
        "modules": [{"id": "orders", "elements": [*fields, record]}],
    }


def _members(doc: Doc) -> list[str]:
    return [m["element"] for m in _element(doc, "Orders")["members"]]


def test_added_column_row(tmp_path: Path) -> None:
    doc = _simple_document()
    result = _reimport(
        tmp_path,
        doc,
        lambda wb: _add(wb, "Columns", name="placed_on", scalar_type="date", cast_format="d.M.y"),
    )
    assert _members(result) == ["order_id", "note", "total", "placed_on"]
    assert _element(result, "placed_on") == _field(
        "placed_on", "date", extensions={"umf.transform": {"castFormat": "d.M.y"}}
    )
    assert result["vocabularies"] == {"umf.transform": {"version": "0.2.0"}}
    assert [e for e in _module(result)["elements"] if e["id"] != "placed_on"] == [
        *_module(doc)["elements"][:3],
        _element(result, "Orders"),
    ]


def test_removed_column_row(tmp_path: Path) -> None:
    doc = _simple_document()
    result = _reimport(tmp_path, doc, lambda wb: _delete(wb, "Columns", "note"))
    expected = copy.deepcopy(doc)
    del _module(expected)["elements"][1]
    del _element(expected, "Orders")["members"][1]
    assert result == expected


def test_cleared_row_is_a_removed_row(tmp_path: Path) -> None:
    def clear(wb: Any) -> None:
        ws = wb["Columns"]
        for cell in ws[_row(ws, "note")]:
            cell.value = None

    assert _members(_reimport(tmp_path, _simple_document(), clear)) == ["order_id", "total"]


def test_removed_column_that_is_still_named_is_refused(tmp_path: Path) -> None:
    _refused(
        tmp_path,
        every_setting_document(),
        "removed column 'ordered_on'.*still names",
        lambda wb: _delete(wb, "Columns", "ordered_on"),
    )


def test_removed_column_takes_its_settings_once_no_row_names_it(tmp_path: Path) -> None:
    doc = every_setting_document()
    drop = lambda wb: _delete(wb, "Columns", "contact")  # noqa: E731
    _refused(tmp_path, doc, "remove this row too", drop)
    result = _reimport(
        tmp_path,
        doc,
        drop,
        lambda wb: wb["Candidates"].delete_rows(2, 2),
    )
    assert "contact" not in _members(result)


@pytest.mark.parametrize("column", ["note", "total"])
def test_renamed_column_keeps_its_settings(tmp_path: Path, column: str) -> None:
    doc = _simple_document()
    _element(doc, column)["x_owner"] = "sales"
    result = _reimport(tmp_path, doc, lambda wb: _type(wb, "Columns", column, "name", "remark"))
    renamed = {**_element(doc, column), "id": "remark", "name": "remark"}
    assert _element(result, "remark") == renamed
    assert _members(result) == [m if m != column else "remark" for m in _members(doc)]


def test_renamed_column_that_is_still_named_elsewhere_is_refused(tmp_path: Path) -> None:
    doc = _simple_document()
    _module(doc)["extensions"] = {"umf.transform": {"stage": "gold", "where": "total > 0"}}
    rename = lambda wb: _type(wb, "Columns", "total", "name", "gross")  # noqa: E731
    _refused(tmp_path, doc, "where still names it", rename)
    result = _reimport(tmp_path, doc, rename, lambda wb: _overview(wb, "where", "gross > 0"))
    assert _tx(result)["where"] == "gross > 0"
    assert _members(result) == ["order_id", "note", "gross"]


def test_moved_column_row(tmp_path: Path) -> None:
    doc = every_setting_document()
    result = _reimport(tmp_path, doc, lambda wb: _move(wb, "Columns", "code", 2))
    expected = copy.deepcopy(doc)
    members = _element(expected, "Orders")["members"]
    members.insert(0, members.pop(5))
    assert result == expected


def test_copied_row_needs_an_empty_ref(tmp_path: Path) -> None:
    def copy_row(wb: Any) -> None:
        ws = wb["Columns"]
        ws.append([c.value for c in ws[_row(ws, "note")]])
        ws.cell(ws.max_row, 1).value = "note_2"

    _refused(tmp_path, _simple_document(), "used twice", copy_row)
    result = _reimport(
        tmp_path,
        _simple_document(),
        copy_row,
        lambda wb: _type(wb, "Columns", "note_2", "row_ref", None),
    )
    assert _element(result, "note_2")["facets"] == {"length": {"max": 80}}


def test_duplicate_and_empty_column_names_are_refused(tmp_path: Path) -> None:
    _refused(
        tmp_path, _simple_document(), "already|twice", lambda wb: _add(wb, "Columns", name="note")
    )
    _refused(
        tmp_path,
        _simple_document(),
        "needs a name",
        lambda wb: _add(wb, "Columns", scalar_type="date"),
    )


def test_added_removed_and_moved_join_rows(tmp_path: Path) -> None:
    doc = every_setting_document()
    result = _reimport(
        tmp_path,
        doc,
        lambda wb: _add(wb, "Joins", table="items", join_type="INNER", on="i.id = o.id"),
    )
    new = {"table": "items", "joinType": "INNER", "on": "i.id = o.id"}
    assert _tx(result)["joins"] == [*_tx(doc)["joins"], new]

    result = _reimport(tmp_path, doc, lambda wb: _move(wb, "Joins", "calendar", 2))
    assert _tx(result)["joins"] == _tx(doc)["joins"][::-1]

    result = _reimport(tmp_path, doc, lambda wb: _delete(wb, "Joins", "customers"))
    assert _tx(result)["joins"] == _tx(doc)["joins"][1:]
    result = _reimport(tmp_path, doc, lambda wb: wb["Joins"].delete_rows(2, 2))
    assert "joins" not in _tx(result)


def test_added_and_removed_rows_in_the_other_sheets(tmp_path: Path) -> None:
    doc = every_setting_document()
    result = _reimport(
        tmp_path,
        doc,
        lambda wb: _add(wb, "Candidates", column="code", source_ref="crm.code", priority="3"),
        lambda wb: _add(wb, "Keys", id="uk_status", fields="status"),
        lambda wb: _add(
            wb, "Relationships", column="code", references_table="codes", references_column="code"
        ),
        lambda wb: _add(wb, "Overrides", name="code", expression="UPPER(code)"),
        lambda wb: _add(wb, "Survivorship", column="code", sources="a.code, b.code"),
        lambda wb: _add(
            wb, "Quality", expectation_type="expect_column_to_exist", kwargs='{"column": "code"}'
        ),
    )
    assert _element(result, "code")["extensions"]["umf.transform"]["derivation"] == {
        "candidates": [{"sourceRef": "crm.code", "priority": 3}]
    }
    assert _element(result, "Orders")["keys"][-1] == {"id": "uk_status", "fields": [_ref("status")]}
    assert _tx(result)["foreignKeys"][-1]["referencesTable"] == "codes"
    assert _tx(result)["columns"][-1] == {"name": "code", "expression": "UPPER(code)"}
    assert _tx(result)["survivorship"]["rules"][-1] == {
        "column": "code",
        "sources": ["a.code", "b.code"],
    }
    assert _module(result)["extensions"]["umf.quality"]["expectations"][-1] == {
        "expectationType": "expect_column_to_exist",
        "kwargs": {"column": "code"},
        "stage": "ingested",
        "severity": "error",
        "id": "orders-exp-001",
    }

    result = _reimport(
        tmp_path,
        doc,
        lambda wb: _delete(wb, "Keys", "uk_code"),
        lambda wb: _delete(wb, "Quality", "amount-positive"),
        lambda wb: _delete(wb, "Relationships", "customer_id"),
        lambda wb: _delete(wb, "Overrides", "amount"),
        lambda wb: _delete(wb, "Survivorship", "status"),
    )
    assert len(_element(result, "Orders")["keys"]) == 1
    assert [e["id"] for e in _module(result)["extensions"]["umf.quality"]["expectations"]] == [
        "orders-rows"
    ]
    assert not {"foreignKeys", "columns"} & set(_tx(result))
    assert "rules" not in _tx(result)["survivorship"]


def test_candidate_moved_to_another_column(tmp_path: Path) -> None:
    doc = every_setting_document()
    result = _reimport(
        tmp_path, doc, lambda wb: _type(wb, "Candidates", "contact", "column", "code")
    )
    moved = _derivation(doc)["candidates"]
    assert _derivation(result)["candidates"] == moved[1:]
    assert _element(result, "code")["extensions"]["umf.transform"]["derivation"] == {
        "candidates": moved[:1]
    }


def test_new_row_without_what_it_needs_is_refused(tmp_path: Path) -> None:
    _refused(
        tmp_path, every_setting_document(), "needs table", lambda wb: _add(wb, "Joins", alias="x")
    )
    _refused(
        tmp_path,
        every_setting_document(),
        r"joins\[\] must have required property 'on'",
        lambda wb: _add(wb, "Joins", table="x"),
    )
    _refused(
        tmp_path,
        every_setting_document(),
        "unknown column",
        lambda wb: _add(wb, "Candidates", column="nope", source_ref="a"),
    )


# -- primary key ---------------------------------------------------------


def _primary(doc: Doc) -> list[str]:
    return list(parse_transform_document(doc).primary_key)


def test_primary_key_is_edited_on_the_overview(tmp_path: Path) -> None:
    doc = every_setting_document()
    listed = _reimport(tmp_path, doc, lambda wb: _overview(wb, "primary_key", "code, order_id"))
    assert _primary(listed) == ["code", "order_id"]
    added = _reimport(tmp_path, _simple_document(), lambda wb: _overview(wb, "primary_key", "note"))
    assert _primary(added) == ["note"]
    assert "primary_key" not in _headers(openpyxl.load_workbook(_export(tmp_path, doc))["Columns"])


# -- cells ---------------------------------------------------------------


def test_emptied_cell_removes_and_never_filled_cell_adds_nothing(tmp_path: Path) -> None:
    doc = every_setting_document()
    result = _reimport(
        tmp_path,
        doc,
        lambda wb: _overview(wb, "source_encoding", None),
        lambda wb: _overview(wb, "where", ""),
        lambda wb: _type(wb, "Columns", "code", "length", None),
        # never filled: typing nothing, or only a space, adds nothing
        lambda wb: _type(wb, "Columns", "code", "precision", "  "),
        lambda wb: _type(wb, "Columns", "code", "description", ""),
    )
    expected = copy.deepcopy(doc)
    del _source(expected)["encoding"]
    del _tx(expected)["where"]
    del _element(expected, "code")["facets"]["length"]["max"]
    assert result == expected
    # The module's description is "" in the original and stays "".
    assert _module(result)["description"] == ""


def test_emptying_the_last_member_drops_the_container(tmp_path: Path) -> None:
    doc = _simple_document()
    result = _reimport(tmp_path, doc, lambda wb: _type(wb, "Columns", "note", "length", None))
    assert "facets" not in _element(result, "note")


@pytest.mark.parametrize(
    ("field", "reason"),
    [
        ("source_kind", "source must have required property 'kind'"),
        ("document_id", "cannot be emptied"),
    ],
)
def test_emptying_a_required_setting_is_refused(tmp_path: Path, field: str, reason: str) -> None:
    _refused(tmp_path, every_setting_document(), reason, lambda wb: _overview(wb, field, None))


def test_emptying_stage_is_refused_only_without_role_or_layer(tmp_path: Path) -> None:
    doc = every_setting_document()
    del _tx(doc)["role"], _tx(doc)["layer"]
    _refused(tmp_path, doc, "must match a schema in anyOf", lambda wb: _overview(wb, "stage", None))
    for kept in ("role", "layer"):
        doc = every_setting_document()
        del _tx(doc)[{"role": "layer", "layer": "role"}[kept]]
        result = _reimport(tmp_path, doc, lambda wb: _overview(wb, "stage", None))
        expected = copy.deepcopy(doc)
        del _tx(expected)["stage"]
        assert result == expected
        _assert_valid(result)


def test_a_workbook_without_the_later_overview_rows_still_imports(tmp_path: Path) -> None:
    doc = every_setting_document()
    later = ("role", "layer", "module_table_name", "source_mode")
    result = _reimport(
        tmp_path, doc, *(partial(_delete, sheet="Review Overview", key=f) for f in later)
    )
    assert result == doc


def test_leading_zeros_and_text_cells_stay_text(tmp_path: Path) -> None:
    doc = every_setting_document()
    _tx(doc)["source"]["encoding"] = "00123"
    path = _export(tmp_path, doc)
    wb = openpyxl.load_workbook(path)
    cell = _cell(wb, "Review Overview", "source_encoding", "value")
    assert (cell.value, cell.data_type, cell.number_format) == ("00123", "s", "@")
    # A cell never filled is also formatted as text, so what is typed stays text.
    assert _cell(wb, "Columns", "code", "description").number_format == "@"
    assert import_workbook_to_umf(path) == doc


@pytest.mark.parametrize("typed", [123, 4.5, dt.datetime(2026, 1, 2), True])
def test_number_or_date_in_a_text_setting_is_refused(tmp_path: Path, typed: Any) -> None:
    doc = every_setting_document()
    _tx(doc)["source"]["encoding"] = "00123"
    _refused(tmp_path, doc, "not text", lambda wb: _overview(wb, "source_encoding", typed))


def test_conversion_that_loses_nothing_is_no_change(tmp_path: Path) -> None:
    doc = every_setting_document()
    _tx(doc)["source"]["encoding"] = "437"
    _tx(doc)["source"]["location"] = "2026-01-02"
    result = _reimport(
        tmp_path,
        doc,
        lambda wb: _overview(wb, "source_encoding", 437),
        lambda wb: _overview(wb, "source_location", dt.datetime(2026, 1, 2)),
        lambda wb: _type(wb, "Columns", "code", "length", 8.0),
        lambda wb: _overview(wb, "source_header", "true"),
    )
    assert result == doc


@pytest.mark.parametrize("value", ["=1+1", "=SUM(A1)", "#N/A", "+x", "  padded  ", "a\nb\tc"])
def test_awkward_text_survives_a_cell(tmp_path: Path, value: str) -> None:
    doc = every_setting_document()
    _element(doc, "code")["description"] = value
    path = _export(tmp_path, doc)
    cell = _cell(openpyxl.load_workbook(path), "Columns", "code", "description")
    assert (cell.value, cell.data_type) == (value, "s")
    assert import_workbook_to_umf(_change(path, lambda wb: None)) == doc


def test_typed_formula_is_refused(tmp_path: Path) -> None:
    _refused(
        tmp_path,
        every_setting_document(),
        "is a formula",
        lambda wb: _overview(wb, "where", "=o.amount"),
    )


@pytest.mark.parametrize(
    "value", ["x" * 40000, "a\r\nb", "a\x00b", "a_x0041_b", "half \ud800", "[kept in workbook: x]"]
)
def test_text_a_cell_cannot_hold(tmp_path: Path, value: str) -> None:
    doc = every_setting_document()
    _element(doc, "code")["description"] = value
    _tx(doc)["x_long"] = "y" * 100000
    path = _export(tmp_path, doc)
    notice = _cell(openpyxl.load_workbook(path), "Columns", "code", "description").value
    assert notice.startswith("[kept in workbook:")
    assert len(notice) < 200
    assert import_workbook_to_umf(_change(path, lambda wb: None)) == doc

    def replaced(wb: Any) -> None:
        _type(wb, "Columns", "code", "description", "short")

    assert _element(_reimport(tmp_path, doc, replaced), "code")["description"] == "short"
    emptied = _reimport(tmp_path, doc, lambda wb: _type(wb, "Columns", "code", "description", None))
    assert "description" not in _element(emptied, "code")
    _refused(
        tmp_path,
        doc,
        "cannot be edited",
        lambda wb: _type(wb, "Columns", "code", "description", notice + " more"),
    )


@pytest.mark.parametrize(("value", "shown"), [("\t", "\\t"), (" ", "\\s"), ("\\", "\\\\")])
def test_delimiter_is_readable(tmp_path: Path, value: str, shown: str) -> None:
    doc = every_setting_document()
    _source(doc)["delimiter"] = value
    path = _export(tmp_path, doc)
    assert (
        _cell(openpyxl.load_workbook(path), "Review Overview", "source_delimiter", "value").value
        == shown
    )
    assert import_workbook_to_umf(path) == doc
    typed = _reimport(
        tmp_path, every_setting_document(), lambda wb: _overview(wb, "source_delimiter", shown)
    )
    assert _source(typed)["delimiter"] == value


@pytest.mark.parametrize(
    ("sheet", "key", "column", "value", "reason"),
    [
        ("Review Overview", "stage", "value", "silver", "invalid value"),
        ("Review Overview", "source_header", "value", "maybe", "TRUE or FALSE"),
        ("Columns", "code", "length", "-1", "whole number"),
        ("Columns", "amount", "range_min", "lots", "invalid decimal"),
        ("Columns", "status", "allowed_values", '["a", ', "invalid JSON"),
        ("Quality", "orders-rows", "kwargs", "[1]", "JSON object"),
    ],
)
def test_invalid_cell_is_refused(
    tmp_path: Path, sheet: str, key: str, column: str, value: str, reason: str
) -> None:
    _refused(
        tmp_path, every_setting_document(), reason, lambda wb: _type(wb, sheet, key, column, value)
    )


# -- sheets --------------------------------------------------------------


def test_overview_rows_may_move_but_not_disappear_or_be_renamed(tmp_path: Path) -> None:
    doc = every_setting_document()
    assert _reimport(tmp_path, doc, lambda wb: _move(wb, "Review Overview", "where", 2)) == doc
    _refused(tmp_path, doc, "keep its row", lambda wb: _delete(wb, "Review Overview", "where"))
    _refused(
        tmp_path,
        doc,
        "unknown or repeated",
        lambda wb: _type(wb, "Review Overview", "where", "field", "filter"),
    )
    _refused(
        tmp_path,
        doc,
        "unknown or repeated",
        lambda wb: wb["Review Overview"].append(["where", "x"]),
    )


def test_changed_sheet_layout_is_refused(tmp_path: Path) -> None:
    doc = every_setting_document()

    def rename_header(wb: Any) -> None:
        wb["Columns"]["A1"] = "column_name"

    def note_outside(wb: Any) -> None:
        wb["Joins"]["Z2"] = "check this"

    _refused(tmp_path, doc, "header row", rename_header)
    _refused(tmp_path, doc, "outside the headed", note_outside)
    _refused(tmp_path, doc, "missing required sheet", lambda wb: wb.remove(wb["Keys"]))
    # A sheet of the reviewer's own notes holds no setting.
    assert _reimport(tmp_path, doc, lambda wb: wb.create_sheet("Notes").append(["x"])) == doc


def test_lost_or_changed_original_is_refused(tmp_path: Path) -> None:
    doc = every_setting_document()
    _refused(tmp_path, doc, "missing or renamed", lambda wb: wb.remove(wb["Original"]))

    def tamper(wb: Any) -> None:
        cell = wb["Original"]["B4"]
        cell.value = "A" + cell.value[1:] if cell.value[0] != "A" else "B" + cell.value[1:]

    _refused(tmp_path, doc, "was changed", tamper)


def test_every_text_cell_of_the_export_is_text(tmp_path: Path) -> None:
    wb = openpyxl.load_workbook(_export(tmp_path, every_setting_document()))
    kinds = {c.data_type for ws in wb for row in ws.iter_rows() for c in row if c.value is not None}
    assert kinds == {"s"}
    assert wb["Original"].sheet_state == "hidden"


# -- the older workbook --------------------------------------------------


def test_older_workbook_imports_as_before(tmp_path: Path) -> None:
    """The four sheets the previous version wrote, with the document it built from them."""
    wb = openpyxl.Workbook()
    wb.properties.creator = "umf-transform"
    overview = wb.active
    overview.title = "Overview"
    for row in [
        ("field", "value"),
        ("document_id", "urn:example:old"),
        ("module_id", "orders"),
        ("namespace", "urn:example:old:"),
        ("record_name", "Orders"),
        ("table_name", "orders"),
        ("stage", "ingested"),
        ("primary_key", "order_id"),
        ("source_kind", "delimited"),
        ("source_relation", "raw_orders"),
        ("ingestion_mode", "merge"),
    ]:
        overview.append(row)
    columns = wb.create_sheet("Columns")
    columns.append([
        "name",
        "scalar_type",
        "nullability",
        "primary_key",
        "allowed_values",
        "range_min",
        "range_max",
        "cast_format",
        "fallback_formats",
        "derivation_expression",
        "contextual_nullability",
        "description",
    ])
    columns.append([
        "order_id",
        "string",
        "required",
        True,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        " Order ",
    ])
    columns.append([
        "total",
        "decimal",
        "absent-allowed",
        False,
        None,
        0.5,
        10.0,
        None,
        None,
        "a + b",
        None,
        None,
    ])
    quality = wb.create_sheet("Quality")
    quality.append(["id", "expectation_type", "stage", "severity", "kwargs", "description"])
    relationships = wb.create_sheet("Relationships")
    relationships.append(["column", "references_table", "references_column"])
    path = tmp_path / "old.xlsx"
    wb.save(path)

    assert import_workbook_to_umf(path) == {
        "umf": "0.10.0",
        "id": "urn:example:old",
        "vocabularies": {
            "umf.transform": {"version": "0.2.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": "orders",
                "namespace": "urn:example:old:",
                "elements": [
                    _field("order_id", nullability="required", description="Order"),
                    _field(
                        "total",
                        "decimal",
                        facets={
                            "range": {"min": {"decimalToken": "0.5"}, "max": {"decimalToken": "10"}}
                        },
                        extensions={"umf.transform": {"derivation": {"expression": "a + b"}}},
                    ),
                    {
                        "id": "Orders",
                        "name": "Orders",
                        "kind": "record",
                        "members": [_ref("order_id"), _ref("total")],
                        "extensions": {},
                        "keys": [
                            {
                                "id": "pk_orders",
                                "name": "pk_orders",
                                "primary": True,
                                "fields": [_ref("order_id")],
                            }
                        ],
                    },
                ],
                "extensions": {
                    "umf.transform": {
                        "stage": "ingested",
                        "output": {"tableName": "orders"},
                        "source": {"kind": "delimited", "relation": "raw_orders"},
                        "ingestion": {"mode": "merge"},
                    }
                },
            }
        ],
    }


def test_document_json_cannot_keep_is_refused(tmp_path: Path) -> None:
    doc = _simple_document()
    doc["x_bad"] = {1: "a"}
    with pytest.raises(ValueError, match="JSON cannot keep"):
        _export(tmp_path, doc)


def test_module_and_record_names_change_only_when_nothing_else_uses_them(tmp_path: Path) -> None:
    doc = _simple_document()
    _module(doc).update(namespace="urn:example:orders:")
    result = _reimport(
        tmp_path,
        doc,
        lambda wb: _overview(wb, "module_id", "sales"),
        lambda wb: _overview(wb, "record_name", "Purchase"),
    )
    assert _module(result)["id"] == "sales"
    assert _element(result, "Purchase")["members"][0] == _ref("order_id", "sales")
    for field in ("module_id", "record_name"):
        _refused(
            tmp_path,
            every_setting_document(),
            "still names",
            lambda wb, field=field: _overview(wb, field, "other"),
        )


def test_settings_on_the_record_or_document_are_edited_where_they_are(tmp_path: Path) -> None:
    doc = _simple_document()
    doc["extensions"] = {"umf.transform": {"where": "a"}}
    _element(doc, "Orders")["extensions"] = {
        "umf.transform": {"source": {"kind": "json", "location": "s3://example-bucket/a"}}
    }
    result = _reimport(
        tmp_path,
        doc,
        lambda wb: _overview(wb, "where", "b"),
        lambda wb: _overview(wb, "source_location", "s3://example-bucket/b"),
    )
    expected = copy.deepcopy(doc)
    expected["extensions"]["umf.transform"]["where"] = "b"
    _element(expected, "Orders")["extensions"]["umf.transform"]["source"]["location"] = (
        "s3://example-bucket/b"
    )
    assert result == expected


def _without_big_integer() -> Doc:
    doc = every_setting_document()
    del doc["x_custom"]["big"]
    return doc


def test_import_is_repeatable_through_the_cli(tmp_path: Path) -> None:
    from umf_transform.cli import main

    source = tmp_path / "doc.json"
    source.write_text(json.dumps(_without_big_integer()), encoding="utf-8")
    book, out = tmp_path / "doc.xlsx", tmp_path / "out.json"
    assert main(["export-excel", str(source), "--out", str(book)]) == 0
    assert main(["import-excel", str(book), "--out", str(out)]) == 0
    assert json.loads(out.read_text(encoding="utf-8")) == _without_big_integer()


def test_cli_refuses_an_integer_outside_the_core_numeric_profile(tmp_path: Path) -> None:
    from umf_transform.cli import main

    source = tmp_path / "doc.json"
    source.write_text(json.dumps(every_setting_document()), encoding="utf-8")
    with pytest.raises(ValueError, match="outside the interoperable numeric profile"):
        main(["export-excel", str(source), "--out", str(tmp_path / "doc.xlsx")])


def test_emptying_a_shown_default_changes_nothing(tmp_path: Path) -> None:
    doc = _simple_document()
    del _element(doc, "total")["nullability"]
    result = _reimport(
        tmp_path,
        doc,
        lambda wb: _overview(wb, "table_name", None),
        lambda wb: _overview(wb, "stage", None),
        lambda wb: _type(wb, "Columns", "total", "nullability", None),
    )
    assert result == doc


def test_fields_outside_the_record_members(tmp_path: Path) -> None:
    doc = _simple_document()
    _element(doc, "Orders")["members"] = [_ref("missing", "elsewhere")]
    assert _reimport(tmp_path, doc) == doc
    result = _reimport(tmp_path, doc, lambda wb: _move(wb, "Columns", "total", 2))
    assert [e["id"] for e in _module(result)["elements"]][:3] == ["total", "order_id", "note"]


def test_long_text_cells_stay_readable_and_exact(tmp_path: Path) -> None:
    doc = _simple_document()
    _element(doc, "note")["description"] = "word " * 100
    _element(doc, "total")["description"] = "ax005F_b"
    path = _export(tmp_path, doc)
    wb = openpyxl.load_workbook(path)
    # Excel shows "####" for a Text-formatted cell over 255 characters.
    assert _cell(wb, "Columns", "note", "description").number_format == "General"
    assert _cell(wb, "Columns", "total", "description").value.startswith("[kept in workbook:")
    assert import_workbook_to_umf(_change(path, lambda wb: None)) == doc

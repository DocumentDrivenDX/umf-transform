# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Tests for cleanroom bidirectional UMF 0.10.0 <-> Excel workbook conversion."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest

from umf_quality.baseline import generate_baseline_suite
from umf_transform.adapter import parse_transform_document
from umf_transform.compile import compile_documents
from umf_transform.excel import (
    REQUIRED_SHEETS,
    export_umf_to_workbook,
    import_workbook_to_umf,
)


def _orders_umf_document() -> dict[str, Any]:
    return {
        "umf": "0.10.0",
        "id": "urn:example:commerce:orders",
        "vocabularies": {
            "umf.transform": {"version": "0.1.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": "orders",
                "namespace": "urn:example:commerce:orders:",
                "elements": [
                    {
                        "id": "order_id",
                        "name": "order_id",
                        "kind": "field",
                        "scalarType": "string",
                        "cardinality": "one",
                        "nullability": "required",
                        "description": "Unique order identifier",
                        "extensions": {},
                    },
                    {
                        "id": "customer_id",
                        "name": "customer_id",
                        "kind": "field",
                        "scalarType": "string",
                        "cardinality": "one",
                        "nullability": "required",
                        "description": "Purchasing customer identifier",
                        "extensions": {},
                    },
                    {
                        "id": "ordered_on",
                        "name": "ordered_on",
                        "kind": "field",
                        "scalarType": "date",
                        "cardinality": "one",
                        "nullability": "required",
                        "description": "Calendar date order was placed",
                        "extensions": {
                            "umf.transform": {
                                "castFormat": "yyyy-MM-dd",
                                "fallbackFormats": ["MM/dd/yyyy", "yyyy/MM/dd"],
                            }
                        },
                    },
                    {
                        "id": "status",
                        "name": "status",
                        "kind": "field",
                        "scalarType": "string",
                        "cardinality": "one",
                        "nullability": "required",
                        "allowedValues": [
                            {"string": "pending"},
                            {"string": "shipped"},
                            {"string": "delivered"},
                        ],
                        "description": "Fulfillment lifecycle status",
                        "extensions": {},
                    },
                    {
                        "id": "total_amount",
                        "name": "total_amount",
                        "kind": "field",
                        "scalarType": "decimal",
                        "cardinality": "one",
                        "nullability": "required",
                        "facets": {
                            "range": {
                                "min": {"decimalToken": "0.01"},
                                "max": {"decimalToken": "99999.99"},
                            }
                        },
                        "description": "Order total",
                        "extensions": {},
                    },
                    {
                        "id": "item_count",
                        "name": "item_count",
                        "kind": "field",
                        "scalarType": "integer",
                        "cardinality": "one",
                        "nullability": "required",
                        "facets": {
                            "range": {
                                "min": {"integerToken": "0"},
                                "max": {"integerToken": "500"},
                            }
                        },
                        "description": "Number of line items",
                        "extensions": {},
                    },
                    {
                        "id": "promo_code",
                        "name": "promo_code",
                        "kind": "field",
                        "scalarType": "string",
                        "cardinality": "one",
                        "nullability": "absent-allowed",
                        "description": "Normalized promotional code",
                        "extensions": {
                            "umf.transform": {
                                "derivation": {"expression": "UPPER(TRIM(promo_code))"},
                            },
                            "umf.quality": {
                                "contextualNullability": {
                                    "ingested": True,
                                    "curated": False,
                                }
                            },
                        },
                    },
                    {
                        "id": "Orders",
                        "name": "Orders",
                        "kind": "record",
                        "members": [
                            {"module": "orders", "element": "order_id"},
                            {"module": "orders", "element": "customer_id"},
                            {"module": "orders", "element": "ordered_on"},
                            {"module": "orders", "element": "status"},
                            {"module": "orders", "element": "total_amount"},
                            {"module": "orders", "element": "item_count"},
                            {"module": "orders", "element": "promo_code"},
                        ],
                        "keys": [
                            {
                                "id": "pk_orders",
                                "name": "pk_orders",
                                "primary": True,
                                "fields": [{"module": "orders", "element": "order_id"}],
                            }
                        ],
                        "extensions": {},
                    },
                ],
                "extensions": {
                    "umf.transform": {
                        "stage": "ingested",
                        "output": {"tableName": "orders"},
                        "source": {"kind": "delimited", "relation": "raw_orders"},
                        "ingestion": {"mode": "merge"},
                        "foreignKeys": [
                            {
                                "column": "customer_id",
                                "referencesTable": "customers",
                                "referencesColumn": "customer_id",
                            }
                        ],
                    },
                    "umf.quality": {
                        "expectations": [
                            {
                                "id": "orders-row-count",
                                "expectationType": "expect_table_row_count_to_be_between",
                                "kwargs": {"min_value": 1},
                                "stage": "ingested",
                                "severity": "error",
                                "description": "Orders batch must contain at least one row",
                            }
                        ]
                    },
                },
            }
        ],
    }


def test_lazy_import_error_message(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setitem(sys.modules, "openpyxl", None)
    with pytest.raises(ImportError, match="pip install umf-transform\\[excel\\]"):
        export_umf_to_workbook(_orders_umf_document(), tmp_path / "orders.xlsx")

    with pytest.raises(ImportError, match="pip install umf-transform\\[excel\\]"):
        import_workbook_to_umf(tmp_path / "orders.xlsx")


def _apply_domain_expert_edits(openpyxl_mod: Any, xlsx_path: Path) -> None:
    wb = openpyxl_mod.load_workbook(xlsx_path)
    assert tuple(wb.sheetnames) == REQUIRED_SHEETS

    ws_cols = wb["Columns"]
    headers = [cell.value for cell in ws_cols[1]]
    name_idx = headers.index("name") + 1
    desc_idx = headers.index("description") + 1
    for row_idx in range(2, ws_cols.max_row + 1):
        if ws_cols.cell(row=row_idx, column=name_idx).value == "total_amount":
            ws_cols.cell(row=row_idx, column=desc_idx).value = "Gross order total in USD"

    ws_qual = wb["Quality"]
    ws_qual.append([
        "orders-total-nonnegative",
        "expect_column_values_to_be_between",
        "ingested",
        "warning",
        json.dumps({"column": "total_amount", "min_value": 0}),
        "Order totals must not be negative",
    ])
    wb.save(xlsx_path)


def _assert_reconstructed_orders(reconstructed: dict[str, Any]) -> None:
    assert reconstructed["umf"] == "0.10.0"
    assert reconstructed["id"] == "urn:example:commerce:orders"
    assert reconstructed["vocabularies"] == {
        "umf.transform": {"version": "0.1.0"},
        "umf.quality": {"version": "0.1.0"},
    }

    mod = reconstructed["modules"][0]
    by_id = {elem["id"]: elem for elem in mod["elements"]}
    assert by_id["total_amount"]["description"] == "Gross order total in USD"
    assert by_id["total_amount"]["facets"]["range"] == {
        "min": {"decimalToken": "0.01"},
        "max": {"decimalToken": "99999.99"},
    }
    assert by_id["item_count"]["facets"]["range"] == {
        "min": {"integerToken": "0"},
        "max": {"integerToken": "500"},
    }
    assert by_id["status"]["allowedValues"] == [
        {"string": "pending"},
        {"string": "shipped"},
        {"string": "delivered"},
    ]
    assert by_id["ordered_on"]["extensions"]["umf.transform"] == {
        "castFormat": "yyyy-MM-dd",
        "fallbackFormats": ["MM/dd/yyyy", "yyyy/MM/dd"],
    }
    assert by_id["promo_code"]["extensions"]["umf.transform"] == {
        "derivation": {"expression": "UPPER(TRIM(promo_code))"},
    }
    assert by_id["promo_code"]["extensions"]["umf.quality"] == {
        "contextualNullability": {"curated": False, "ingested": True},
    }
    assert all(
        elem["cardinality"] == "one" for elem in mod["elements"] if elem.get("kind") == "field"
    )
    assert by_id["Orders"]["keys"][0]["primary"] is True
    assert mod["extensions"]["umf.transform"]["foreignKeys"] == [
        {
            "column": "customer_id",
            "referencesTable": "customers",
            "referencesColumn": "customer_id",
        }
    ]


def test_orders_excel_roundtrip_with_expert_edits_and_compile(tmp_path: Path) -> None:
    openpyxl = pytest.importorskip("openpyxl")

    doc = _orders_umf_document()
    xlsx_path = tmp_path / "orders.xlsx"
    written_path = export_umf_to_workbook(doc, xlsx_path)
    assert written_path == xlsx_path
    assert xlsx_path.is_file()

    _apply_domain_expert_edits(openpyxl, xlsx_path)
    reconstructed = import_workbook_to_umf(xlsx_path)
    _assert_reconstructed_orders(reconstructed)

    spec = parse_transform_document(reconstructed)
    assert spec.table_name == "orders"
    assert spec.primary_key == ("order_id",)
    assert spec.source is not None
    assert spec.source.relation == "raw_orders"
    assert spec.source.mode == "incremental"

    suite = generate_baseline_suite(reconstructed, context="ingested")
    exp_types = {exp.expectation_type for exp in suite.expectations}
    assert "expect_table_row_count_to_be_between" in exp_types
    assert "expect_column_values_to_be_between" in exp_types
    assert any(exp.description == "Order totals must not be negative" for exp in suite.expectations)

    compiled_dir = tmp_path / "compiled"
    manifest = compile_documents(
        [reconstructed],
        compiled_dir,
        project_name="commerce_orders",
        outputs=("sql", "dbt", "quality"),
    )
    assert (compiled_dir / "manifest.json").is_file()
    assert (compiled_dir / "sql" / "ingested_orders.sql").is_file()
    assert (compiled_dir / "quality" / "orders.json").is_file()
    assert "ingested_orders" in manifest["topological_order"]


def test_export_and_import_determinism(tmp_path: Path) -> None:
    pytest.importorskip("openpyxl")

    doc = _orders_umf_document()
    first_xlsx = export_umf_to_workbook(doc, tmp_path / "first.xlsx")
    second_xlsx = export_umf_to_workbook(doc, tmp_path / "second.xlsx")

    imported_first = import_workbook_to_umf(first_xlsx)
    imported_second = import_workbook_to_umf(second_xlsx)
    assert imported_first == imported_second

    third_xlsx = export_umf_to_workbook(imported_first, tmp_path / "third.xlsx")
    imported_third = import_workbook_to_umf(third_xlsx)
    assert imported_third == imported_first


def test_import_validation_errors(tmp_path: Path) -> None:
    openpyxl = pytest.importorskip("openpyxl")

    missing_path = tmp_path / "does_not_exist.xlsx"
    with pytest.raises(FileNotFoundError, match="Workbook not found"):
        import_workbook_to_umf(missing_path)

    incomplete_xlsx = tmp_path / "missing_sheets.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Overview"
    ws.append(["field", "value"])
    ws.append(["table_name", "orders"])
    wb.create_sheet("Columns")
    wb.save(incomplete_xlsx)

    with pytest.raises(ValueError, match="Quality, Relationships"):
        import_workbook_to_umf(incomplete_xlsx)

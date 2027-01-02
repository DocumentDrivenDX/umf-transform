# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Tests for legacy TableSpec v1.0 migration and constraint-aware sample generation."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from umf_quality import (
    QualityStage,
    TabularQualityExecutor,
    generate_baseline_suite,
    is_field_nullable,
)
from umf_transform import cli
from umf_transform.adapter import parse_transform_document
from umf_transform.legacy_tablespec import (
    convert_legacy_tablespec,
    convert_legacy_tablespec_with_report,
)
from umf_transform.sample_data import generate_sample_rows


def _legacy_commerce_shipment() -> dict[str, object]:
    return {
        "version": "1.0",
        "table_name": "shipments",
        "description": "Commerce outbound shipment events",
        "primary_key": ["shipment_id"],
        "file_format": {
            "delimiter": "|",
            "header": True,
            "encoding": "utf-8",
        },
        "ingestion": {
            "mode": "incremental",
            "order_by": ["_load_ts"],
        },
        "columns": [
            {
                "name": "shipment_id",
                "data_type": "VARCHAR",
                "length": 32,
                "nullable": False,
                "description": "Unique shipment identifier",
            },
            {
                "name": "order_id",
                "data_type": "VARCHAR",
                "length": 32,
                "nullable": False,
            },
            {
                "name": "package_count",
                "data_type": "INTEGER",
                "nullable": False,
            },
            {
                "name": "weight_kg",
                "data_type": "DECIMAL",
                "precision": 10,
                "scale": 2,
                "nullable": {"raw": True, "ingested": False, "fulfillment": False},
            },
            {
                "name": "shipping_rate",
                "data_type": "FLOAT",
                "nullable": True,
            },
            {
                "name": "carrier_tier",
                "data_type": "CHAR",
                "length": 12,
                "nullable": False,
                "values": ["ground", "air", "freight"],
            },
            {
                "name": "ship_date",
                "data_type": "DATE",
                "format": "yyyy-MM-dd",
                "fallback_formats": ["MM/dd/yyyy"],
                "nullable": False,
            },
            {
                "name": "dispatched_at",
                "data_type": "TIMESTAMP",
                "format": "yyyy-MM-dd'T'HH:mm:ss",
                "nullable": True,
            },
            {
                "name": "is_insured",
                "data_type": "BOOLEAN",
                "nullable": False,
            },
            {
                "name": "notes",
                "data_type": "TEXT",
                "nullable": True,
            },
        ],
        "relationships": {
            "foreign_keys": [
                {
                    "column": "order_id",
                    "references_table": "orders",
                    "references_column": "order_id",
                }
            ]
        },
        "validation_rules": {
            "expectations": [
                {
                    "type": "expect_column_values_to_match_regex",
                    "kwargs": {"column": "shipment_id", "regex": "^SHP-[0-9]{5}$"},
                    "meta": {"validation_stage": "ingested", "severity": "error"},
                },
                {
                    "type": "expect_column_values_to_be_between",
                    "kwargs": {"column": "package_count", "min_value": 1, "max_value": 50},
                    "meta": {"validation_stage": "ingested", "severity": "warning"},
                },
            ]
        },
    }


def _legacy_gold_shipment_summary() -> dict[str, object]:
    return {
        "version": "1.0",
        "table_name": "shipment_summary",
        "description": "Curated gold shipment summary",
        "primary_key": ["shipment_id"],
        "derivations": {
            "base_table": "shipments",
            "source_tables": ["shipments", "carriers"],
        },
        "columns": [
            {
                "name": "shipment_id",
                "data_type": "VARCHAR",
                "length": 32,
                "nullable": False,
                "derivation": {"strategy": "primary_key"},
            },
            {
                "name": "carrier_name",
                "data_type": "VARCHAR",
                "length": 64,
                "nullable": False,
                "derivation": {
                    "candidates": [
                        {"table": "carriers", "column": "display_name", "priority": 1},
                        {"table": "shipments", "column": "carrier_tier", "priority": 2},
                    ],
                    "survivorship": {"strategy": "highest_priority"},
                },
            },
        ],
    }


def test_convert_legacy_tablespec_produces_canonical_umf_0_10_0() -> None:
    doc = convert_legacy_tablespec(_legacy_commerce_shipment())

    assert doc["umf"] == "0.10.0"
    assert doc["vocabularies"] == {
        "umf.transform": {"version": "0.2.0"},
        "umf.quality": {"version": "0.1.0"},
    }
    assert "extensions" not in doc

    module = doc["modules"][0]
    mod_tx = module["extensions"]["umf.transform"]
    assert mod_tx["stage"] == "ingested"
    assert mod_tx["output"]["tableName"] == "shipments"
    assert mod_tx["source"]["kind"] == "delimited"
    assert mod_tx["source"]["delimiter"] == "|"
    assert mod_tx["source"]["header"] is True
    assert mod_tx["ingestion"]["mode"] == "merge"

    mod_exps = module["extensions"]["umf.quality"]["expectations"]
    assert len(mod_exps) == 2
    assert mod_exps[0]["expectationType"] == "expect_column_values_to_match_regex"
    assert mod_exps[0]["stage"] == "ingested"
    assert mod_exps[0]["severity"] == "error"
    assert mod_exps[0]["id"]


def test_convert_legacy_tablespec_types_nullability_and_parsers() -> None:
    doc = convert_legacy_tablespec(_legacy_commerce_shipment())
    module = doc["modules"][0]
    by_id = {elem["id"]: elem for elem in module["elements"]}

    expected_types = {
        "shipment_id": "string",
        "package_count": "integer",
        "weight_kg": "decimal",
        "shipping_rate": "float",
        "carrier_tier": "string",
        "ship_date": "date",
        "dispatched_at": "timestamp",
        "is_insured": "boolean",
        "notes": "string",
    }
    for col_id, expected_scalar in expected_types.items():
        assert by_id[col_id]["scalarType"] == expected_scalar

    assert by_id["shipment_id"]["facets"]["length"] == {"max": 32, "unit": "unicode-scalar"}
    assert by_id["weight_kg"]["facets"] == {"precision": 10, "scale": 2}
    assert by_id["carrier_tier"]["allowedValues"] == [
        {"string": "ground"},
        {"string": "air"},
        {"string": "freight"},
    ]
    assert by_id["ship_date"]["extensions"]["umf.transform"] == {
        "castFormat": "yyyy-MM-dd",
        "fallbackFormats": ["MM/dd/yyyy"],
    }

    weight_elem = by_id["weight_kg"]
    assert weight_elem["extensions"]["umf.quality"]["contextualNullability"] == {
        "raw": True,
        "ingested": False,
        "fulfillment": False,
    }
    assert is_field_nullable(weight_elem, context="raw") is True
    assert is_field_nullable(weight_elem, context="ingested") is False

    record = by_id["Shipments"]
    assert record["keys"][0]["primary"] is True
    assert record["keys"][0]["fields"] == [{"module": "shipments", "element": "shipment_id"}]
    assert len(module["extensions"]["umf.transform"]["foreignKeys"]) == 1

    spec = parse_transform_document(doc)
    assert spec.table_name == "shipments"
    assert spec.primary_key == ("shipment_id",)
    assert spec.source is not None
    assert spec.source.mode == "incremental"

    suite = generate_baseline_suite(doc, context="ingested")
    assert suite.record_name == "Shipments"
    not_null_cols = {
        exp.column
        for exp in suite.for_stage(QualityStage.INGESTED)
        if exp.expectation_type == "expect_column_values_to_not_be_null"
    }
    assert {"shipment_id", "order_id", "package_count", "weight_kg"} <= not_null_cols


def test_convert_legacy_gold_derivations() -> None:
    gold_doc = convert_legacy_tablespec(_legacy_gold_shipment_summary())
    mod_tx = gold_doc["modules"][0]["extensions"]["umf.transform"]
    assert mod_tx["stage"] == "gold"
    assert mod_tx["dependencies"] == ["shipments", "carriers"]

    by_id = {elem["id"]: elem for elem in gold_doc["modules"][0]["elements"]}
    carrier_deriv = by_id["carrier_name"]["extensions"]["umf.transform"]["derivation"]
    assert carrier_deriv["survivorship"]["strategy"] == "highest_priority"
    assert carrier_deriv["candidates"][0]["sourceRef"] == {
        "module": "carriers",
        "element": "display_name",
    }

    spec = parse_transform_document(gold_doc)
    assert spec.role.value == "gold"
    assert spec.dependencies == ("shipments", "carriers")


def test_migration_keeps_a_lone_source_column(tmp_path: Path) -> None:
    from umf_transform.compile import compile_documents

    doc = convert_legacy_tablespec({
        "version": "1.0",
        "table_name": "customers",
        "columns": [{"name": "customer_id", "data_type": "VARCHAR", "source_column": "cust_id"}],
    })
    element = next(e for e in doc["modules"][0]["elements"] if e["id"] == "customer_id")
    assert element["extensions"]["umf.transform"] == {"sourceColumn": "cust_id"}

    compile_documents([doc], tmp_path, project_name="p")
    sql = (tmp_path / "sql/ingested_customers.sql").read_text(encoding="utf-8")
    assert "TRY_CAST(`cust_id` AS STRING) AS `customer_id`" in sql


def test_generate_sample_rows_determinism_and_quality_pass() -> None:
    commerce_doc = {
        "umf": "0.10.0",
        "id": "commerce.warehouse_orders",
        "vocabularies": {"umf.quality": {"version": "0.1.0"}},
        "modules": [
            {
                "id": "warehouse_orders",
                "namespace": "commerce.warehouse",
                "elements": [
                    {
                        "id": "order_id",
                        "name": "order_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {"umf.quality": {"pattern": "^ORD-[0-9]{4}$"}},
                    },
                    {
                        "id": "status",
                        "name": "status",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "allowedValues": [
                            {"string": "pending"},
                            {"string": "packed"},
                            {"string": "shipped"},
                        ],
                        "extensions": {},
                    },
                    {
                        "id": "item_count",
                        "name": "item_count",
                        "kind": "field",
                        "scalarType": "integer",
                        "nullability": "required",
                        "facets": {
                            "range": {
                                "min": {"integerToken": "1"},
                                "max": {"integerToken": "25"},
                                "minInclusive": True,
                                "maxInclusive": True,
                            }
                        },
                        "extensions": {},
                    },
                    {
                        "id": "weight_kg",
                        "name": "weight_kg",
                        "kind": "field",
                        "scalarType": "decimal",
                        "nullability": "absent-allowed",
                        "facets": {
                            "precision": 8,
                            "scale": 2,
                            "range": {
                                "min": {"decimalToken": "0.5"},
                                "max": {"decimalToken": "100.0"},
                                "minInclusive": True,
                                "maxInclusive": True,
                            },
                        },
                        "extensions": {
                            "umf.quality": {
                                "contextualNullability": {"raw": True, "ingested": False}
                            }
                        },
                    },
                    {
                        "id": "sku_code",
                        "name": "sku_code",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "facets": {"length": {"min": 4, "max": 10, "unit": "unicode-scalar"}},
                        "extensions": {},
                    },
                    {
                        "id": "WarehouseOrder",
                        "name": "WarehouseOrder",
                        "kind": "record",
                        "members": [
                            {"module": "warehouse_orders", "element": "order_id"},
                            {"module": "warehouse_orders", "element": "status"},
                            {"module": "warehouse_orders", "element": "item_count"},
                            {"module": "warehouse_orders", "element": "weight_kg"},
                            {"module": "warehouse_orders", "element": "sku_code"},
                        ],
                        "keys": [
                            {
                                "id": "pk_wh_order",
                                "name": "pk_wh_order",
                                "primary": True,
                                "fields": [{"module": "warehouse_orders", "element": "order_id"}],
                            }
                        ],
                        "extensions": {},
                    },
                ],
            }
        ],
    }

    rows_a = generate_sample_rows(commerce_doc, count=12, seed=42, context="ingested")
    rows_b = generate_sample_rows(commerce_doc, count=12, seed=42, context="ingested")
    rows_c = generate_sample_rows(commerce_doc, count=12, seed=99, context="ingested")

    assert rows_a == rows_b
    assert rows_a != rows_c
    assert len(rows_a) == 12

    order_ids = [r["order_id"] for r in rows_a]
    assert len(set(order_ids)) == 12
    assert all(re.search(r"^ORD-[0-9]{4}$", oid) for oid in order_ids)
    assert all(r["status"] in {"pending", "packed", "shipped"} for r in rows_a)
    assert all(1 <= r["item_count"] <= 25 for r in rows_a)
    assert all(0.5 <= r["weight_kg"] <= 100.0 for r in rows_a)
    assert all(4 <= len(r["sku_code"]) <= 10 for r in rows_a)

    suite = generate_baseline_suite(commerce_doc, context="ingested")
    result = TabularQualityExecutor().evaluate(suite, rows_a, stage="ingested")
    assert result.passed is True
    assert result.failed_results() == []


def test_sample_rows_from_migrated_legacy_spec_pass_quality() -> None:
    migrated = convert_legacy_tablespec(_legacy_commerce_shipment())
    rows = generate_sample_rows(migrated, count=8, seed=7, context="ingested")
    assert len(rows) == 8
    assert all(re.search(r"^SHP-[0-9]{5}$", r["shipment_id"]) for r in rows)

    suite = generate_baseline_suite(migrated, context="ingested")
    result = TabularQualityExecutor().evaluate(suite, rows, stage="ingested")
    assert result.passed is True
    assert result.failed_results() == []


def _legacy_with_domain_types() -> dict[str, object]:
    legacy = _legacy_commerce_shipment()
    columns = [dict(c) for c in legacy["columns"]]  # type: ignore[attr-defined]
    by_name = {c["name"]: c for c in columns}
    by_name["weight_kg"]["domain_type"] = "mass_kg"
    by_name["shipping_rate"]["domain_type"] = "currency_usd"
    by_name["notes"]["domain_type"] = None
    legacy["columns"] = columns
    return legacy


_DOMAIN_TYPES = {
    "mass_kg": {"description": "Gross package mass in kilograms."},
    "currency_usd": {"description": "Amount in US dollars.", "unit": "USD"},
    "unused_type": {"description": "Not referenced by the table."},
}


def test_convert_legacy_tablespec_retains_domain_types_and_definitions() -> None:
    doc, diagnostics = convert_legacy_tablespec_with_report(
        _legacy_with_domain_types(), domain_types=_DOMAIN_TYPES
    )
    mod_tx = doc["modules"][0]["extensions"]["umf.transform"]
    assert mod_tx["legacyTableSpec"] == {
        "domainTypes": {"weight_kg": "mass_kg", "shipping_rate": "currency_usd"},
        "domainTypeDefinitions": {
            "currency_usd": {"description": "Amount in US dollars.", "unit": "USD"},
            "mass_kg": {"description": "Gross package mass in kilograms."},
        },
    }
    columns = _legacy_with_domain_types()["columns"]
    index = {c["name"]: i for i, c in enumerate(columns)}  # type: ignore[union-attr]
    assert [(d["severity"], d["code"], d["path"]) for d in diagnostics] == [
        ("info", "TABLESPEC_DOMAIN_TYPE_RETAINED", f"/columns/{index['weight_kg']}/domain_type"),
        (
            "info",
            "TABLESPEC_DOMAIN_TYPE_RETAINED",
            f"/columns/{index['shipping_rate']}/domain_type",
        ),
    ]
    # No core semanticTypes reference is inferred from a native domain_type (CONTRACT-078).
    assert all("semanticTypes" not in e for e in doc["modules"][0]["elements"])
    # The retained member does not disturb compilation.
    assert parse_transform_document(doc).table_name == "shipments"


def test_convert_legacy_tablespec_reports_missing_domain_type_definitions() -> None:
    legacy = _legacy_with_domain_types()
    doc, diagnostics = convert_legacy_tablespec_with_report(legacy)
    retained = doc["modules"][0]["extensions"]["umf.transform"]["legacyTableSpec"]
    assert retained == {"domainTypes": {"weight_kg": "mass_kg", "shipping_rate": "currency_usd"}}
    warnings = [d for d in diagnostics if d["severity"] == "warning"]
    assert [d["code"] for d in warnings] == ["TABLESPEC_DOMAIN_TYPE_DEFINITIONS_NOT_SUPPLIED"]
    assert "currency_usd, mass_kg" in warnings[0]["message"]

    _, partial = convert_legacy_tablespec_with_report(
        legacy, domain_types={"mass_kg": _DOMAIN_TYPES["mass_kg"]}
    )
    undefined = [d for d in partial if d["code"] == "TABLESPEC_DOMAIN_TYPE_UNDEFINED"]
    assert len(undefined) == 1
    assert "'currency_usd'" in undefined[0]["message"]

    # The plain converter returns the same document without the report.
    assert convert_legacy_tablespec(legacy) == doc


def test_convert_legacy_tablespec_without_domain_types_is_unchanged() -> None:
    doc, diagnostics = convert_legacy_tablespec_with_report(_legacy_commerce_shipment())
    assert "legacyTableSpec" not in doc["modules"][0]["extensions"]["umf.transform"]
    assert diagnostics == []


def test_migrate_tablespec_cli_retains_domain_pack_definitions(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    spec_path = tmp_path / "shipments.json"
    spec_path.write_text(json.dumps(_legacy_with_domain_types()), encoding="utf-8")
    pack_path = tmp_path / "pack.json"
    pack_path.write_text(
        json.dumps({"id": "logistics", "version": "1.0.0", "domain_types": _DOMAIN_TYPES}),
        encoding="utf-8",
    )
    out_path = tmp_path / "out" / "shipments.umf.json"

    rc = cli.main([
        "migrate-tablespec",
        str(spec_path),
        "--out",
        str(out_path),
        "--domain-pack",
        str(pack_path),
    ])
    assert rc == 0
    status = json.loads(capsys.readouterr().out)
    assert [d["code"] for d in status["diagnostics"]] == ["TABLESPEC_DOMAIN_TYPE_RETAINED"] * 2

    written = json.loads(out_path.read_text(encoding="utf-8"))
    retained = written["modules"][0]["extensions"]["umf.transform"]["legacyTableSpec"]
    assert sorted(retained["domainTypeDefinitions"]) == ["currency_usd", "mass_kg"]

    bad_pack = tmp_path / "bad.json"
    bad_pack.write_text(json.dumps({"id": "logistics"}), encoding="utf-8")
    assert (
        cli.main([
            "migrate-tablespec",
            str(spec_path),
            "--out",
            str(out_path),
            "--domain-pack",
            str(bad_pack),
        ])
        == 1
    )


def _migrate(
    tmp_path: Path, spec_text: str, *packs: tuple[str, str], spec_name: str = "shipments.yaml"
) -> tuple[int, Path]:
    spec_path = tmp_path / spec_name
    spec_path.write_text(spec_text, encoding="utf-8")
    args = ["migrate-tablespec", str(spec_path), "--out", str(tmp_path / "out" / "s.umf.json")]
    for name, text in packs:
        pack_path = tmp_path / name
        pack_path.write_text(text, encoding="utf-8")
        args += ["--domain-pack", str(pack_path)]
    return cli.main(args), tmp_path / "out" / "s.umf.json"


_YAML_SPEC = """\
table_name: shipments
columns:
  - {name: shipment_id, data_type: VARCHAR, nullable: false}
  - {name: weight_kg, data_type: DECIMAL, domain_type: mass_kg}
  - {name: status, data_type: VARCHAR, domain_type: status_code}
"""


def test_migrate_cli_yaml_pack_with_dates_and_mixed_keys_is_json_safe(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pack = """\
domain_types:
  mass_kg: {description: Gross mass, valid_from: 2020-01-01}
  status_code:
    codes: {"1": Active, UNK: Unknown, no: Negative}
"""
    unquoted = pack.replace('"1"', "1")
    assert _migrate(tmp_path, _YAML_SPEC, ("pack.yaml", unquoted))[0] == 1
    assert "Mappings require string keys" in capsys.readouterr().err
    rc, out = _migrate(tmp_path, _YAML_SPEC, ("pack.yaml", pack))
    assert rc == 0
    defs = json.loads(out.read_text(encoding="utf-8"))["modules"][0]["extensions"]["umf.transform"][
        "legacyTableSpec"
    ]["domainTypeDefinitions"]
    assert defs["mass_kg"]["valid_from"] == "2020-01-01"
    assert defs["status_code"]["codes"] == {"1": "Active", "UNK": "Unknown", "no": "Negative"}


def test_domain_type_definitions_are_copied_not_aliased() -> None:
    registry = {"mass_kg": {"description": "Gross mass", "tags": ["a"]}}
    doc, _ = convert_legacy_tablespec_with_report(
        _legacy_with_domain_types(), domain_types=registry
    )
    defs = doc["modules"][0]["extensions"]["umf.transform"]["legacyTableSpec"][
        "domainTypeDefinitions"
    ]
    defs["mass_kg"]["tags"].append("b")
    defs["mass_kg"]["description"] = "changed"
    assert registry == {"mass_kg": {"description": "Gross mass", "tags": ["a"]}}


@pytest.mark.parametrize("value", ["", "   ", None])
def test_blank_domain_type_is_treated_as_absent(value: object) -> None:
    legacy = _legacy_with_domain_types()
    for col in legacy["columns"]:  # type: ignore[attr-defined]
        col["domain_type"] = value
    doc, diagnostics = convert_legacy_tablespec_with_report(legacy, domain_types={})
    assert "legacyTableSpec" not in doc["modules"][0]["extensions"]["umf.transform"]
    assert diagnostics == []


@pytest.mark.parametrize("value", [False, True, 3, {"id": "mass_kg"}, ["mass_kg"]])
def test_non_string_domain_type_is_reported_not_retained(value: object) -> None:
    legacy = _legacy_with_domain_types()
    for col in legacy["columns"]:  # type: ignore[attr-defined]
        if col["name"] == "weight_kg":
            col["domain_type"] = value
    for registry in (None, _DOMAIN_TYPES):
        doc, diagnostics = convert_legacy_tablespec_with_report(legacy, domain_types=registry)
        retained = doc["modules"][0]["extensions"]["umf.transform"]["legacyTableSpec"]
        assert retained["domainTypes"] == {"shipping_rate": "currency_usd"}
        assert [d["code"] for d in diagnostics if d["severity"] == "warning"].count(
            "TABLESPEC_DOMAIN_TYPE_INVALID"
        ) == 1
        assert not any("not supplied for ;" in d["message"] for d in diagnostics)


def test_domain_types_must_be_a_mapping() -> None:
    with pytest.raises(TypeError, match="domain_types must be a mapping"):
        convert_legacy_tablespec_with_report(
            _legacy_with_domain_types(),
            domain_types={"mass_kg"},  # type: ignore[arg-type]
        )


def test_invalid_definition_entries_are_reported() -> None:
    _, diagnostics = convert_legacy_tablespec_with_report(
        _legacy_with_domain_types(),
        domain_types={"mass_kg": None, "currency_usd": {"description": "USD"}},
    )
    invalid = [d for d in diagnostics if d["code"] == "TABLESPEC_DOMAIN_TYPE_DEFINITION_INVALID"]
    assert len(invalid) == 1
    assert "'mass_kg'" in invalid[0]["message"]


def test_no_matching_definitions_omits_domain_type_definitions() -> None:
    for registry in ({}, {"unrelated": {"description": "x"}}):
        doc, diagnostics = convert_legacy_tablespec_with_report(
            _legacy_with_domain_types(), domain_types=registry
        )
        retained = doc["modules"][0]["extensions"]["umf.transform"]["legacyTableSpec"]
        assert "domainTypeDefinitions" not in retained
        assert [d["code"] for d in diagnostics].count("TABLESPEC_DOMAIN_TYPE_UNDEFINED") == 2


def test_duplicate_column_names_keep_diagnostics_consistent() -> None:
    legacy = _legacy_with_domain_types()
    legacy["columns"] = [
        {"name": "weight_kg", "data_type": "DECIMAL", "domain_type": "mass_lb"},
        {"name": "weight_kg", "data_type": "DECIMAL", "domain_type": "mass_kg"},
    ]
    doc, diagnostics = convert_legacy_tablespec_with_report(legacy, domain_types=_DOMAIN_TYPES)
    retained = doc["modules"][0]["extensions"]["umf.transform"]["legacyTableSpec"]
    assert retained["domainTypes"] == {"weight_kg": "mass_kg"}
    kept = [d for d in diagnostics if d["code"] == "TABLESPEC_DOMAIN_TYPE_RETAINED"]
    assert [d["path"] for d in kept] == ["/columns/1/domain_type"]
    assert "mass_lb" not in json.dumps(diagnostics)

    legacy["columns"][1]["domain_type"] = None
    doc, diagnostics = convert_legacy_tablespec_with_report(legacy, domain_types=_DOMAIN_TYPES)
    assert "legacyTableSpec" not in doc["modules"][0]["extensions"]["umf.transform"]
    assert diagnostics == []


def test_diagnostic_paths_keep_raw_indices_across_unnamed_columns() -> None:
    legacy = _legacy_with_domain_types()
    legacy["columns"] = [
        {"data_type": "VARCHAR"},
        {"name": "weight_kg", "data_type": "DECIMAL", "domain_type": "mass_kg"},
        {"name": "shipping_rate", "data_type": "DECIMAL", "domain_type": "mass_kg"},
    ]
    doc, diagnostics = convert_legacy_tablespec_with_report(legacy, domain_types=_DOMAIN_TYPES)
    assert [d["path"] for d in diagnostics if d["severity"] == "info"] == [
        "/columns/1/domain_type",
        "/columns/2/domain_type",
    ]
    retained = doc["modules"][0]["extensions"]["umf.transform"]["legacyTableSpec"]
    assert list(retained["domainTypeDefinitions"]) == ["mass_kg"]  # shared type deduplicated


def test_yaml_boolean_domain_type_is_reported_by_cli(tmp_path: Path) -> None:
    spec = _YAML_SPEC.replace("domain_type: status_code", "domain_type: true")
    rc, out = _migrate(tmp_path, spec, ("pack.json", json.dumps({"domain_types": _DOMAIN_TYPES})))
    assert rc == 0
    written = json.loads(out.read_text(encoding="utf-8"))
    retained = written["modules"][0]["extensions"]["umf.transform"]["legacyTableSpec"]
    assert retained["domainTypes"] == {"weight_kg": "mass_kg"}


def test_migrate_cli_error_paths(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    good_pack = ("pack.json", json.dumps({"domain_types": _DOMAIN_TYPES}))
    cases = [
        ((_YAML_SPEC, ("missing.json", "")), "domain pack has no domain_types mapping"),
        ((_YAML_SPEC, ("bad.yaml", "domain_types: [unclosed")), "not valid YAML/JSON"),
        ((_YAML_SPEC, ("list.yaml", "- a\n- b\n")), "no domain_types mapping"),
        ((_YAML_SPEC, ("empty.yaml", "")), "no domain_types mapping"),
        (
            (_YAML_SPEC, ("bool.yaml", "domain_types:\n  true: {description: x}\n")),
            "require string keys",
        ),
        (("a: [unclosed", good_pack), "legacy spec is not valid YAML/JSON"),
    ]
    for (spec, pack), expected in cases:
        rc, _ = _migrate(tmp_path, spec, pack)
        assert rc == 1, expected
        assert expected in capsys.readouterr().err
    (tmp_path / "shipments.yaml").write_text(_YAML_SPEC, encoding="utf-8")
    assert (
        cli.main([
            "migrate-tablespec",
            str(tmp_path / "shipments.yaml"),
            "--out",
            str(tmp_path / "o.json"),
            "--domain-pack",
            str(tmp_path / "nope.json"),
        ])
        == 1
    )
    assert "domain pack not found" in capsys.readouterr().err


def test_migrate_cli_without_pack_warns(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rc, _ = _migrate(tmp_path, _YAML_SPEC)
    assert rc == 0
    codes = [d["code"] for d in json.loads(capsys.readouterr().out)["diagnostics"]]
    assert "TABLESPEC_DOMAIN_TYPE_DEFINITIONS_NOT_SUPPLIED" in codes


def test_migrate_cli_merges_repeated_domain_packs(tmp_path: Path) -> None:
    pack_a = ("a.json", json.dumps({"domain_types": {"mass_kg": {"description": "Mass"}}}))
    pack_b = ("b.json", json.dumps({"domain_types": {"status_code": {"description": "Status"}}}))
    rc, out = _migrate(tmp_path, _YAML_SPEC, pack_a, pack_b)
    assert rc == 0
    retained = json.loads(out.read_text(encoding="utf-8"))["modules"][0]["extensions"][
        "umf.transform"
    ]["legacyTableSpec"]
    assert sorted(retained["domainTypeDefinitions"]) == ["mass_kg", "status_code"]


def test_migrate_cli_rejects_conflicting_pack_definitions(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pack_a = ("a.json", json.dumps({"domain_types": {"mass_kg": {"description": "Mass"}}}))
    same = ("b.json", json.dumps({"domain_types": {"mass_kg": {"description": "Mass"}}}))
    other = ("c.json", json.dumps({"domain_types": {"mass_kg": {"description": "Other"}}}))
    assert _migrate(tmp_path, _YAML_SPEC, pack_a, same)[0] == 0
    capsys.readouterr()
    assert _migrate(tmp_path, _YAML_SPEC, pack_a, other)[0] == 1
    assert "defined differently" in capsys.readouterr().err


def test_domain_type_does_not_change_compilation_or_quality_or_samples(tmp_path: Path) -> None:
    from umf_transform.compile import compile_documents

    plain = convert_legacy_tablespec(_legacy_commerce_shipment())
    annotated = convert_legacy_tablespec(_legacy_with_domain_types(), domain_types=_DOMAIN_TYPES)
    assert "semanticTypes" not in json.dumps(annotated.get("modules")), "no inferred reference"
    assert generate_baseline_suite(plain, context="ingested") == generate_baseline_suite(
        annotated, context="ingested"
    )
    assert generate_sample_rows(plain, count=5) == generate_sample_rows(annotated, count=5)
    outputs = ("sql", "dbt", "quality")
    m_plain = compile_documents([plain], tmp_path / "plain", outputs=outputs)
    m_annot = compile_documents([annotated], tmp_path / "annot", outputs=outputs)
    assert m_plain["files"].keys() == m_annot["files"].keys()
    for rel in m_plain["files"]:
        assert (tmp_path / "plain" / rel).read_bytes() == (tmp_path / "annot" / rel).read_bytes()


def test_legacy_table_spec_survives_excel_round_trip(tmp_path: Path) -> None:
    pytest.importorskip("openpyxl")
    from umf_transform.excel import export_umf_to_workbook, import_workbook_to_umf

    doc = convert_legacy_tablespec(_legacy_with_domain_types(), domain_types=_DOMAIN_TYPES)
    path = export_umf_to_workbook(doc, tmp_path / "shipments.xlsx")
    back = import_workbook_to_umf(path)
    original = doc["modules"][0]["extensions"]["umf.transform"]["legacyTableSpec"]
    assert back["modules"][0]["extensions"]["umf.transform"]["legacyTableSpec"] == original

    plain = convert_legacy_tablespec(_legacy_commerce_shipment())
    back_plain = import_workbook_to_umf(export_umf_to_workbook(plain, tmp_path / "plain.xlsx"))
    assert "legacyTableSpec" not in back_plain["modules"][0]["extensions"]["umf.transform"]

# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Tests for ADR-012 backbone, SQL runtime, DuckDB execution, and CLI."""

from __future__ import annotations

import ast
import datetime
import decimal
import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from umf_transform import cli
from umf_transform.backbone import (
    BackboneRunResult,
    run_committed_artifacts,
    verify_manifest_digests,
)
from umf_transform.compile import compile_documents
from umf_transform.sql_runtime import adapt_sql_for_duckdb, split_sql_statements


def _customers_doc() -> dict[str, object]:
    return {
        "umf": "0.10.0",
        "id": "commerce.customers",
        "vocabularies": {
            "umf.transform": {"version": "0.1.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": "customers",
                "namespace": "commerce.customers",
                "extensions": {
                    "umf.transform": {
                        "stage": "ingested",
                        "output": {"tableName": "customers"},
                        "source": {
                            "kind": "delimited",
                            "relation": "raw_customers",
                        },
                        "ingestion": {"mode": "snapshot"},
                    }
                },
                "elements": [
                    {
                        "id": "customer_id",
                        "name": "customer_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {},
                    },
                    {
                        "id": "tier",
                        "name": "tier",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "allowedValues": [
                            {"string": "standard"},
                            {"string": "preferred"},
                            {"string": "enterprise"},
                        ],
                        "extensions": {},
                    },
                    {
                        "id": "signup_date",
                        "name": "signup_date",
                        "kind": "field",
                        "scalarType": "date",
                        "nullability": "required",
                        "extensions": {
                            "umf.transform": {
                                "castFormat": "yyyy-MM-dd",
                                "fallbackFormats": ["MM/dd/yyyy"],
                            }
                        },
                    },
                    {
                        "id": "Customer",
                        "name": "Customer",
                        "kind": "record",
                        "members": [
                            {"module": "customers", "element": "customer_id"},
                            {"module": "customers", "element": "tier"},
                            {"module": "customers", "element": "signup_date"},
                        ],
                        "keys": [
                            {
                                "id": "pk_customer",
                                "name": "pk_customer",
                                "primary": True,
                                "fields": [{"module": "customers", "element": "customer_id"}],
                            }
                        ],
                        "extensions": {},
                    },
                ],
            }
        ],
    }


def _orders_doc() -> dict[str, object]:
    return {
        "umf": "0.10.0",
        "id": "commerce.orders",
        "vocabularies": {
            "umf.transform": {"version": "0.1.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": "orders",
                "namespace": "commerce.orders",
                "extensions": {
                    "umf.transform": {
                        "stage": "ingested",
                        "output": {"tableName": "orders"},
                        "source": {
                            "kind": "delimited",
                            "relation": "raw_orders",
                        },
                        "ingestion": {"mode": "overwrite"},
                    }
                },
                "elements": [
                    {
                        "id": "order_id",
                        "name": "order_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {},
                    },
                    {
                        "id": "customer_id",
                        "name": "customer_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {},
                    },
                    {
                        "id": "total_cents",
                        "name": "total_cents",
                        "kind": "field",
                        "scalarType": "integer",
                        "nullability": "required",
                        "facets": {
                            "range": {
                                "min": {"integerToken": "0"},
                                "max": {"integerToken": "10000000"},
                                "minInclusive": True,
                                "maxInclusive": True,
                            }
                        },
                        "extensions": {},
                    },
                    {
                        "id": "shipping_region",
                        "name": "shipping_region",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "absent-allowed",
                        "extensions": {
                            "umf.quality": {
                                "contextualNullability": {"raw": True, "ingested": False}
                            }
                        },
                    },
                    {
                        "id": "Order",
                        "name": "Order",
                        "kind": "record",
                        "members": [
                            {"module": "orders", "element": "order_id"},
                            {"module": "orders", "element": "customer_id"},
                            {"module": "orders", "element": "total_cents"},
                            {"module": "orders", "element": "shipping_region"},
                        ],
                        "keys": [
                            {
                                "id": "pk_order",
                                "name": "pk_order",
                                "primary": True,
                                "fields": [{"module": "orders", "element": "order_id"}],
                            }
                        ],
                        "extensions": {},
                    },
                ],
            }
        ],
    }


def _customer_order_summary_doc() -> dict[str, object]:
    return {
        "umf": "0.10.0",
        "id": "commerce.customer_order_summary",
        "vocabularies": {
            "umf.transform": {"version": "0.1.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": "customer_order_summary",
                "namespace": "commerce.gold",
                "extensions": {
                    "umf.transform": {
                        "stage": "gold",
                        "output": {"tableName": "customer_order_summary"},
                        "dependencies": [
                            {"module": "customers"},
                            {"module": "orders"},
                        ],
                        "baseTable": "customers",
                        "baseAlias": "c",
                        "joins": [
                            {
                                "table": "orders",
                                "alias": "o",
                                "joinType": "LEFT",
                                "on": "c.customer_id = o.customer_id",
                            }
                        ],
                        "survivorship": {
                            "strategy": "coalesce",
                            "rules": [
                                {
                                    "column": "preferred_tier",
                                    "sources": ["c.tier"],
                                    "default": "'standard'",
                                }
                            ],
                        },
                        "groupBy": ["c.customer_id", "COALESCE(c.tier, 'standard')"],
                    }
                },
                "elements": [
                    {
                        "id": "customer_id",
                        "name": "customer_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {
                            "umf.transform": {"derivation": {"expression": "c.customer_id"}}
                        },
                    },
                    {
                        "id": "preferred_tier",
                        "name": "preferred_tier",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {},
                    },
                    {
                        "id": "order_count",
                        "name": "order_count",
                        "kind": "field",
                        "scalarType": "integer",
                        "nullability": "required",
                        "extensions": {
                            "umf.transform": {"derivation": {"expression": "COUNT(o.order_id)"}}
                        },
                    },
                    {
                        "id": "total_spend_cents",
                        "name": "total_spend_cents",
                        "kind": "field",
                        "scalarType": "integer",
                        "nullability": "required",
                        "extensions": {
                            "umf.transform": {
                                "derivation": {"expression": "COALESCE(SUM(o.total_cents), 0)"}
                            }
                        },
                    },
                    {
                        "id": "CustomerOrderSummary",
                        "name": "CustomerOrderSummary",
                        "kind": "record",
                        "members": [
                            {"module": "customer_order_summary", "element": "customer_id"},
                            {"module": "customer_order_summary", "element": "preferred_tier"},
                            {"module": "customer_order_summary", "element": "order_count"},
                            {"module": "customer_order_summary", "element": "total_spend_cents"},
                        ],
                        "keys": [
                            {
                                "id": "pk_summary",
                                "name": "pk_summary",
                                "primary": True,
                                "fields": [
                                    {"module": "customer_order_summary", "element": "customer_id"}
                                ],
                            }
                        ],
                        "extensions": {},
                    },
                ],
            }
        ],
    }


def _commerce_docs() -> list[dict[str, object]]:
    return [_customer_order_summary_doc(), _orders_doc(), _customers_doc()]


def _raw_commerce_inputs() -> dict[str, list[dict[str, object]]]:
    return {
        "raw_customers": [
            {
                "customer_id": "C-1",
                "tier": "preferred",
                "signup_date": "2026-01-15",
                "_load_ts": "2026-01-16T09:00:00",
            },
            {
                "customer_id": "C-2",
                "tier": "standard",
                "signup_date": "02/20/2026",
                "_load_ts": "2026-02-20T10:00:00",
            },
            {
                "customer_id": "C-3",
                "tier": "enterprise",
                "signup_date": "2026-03-01",
                "_load_ts": "2026-03-01T11:00:00",
            },
        ],
        "raw_orders": [
            {
                "order_id": "O-101",
                "customer_id": "C-1",
                "total_cents": "1500",
                "shipping_region": "us-east",
            },
            {
                "order_id": "O-102",
                "customer_id": "C-1",
                "total_cents": "2500",
                "shipping_region": "us-west",
            },
            {
                "order_id": "O-103",
                "customer_id": "C-2",
                "total_cents": "750",
                "shipping_region": "eu-central",
            },
        ],
    }


def test_backbone_and_sql_runtime_encapsulation_ast() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    runtime_files = [
        repo_root / "packages/umf-transform/src/umf_transform/backbone.py",
        repo_root / "packages/umf-transform/src/umf_transform/sql_runtime.py",
    ]
    forbidden_prefixes = (
        "umf_transform.adapter",
        "umf_transform.emitters",
        "umf_transform.compile",
    )

    for path in runtime_files:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith(forbidden_prefixes), (
                        f"{path.name} imports forbidden module {alias.name}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith(forbidden_prefixes), (
                    f"{path.name} imports from forbidden module {node.module}"
                )


def test_split_sql_statements_quote_and_comment_aware() -> None:
    sql = (
        "-- header; ignored\n"
        "SELECT 'a;b' AS x, 'it''s;ok' AS y;\n"
        '/* block; comment */ SELECT "col;name" FROM tbl;\n'
        "-- trailing; comment only\n"
    )
    stmts = split_sql_statements(sql)
    assert len(stmts) == 2
    assert "'a;b'" in stmts[0]
    assert "'it''s;ok'" in stmts[0]
    assert '"col;name"' in stmts[1]


def test_adapt_sql_for_duckdb_normalizes_casts_and_temporal_formats() -> None:
    src = (
        "-- comment TRY_TO_DATE(x, 'yyyy-MM-dd') STRING\n"
        "SELECT TRY_CAST(id AS STRING), "
        "COALESCE(TRY_TO_DATE(dt, 'yyyy-MM-dd'), TRY_TO_DATE(dt, 'MM/dd/yyyy')), "
        "TRY_TO_TIMESTAMP(ts, 'yyyy-MM-dd HH:mm:ss'), "
        "'STRING' AS literal_val"
    )
    adapted = adapt_sql_for_duckdb(src)
    assert "-- comment TRY_TO_DATE(x, 'yyyy-MM-dd') STRING" in adapted
    assert "TRY_CAST(id AS VARCHAR)" in adapted
    assert "CAST(TRY_STRPTIME(CAST(dt AS VARCHAR), '%Y-%m-%d') AS DATE)" in adapted
    assert "CAST(TRY_STRPTIME(CAST(dt AS VARCHAR), '%m/%d/%Y') AS DATE)" in adapted
    assert "TRY_STRPTIME(CAST(ts AS VARCHAR), '%Y-%m-%d %H:%M:%S')" in adapted
    assert "'STRING' AS literal_val" in adapted


def test_digest_tamper_fails_closed(tmp_path: Path) -> None:
    out_dir = tmp_path / "artifacts"
    compile_documents(_commerce_docs(), out_dir, project_name="commerce_pipe")

    manifest = verify_manifest_digests(out_dir)
    assert manifest["project_name"] == "commerce_pipe"

    sql_path = out_dir / "sql/ingested_customers.sql"
    sql_path.write_text(sql_path.read_text(encoding="utf-8") + "\n-- tampered\n", encoding="utf-8")

    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        verify_manifest_digests(out_dir)

    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        run_committed_artifacts(out_dir, _raw_commerce_inputs())


def test_duckdb_end_to_end_committed_artifact_execution(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")

    out_dir = tmp_path / "compiled"
    compile_documents(_commerce_docs(), out_dir, project_name="commerce_pipe")

    result = run_committed_artifacts(out_dir, _raw_commerce_inputs())

    assert result.success is True
    assert result.project_name == "commerce_pipe"
    assert len(result.stage_reports) == 3
    assert all(report.passed for report in result.stage_reports)
    assert "sql/gold_customer_order_summary.sql" in result.verified_digests

    by_node = {report.node_id: report for report in result.stage_reports}
    assert by_node["ingested_customers"].raw_quality is not None
    assert by_node["ingested_customers"].raw_quality.passed is True
    assert by_node["ingested_customers"].output_quality is not None
    assert by_node["ingested_customers"].output_quality.passed is True
    assert by_node["gold_customer_order_summary"].output_quality is not None
    assert by_node["gold_customer_order_summary"].output_quality.passed is True

    customers = {row["customer_id"]: row for row in result.table_rows["ingested_customers"]}
    assert len(customers) == 3
    assert customers["C-1"]["tier"] == "preferred"
    assert customers["C-1"]["signup_date"] == datetime.date(2026, 1, 15)
    assert customers["C-2"]["signup_date"] == datetime.date(2026, 2, 20)
    assert customers["C-3"]["signup_date"] == datetime.date(2026, 3, 1)

    summary = {row["customer_id"]: row for row in result.table_rows["gold_customer_order_summary"]}
    assert summary == {
        "C-1": {
            "customer_id": "C-1",
            "preferred_tier": "preferred",
            "order_count": 2,
            "total_spend_cents": 4000,
        },
        "C-2": {
            "customer_id": "C-2",
            "preferred_tier": "standard",
            "order_count": 1,
            "total_spend_cents": 750,
        },
        "C-3": {
            "customer_id": "C-3",
            "preferred_tier": "enterprise",
            "order_count": 0,
            "total_spend_cents": 0,
        },
    }


def test_duckdb_quality_gate_failure_modes(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")

    out_dir = tmp_path / "compiled"
    compile_documents(_commerce_docs(), out_dir, project_name="commerce_pipe")

    bad_inputs = _raw_commerce_inputs()
    bad_inputs["raw_orders"][0]["total_cents"] = "-50"

    with pytest.raises(ValueError, match="ingested quality check failed"):
        run_committed_artifacts(out_dir, bad_inputs, fail_on_quality_error=True)

    soft_result = run_committed_artifacts(out_dir, bad_inputs, fail_on_quality_error=False)
    assert soft_result.success is False
    orders_report = next(r for r in soft_result.stage_reports if r.node_id == "ingested_orders")
    assert orders_report.passed is False


def test_cli_compile_verify_and_validate_smoke(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    docs_dir = tmp_path / "docs"
    docs_dir.mkdir()
    doc_paths: list[Path] = []
    for idx, doc in enumerate(_commerce_docs()):
        path = docs_dir / f"doc_{idx}.json"
        path.write_text(json.dumps(doc), encoding="utf-8")
        doc_paths.append(path)

    out_dir = tmp_path / "out"
    rc_compile = cli.main([
        "compile",
        *[str(p) for p in doc_paths],
        "--out",
        str(out_dir),
        "--project-name",
        "commerce_cli",
    ])
    assert rc_compile == 0
    compile_payload = json.loads(capsys.readouterr().out)
    assert compile_payload["project_name"] == "commerce_cli"
    assert compile_payload["status"] == "ok"

    rc_verify = cli.main(["verify", str(out_dir)])
    assert rc_verify == 0
    verify_payload = json.loads(capsys.readouterr().out)
    assert verify_payload["status"] == "ok"
    assert verify_payload["verified_files"] > 0

    rows_file = tmp_path / "orders.json"
    rows_file.write_text(json.dumps(_raw_commerce_inputs()["raw_orders"]), encoding="utf-8")
    orders_doc_path = docs_dir / "doc_1.json"

    rc_validate = cli.main([
        "validate",
        str(orders_doc_path),
        "--data",
        str(rows_file),
        "--stage",
        "raw",
    ])
    assert rc_validate == 0
    validate_payload = json.loads(capsys.readouterr().out)
    assert validate_payload["passed"] is True

    # Tampering causes CLI verify to return non-zero
    target = out_dir / "sql/ingested_orders.sql"
    target.write_text("-- tampered\n", encoding="utf-8")
    assert cli.main(["verify", str(out_dir)]) == 1


def test_date_bounds_and_allowed_values_gate_typed_dates(tmp_path: Path) -> None:
    doc: Any = _customers_doc()
    signup = next(e for e in doc["modules"][0]["elements"] if e["id"] == "signup_date")
    signup["extensions"] = {"umf.transform": {"castFormat": "yyyy-MM-dd"}}
    signup["facets"] = {"range": {"min": {"date": "2026-01-01"}}}
    signup["allowedValues"] = [{"date": "2026-01-15"}]
    compile_documents([doc], tmp_path)

    def run(signup_date: str) -> BackboneRunResult:
        row = {"customer_id": "C-1", "tier": "standard", "signup_date": signup_date}
        return run_committed_artifacts(tmp_path, {"raw_customers": [row]})

    rows = run("2026-01-15").table_rows["ingested_customers"]
    assert rows[0]["signup_date"] == datetime.date(2026, 1, 15)
    with pytest.raises(ValueError, match="ingested quality check failed"):
        run("2025-12-31")


def _parcels_doc(stage: str, table: str, fields: list[dict[str, object]]) -> dict[str, object]:
    ext: dict[str, object] = {"stage": stage, "output": {"tableName": table}}
    if stage == "gold":
        ext["dependencies"] = [{"module": "parcels"}]
    return {
        "umf": "0.10.0",
        "id": f"commerce.{table}",
        "modules": [
            {
                "id": table,
                "extensions": {"umf.transform": ext},
                "elements": [{"kind": "field", **field} for field in fields],
            }
        ],
    }


def _derived(name: str, scalar_type: str | None, **transform: object) -> dict[str, object]:
    declared = {} if scalar_type is None else {"scalarType": scalar_type}
    return {"id": name, **declared, "extensions": {"umf.transform": transform}}


def test_gold_columns_take_their_declared_type(tmp_path: Path) -> None:
    ingested = _parcels_doc(
        "ingested",
        "parcels",
        [
            {"id": "weight", "scalarType": "string"},
            {"id": "shipped", "scalarType": "string"},
            {"id": "rate", "scalarType": "decimal", "facets": {"precision": 10, "scale": 4}},
            {"id": "boxes", "scalarType": "integer"},
        ],
    )
    gold = _parcels_doc(
        "gold",
        "parcel_facts",
        [
            _derived("grams", "integer", sourceColumn="weight"),
            _derived("shipped_on", "date", sourceColumn="shipped"),
            _derived("shipped_us", "date", expression="'01/15/2026'", castFormat="MM/dd/yyyy"),
            _derived("rate", "decimal"),
            _derived("rate_2", "decimal", sourceColumn="rate")
            | {"facets": {"precision": 10, "scale": 2}},
            _derived("pickup", "time", expression="CAST('08:30:00' AS TIME)"),
            _derived("boxes", None),
        ],
    )
    compile_documents([ingested, gold], tmp_path)
    raw = {"weight": "1500", "shipped": "2026-01-15", "rate": "12.3456", "boxes": "3"}

    result = run_committed_artifacts(tmp_path, {"raw_parcels": [raw]})
    assert result.table_rows["gold_parcel_facts"] == [
        {
            "grams": 1500,
            "shipped_on": datetime.date(2026, 1, 15),
            "shipped_us": datetime.date(2026, 1, 15),
            "rate": decimal.Decimal("12.3456"),
            "rate_2": decimal.Decimal("12.35"),
            "pickup": datetime.time(8, 30),
            "boxes": 3,
        }
    ]
    with pytest.raises(duckdb.ConversionException, match="heavy"):
        run_committed_artifacts(tmp_path, {"raw_parcels": [raw | {"weight": "heavy"}]})

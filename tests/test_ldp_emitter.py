# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Tests for the cleanroom Databricks Lakeflow Declarative Pipelines (LDP) emitter."""

from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any

from umf_quality.models import Expectation, ExpectationSuite, QualityStage, Severity
from umf_transform.adapter import parse_documents
from umf_transform.emitters.ldp import (
    OnViolation,
    derive_ldp_constraints,
    emit_ldp_project,
    expectation_to_ldp,
)


def _commerce_documents() -> list[dict[str, object]]:
    customers = {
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
                        "source": {"kind": "delimited", "relation": "raw_customers"},
                        "ingestion": {"mode": "merge", "orderBy": ["_load_ts"]},
                    }
                },
                "elements": [
                    {
                        "id": "customer_id",
                        "name": "customer_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {"umf.quality": {"pattern": "^CUST-[0-9]{4}$"}},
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
                        "id": "Customer",
                        "name": "Customer",
                        "kind": "record",
                        "members": [
                            {"module": "customers", "element": "customer_id"},
                            {"module": "customers", "element": "tier"},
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

    orders = {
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
                        "source": {"kind": "delimited", "relation": "raw_orders"},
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
                                "max": {"integerToken": "500000"},
                                "minInclusive": False,
                                "maxInclusive": True,
                            }
                        },
                        "extensions": {},
                    },
                    {
                        "id": "Order",
                        "name": "Order",
                        "kind": "record",
                        "members": [
                            {"module": "orders", "element": "order_id"},
                            {"module": "orders", "element": "customer_id"},
                            {"module": "orders", "element": "total_cents"},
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

    summary = {
        "umf": "0.10.0",
        "id": "commerce.order_summary",
        "vocabularies": {
            "umf.transform": {"version": "0.1.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": "order_summary",
                "namespace": "commerce.gold",
                "extensions": {
                    "umf.transform": {
                        "stage": "gold",
                        "output": {"tableName": "order_summary"},
                        "dependencies": [{"module": "customers"}, {"module": "orders"}],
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
                        "groupBy": ["c.customer_id"],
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
                        "id": "OrderSummary",
                        "name": "OrderSummary",
                        "kind": "record",
                        "members": [
                            {"module": "order_summary", "element": "customer_id"},
                            {"module": "order_summary", "element": "order_count"},
                        ],
                        "extensions": {},
                    },
                ],
            }
        ],
    }
    return [summary, orders, customers]


def test_expectation_to_ldp_rendering_and_severity() -> None:
    not_null = Expectation(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "order_id"},
        severity=Severity.ERROR,
    )
    in_set = Expectation(
        expectation_type="expect_column_values_to_be_in_set",
        kwargs={"column": "tier", "value_set": ["standard", "preferred"]},
        severity=Severity.ERROR,
    )
    between = Expectation(
        expectation_type="expect_column_values_to_be_between",
        kwargs={"column": "qty", "min_value": 1, "max_value": 99, "strict_min": True},
        severity=Severity.WARNING,
    )
    regex = Expectation(
        expectation_type="expect_column_values_to_match_regex",
        kwargs={"column": "sku", "regex": "^SKU-[0-9]{4}$"},
        severity=Severity.INFO,
    )

    assert (
        expectation_to_ldp(not_null).render()  # type: ignore[union-attr]
        == "CONSTRAINT `not_null_order_id` EXPECT (`order_id` IS NOT NULL) ON VIOLATION FAIL UPDATE"
    )
    assert (
        expectation_to_ldp(in_set, error_action=OnViolation.DROP_ROW).render()  # type: ignore[union-attr]
        == "CONSTRAINT `in_set_tier` EXPECT (`tier` IS NULL OR `tier` IN ('standard', 'preferred')) "
        "ON VIOLATION DROP ROW"
    )
    assert (
        expectation_to_ldp(between).render()  # type: ignore[union-attr]
        == "CONSTRAINT `between_qty` EXPECT (`qty` IS NULL OR (`qty` > 1 AND `qty` <= 99))"
    )
    assert (
        expectation_to_ldp(regex).render()  # type: ignore[union-attr]
        == "CONSTRAINT `regex_sku` EXPECT (`sku` IS NULL OR `sku` RLIKE '^SKU-[0-9]{4}$')"
    )


def test_derive_ldp_constraints_disambiguates_duplicate_names() -> None:
    exps = [
        Expectation(
            expectation_type="expect_column_values_to_match_regex",
            kwargs={"column": "code", "regex": "^[A-Z]+$"},
        ),
        Expectation(
            expectation_type="expect_column_values_to_match_regex",
            kwargs={"column": "code", "regex": "^[A-Z]{3}$"},
        ),
    ]
    constraints = derive_ldp_constraints(exps)
    assert [c.name for c in constraints] == ["regex_code", "regex_code_2"]


def test_emit_ldp_project_sql_manifest_and_determinism() -> None:
    docs = _commerce_documents()
    specs1, plan1 = parse_documents(docs)
    specs2, plan2 = parse_documents(list(reversed(docs)))

    out1 = emit_ldp_project(
        specs1,
        plan1,
        pipeline_name="commerce_ldp",
        catalog="analytics",
        schema="commerce",
    )
    out2 = emit_ldp_project(
        specs2,
        plan2,
        pipeline_name="commerce_ldp",
        catalog="analytics",
        schema="commerce",
    )

    assert out1.files == out2.files
    assert set(out1.files) == {
        "pipeline.json",
        "sql/gold_order_summary.sql",
        "sql/ingested_customers.sql",
        "sql/ingested_orders.sql",
    }

    manifest = json.loads(out1.files["pipeline.json"])
    assert manifest["pipeline_name"] == "commerce_ldp"
    assert manifest["catalog"] == "analytics"
    assert manifest["schema"] == "commerce"
    assert [lib["file"]["path"] for lib in manifest["libraries"]] == [
        "sql/ingested_customers.sql",
        "sql/ingested_orders.sql",
        "sql/gold_order_summary.sql",
    ]

    cust_sql = out1.files["sql/ingested_customers.sql"]
    assert "CREATE OR REFRESH STREAMING TABLE `ingested_customers`" in cust_sql
    assert "FROM STREAM(`raw_customers`)" in cust_sql
    assert "CONSTRAINT `not_null_customer_id` EXPECT (`customer_id` IS NOT NULL)" in cust_sql
    assert (
        "CONSTRAINT `in_set_tier` EXPECT (`tier` IS NULL OR `tier` IN ('standard', 'preferred', 'enterprise'))"
        in cust_sql
    )
    assert (
        "CONSTRAINT `regex_customer_id` EXPECT (`customer_id` IS NULL OR `customer_id` RLIKE '^CUST-[0-9]{4}$')"
        in cust_sql
    )

    orders_sql = out1.files["sql/ingested_orders.sql"]
    assert "CREATE OR REFRESH MATERIALIZED VIEW `ingested_orders`" in orders_sql
    assert "FROM `raw_orders`" in orders_sql
    assert (
        "CONSTRAINT `between_total_cents` EXPECT (`total_cents` IS NULL OR (`total_cents` > 0 AND `total_cents` <= 500000))"
        in orders_sql
    )

    gold_sql = out1.files["sql/gold_order_summary.sql"]
    assert "CREATE OR REFRESH MATERIALIZED VIEW `gold_order_summary`" in gold_sql
    assert "CAST(COUNT(o.order_id) AS BIGINT) AS `order_count`" in gold_sql
    assert "FROM LIVE.`ingested_customers` AS `c`" in gold_sql
    assert "LEFT JOIN LIVE.`ingested_orders` AS `o` ON c.customer_id = o.customer_id" in gold_sql


def _ingested_sql(relation: str, *, external: bool | None, mode: str = "overwrite") -> str:
    source: dict[str, object] = {"kind": "delimited", "relation": relation}
    if external is not None:
        source["external"] = external
    docs: list[Any] = _commerce_documents()
    transform = docs[1]["modules"][0]["extensions"]["umf.transform"]
    transform["source"] = source
    transform["ingestion"] = {"mode": mode}
    specs, plan = parse_documents(docs)
    out = emit_ldp_project(specs, plan, pipeline_name="p", catalog="c", schema="s")
    return out.files["sql/ingested_orders.sql"]


def test_external_dotted_relation_is_read_by_its_own_quoted_name() -> None:
    for external in (None, True):
        sql = _ingested_sql("main.raw.orders", external=external)
        assert "FROM `main`.`raw`.`orders`" in sql
        assert "LIVE" not in sql
    streaming = _ingested_sql("main.raw.orders", external=True, mode="incremental")
    assert "FROM STREAM(`main`.`raw`.`orders`)" in streaming
    assert "LIVE" not in streaming


def test_pipeline_relation_and_dependencies_keep_live() -> None:
    sql = _ingested_sql("raw_orders", external=False)
    assert "FROM LIVE.`raw_orders`" in sql
    assert "FROM STREAM(LIVE.`raw_orders`)" in _ingested_sql(
        "raw_orders", external=False, mode="incremental"
    )


def test_emit_ldp_project_with_custom_suites_and_drop_row() -> None:
    docs = _commerce_documents()
    specs, plan = parse_documents(docs)
    custom_suite = ExpectationSuite(
        name="custom_orders",
        document_id="commerce.orders",
        record_name="Order",
        expectations=[
            Expectation(
                expectation_type="expect_column_values_to_not_be_null",
                kwargs={"column": "order_id"},
                stage=QualityStage.INGESTED,
                severity=Severity.ERROR,
            ),
            Expectation(
                expectation_type="expect_column_values_to_be_between",
                kwargs={"column": "total_cents", "min_value": 100},
                stage=QualityStage.INGESTED,
                severity=Severity.WARNING,
            ),
        ],
    )
    proj = emit_ldp_project(
        specs,
        plan,
        suites_by_node={"ingested_orders": custom_suite},
        error_action=OnViolation.DROP_ROW,
    )
    orders_sql = proj.files["sql/ingested_orders.sql"]
    assert (
        "CONSTRAINT `not_null_order_id` EXPECT (`order_id` IS NOT NULL) ON VIOLATION DROP ROW"
        in orders_sql
    )
    assert (
        "CONSTRAINT `between_total_cents` EXPECT (`total_cents` IS NULL OR (`total_cents` >= 100))"
        in orders_sql
    )
    assert "ON VIOLATION FAIL UPDATE" not in orders_sql


def test_ldp_emitter_never_imports_dbt() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    ldp_path = repo_root / "packages/umf-transform/src/umf_transform/emitters/ldp.py"
    tree = ast.parse(ldp_path.read_text(encoding="utf-8"))
    forbidden = ("umf_transform.emitters.dbt", "dbt")

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith(forbidden), f"forbidden import: {alias.name}"
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert not node.module.startswith(forbidden), f"forbidden import: {node.module}"

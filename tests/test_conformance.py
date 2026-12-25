# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Tests for cross-engine conformance harness and SparkSqlEngine."""

from __future__ import annotations

import datetime
import decimal
import os
from pathlib import Path
from typing import Any

import duckdb
import pytest

from umf_transform.backbone import run_committed_artifacts
from umf_transform.compile import compile_documents
from umf_transform.conformance import (
    ConformanceReport,
    SparkSqlEngine,
    canonicalize_rows,
    compare_engine_outputs,
    run_conformance_suite,
)
from umf_transform.sql_runtime import DuckDbEngine, SqlEngine


def _commerce_customers_doc() -> dict[str, Any]:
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
                        "source": {"kind": "delimited", "relation": "raw_customers"},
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


def _commerce_orders_doc() -> dict[str, Any]:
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
                                "max": {"integerToken": "2500"},
                                "minInclusive": True,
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


def _commerce_summary_doc() -> dict[str, Any]:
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
                        "groupBy": ["c.customer_id", "c.tier"],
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
                        "id": "tier",
                        "name": "tier",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {"umf.transform": {"derivation": {"expression": "c.tier"}}},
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
                            {"module": "customer_order_summary", "element": "tier"},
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


def _raw_commerce_inputs() -> dict[str, list[dict[str, Any]]]:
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
        ],
        "raw_orders": [
            {"order_id": "O-101", "customer_id": "C-1", "total_cents": "1500"},
            {"order_id": "O-102", "customer_id": "C-1", "total_cents": "2500"},
            {"order_id": "O-103", "customer_id": "C-2", "total_cents": "750"},
        ],
    }


def test_canonicalize_rows_determinism() -> None:
    tz_plus_two = datetime.timezone(datetime.timedelta(hours=2))
    rows_a = [
        {
            "z_note": None,
            "a_id": "O-2",
            "amount": decimal.Decimal("100.00"),
            "ratio": -0.0,
            "active": True,
            "order_date": datetime.date(2026, 4, 1),
            "created_at": datetime.datetime(2026, 4, 1, 14, 0, tzinfo=tz_plus_two),
        },
        {
            "active": False,
            "a_id": "O-1",
            "amount": decimal.Decimal("-0.00"),
            "created_at": datetime.datetime(2026, 4, 1, 10, 0),
            "order_date": datetime.date(2026, 3, 31),
            "ratio": 1.25,
            "z_note": "priority",
        },
    ]
    rows_b = [
        {
            "order_date": datetime.date(2026, 3, 31),
            "z_note": "priority",
            "ratio": 1.25,
            "created_at": datetime.datetime(2026, 4, 1, 10, 0),
            "amount": decimal.Decimal("0.0"),
            "a_id": "O-1",
            "active": False,
        },
        {
            "created_at": datetime.datetime(2026, 4, 1, 12, 0, tzinfo=datetime.timezone.utc),
            "a_id": "O-2",
            "order_date": datetime.date(2026, 4, 1),
            "active": True,
            "ratio": 0.0,
            "amount": decimal.Decimal("100.0"),
            "z_note": None,
        },
    ]

    canon_a = canonicalize_rows(rows_a)
    canon_b = canonicalize_rows(rows_b)

    assert canon_a == canon_b
    assert [row["a_id"] for row in canon_a] == ["O-1", "O-2"]
    assert list(canon_a[0].keys()) == sorted(canon_a[0].keys())
    assert canon_a[0]["amount"] == "0"
    assert canon_a[1]["amount"] == "100"
    assert canon_a[1]["order_date"] == "2026-04-01"
    assert canon_a[1]["created_at"] == "2026-04-01T12:00:00+00:00"
    assert canon_a[1]["z_note"] is None


def test_compare_engine_outputs_parity_and_mismatch() -> None:
    left_tables = {
        "orders": [
            {"order_id": "O-2", "amount": decimal.Decimal("12.50"), "ok": True},
            {"order_id": "O-1", "amount": decimal.Decimal("7.00"), "ok": False},
        ],
    }
    right_tables_match = {
        "orders": [
            {"ok": False, "amount": decimal.Decimal("7"), "order_id": "O-1"},
            {"ok": True, "amount": decimal.Decimal("12.5"), "order_id": "O-2"},
        ],
    }

    ok_report = compare_engine_outputs("duckdb", left_tables, "spark", right_tables_match)
    assert isinstance(ok_report, ConformanceReport)
    assert ok_report.passed is True
    assert ok_report.tables_compared == ("orders",)
    assert ok_report.mismatches == ()
    assert ok_report.engine_names == ("duckdb", "spark")

    right_tables_mismatch = {
        "orders": [
            {"order_id": "O-1", "amount": decimal.Decimal("7"), "ok": 0},
            {"order_id": "O-2", "amount": decimal.Decimal("99.99"), "ok": True},
        ],
        "extra_table": [{"id": 1}],
    }
    fail_report = compare_engine_outputs("duckdb", left_tables, "spark", right_tables_mismatch)
    assert fail_report.passed is False
    assert fail_report.tables_compared == ("extra_table", "orders")
    assert len(fail_report.mismatches) == 2
    by_table = {m.table_name: m for m in fail_report.mismatches}
    assert by_table["extra_table"].reason == "missing table in duckdb"
    assert by_table["orders"].reason == "row content mismatch"


@pytest.fixture(scope="module")
def commerce_artifacts(tmp_path_factory: pytest.TempPathFactory) -> Path:
    artifact_dir = tmp_path_factory.mktemp("conformance")
    docs = [_commerce_summary_doc(), _commerce_orders_doc(), _commerce_customers_doc()]
    compile_documents(docs, artifact_dir, project_name="commerce_conformance")
    return artifact_dir


@pytest.mark.apache_spark
def test_run_conformance_suite_end_to_end(commerce_artifacts: Path, spark_session: Any) -> None:
    spark_engine = SparkSqlEngine(spark_session, use_temp_views=True)
    assert isinstance(spark_engine, SqlEngine)
    with pytest.raises(ValueError, match="empty row sequence"):
        spark_engine.register_rows("raw_orders", [])

    report = run_conformance_suite(
        commerce_artifacts,
        _raw_commerce_inputs(),
        engines={
            "duckdb": DuckDbEngine,
            "spark": lambda: spark_engine,
        },
    )
    assert report.passed, report.mismatches
    assert report.engine_names == ("duckdb", "spark")
    assert report.tables_compared == (
        "gold_customer_order_summary",
        "ingested_customers",
        "ingested_orders",
    )
    assert spark_engine.is_connect is (os.environ.get("UMF_TEST_SPARK") != "apache")
    rows = sorted(spark_engine.fetch_rows("ingested_customers"), key=lambda r: r["customer_id"])
    assert [{k: v for k, v in r.items() if not k.startswith("meta_")} for r in rows] == [
        {"customer_id": "C-1", "tier": "preferred", "signup_date": datetime.date(2026, 1, 15)},
        {"customer_id": "C-2", "tier": "standard", "signup_date": datetime.date(2026, 2, 20)},
    ]
    assert {v for r in rows for k, v in r.items() if k.startswith("meta_")} == {None}


def _compile_customers(out: Path, table: str, node_id: str, relation: str) -> None:
    doc: Any = _commerce_customers_doc()
    ext = doc["modules"][0]["extensions"]["umf.transform"]
    ext |= {"nodeId": node_id, "output": {"tableName": table}, "source": {"relation": relation}}
    compile_documents([doc], out)


@pytest.mark.apache_spark
@pytest.mark.parametrize(
    ("table", "node_id", "relation", "input_names", "has_view"),
    [
        ("my-customers", "crm", "raw_customers", ["raw_customers"], True),
        ("order", "crm", "raw_customers", ["raw_customers"], True),
        ("sales.customers", "crm", "raw_customers", ["raw_customers"], False),
        ("Customers", "customers", "raw_customers", ["raw_customers"], False),
        ("Customers", "crm", "customers", ["customers"], False),
        ("customers", "crm", "raw_customers", ["customers"], True),
        ("customers", "crm", "raw_customers", ["raw_customers", "customers"], True),
    ],
)
def test_ingested_model_runs_with_any_table_name(
    tmp_path: Path,
    spark_session: Any,
    table: str,
    node_id: str,
    relation: str,
    input_names: list[str],
    has_view: bool,
) -> None:
    _compile_customers(tmp_path, table, node_id, relation)
    rows = _raw_commerce_inputs()["raw_customers"]
    inputs = {name: rows[: len(rows) - i] for i, name in enumerate(input_names)}
    spark = SparkSqlEngine(spark_session, use_temp_views=True)
    for engine, name in ((DuckDbEngine(), table), (spark, f"`{table}`")):
        model = run_committed_artifacts(tmp_path, inputs, engine=engine).table_rows[node_id]
        assert [r["customer_id"] for r in model] == ["C-1", "C-2"]
        assert {r["signup_date"] for r in model} == {
            datetime.date(2026, 1, 15),
            datetime.date(2026, 2, 20),
        }
        if has_view:
            assert engine.fetch_rows(name) == model


@pytest.mark.apache_spark
@pytest.mark.parametrize("node_id", ["lateral", "`my-crm`"])
def test_table_name_view_selects_from_any_spark_node_id(
    tmp_path: Path, spark_session: Any, node_id: str
) -> None:
    _compile_customers(tmp_path, "customers", node_id, "raw_customers")
    engine = SparkSqlEngine(spark_session, use_temp_views=True)
    result = run_committed_artifacts(tmp_path, _raw_commerce_inputs(), engine=engine)
    assert engine.fetch_rows("customers") == result.table_rows[node_id]


def _customers_table_type(engine: DuckDbEngine) -> Any:
    [row] = engine._conn.execute(
        "SELECT table_type FROM information_schema.tables WHERE table_name = 'customers'"
    ).fetchall()
    return row[0]


def test_table_name_of_a_raw_input_shows_the_model_and_runs_again(tmp_path: Path) -> None:
    _compile_customers(tmp_path, "customers", "crm", "raw_customers")
    rows = _raw_commerce_inputs()["raw_customers"]
    engine = DuckDbEngine()
    for inputs in ({"customers": rows}, {"customers": rows}, {"raw_customers": rows[:1]}):
        model = run_committed_artifacts(tmp_path, inputs, engine=engine).table_rows["crm"]
        assert engine.fetch_rows("customers") == model
        assert _customers_table_type(engine) == "BASE TABLE"

    fresh = DuckDbEngine()
    run_committed_artifacts(tmp_path, {"raw_customers": rows}, engine=fresh)
    assert _customers_table_type(fresh) == "VIEW"


@pytest.mark.parametrize(
    ("name", "input_names"),
    [("customers", ["raw_customers"]), ("kä", ["raw_customers", "KÄ"])],
)
def test_table_name_view_keeps_a_model_table_that_took_over_a_raw_name(
    tmp_path: Path, name: str, input_names: list[str]
) -> None:
    _compile_customers(tmp_path / "crm", name, "crm", "raw_customers")
    _compile_customers(tmp_path / "model", "clients", name, "raw_customers")
    rows = _raw_commerce_inputs()["raw_customers"]
    engine = DuckDbEngine()
    run_committed_artifacts(tmp_path / "crm", {name: rows}, engine=engine)
    model = run_committed_artifacts(tmp_path / "model", {"raw_customers": rows}, engine=engine)
    inputs = dict.fromkeys(input_names, rows[:1])
    with pytest.raises(duckdb.CatalogException, match=name):
        run_committed_artifacts(tmp_path / "crm", inputs, engine=engine)
    assert engine.fetch_rows(name) == model.table_rows[name]


def test_conformance_suite_reports_divergence_after_quality_failure(
    commerce_artifacts: Path,
) -> None:
    class AdjustedOrdersEngine(DuckDbEngine):
        def execute_model(self, node_id: str, sql: str) -> None:
            super().execute_model(node_id, sql)
            if node_id == "ingested_orders":
                super().execute_model(
                    node_id, "UPDATE ingested_orders SET total_cents = total_cents + 100"
                )

    engines = {"duckdb": DuckDbEngine, "adjusted_orders": AdjustedOrdersEngine}
    # The update puts one order above the compiled 2500-cent quality bound.
    with pytest.raises(ValueError, match="ingested quality check failed for ingested_orders"):
        run_conformance_suite(commerce_artifacts, _raw_commerce_inputs(), engines)
    report = run_conformance_suite(
        commerce_artifacts, _raw_commerce_inputs(), engines, fail_on_quality_error=False
    )
    assert report.passed is False
    assert {m.table_name for m in report.mismatches} == {
        "ingested_orders",
        "gold_customer_order_summary",
    }


@pytest.mark.apache_spark
def test_spark_sql_engine_default_writes_table(
    spark_session: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = SparkSqlEngine(spark_session)
    sql = "CREATE OR REPLACE TABLE persisted_orders AS SELECT 'O-1' AS order_id"

    # Sail's catalog accepts replacement CTAS. Apache's default catalog needs a
    # table provider with replacement support, such as Delta on Databricks.
    if os.environ.get("UMF_TEST_SPARK") == "apache":
        from pyspark.errors import AnalysisException

        with pytest.raises(AnalysisException) as exc:
            engine.execute_model("persisted_orders", sql)
        assert exc.value.getCondition() == "UNSUPPORTED_FEATURE.TABLE_OPERATION"
        return

    monkeypatch.chdir(tmp_path)
    engine.execute_model("persisted_orders", sql)
    try:
        assert engine.fetch_rows("persisted_orders") == [{"order_id": "O-1"}]
    finally:
        spark_session.sql("DROP TABLE persisted_orders")

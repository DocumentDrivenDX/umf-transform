# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Tests for cross-engine conformance harness and SparkSqlEngine."""

from __future__ import annotations

import datetime
import decimal
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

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
                                "max": {"integerToken": "10000000"},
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
                "tier": "standard",
                "signup_date": "2026-01-15",
                "_load_ts": "2026-01-15T08:00:00",
            },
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


class _FakeCommerceSqlEngine:
    """Cleanroom lightweight fake SqlEngine executing deterministic commerce models."""

    def __init__(self, *, price_offset: int = 0) -> None:
        self._tables: dict[str, list[dict[str, Any]]] = {}
        self._price_offset = price_offset
        self.executed_models: list[tuple[str, str]] = []

    def register_rows(self, table_name: str, rows: Sequence[Mapping[str, Any]]) -> None:
        self._tables[table_name] = [dict(r) for r in rows]

    def _run_customers(self) -> list[dict[str, Any]]:
        latest: dict[str, dict[str, Any]] = {}
        for row in self._tables["raw_customers"]:
            cid = str(row["customer_id"])
            prev = latest.get(cid)
            if prev is None or str(row["_load_ts"]) > str(prev["_load_ts"]):
                latest[cid] = dict(row)
        out: list[dict[str, Any]] = []
        for row in latest.values():
            raw_date = str(row["signup_date"])
            parsed = (
                datetime.datetime.strptime(raw_date, "%m/%d/%Y").date()
                if "/" in raw_date
                else datetime.date.fromisoformat(raw_date)
            )
            out.append({
                "customer_id": row["customer_id"],
                "tier": row["tier"],
                "signup_date": parsed,
            })
        return out

    def _run_orders(self) -> list[dict[str, Any]]:
        return [
            {
                "order_id": str(row["order_id"]),
                "customer_id": str(row["customer_id"]),
                "total_cents": int(row["total_cents"]) + self._price_offset,
            }
            for row in self._tables["raw_orders"]
        ]

    def _run_summary(self) -> list[dict[str, Any]]:
        orders_by_cust: dict[str, list[dict[str, Any]]] = {}
        for order in self._tables["ingested_orders"]:
            orders_by_cust.setdefault(str(order["customer_id"]), []).append(order)
        summary: list[dict[str, Any]] = []
        for cust in self._tables["ingested_customers"]:
            cid = str(cust["customer_id"])
            cust_orders = orders_by_cust.get(cid, [])
            summary.append({
                "customer_id": cid,
                "tier": cust["tier"],
                "order_count": len(cust_orders),
                "total_spend_cents": sum(int(o["total_cents"]) for o in cust_orders),
            })
        return summary

    def execute_model(self, node_id: str, sql: str) -> None:
        self.executed_models.append((node_id, sql))
        if node_id == "customers":
            self._tables["customers"] = list(self._tables["ingested_customers"])
        elif node_id == "orders":
            self._tables["orders"] = list(self._tables["ingested_orders"])
        elif node_id == "ingested_customers":
            self._tables[node_id] = self._run_customers()
        elif node_id == "ingested_orders":
            self._tables[node_id] = self._run_orders()
        elif node_id == "gold_customer_order_summary":
            self._tables[node_id] = self._run_summary()

    def fetch_rows(self, table_name: str) -> list[dict[str, Any]]:
        return [dict(r) for r in self._tables[table_name]]


class _FakeSparkRow:
    """Minimal Row-like object supporting ``asDict(recursive=True)`` without PySpark."""

    def __init__(self, data: Mapping[str, Any]) -> None:
        self._data = dict(data)

    def asDict(self, recursive: bool = False) -> dict[str, Any]:  # noqa: N802
        del recursive
        return dict(self._data)


def _make_df_class(module_name: str) -> type[Any]:
    """Create a fake DataFrame class with a specific ``__module__`` and zero RDD API."""

    class _MockSparkDataFrame:
        def __init__(
            self,
            rows: Sequence[Mapping[str, Any]],
            session: _MockSparkSession,
        ) -> None:
            self._rows = [
                r.asDict(recursive=True) if hasattr(r, "asDict") else dict(r) for r in rows
            ]
            self._session = session
            self.columns = sorted({str(k) for r in self._rows for k in r})

        def createOrReplaceTempView(self, name: str) -> None:  # noqa: N802
            self._session.views[name] = [dict(r) for r in self._rows]

        def collect(self) -> list[_FakeSparkRow]:
            return [_FakeSparkRow(row) for row in self._rows]

    _MockSparkDataFrame.__module__ = module_name
    return _MockSparkDataFrame


class _MockSparkSession:
    """Cleanroom mock SparkSession tracking SQL dispatch and temp views without JVM."""

    def __init__(
        self,
        *,
        df_module: str = "pyspark.sql.dataframe",
        materialized_outputs: Mapping[str, list[dict[str, Any]]] | None = None,
    ) -> None:
        self._df_cls = _make_df_class(df_module)
        self.views: dict[str, list[dict[str, Any]]] = {}
        self.executed_sql: list[str] = []
        self._materialized = dict(materialized_outputs or {})

    def createDataFrame(self, rows: Sequence[Mapping[str, Any]]) -> Any:  # noqa: N802
        return self._df_cls(rows, self)

    def sql(self, statement: str) -> Any:
        self.executed_sql.append(statement)
        for name, table_rows in self._materialized.items():
            if f"TABLE {name} " in statement or f"VIEW {name} " in statement:
                self.views[name] = [dict(r) for r in table_rows]
                return self._df_cls(table_rows, self)
        return self._df_cls([], self)

    def table(self, table_name: str) -> Any:
        return self._df_cls(self.views[table_name], self)


class _FakeSparkFunctions:
    """Sentinel functions module passed to SparkSqlEngine in JVM-free tests."""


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


def test_run_conformance_suite_end_to_end(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")

    artifact_dir = tmp_path / "artifacts"
    docs = [_commerce_summary_doc(), _commerce_orders_doc(), _commerce_customers_doc()]
    compile_documents(docs, artifact_dir, project_name="commerce_conformance")

    raw_inputs = _raw_commerce_inputs()
    report = run_conformance_suite(
        artifact_dir,
        raw_inputs,
        engines={
            "duckdb_primary": lambda: DuckDbEngine(":memory:"),
            "duckdb_secondary": lambda: DuckDbEngine(":memory:"),
            "fake_engine": lambda: _FakeCommerceSqlEngine(),
        },
    )

    assert report.passed is True
    assert report.engine_names == ("duckdb_primary", "duckdb_secondary", "fake_engine")
    assert report.tables_compared == (
        "gold_customer_order_summary",
        "ingested_customers",
        "ingested_orders",
    )
    assert report.mismatches == ()

    diverging = run_conformance_suite(
        artifact_dir,
        raw_inputs,
        engines={
            "duckdb_primary": lambda: DuckDbEngine(":memory:"),
            "diverging_fake": lambda: _FakeCommerceSqlEngine(price_offset=100),
        },
        fail_on_quality_error=False,
    )
    assert diverging.passed is False
    mismatched_tables = {m.table_name for m in diverging.mismatches}
    assert mismatched_tables == {"gold_customer_order_summary", "ingested_orders"}


def test_spark_sql_engine_dispatch_without_jvm(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")

    connect_session = _MockSparkSession(df_module="pyspark.sql.connect.dataframe")
    engine = SparkSqlEngine(
        connect_session,
        functions_module=_FakeSparkFunctions(),
        use_temp_views=True,
    )
    assert isinstance(engine, SqlEngine)

    with pytest.raises(ValueError, match="empty row sequence"):
        engine.register_rows("raw_orders", [])

    engine.register_rows("raw_orders", [{"order_id": "O-1", "total_cents": 1500}])
    assert engine.is_connect is True
    assert connect_session.views["raw_orders"] == [{"order_id": "O-1", "total_cents": 1500}]

    engine.execute_model(
        "ingested_orders",
        "-- header\nCREATE OR REPLACE TABLE ingested_orders AS SELECT * FROM raw_orders;\n"
        "CREATE OR REPLACE VIEW orders AS SELECT * FROM ingested_orders;\n",
    )
    assert len(connect_session.executed_sql) == 2
    assert "CREATE OR REPLACE TEMPORARY VIEW ingested_orders" in connect_session.executed_sql[0]
    assert connect_session.executed_sql[1].startswith("CREATE OR REPLACE TEMPORARY VIEW orders")

    fetched = engine.fetch_rows("raw_orders")
    assert fetched == [{"order_id": "O-1", "total_cents": 1500}]

    # End-to-end conformance pairing DuckDB against SparkSqlEngine(mock_session)
    artifact_dir = tmp_path / "artifacts"
    docs = [_commerce_summary_doc(), _commerce_orders_doc(), _commerce_customers_doc()]
    compile_documents(docs, artifact_dir, project_name="commerce_spark_parity")
    raw_inputs = _raw_commerce_inputs()

    duck_ref = DuckDbEngine(":memory:")
    from umf_transform.backbone import run_committed_artifacts

    baseline = run_committed_artifacts(artifact_dir, raw_inputs, engine=duck_ref)
    duck_ref.close()

    classic_mock = _MockSparkSession(
        df_module="pyspark.sql.dataframe",
        materialized_outputs=baseline.table_rows,
    )
    report = run_conformance_suite(
        artifact_dir,
        raw_inputs,
        engines={
            "duckdb": lambda: DuckDbEngine(":memory:"),
            "spark_mock": lambda: SparkSqlEngine(
                classic_mock,
                functions_module=_FakeSparkFunctions(),
            ),
        },
    )
    assert report.passed is True
    assert len(classic_mock.executed_sql) >= 3

# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Tests for cleanroom ingestion source specs and UMF 0.10.0 schema bootstrapping."""

from __future__ import annotations

import datetime as dt
import json
import socket
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import duckdb
import pytest

from umf_quality import TabularQualityExecutor, generate_baseline_suite
from umf_transform.adapter import parse_transform_document
from umf_transform.backbone import run_committed_artifacts
from umf_transform.bootstrap import (
    bootstrap_from_duckdb,
    bootstrap_from_rows,
    bootstrap_from_spark_df,
)
from umf_transform.compile import compile_documents
from umf_transform.ingestion import (
    DelimitedSourceSpec,
    JdbcSourceSpec,
    JsonProjection,
    JsonSourceSpec,
    ParquetSourceSpec,
    SecretReference,
    emit_source_read_plan,
    parse_ingestion_source,
)


class _FakeColumn:
    def __init__(self, getter: Callable[[Mapping[str, Any]], Any]) -> None:
        self._getter = getter

    def eval(self, row: Mapping[str, Any]) -> Any:
        return self._getter(row)

    def isNull(self) -> _FakeColumn:  # noqa: N802
        return _FakeColumn(lambda r: self._getter(r) is None)

    def isNotNull(self) -> _FakeColumn:  # noqa: N802
        return _FakeColumn(lambda r: self._getter(r) is not None)


class _FakeAggExpr:
    def __init__(self, kind: str, col: _FakeColumn, alias_name: str = "") -> None:
        self.kind = kind
        self.col = col
        self.alias_name = alias_name or kind

    def alias(self, name: str) -> _FakeAggExpr:
        return _FakeAggExpr(self.kind, self.col, name)

    def compute(self, rows: list[dict[str, Any]]) -> Any:
        values = [self.col.eval(row) for row in rows if self.col.eval(row) is not None]
        if self.kind == "count":
            return len(values)
        if self.kind == "count_distinct":
            return len(set(values))
        if self.kind == "min":
            return min(values) if values else None
        if self.kind == "max":
            return max(values) if values else None
        msg = f"unsupported agg: {self.kind}"
        raise ValueError(msg)


class _FakeFunctions:
    @staticmethod
    def col(name: str) -> _FakeColumn:
        return _FakeColumn(lambda r: r.get(name))

    @staticmethod
    def count(col_expr: _FakeColumn) -> _FakeAggExpr:
        return _FakeAggExpr("count", col_expr)

    @staticmethod
    def count_distinct(col_expr: _FakeColumn) -> _FakeAggExpr:
        return _FakeAggExpr("count_distinct", col_expr)

    @staticmethod
    def min(col_expr: _FakeColumn) -> _FakeAggExpr:
        return _FakeAggExpr("min", col_expr)

    @staticmethod
    def max(col_expr: _FakeColumn) -> _FakeAggExpr:
        return _FakeAggExpr("max", col_expr)


class _FakeDataType:
    def __init__(self, name: str) -> None:
        self._name = name

    def typeName(self) -> str:  # noqa: N802
        return self._name


class _FakeStructField:
    def __init__(self, name: str, data_type: str, nullable: bool = True) -> None:
        self.name = name
        self.dataType = _FakeDataType(data_type)
        self.nullable = nullable


class _FakeStructType:
    def __init__(self, fields: Sequence[_FakeStructField]) -> None:
        self.fields = list(fields)


class _FakeSparkDataFrame:
    def __init__(
        self,
        rows: Sequence[Mapping[str, Any]],
        fields: Sequence[_FakeStructField],
    ) -> None:
        self._rows = [dict(row) for row in rows]
        self.schema = _FakeStructType(fields)
        self.columns = [field.name for field in fields]

    def count(self) -> int:
        return len(self._rows)

    def filter(self, condition: _FakeColumn) -> _FakeSparkDataFrame:
        matched = [row for row in self._rows if bool(condition.eval(row))]
        return _FakeSparkDataFrame(matched, self.schema.fields)

    def select(self, *cols: str) -> _FakeSparkDataFrame:
        selected = [str(c) for c in cols]
        projected = [{c: row.get(c) for c in selected} for row in self._rows]
        sub_fields = [f for f in self.schema.fields if f.name in selected]
        return _FakeSparkDataFrame(projected, sub_fields)

    def distinct(self) -> _FakeSparkDataFrame:
        seen: list[dict[str, Any]] = []
        seen_keys: set[tuple[tuple[str, Any], ...]] = set()
        for row in self._rows:
            key = tuple((c, row.get(c)) for c in self.columns)
            if key not in seen_keys:
                seen_keys.add(key)
                seen.append(row)
        return _FakeSparkDataFrame(seen, self.schema.fields)

    def limit(self, count: int) -> _FakeSparkDataFrame:
        return _FakeSparkDataFrame(self._rows[:count], self.schema.fields)

    def agg(self, *exprs: _FakeAggExpr) -> _FakeSparkDataFrame:
        row = {expr.alias_name: expr.compute(self._rows) for expr in exprs}
        agg_fields = [_FakeStructField(expr.alias_name, "string") for expr in exprs]
        return _FakeSparkDataFrame([row], agg_fields)

    def collect(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self._rows]


def _assert_contract_084_and_quality_conformance(doc: Mapping[str, Any]) -> None:
    assert doc["umf"] == "0.10.0"
    assert doc["vocabularies"]["umf.transform"]["version"] == "0.1.0"
    assert doc["vocabularies"]["umf.quality"]["version"] == "0.1.0"

    module = doc["modules"][0]
    elements = module["elements"]
    fields = [e for e in elements if e.get("kind") == "field"]
    records = [e for e in elements if e.get("kind") == "record"]
    assert len(records) == 1
    record = records[0]

    field_by_id = {f["id"]: f for f in fields}
    for field_elem in fields:
        assert field_elem["cardinality"] == "one"
        assert field_elem["nullability"] in {"required", "absent-allowed"}

    for key in record.get("keys", []):
        assert key["id"]
        assert key["name"]
        assert len(key["fields"]) >= 1
        for ref in key["fields"]:
            assert ref["module"] == module["id"]
            assert field_by_id[ref["element"]]["cardinality"] == "one"

    t_ext = module["extensions"]["umf.transform"]
    assert t_ext["stage"] in {"raw", "ingested", "curated", "gold"}
    assert not any(k in t_ext for k in ("castFormat", "fallbackFormats", "derivation"))
    assert t_ext["source"]["kind"] in {"delimited", "parquet", "json", "jdbc"}
    assert t_ext["ingestion"]["mode"] in {"append", "overwrite", "merge"}
    assert t_ext["output"]["tableName"]

    q_ext = module["extensions"]["umf.quality"]
    assert isinstance(q_ext["expectations"], list)
    for exp in q_ext["expectations"]:
        assert isinstance(exp["id"], str) and exp["id"]
        assert isinstance(exp["expectationType"], str) and exp["expectationType"]
        assert isinstance(exp["kwargs"], dict)
        assert exp["stage"] in {"raw", "ingested", "curated", "any"}
        assert exp["severity"] in {"info", "warning", "error", "critical"}
    assert q_ext["baseline"]["generatedBy"]
    assert q_ext["baseline"]["profileVersion"]


def test_delimited_and_parquet_ingestion_specs_and_duckdb_plans(tmp_path: Path) -> None:
    csv_path = tmp_path / "orders.csv"
    csv_path.write_text("order_id|carrier\nORD-1|freight\n", encoding="utf-8")

    delim_spec = parse_ingestion_source({
        "kind": "delimited",
        "location": str(tmp_path),
        "pattern": "orders.csv",
        "delimiter": "|",
        "header": True,
        "encoding": "utf-8",
        "quoteChar": '"',
        "escapeChar": "\\",
    })
    assert isinstance(delim_spec, DelimitedSourceSpec)
    delim_plan = emit_source_read_plan(delim_spec)
    assert delim_plan["declarative_only"] is True
    assert delim_plan["spark_plan"]["format"] == "csv"
    assert delim_plan["spark_plan"]["options"]["delimiter"] == "|"

    conn = duckdb.connect(":memory:")
    csv_rows = conn.execute(delim_plan["duckdb_sql"]).fetchall()
    assert csv_rows == [("ORD-1", "freight")]

    parquet_path = tmp_path / "shipments.parquet"
    conn.execute(f"COPY (SELECT 'SHP-1' AS shipment_id, 4 AS boxes) TO '{parquet_path}'")
    pq_spec = parse_ingestion_source({
        "kind": "parquet",
        "location": str(parquet_path),
        "mergeSchema": True,
    })
    assert isinstance(pq_spec, ParquetSourceSpec)
    pq_plan = emit_source_read_plan(pq_spec)
    assert pq_plan["spark_plan"]["options"]["mergeSchema"] == "true"
    assert conn.execute(pq_plan["duckdb_sql"]).fetchall() == [("SHP-1", 4)]
    conn.close()


def test_json_source_with_projections_and_duckdb_execution(tmp_path: Path) -> None:
    ndjson_path = tmp_path / "events.jsonl"
    ndjson_path.write_text(
        json.dumps({"event_id": "EVT-1", "payload": {"total_cents": 2599, "tier": "express"}})
        + "\n",
        encoding="utf-8",
    )

    json_spec = parse_ingestion_source({
        "kind": "json",
        "location": str(ndjson_path),
        "multiline": False,
        "projection": [
            {"alias": "event_id", "path": "$.event_id", "scalarType": "string"},
            {"alias": "total_cents", "path": "$.payload.total_cents", "scalarType": "integer"},
            {"alias": "tier", "path": "$.payload.tier", "scalarType": "string"},
        ],
    })
    assert isinstance(json_spec, JsonSourceSpec)
    assert json_spec.projections[1] == JsonProjection(
        "total_cents", "$.payload.total_cents", "integer"
    )

    plan = emit_source_read_plan(json_spec)
    assert plan["kind"] == "json"
    assert plan["spark_plan"]["format"] == "json"
    assert len(plan["spark_plan"]["projections"]) == 3

    conn = duckdb.connect(":memory:")
    rows = conn.execute(plan["duckdb_sql"]).fetchall()
    conn.close()
    assert rows == [("EVT-1", 2599, "express")]


def test_jdbc_source_uses_secret_reference_without_opening_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _fail_connect(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("network connection must never be opened")

    monkeypatch.setattr(socket, "create_connection", _fail_connect)

    jdbc_spec = parse_ingestion_source({
        "kind": "jdbc",
        "url": "jdbc:postgresql://unreachable.invalid:5432/commerce",
        "table": "public.orders",
        "driver": "org.postgresql.Driver",
        "partitionColumn": "order_id",
        "fetchSize": 5000,
        "secretReference": {
            "provider": "databricks",
            "scope": "commerce-ingest",
            "key": "orders-db-ro",
            "reference": "databricks://commerce-ingest/orders-db-ro",
        },
    })
    assert isinstance(jdbc_spec, JdbcSourceSpec)
    plan = emit_source_read_plan(jdbc_spec)
    assert plan["kind"] == "jdbc"
    assert plan["declarative_only"] is True
    assert plan["duckdb_sql"] is None
    assert plan["spark_plan"]["format"] == "jdbc"
    assert (
        plan["spark_plan"]["options"]["password"]
        == "${secret:databricks://commerce-ingest/orders-db-ro}"
    )
    assert plan["spark_plan"]["options"]["fetchsize"] == "5000"


def test_ingestion_rejects_raw_passwords_tokens_and_invalid_secret_refs() -> None:
    with pytest.raises(ValueError, match="forbidden"):
        parse_ingestion_source({
            "kind": "jdbc",
            "url": "jdbc:postgresql://db.example.com:5432/commerce",
            "table": "orders",
            "password": "literal-password",
            "secretReference": {"scope": "ingest", "key": "ro"},
        })

    for bad_key in ("password", "secret", "token"):
        with pytest.raises(ValueError, match="forbidden"):
            SecretReference.from_raw({bad_key: "literal-value"})

    with pytest.raises(ValueError, match="at least one"):
        SecretReference()

    with pytest.raises(ValueError, match="non-empty"):
        SecretReference(scope="  ")

    with pytest.raises(ValueError, match="SecretReference"):
        parse_ingestion_source({
            "kind": "jdbc",
            "url": "jdbc:postgresql://db.example.com:5432/commerce",
            "table": "orders",
        })

    with pytest.raises(ValueError, match="literal credentials"):
        JdbcSourceSpec(
            url="jdbc:postgresql://reader:hunter2@db.example.com:5432/commerce",
            table="orders",
            secret_reference=SecretReference(scope="ingest", key="ro"),
        )


def test_bootstrap_from_rows_end_to_end_compile_and_duckdb_run(tmp_path: Path) -> None:
    rows = [
        {
            "order_id": "ORD-1001",
            "quantity": 2,
            "total_amount": 49.50,
            "is_priority": True,
            "order_date": "2026-03-01",
            "created_at": "2026-03-01T09:15:00Z",
            "carrier_tier": "ground",
            "notes": None,
        },
        {
            "order_id": "ORD-1002",
            "quantity": 5,
            "total_amount": 120.00,
            "is_priority": False,
            "order_date": "2026-03-02",
            "created_at": "2026-03-02T14:30:00Z",
            "carrier_tier": "air",
            "notes": "leave at loading dock",
        },
        {
            "order_id": "ORD-1003",
            "quantity": 1,
            "total_amount": 19.95,
            "is_priority": True,
            "order_date": "2026-03-03",
            "created_at": "2026-03-03T16:45:00Z",
            "carrier_tier": "ground",
            "notes": None,
        },
    ]

    doc = bootstrap_from_rows(
        "orders",
        rows,
        namespace="commerce",
        primary_key="order_id",
        source_kind="delimited",
        source_location="s3://example-commerce/landing/orders.csv",
    )
    _assert_contract_084_and_quality_conformance(doc)

    elements = {e["name"]: e for e in doc["modules"][0]["elements"] if e.get("kind") == "field"}
    assert elements["order_id"]["scalarType"] == "string"
    assert elements["order_id"]["nullability"] == "required"
    assert elements["quantity"]["scalarType"] == "integer"
    assert elements["total_amount"]["scalarType"] == "float"
    assert elements["is_priority"]["scalarType"] == "boolean"
    assert elements["order_date"]["scalarType"] == "date"
    assert elements["created_at"]["scalarType"] == "timestamp"
    assert elements["notes"]["nullability"] == "absent-allowed"

    spec = parse_transform_document(doc)
    assert spec.table_name == "orders"
    assert spec.primary_key == ("order_id",)

    out_dir = tmp_path / "compiled_rows"
    compile_documents([doc], out_dir, project_name="commerce_bootstrap")
    result = run_committed_artifacts(out_dir, {"raw_orders": rows})
    assert result.success is True
    assert result.stage_reports[0].row_count == 3
    assert result.stage_reports[0].output_quality is not None
    assert result.stage_reports[0].output_quality.passed is True


def test_bootstrap_from_duckdb_inspects_schema_and_compiles(tmp_path: Path) -> None:
    conn = duckdb.connect(":memory:")
    conn.execute(
        """
        CREATE TABLE shipments (
            shipment_id VARCHAR PRIMARY KEY,
            warehouse_code VARCHAR NOT NULL,
            package_count INTEGER NOT NULL,
            weight_kg DOUBLE NOT NULL,
            is_insured BOOLEAN NOT NULL,
            ship_date DATE NOT NULL,
            dispatched_at TIMESTAMP NOT NULL,
            notes VARCHAR
        )
        """
    )
    conn.execute(
        """
        INSERT INTO shipments VALUES
        ('SHP-01', 'EAST-1', 3, 12.5, TRUE, DATE '2026-03-10', TIMESTAMP '2026-03-10 08:00:00', NULL),
        ('SHP-02', 'WEST-2', 7, 28.0, FALSE, DATE '2026-03-11', TIMESTAMP '2026-03-11 10:30:00', 'fragile')
        """
    )

    doc = bootstrap_from_duckdb(conn, "shipments", namespace="logistics")
    _assert_contract_084_and_quality_conformance(doc)

    cursor = conn.execute("SELECT * FROM shipments")
    cols = [desc[0] for desc in (cursor.description or ())]
    raw_rows = [dict(zip(cols, row, strict=True)) for row in cursor.fetchall()]
    conn.close()

    spec = parse_transform_document(doc)
    assert spec.primary_key == ("shipment_id",)

    out_dir = tmp_path / "compiled_duckdb"
    compile_documents([doc], out_dir, project_name="duckdb_bootstrap")
    result = run_committed_artifacts(out_dir, {"raw_shipments": raw_rows})
    assert result.success is True
    assert result.stage_reports[0].row_count == 2


def test_bootstrap_from_spark_df_duck_typed_without_jvm(tmp_path: Path) -> None:
    rows = [
        {
            "warehouse_id": "WH-01",
            "region": "north",
            "bay_count": 12,
            "utilization": 0.78,
            "active": True,
            "opened_on": dt.date(2025, 6, 1),
            "note": None,
        },
        {
            "warehouse_id": "WH-02",
            "region": "south",
            "bay_count": 24,
            "utilization": 0.91,
            "active": True,
            "opened_on": dt.date(2025, 9, 15),
            "note": "cold storage",
        },
    ]
    df = _FakeSparkDataFrame(
        rows,
        [
            _FakeStructField("warehouse_id", "string", nullable=False),
            _FakeStructField("region", "string", nullable=False),
            _FakeStructField("bay_count", "long", nullable=False),
            _FakeStructField("utilization", "double", nullable=False),
            _FakeStructField("active", "boolean", nullable=False),
            _FakeStructField("opened_on", "date", nullable=False),
            _FakeStructField("note", "string", nullable=True),
        ],
    )

    doc = bootstrap_from_spark_df(
        df,
        "warehouses",
        namespace="logistics",
        primary_key="warehouse_id",
        functions_module=_FakeFunctions,
    )
    _assert_contract_084_and_quality_conformance(doc)

    elements = {e["name"]: e for e in doc["modules"][0]["elements"] if e.get("kind") == "field"}
    assert elements["bay_count"]["scalarType"] == "integer"
    assert elements["utilization"]["scalarType"] == "float"
    assert elements["opened_on"]["scalarType"] == "date"
    assert elements["note"]["nullability"] == "absent-allowed"

    suite = generate_baseline_suite(doc, context="ingested")
    eval_res = TabularQualityExecutor().evaluate(suite, rows, stage="ingested")
    assert eval_res.passed is True

    out_dir = tmp_path / "compiled_spark"
    compile_documents([doc], out_dir, project_name="spark_bootstrap")
    run_res = run_committed_artifacts(out_dir, {"raw_warehouses": rows})
    assert run_res.success is True
    assert run_res.stage_reports[0].row_count == 2

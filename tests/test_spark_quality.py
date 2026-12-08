"""Tests for GX suite JSON round-trip, Connect-safe Spark executor, and profiler."""

from __future__ import annotations

import importlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from umf_quality import (
    Expectation,
    ExpectationSuite,
    QualityExecutor,
    QualityStage,
    Severity,
    SparkNativeProfiler,
    SparkNativeQualityExecutor,
    TabularQualityExecutor,
    export_gx_suite,
    generate_baseline_suite,
    import_gx_suite,
    is_connect_dataframe,
    profile_to_expectations,
    select_spark_functions,
)


class _FakeColumn:
    """Minimal DataFrame column expression for JVM-free Spark API tests."""

    def __init__(self, getter: Callable[[Mapping[str, Any]], Any]) -> None:
        self._getter = getter

    def eval(self, row: Mapping[str, Any]) -> Any:
        return self._getter(row)

    def isNull(self) -> _FakeColumn:  # noqa: N802
        return _FakeColumn(lambda r: self._getter(r) is None)

    def isNotNull(self) -> _FakeColumn:  # noqa: N802
        return _FakeColumn(lambda r: self._getter(r) is not None)

    def isin(self, values: Sequence[Any]) -> _FakeColumn:
        allowed = set(values)
        return _FakeColumn(lambda r: self._getter(r) in allowed)

    def rlike(self, pattern: str) -> _FakeColumn:
        compiled = re.compile(pattern)
        return _FakeColumn(
            lambda r: (v := self._getter(r)) is not None and compiled.search(str(v)) is not None
        )

    def __lt__(self, other: Any) -> _FakeColumn:
        return _FakeColumn(lambda r: (v := self._getter(r)) is not None and v < other)

    def __le__(self, other: Any) -> _FakeColumn:
        return _FakeColumn(lambda r: (v := self._getter(r)) is not None and v <= other)

    def __gt__(self, other: Any) -> _FakeColumn:
        return _FakeColumn(lambda r: (v := self._getter(r)) is not None and v > other)

    def __ge__(self, other: Any) -> _FakeColumn:
        return _FakeColumn(lambda r: (v := self._getter(r)) is not None and v >= other)

    def __invert__(self) -> _FakeColumn:
        return _FakeColumn(lambda r: not bool(self._getter(r)))

    def __or__(self, other: _FakeColumn) -> _FakeColumn:
        return _FakeColumn(lambda r: bool(self._getter(r)) or bool(other.eval(r)))


class _FakeAggExpr:
    """Minimal aggregate expression supporting ``.alias(...)``."""

    def __init__(self, kind: str, col: _FakeColumn, col_name: str, alias_name: str = "") -> None:
        self.kind = kind
        self.col = col
        self.col_name = col_name
        self.alias_name = alias_name or f"{kind}_{col_name}"

    def alias(self, name: str) -> _FakeAggExpr:
        return _FakeAggExpr(self.kind, self.col, self.col_name, name)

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
    """Minimal Spark ``functions`` module replacement for in-memory testing."""

    @staticmethod
    def col(name: str) -> _FakeColumn:
        return _FakeColumn(lambda r: r.get(name))

    @staticmethod
    def count(col_expr: _FakeColumn) -> _FakeAggExpr:
        return _FakeAggExpr("count", col_expr, "col")

    @staticmethod
    def count_distinct(col_expr: _FakeColumn) -> _FakeAggExpr:
        return _FakeAggExpr("count_distinct", col_expr, "col")

    @staticmethod
    def min(col_expr: _FakeColumn) -> _FakeAggExpr:
        return _FakeAggExpr("min", col_expr, "col")

    @staticmethod
    def max(col_expr: _FakeColumn) -> _FakeAggExpr:
        return _FakeAggExpr("max", col_expr, "col")


class _FakeDataFrame:
    """Lightweight in-memory DataFrame fake (columns, count, filter, select, agg, distinct)."""

    def __init__(self, rows: Sequence[Mapping[str, Any]], columns: Sequence[str] | None = None):
        self._rows = [dict(r) for r in rows]
        if columns is not None:
            self.columns = list(columns)
        else:
            self.columns = sorted({str(k) for r in self._rows for k in r})

    def count(self) -> int:
        return len(self._rows)

    def filter(self, condition: _FakeColumn) -> _FakeDataFrame:
        matched = [row for row in self._rows if bool(condition.eval(row))]
        return _FakeDataFrame(matched, columns=self.columns)

    def select(self, *cols: str) -> _FakeDataFrame:
        selected_cols = [str(c) for c in cols]
        projected = [{c: row.get(c) for c in selected_cols} for row in self._rows]
        return _FakeDataFrame(projected, columns=selected_cols)

    def distinct(self) -> _FakeDataFrame:
        seen: list[dict[str, Any]] = []
        seen_keys: set[tuple[tuple[str, Any], ...]] = set()
        for row in self._rows:
            key = tuple((c, row.get(c)) for c in self.columns)
            if key not in seen_keys:
                seen_keys.add(key)
                seen.append(row)
        return _FakeDataFrame(seen, columns=self.columns)

    def agg(self, *exprs: _FakeAggExpr) -> _FakeDataFrame:
        row = {expr.alias_name: expr.compute(self._rows) for expr in exprs}
        return _FakeDataFrame([row], columns=[expr.alias_name for expr in exprs])

    def collect(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self._rows]


def _inventory_umf_document() -> dict[str, Any]:
    return {
        "umf": "0.10.0",
        "id": "commerce.inventory",
        "title": "Warehouse Inventory",
        "vocabularies": {"umf.quality": {"version": "0.1.0"}},
        "modules": [
            {
                "id": "inventory",
                "namespace": "commerce.inventory",
                "elements": [
                    {
                        "id": "sku",
                        "name": "sku",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {
                            "umf.quality": {
                                "pattern": "^SKU-[0-9]{3}$",
                            }
                        },
                    },
                    {
                        "id": "warehouse_zone",
                        "name": "warehouse_zone",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "allowedValues": [
                            {"string": "east"},
                            {"string": "west"},
                            {"string": "central"},
                        ],
                    },
                    {
                        "id": "on_hand_qty",
                        "name": "on_hand_qty",
                        "kind": "field",
                        "scalarType": "integer",
                        "nullability": "required",
                        "facets": {
                            "range": {
                                "min": {"integerToken": "0"},
                                "max": {"integerToken": "5000"},
                                "minInclusive": True,
                                "maxInclusive": True,
                            }
                        },
                    },
                    {
                        "id": "InventoryItem",
                        "name": "InventoryItem",
                        "kind": "record",
                        "members": [
                            {"module": "inventory", "element": "sku"},
                            {"module": "inventory", "element": "warehouse_zone"},
                            {"module": "inventory", "element": "on_hand_qty"},
                        ],
                        "keys": [
                            {
                                "id": "pk_sku",
                                "name": "pk_sku",
                                "primary": True,
                                "fields": [{"module": "inventory", "element": "sku"}],
                            }
                        ],
                        "extensions": {
                            "umf.quality": {
                                "rowCountBetween": {"min": 1, "max": 1000, "stage": "ingested"}
                            }
                        },
                    },
                ],
            }
        ],
    }


def test_gx_suite_json_roundtrip_determinism() -> None:
    suite = generate_baseline_suite(_inventory_umf_document(), context="ingested")
    suite.expectations.append(
        Expectation(
            expectation_type="expect_column_values_to_be_between",
            kwargs={"column": "on_hand_qty", "min_value": 1, "strict_min": False},
            stage=QualityStage.CURATED,
            severity=Severity.WARNING,
            description="Curated inventory must hold positive stock",
            source="declared",
        )
    )

    exported_a = export_gx_suite(suite)
    exported_b = export_gx_suite(suite)
    assert json.dumps(exported_a, sort_keys=True) == json.dumps(exported_b, sort_keys=True)
    assert exported_a["expectation_suite_name"] == suite.name
    assert exported_a["data_asset_type"] is None
    assert exported_a["meta"]["document_id"] == "commerce.inventory"
    assert exported_a["meta"]["record_name"] == "InventoryItem"

    first_exp = exported_a["expectations"][0]
    assert set(first_exp.keys()) == {"expectation_type", "kwargs", "meta"}
    assert set(first_exp["meta"].keys()) == {"stage", "severity", "description", "source"}

    reimported = import_gx_suite(exported_a)
    assert reimported.to_dict() == suite.to_dict()
    assert export_gx_suite(reimported) == exported_a


def test_import_external_gx_suite_defaults() -> None:
    external_payload = {
        "expectation_suite_name": "external_stock_suite",
        "meta": {"great_expectations_version": "1.0.0"},
        "expectations": [
            {
                "expectation_type": "expect_column_to_exist",
                "kwargs": {"column": "sku"},
            }
        ],
    }
    imported = import_gx_suite(external_payload)
    assert imported.name == "external_stock_suite"
    assert imported.metadata == {"great_expectations_version": "1.0.0"}
    assert imported.expectations[0].stage == QualityStage.INGESTED
    assert imported.expectations[0].severity == Severity.ERROR
    assert imported.expectations[0].source == "gx_import"


def test_is_connect_dataframe_and_select_spark_functions(monkeypatch: Any) -> None:
    classic_cls = type("ClassicDF", (), {"__module__": "pyspark.sql.dataframe"})
    connect_cls = type("ConnectDF", (), {"__module__": "pyspark.sql.connect.dataframe"})

    classic_df = classic_cls()
    connect_df = connect_cls()

    assert is_connect_dataframe(classic_df) is False
    assert is_connect_dataframe(connect_df) is True

    fake_mod = _FakeFunctions()
    assert select_spark_functions(connect_df, functions_module=fake_mod) is fake_mod

    imported_names: list[str] = []

    def _fake_import(name: str) -> str:
        imported_names.append(name)
        return f"loaded:{name}"

    monkeypatch.setattr(importlib, "import_module", _fake_import)
    assert select_spark_functions(classic_df) == "loaded:pyspark.sql.functions"
    assert select_spark_functions(connect_df) == "loaded:pyspark.sql.connect.functions"
    assert imported_names == ["pyspark.sql.functions", "pyspark.sql.connect.functions"]


def test_spark_native_executor_all_seven_expectations_pass_and_fail() -> None:
    suite = generate_baseline_suite(_inventory_umf_document(), context="ingested")
    executor = SparkNativeQualityExecutor(functions_module=_FakeFunctions())
    assert isinstance(executor, QualityExecutor)

    good_df = _FakeDataFrame([
        {"sku": "SKU-101", "warehouse_zone": "east", "on_hand_qty": 25},
        {"sku": "SKU-102", "warehouse_zone": "west", "on_hand_qty": 120},
    ])
    ok_res = executor.evaluate(suite, good_df, stage=QualityStage.INGESTED)
    assert ok_res.passed is True
    assert ok_res.failed_results() == []

    bad_df = _FakeDataFrame(
        [
            {"sku": "BAD-1", "warehouse_zone": "north", "on_hand_qty": -5},
            {"sku": "BAD-1", "warehouse_zone": "east", "on_hand_qty": 6000},
            {"sku": None, "warehouse_zone": "west", "on_hand_qty": 10},
        ],
        columns=["sku", "warehouse_zone", "on_hand_qty"],
    )
    bad_suite = ExpectationSuite(
        name="all_seven_fail",
        document_id="commerce.inventory",
        record_name="InventoryItem",
        expectations=[
            *suite.for_stage(QualityStage.INGESTED),
            Expectation("expect_column_to_exist", {"column": "bin_code"}, stage=QualityStage.ANY),
            Expectation(
                "expect_table_row_count_to_be_between",
                {"min_value": 10, "max_value": 20},
                stage=QualityStage.ANY,
            ),
        ],
    )
    fail_res = executor.evaluate(bad_suite, bad_df, stage=QualityStage.INGESTED)
    assert fail_res.passed is False
    failed_types = {r.expectation.expectation_type for r in fail_res.failed_results()}
    assert failed_types == {
        "expect_column_to_exist",
        "expect_column_values_to_not_be_null",
        "expect_column_values_to_be_in_set",
        "expect_column_values_to_be_between",
        "expect_column_values_to_match_regex",
        "expect_column_values_to_be_unique",
        "expect_table_row_count_to_be_between",
    }


def test_spark_native_executor_staged_filtering_and_fail_closed() -> None:
    suite = ExpectationSuite(
        name="staged_and_unknown",
        document_id="commerce.inventory",
        record_name="InventoryItem",
        expectations=[
            Expectation("expect_column_to_exist", {"column": "sku"}, stage=QualityStage.RAW),
            Expectation(
                "expect_column_values_to_be_between",
                {"column": "on_hand_qty", "min_value": 0, "strict_min": True},
                stage=QualityStage.INGESTED,
            ),
            Expectation(
                "expect_custom_unsupported_rule",
                {"column": "sku"},
                stage=QualityStage.INGESTED,
            ),
        ],
    )
    df = _FakeDataFrame([{"sku": "SKU-001", "on_hand_qty": 0}])
    executor = SparkNativeQualityExecutor(functions_module=_FakeFunctions())

    raw_res = executor.evaluate(suite, df, stage=QualityStage.RAW)
    assert raw_res.passed is True
    assert len(raw_res.results) == 1

    ing_res = executor.evaluate(suite, df, stage=QualityStage.INGESTED)
    assert ing_res.passed is False
    assert len(ing_res.results) == 2
    unsupported = ing_res.results[1]
    assert unsupported.success is False
    assert "unsupported expectation" in unsupported.details["error"]


def test_spark_native_profiler_and_profile_to_expectations() -> None:
    rows = [
        {"sku": "SKU-101", "warehouse_zone": "east", "on_hand_qty": 10, "aisle": None},
        {"sku": "SKU-102", "warehouse_zone": "west", "on_hand_qty": 45, "aisle": "B2"},
        {"sku": "SKU-103", "warehouse_zone": "east", "on_hand_qty": 20, "aisle": None},
    ]

    tabular = TabularQualityExecutor()
    row_profile = tabular.profile_rows(rows, table_name="inventory_items")

    fake_df = _FakeDataFrame(rows, columns=["sku", "warehouse_zone", "on_hand_qty", "aisle"])
    spark_profile = SparkNativeProfiler(functions_module=_FakeFunctions()).profile(
        fake_df, table_name="inventory_items"
    )
    assert spark_profile.row_count == row_profile.row_count == 3
    assert spark_profile.columns["on_hand_qty"].min_value == 10
    assert spark_profile.columns["on_hand_qty"].max_value == 45
    assert spark_profile.columns["aisle"].null_count == 2
    assert spark_profile.columns["warehouse_zone"].distinct_count == 2

    expectations = profile_to_expectations(row_profile)
    by_type = {(e.expectation_type, e.column) for e in expectations}
    assert ("expect_column_values_to_not_be_null", "sku") in by_type
    assert ("expect_column_values_to_not_be_null", "aisle") not in by_type
    assert ("expect_column_values_to_be_in_set", "warehouse_zone") in by_type
    assert ("expect_column_values_to_be_between", "on_hand_qty") in by_type

    suite = ExpectationSuite(
        name="profile_baseline",
        document_id="commerce.inventory",
        record_name="InventoryItem",
        expectations=expectations,
    )
    ok = tabular.evaluate(suite, rows, stage=QualityStage.INGESTED)
    assert ok.passed is True

    violating_rows = [{"sku": None, "warehouse_zone": "south", "on_hand_qty": 999, "aisle": "A1"}]
    bad = tabular.evaluate(suite, violating_rows, stage=QualityStage.INGESTED)
    assert bad.passed is False

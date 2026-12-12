"""Tests for GX suite JSON round-trip, Connect-safe Spark executor, and profiler."""

from __future__ import annotations

import json
import os
from typing import Any

import pytest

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
    profile_to_expectations,
    select_spark_functions,
)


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


@pytest.mark.apache_spark
def test_spark_native_executor_all_seven_expectations_pass_and_fail(spark_session: Any) -> None:
    suite = generate_baseline_suite(_inventory_umf_document(), context="ingested")
    executor = SparkNativeQualityExecutor()
    assert isinstance(executor, QualityExecutor)

    good_df = spark_session.createDataFrame([
        {"sku": "SKU-101", "warehouse_zone": "east", "on_hand_qty": 25},
        {"sku": "SKU-102", "warehouse_zone": "west", "on_hand_qty": 120},
    ])
    from pyspark.sql import functions as classic_functions

    if os.environ.get("UMF_TEST_SPARK") == "apache":
        default_functions = classic_functions
        from pyspark.sql.functions import builtin as override_functions
    else:
        from pyspark.sql.connect import functions as default_functions

        override_functions = classic_functions

    assert select_spark_functions(good_df) is default_functions
    assert (
        select_spark_functions(good_df, functions_module=override_functions) is override_functions
    )

    ok_res = executor.evaluate(suite, good_df, stage=QualityStage.INGESTED)
    assert ok_res.passed is True
    assert ok_res.failed_results() == []

    bad_df = spark_session.createDataFrame(
        [
            {"sku": "BAD-1", "warehouse_zone": "north", "on_hand_qty": -5},
            {"sku": "BAD-1", "warehouse_zone": "east", "on_hand_qty": 6000},
            {"sku": None, "warehouse_zone": "west", "on_hand_qty": 10},
        ],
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
    counts = {
        r.expectation.expectation_type: (r.evaluated_count, r.unexpected_count)
        for r in fail_res.failed_results()
    }
    assert counts == {
        "expect_column_to_exist": (3, 3),
        "expect_column_values_to_not_be_null": (3, 1),
        "expect_column_values_to_be_in_set": (3, 1),
        "expect_column_values_to_be_between": (3, 2),
        "expect_column_values_to_match_regex": (2, 2),
        "expect_column_values_to_be_unique": (2, 1),
        "expect_table_row_count_to_be_between": (3, 1),
    }


def test_spark_native_executor_staged_filtering_and_fail_closed(spark_session: Any) -> None:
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
    df = spark_session.createDataFrame([{"sku": "SKU-001", "on_hand_qty": 0}])
    executor = SparkNativeQualityExecutor()

    raw_res = executor.evaluate(suite, df, stage=QualityStage.RAW)
    assert raw_res.passed is True
    assert len(raw_res.results) == 1

    ing_res = executor.evaluate(suite, df, stage=QualityStage.INGESTED)
    assert ing_res.passed is False
    assert len(ing_res.results) == 2
    unsupported = ing_res.results[1]
    assert unsupported.success is False
    assert "unsupported expectation" in unsupported.details["error"]


@pytest.mark.apache_spark
def test_spark_native_profiler_and_profile_to_expectations(spark_session: Any) -> None:
    rows = [
        {"sku": "SKU-101", "warehouse_zone": "east", "on_hand_qty": 10, "aisle": None},
        {"sku": "SKU-102", "warehouse_zone": "west", "on_hand_qty": 45, "aisle": "B2"},
        {"sku": "SKU-103", "warehouse_zone": "east", "on_hand_qty": 20, "aisle": None},
    ]

    tabular = TabularQualityExecutor()
    row_profile = tabular.profile_rows(rows, table_name="inventory_items")

    df = spark_session.createDataFrame(rows)
    spark_profile = SparkNativeProfiler().profile(df, table_name="inventory_items")
    assert spark_profile.row_count == row_profile.row_count == 3
    assert spark_profile.columns["on_hand_qty"].min_value == 10
    assert spark_profile.columns["on_hand_qty"].max_value == 45
    assert spark_profile.columns["aisle"].null_count == 2
    assert spark_profile.columns["warehouse_zone"].distinct_count == 2

    expectations = profile_to_expectations(spark_profile)
    assert expectations == profile_to_expectations(row_profile)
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

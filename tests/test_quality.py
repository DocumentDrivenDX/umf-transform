"""Tests for umf-quality baseline generation, contextual nullability, evaluation, and profiling."""

from __future__ import annotations

import datetime
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from umf_quality import (
    Expectation,
    ExpectationSuite,
    QualityStage,
    Severity,
    TabularQualityExecutor,
    generate_baseline_suite,
    is_field_nullable,
)


def _orders_umf_document() -> dict[str, object]:
    return {
        "umf": "0.10.0",
        "id": "commerce.orders",
        "title": "Commerce Orders",
        "vocabularies": {"umf.quality": {"version": "0.1.0"}},
        "modules": [
            {
                "id": "orders",
                "namespace": "commerce.orders",
                "elements": [
                    {
                        "id": "order_id",
                        "name": "order_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {
                            "umf.quality": {
                                "pattern": "^ORD-[0-9]{4}$",
                            }
                        },
                    },
                    {
                        "id": "status",
                        "name": "status",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "allowedValues": [
                            {"string": "pending"},
                            {"string": "shipped"},
                            {"string": "delivered"},
                        ],
                        "extensions": {},
                    },
                    {
                        "id": "total_cents",
                        "name": "total_cents",
                        "kind": "field",
                        "scalarType": "integer",
                        "nullability": "absent-allowed",
                        "facets": {
                            "range": {
                                "min": {"integerToken": "100"},
                                "max": {"integerToken": "1000000"},
                                "minInclusive": True,
                                "maxInclusive": True,
                            }
                        },
                        "extensions": {
                            "umf.quality": {
                                "contextualNullability": {
                                    "raw": True,
                                    "ingested": False,
                                    "checkout": True,
                                    "fulfillment": False,
                                }
                            }
                        },
                    },
                    {
                        "id": "Order",
                        "name": "Order",
                        "kind": "record",
                        "members": [
                            {"module": "orders", "element": "order_id"},
                            {"module": "orders", "element": "status"},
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


def test_generic_contextual_nullability() -> None:
    doc = _orders_umf_document()
    elements = doc["modules"][0]["elements"]  # type: ignore[index]
    total_cents = elements[2]  # type: ignore[index]

    assert is_field_nullable(total_cents, context="raw") is True
    assert is_field_nullable(total_cents, context="ingested") is False
    assert is_field_nullable(total_cents, context="checkout") is True
    assert is_field_nullable(total_cents, context="fulfillment") is False
    assert is_field_nullable(total_cents, context="unlisted_context") is True


@pytest.mark.parametrize("flag", ["false", "true", 0, 1, None])
def test_non_boolean_contextual_nullability_is_refused(flag: object) -> None:
    field = {
        "name": "total_cents",
        "kind": "field",
        "nullability": "absent-allowed",
        "extensions": {"umf.quality": {"contextualNullability": {"raw": True, "ingested": flag}}},
    }

    for context in ("ingested", "raw", None):
        with pytest.raises(ValueError, match=r"'total_cents'.*context 'ingested'.*boolean"):
            is_field_nullable(field, context=context)


def test_baseline_suite_generation_and_staged_filtering() -> None:
    doc = _orders_umf_document()
    suite_raw = generate_baseline_suite(doc, context="raw")
    suite_ing = generate_baseline_suite(doc, context="ingested")

    assert not [
        e
        for e in suite_raw.for_stage(QualityStage.RAW)
        if e.expectation_type == "expect_column_values_to_not_be_null"
    ]
    raw_ctx_not_null_cols = {
        e.column
        for e in suite_raw.for_stage(QualityStage.INGESTED)
        if e.expectation_type == "expect_column_values_to_not_be_null"
    }
    assert "order_id" in raw_ctx_not_null_cols
    assert "total_cents" not in raw_ctx_not_null_cols

    ing_not_null_cols = {
        e.column
        for e in suite_ing.for_stage(QualityStage.INGESTED)
        if e.expectation_type == "expect_column_values_to_not_be_null"
    }
    assert {"order_id", "status", "total_cents"} <= ing_not_null_cols

    # Deterministic re-generation
    assert suite_ing.to_dict() == generate_baseline_suite(doc, context="ingested").to_dict()


def test_context_named_after_a_stage_does_not_select_the_stage() -> None:
    doc = _orders_umf_document()
    modules: Any = doc["modules"]
    modules[0]["elements"][2]["extensions"]["umf.quality"]["contextualNullability"]["curated"] = (
        False
    )

    for context in ("raw", "curated", "any", None):
        suite = generate_baseline_suite(doc, context=context)
        not_null = [
            e
            for e in suite.expectations
            if e.expectation_type == "expect_column_values_to_not_be_null"
        ]
        assert {e.stage for e in not_null} == {QualityStage.INGESTED}
        columns = {e.column for e in not_null}
        assert "order_id" in columns
        assert ("total_cents" in columns) is (context == "curated")


def test_tabular_evaluator_pass_and_fail() -> None:
    doc = _orders_umf_document()
    suite = generate_baseline_suite(doc, context="ingested")
    executor = TabularQualityExecutor()

    good_rows = [
        {"order_id": "ORD-1001", "status": "pending", "total_cents": 2500},
        {"order_id": "ORD-1002", "status": "shipped", "total_cents": 4999},
    ]
    ok_result = executor.evaluate(suite, good_rows, stage=QualityStage.INGESTED)
    assert ok_result.passed is True
    assert ok_result.failed_results() == []

    bad_rows = [
        {"order_id": "BAD-1", "status": "cancelled", "total_cents": 50},
        {"order_id": "BAD-1", "status": "pending", "total_cents": None},
    ]
    fail_result = executor.evaluate(suite, bad_rows, stage=QualityStage.INGESTED)
    assert fail_result.passed is False
    failed_types = {r.expectation.expectation_type for r in fail_result.failed_results()}
    assert {
        "expect_column_values_to_match_regex",
        "expect_column_values_to_be_in_set",
        "expect_column_values_to_be_between",
        "expect_column_values_to_not_be_null",
        "expect_column_values_to_be_unique",
    } <= failed_types


def test_warning_severity_does_not_fail_suite() -> None:
    suite = ExpectationSuite(
        name="warn_only",
        document_id="doc",
        record_name="Order",
        expectations=[
            Expectation(
                expectation_type="expect_column_values_to_be_in_set",
                kwargs={"column": "tier", "value_set": ["gold"]},
                severity=Severity.WARNING,
                stage=QualityStage.ANY,
            )
        ],
    )
    res = TabularQualityExecutor().evaluate(suite, [{"tier": "silver"}], stage="ingested")
    assert res.passed is True
    assert len(res.failed_results()) == 1


def test_profile_rows() -> None:
    rows = [
        {"sku": "A-1", "qty": 2, "note": None},
        {"sku": "A-2", "qty": 5, "note": "fragile"},
        {"sku": "A-2", "qty": 3, "note": None},
    ]
    profile = TabularQualityExecutor().profile_rows(rows, table_name="line_items")
    assert profile.table_name == "line_items"
    assert profile.row_count == 3
    assert profile.columns["qty"].min_value == 2
    assert profile.columns["qty"].max_value == 5
    assert profile.columns["note"].null_count == 2
    assert profile.columns["sku"].distinct_count == 2


@pytest.mark.parametrize(
    ("check", "kwargs", "good", "bad"),
    [
        ("not_be_null", {}, range(20), None),
        ("be_in_set", {"value_set": ["a"]}, ["a"] * 20, "z"),
        ("be_between", {"max_value": 5}, [1] * 20, 9),
        ("match_regex", {"regex": "^a$"}, ["a"] * 20, "z"),
        ("be_unique", {}, range(20), 19),
    ],
)
def test_mostly_tolerates_a_share_of_unexpected_values(
    check: str, kwargs: dict[str, Any], good: Any, bad: Any
) -> None:
    def passes(bad_count: int, **extra: Any) -> bool:
        values = [bad] * bad_count + list(good)[bad_count:]
        exp = Expectation(
            f"expect_column_values_to_{check}", kwargs={"column": "v", **kwargs, **extra}
        )
        suite = ExpectationSuite("s", "d", "r", expectations=[exp])
        result = TabularQualityExecutor().evaluate(suite, [{"v": v} for v in values])
        assert result.results[0].unexpected_count == bad_count
        return result.passed

    assert passes(1, mostly=0.9)
    assert not passes(3, mostly=0.9)
    assert not passes(1)


_DAY = datetime.date(2026, 1, 15)
_NAIVE = datetime.datetime(2026, 1, 15, 9)
_AWARE = datetime.datetime(2026, 1, 15, 11, tzinfo=datetime.timezone(datetime.timedelta(hours=2)))
_FOLD = datetime.datetime(2026, 11, 1, 1, 30, fold=1, tzinfo=ZoneInfo("America/New_York"))


@pytest.mark.parametrize(
    ("cell", "literal", "later"),
    [
        (_DAY, "2026-01-15", "2026-01-16"),
        (_NAIVE, "2026-01-15T09:00:00", "2026-01-15T09:00:01"),
        (_NAIVE, "2026-01-15T09:00:00Z", "2026-01-15T09:00:01Z"),
        (_AWARE, "2026-01-15T09:00:00", "2026-01-15T09:00:01"),
        (_AWARE, "2026-01-15T09:00:00Z", "2026-01-15T09:00:01Z"),
        (_FOLD, "2026-11-01T06:30:00Z", "2026-11-01T06:30:01Z"),
    ],
)
def test_temporal_cells_match_string_literals(cell: Any, literal: str, later: str) -> None:
    assert _unexpected("between", cell, min_value=literal, max_value=literal) == 0
    assert _unexpected("between", cell, min_value=later) == 1
    assert _unexpected("in_set", cell, value_set=["unparseable", literal]) == 0
    assert _unexpected("in_set", cell, value_set=[later]) == 1


@pytest.mark.parametrize("cell", [_DAY, _NAIVE, _AWARE])
def test_unparseable_temporal_literal_leaves_cell_unexpected(cell: Any) -> None:
    assert _unexpected("between", cell, min_value="unparseable") == 1
    assert _unexpected("in_set", cell, value_set=["unparseable"]) == 1


def _unexpected(check: str, cell: Any, **kwargs: Any) -> int:
    suite = ExpectationSuite(
        name="temporal",
        document_id="commerce.customers",
        record_name="Customer",
        expectations=[
            Expectation(
                expectation_type=f"expect_column_values_to_be_{check}",
                kwargs={"column": "signup", **kwargs},
            )
        ],
    )
    result = TabularQualityExecutor().evaluate(suite, [{"signup": cell}, {"signup": None}])
    assert result.results[0].evaluated_count == 1
    return result.results[0].unexpected_count

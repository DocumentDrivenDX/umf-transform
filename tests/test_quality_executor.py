"""Tests for the pure-Python executor: each expectation type, stage selection, baseline, profiling."""

from __future__ import annotations

import json
from typing import Any

import pytest

from umf_quality import (
    Expectation,
    ExpectationSuite,
    QualityStage,
    TabularQualityExecutor,
    generate_baseline_suite,
)

_STAGE_RANK = {"raw": 0, "ingested": 1, "curated": 2, "any": 3}


def _suite(*expectations: Expectation) -> ExpectationSuite:
    return ExpectationSuite(
        name="orders_suite",
        document_id="commerce.orders",
        record_name="Order",
        expectations=list(expectations),
    )


def _single(expectation_type: str, **kwargs: Any) -> ExpectationSuite:
    return _suite(
        Expectation(expectation_type=expectation_type, kwargs=kwargs, stage=QualityStage.ANY)
    )


_CASES = [
    pytest.param(
        "expect_column_to_exist",
        {"column": "order_id"},
        [{"order_id": "ORD-1"}],
        [{"customer_id": "C-1"}],
        id="column_exists",
    ),
    pytest.param(
        "expect_column_values_to_not_be_null",
        {"column": "order_id"},
        [{"order_id": "ORD-1"}, {"order_id": "ORD-2"}],
        [{"order_id": "ORD-1"}, {"order_id": None}],
        id="not_null",
    ),
    pytest.param(
        "expect_column_values_to_be_in_set",
        {"column": "status", "value_set": ["pending", "shipped"]},
        [{"status": "pending"}, {"status": None}],
        [{"status": "pending"}, {"status": "cancelled"}],
        id="in_set",
    ),
    pytest.param(
        "expect_column_values_to_be_between",
        {"column": "quantity", "min_value": 1, "max_value": 10},
        [{"quantity": 1}, {"quantity": 10}],
        [{"quantity": 1}, {"quantity": 11}],
        id="between",
    ),
    pytest.param(
        "expect_column_values_to_match_regex",
        {"column": "order_id", "regex": "^ORD-[0-9]+$"},
        [{"order_id": "ORD-1"}],
        [{"order_id": "ORD-1"}, {"order_id": "BAD"}],
        id="regex",
    ),
    pytest.param(
        "expect_column_values_to_be_unique",
        {"column": "order_id"},
        [{"order_id": "ORD-1"}, {"order_id": "ORD-2"}],
        [{"order_id": "ORD-1"}, {"order_id": "ORD-1"}],
        id="unique",
    ),
    pytest.param(
        "expect_table_row_count_to_be_between",
        {"min_value": 1, "max_value": 2},
        [{"order_id": "ORD-1"}],
        [{"order_id": "ORD-1"}, {"order_id": "ORD-2"}, {"order_id": "ORD-3"}],
        id="row_count",
    ),
]


@pytest.mark.parametrize(("expectation_type", "kwargs", "passing", "failing"), _CASES)
def test_each_expectation_type_passes_and_fails(
    expectation_type: str,
    kwargs: dict[str, Any],
    passing: list[dict[str, Any]],
    failing: list[dict[str, Any]],
) -> None:
    """Every supported expectation type reports success on good rows and failure on bad rows."""
    suite = _single(expectation_type, **kwargs)
    executor = TabularQualityExecutor()

    ok = executor.evaluate(suite, passing)
    bad = executor.evaluate(suite, failing)

    assert [r.success for r in ok.results] == [True]
    assert [r.success for r in bad.results] == [False]


def test_unsupported_expectation_type_fails_closed() -> None:
    """An unknown expectation type is a recorded failure, not an exception or a silent pass."""
    suite = _single("expect_column_values_to_be_weird", column="order_id")

    result = TabularQualityExecutor().evaluate(suite, [{"order_id": "ORD-1"}])

    assert [r.success for r in result.results] == [False]
    assert "unsupported" in result.results[0].details["error"]


@pytest.mark.parametrize(
    ("kwargs", "value", "success"),
    [
        ({"min_value": 1, "strict_min": True}, 1, False),
        ({"min_value": 1, "strict_min": True}, 2, True),
        ({"min_value": 1}, 1, True),
        ({"max_value": 10, "strict_max": True}, 10, False),
        ({"max_value": 10, "strict_max": True}, 9, True),
        ({"max_value": 10}, 10, True),
    ],
)
def test_between_strictness_at_the_boundary(
    kwargs: dict[str, Any], value: int, success: bool
) -> None:
    """strict_min and strict_max exclude the boundary value; the default includes it."""
    suite = _single("expect_column_values_to_be_between", column="quantity", **kwargs)

    result = TabularQualityExecutor().evaluate(suite, [{"quantity": value}])

    assert result.results[0].success is success


def test_between_on_incomparable_values_fails_instead_of_raising() -> None:
    """A value that cannot be compared with the bounds counts as unexpected."""
    suite = _single(
        "expect_column_values_to_be_between", column="quantity", min_value=1, max_value=10
    )

    result = TabularQualityExecutor().evaluate(suite, [{"quantity": "many"}])

    assert result.results[0].success is False
    assert result.results[0].unexpected_count == 1


def _one_per_stage() -> ExpectationSuite:
    return _suite(
        *(
            Expectation(
                expectation_type="expect_column_to_exist",
                kwargs={"column": stage.value},
                stage=stage,
            )
            for stage in (
                QualityStage.RAW,
                QualityStage.INGESTED,
                QualityStage.CURATED,
                QualityStage.ANY,
            )
        )
    )


@pytest.mark.parametrize(
    ("stage", "expected"),
    [
        ("raw", {"raw", "any"}),
        ("ingested", {"ingested", "any"}),
        ("curated", {"curated", "any"}),
        ("any", {"raw", "ingested", "curated", "any"}),
    ],
)
def test_stage_filtering_selects_matching_and_any_stage_expectations(
    stage: str, expected: set[str]
) -> None:
    """A stage runs its own expectations plus any-stage ones; stage any runs everything."""
    result = TabularQualityExecutor().evaluate(_one_per_stage(), [{"raw": 1}], stage=stage)

    assert {r.expectation.column for r in result.results} == expected
    assert result.stage is QualityStage(stage)


def _fulfillment_document() -> dict[str, Any]:
    def field(name: str, nullability: str, contextual: dict[str, bool]) -> dict[str, Any]:
        return {
            "id": name,
            "name": name,
            "kind": "field",
            "scalarType": "string",
            "nullability": nullability,
            "extensions": {"umf.quality": {"contextualNullability": contextual}},
        }

    return {
        "umf": "0.10.0",
        "id": "commerce.orders",
        "modules": [
            {
                "id": "orders",
                "namespace": "commerce.orders",
                "elements": [
                    field("carrier", "absent-allowed", {"checkout": False, "fulfillment": True}),
                    field("customer_ref", "required", {"checkout": False, "fulfillment": True}),
                    {
                        "id": "Order",
                        "name": "Order",
                        "kind": "record",
                        "members": [
                            {"module": "orders", "element": "carrier"},
                            {"module": "orders", "element": "customer_ref"},
                        ],
                    },
                ],
            }
        ],
    }


def _not_null_columns(context: str | None) -> set[str | None]:
    suite = generate_baseline_suite(_fulfillment_document(), context=context)
    return {
        e.column
        for e in suite.expectations
        if e.expectation_type == "expect_column_values_to_not_be_null"
    }


def test_contextual_nullability_drives_baseline_not_null_expectations() -> None:
    """A context listed in contextualNullability overrides the field default; others keep it."""
    assert _not_null_columns("checkout") == {"carrier", "customer_ref"}
    assert _not_null_columns("fulfillment") == set()
    assert _not_null_columns("unlisted_context") == {"customer_ref"}
    assert _not_null_columns(None) == {"customer_ref"}


def _declared_document() -> dict[str, Any]:
    return {
        "umf": "0.10.0",
        "id": "commerce.line_items",
        "modules": [
            {
                "id": "line_items",
                "namespace": "commerce.line_items",
                "elements": [
                    {
                        "id": "sku",
                        "name": "sku",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {
                            "umf.quality": {
                                "expectations": [
                                    {"type": "expect_column_to_exist", "stage": "ingested"},
                                    {"type": "expect_column_to_exist", "stage": "curated"},
                                    {
                                        "type": "expect_column_values_to_be_unique",
                                        "stage": "any",
                                    },
                                ]
                            }
                        },
                    },
                    {
                        "id": "LineItem",
                        "name": "LineItem",
                        "kind": "record",
                        "members": [{"module": "line_items", "element": "sku"}],
                        "extensions": {
                            "umf.quality": {
                                "rowCountBetween": {"min": 1, "max": 50, "stage": "curated"}
                            }
                        },
                    },
                ],
            }
        ],
    }


def _canonical_key(exp: Expectation) -> tuple[int, str, str, str]:
    return (
        _STAGE_RANK[exp.stage.value],
        exp.column or "",
        exp.expectation_type,
        json.dumps(exp.kwargs, sort_keys=True, separators=(",", ":")),
    )


def test_declared_expectation_duplicating_a_baseline_one_is_kept_once() -> None:
    """A declared expectation equal to a baseline-derived one does not appear twice."""
    suite = generate_baseline_suite(_declared_document())

    ingested_exists = [
        e
        for e in suite.expectations
        if e.expectation_type == "expect_column_to_exist"
        and e.column == "sku"
        and e.stage is QualityStage.INGESTED
    ]
    assert len(ingested_exists) == 1
    assert [e for e in suite.expectations if e.stage is QualityStage.CURATED and e.column == "sku"]


def test_suite_expectations_are_in_canonical_order() -> None:
    """Expectations sort by stage, column, type, then serialized kwargs, across mixed stages."""
    suite = generate_baseline_suite(_declared_document())

    assert {e.stage for e in suite.expectations} == set(QualityStage)
    assert suite.expectations == sorted(suite.expectations, key=_canonical_key)
    assert suite.to_dict() == generate_baseline_suite(_declared_document()).to_dict()


def test_profile_sample_values_are_distinct_and_capped_at_five() -> None:
    """Sample values keep first-seen distinct values, up to five, while distinct_count is exact."""
    rows = [{"sku": f"SKU-{n % 7}"} for n in range(14)]

    column = TabularQualityExecutor().profile_rows(rows).columns["sku"]

    assert column.distinct_count == 7
    assert column.sample_values == tuple(f"SKU-{n}" for n in range(5))


def test_profile_unhashable_values_do_not_raise() -> None:
    """Unhashable cell values are profiled rather than raising."""
    rows = [{"tags": ["gift"]}, {"tags": {"wrap": True}}, {"tags": None}]

    column = TabularQualityExecutor().profile_rows(rows).columns["tags"]

    assert column.non_null_count == 2
    assert column.null_count == 1
    assert column.min_value is None
    assert column.max_value is None
    assert column.sample_values == (["gift"], {"wrap": True})


def test_profile_incomparable_values_have_no_min_or_max() -> None:
    """Mixed-type columns report no extremes while comparable columns report them."""
    rows = [{"quantity": 3, "mixed": 3}, {"quantity": 9, "mixed": "three"}]

    columns = TabularQualityExecutor().profile_rows(rows).columns

    assert (columns["quantity"].min_value, columns["quantity"].max_value) == (3, 9)
    assert (columns["mixed"].min_value, columns["mixed"].max_value) == (None, None)
    assert columns["mixed"].distinct_count == 2


def test_profile_of_no_rows_is_empty() -> None:
    """Profiling zero rows yields a zero-row profile with no columns."""
    profile = TabularQualityExecutor().profile_rows([], table_name="orders")

    assert profile.table_name == "orders"
    assert profile.row_count == 0
    assert profile.columns == {}


def test_profile_columns_are_sorted_and_cover_every_observed_key() -> None:
    """Columns appear in sorted order and include keys seen in any row."""
    rows = [{"total": 1, "customer": "C-1"}, {"carrier": "ground", "customer": "C-2"}]

    profile = TabularQualityExecutor().profile_rows(rows)

    assert list(profile.columns) == ["carrier", "customer", "total"]
    assert profile.columns["carrier"].null_count == 1
    assert profile.columns["total"].non_null_count == 1

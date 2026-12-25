"""Pluggable quality executor protocol, pure-Python evaluator, and row profiler."""

from __future__ import annotations

import datetime
import re
from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal
from typing import Any, Protocol, runtime_checkable

from umf_quality.models import (
    ColumnProfile,
    Expectation,
    ExpectationResult,
    ExpectationSuite,
    QualityStage,
    SuiteResult,
    TableProfile,
)


@runtime_checkable
class QualityExecutor(Protocol):
    """Protocol for evaluating expectation suites and profiling tabular datasets."""

    def evaluate(
        self,
        suite: ExpectationSuite,
        data: Sequence[Mapping[str, Any]],
        *,
        stage: QualityStage | str = QualityStage.ANY,
    ) -> SuiteResult:
        """Evaluate *suite* against *data* filtered to *stage*."""
        ...

    def profile_rows(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        table_name: str = "table",
    ) -> TableProfile:
        """Compute column-level statistics over *rows*."""
        ...


def passes_threshold(evaluated: int, unexpected: int, mostly: float) -> bool:
    """Evaluate GX ``mostly`` threshold over *evaluated* and *unexpected* counts."""
    if mostly >= 1.0:
        return unexpected == 0
    if evaluated == 0:
        return True
    return ((evaluated - unexpected) / evaluated) >= mostly


def _eval_column_exists(exp: Expectation, rows: Sequence[Mapping[str, Any]]) -> ExpectationResult:
    col = str(exp.kwargs["column"])
    present = any(col in row for row in rows)
    return ExpectationResult(
        expectation=exp,
        success=present,
        evaluated_count=len(rows),
        unexpected_count=0 if present else len(rows),
        details={"column_present": present},
    )


def _eval_not_null(exp: Expectation, rows: Sequence[Mapping[str, Any]]) -> ExpectationResult:
    col = str(exp.kwargs["column"])
    mostly = float(exp.kwargs.get("mostly", 1.0))
    unexpected = sum(1 for row in rows if row.get(col) is None)
    return ExpectationResult(
        expectation=exp,
        success=passes_threshold(len(rows), unexpected, mostly),
        evaluated_count=len(rows),
        unexpected_count=unexpected,
    )


def _comparable(value: Any, cell_type: type) -> Any:
    """Convert a cell or JSON literal for comparison with *cell_type* cells.

    Naive datetimes count as UTC. Aware ones get their fixed offset, since Python never treats
    a time in a DST fold as equal to the same instant in another zone. A literal that cannot be
    parsed is returned as is.
    """
    if issubclass(cell_type, Decimal) and isinstance(value, float):
        return Decimal(str(value))
    try:
        if issubclass(cell_type, datetime.datetime):
            stamp = datetime.datetime.fromisoformat(value) if isinstance(value, str) else value
            if isinstance(stamp, datetime.datetime):
                offset = stamp.utcoffset() or datetime.timedelta()
                return stamp.replace(tzinfo=datetime.timezone(offset))
            return stamp
        if issubclass(cell_type, datetime.date) and isinstance(value, str):
            return datetime.date.fromisoformat(value)
    except ValueError:
        return value
    return value


def _eval_in_set(exp: Expectation, rows: Sequence[Mapping[str, Any]]) -> ExpectationResult:
    col = str(exp.kwargs["column"])
    mostly = float(exp.kwargs.get("mostly", 1.0))
    value_set = exp.kwargs.get("value_set") or []
    non_null = [row.get(col) for row in rows if row.get(col) is not None]
    allowed = {kind: {_comparable(v, kind) for v in value_set} for kind in set(map(type, non_null))}
    unexpected = sum(1 for v in non_null if _comparable(v, type(v)) not in allowed[type(v)])
    return ExpectationResult(
        expectation=exp,
        success=passes_threshold(len(non_null), unexpected, mostly),
        evaluated_count=len(non_null),
        unexpected_count=unexpected,
    )


def _out_of_bounds(
    value: Any,
    min_val: Any,
    max_val: Any,
    strict_min: bool,
    strict_max: bool,
) -> bool:
    if min_val is not None:
        if strict_min and value <= min_val:
            return True
        if not strict_min and value < min_val:
            return True
    if max_val is not None:
        if strict_max and value >= max_val:
            return True
        if not strict_max and value > max_val:
            return True
    return False


def _eval_between(exp: Expectation, rows: Sequence[Mapping[str, Any]]) -> ExpectationResult:
    col = str(exp.kwargs["column"])
    mostly = float(exp.kwargs.get("mostly", 1.0))
    min_val = exp.kwargs.get("min_value")
    max_val = exp.kwargs.get("max_value")
    strict_min = bool(exp.kwargs.get("strict_min", False))
    strict_max = bool(exp.kwargs.get("strict_max", False))
    non_null = [row.get(col) for row in rows if row.get(col) is not None]
    unexpected = 0
    for val in non_null:
        cell, low, high = (_comparable(v, type(val)) for v in (val, min_val, max_val))
        try:
            if _out_of_bounds(cell, low, high, strict_min, strict_max):
                unexpected += 1
        except TypeError:
            unexpected += 1
    return ExpectationResult(
        expectation=exp,
        success=passes_threshold(len(non_null), unexpected, mostly),
        evaluated_count=len(non_null),
        unexpected_count=unexpected,
    )


def _eval_regex(exp: Expectation, rows: Sequence[Mapping[str, Any]]) -> ExpectationResult:
    col = str(exp.kwargs["column"])
    mostly = float(exp.kwargs.get("mostly", 1.0))
    pattern = re.compile(str(exp.kwargs["regex"]))
    non_null = [row.get(col) for row in rows if row.get(col) is not None]
    unexpected = sum(1 for val in non_null if pattern.search(str(val)) is None)
    return ExpectationResult(
        expectation=exp,
        success=passes_threshold(len(non_null), unexpected, mostly),
        evaluated_count=len(non_null),
        unexpected_count=unexpected,
    )


def _eval_unique(exp: Expectation, rows: Sequence[Mapping[str, Any]]) -> ExpectationResult:
    col = str(exp.kwargs["column"])
    mostly = float(exp.kwargs.get("mostly", 1.0))
    non_null = [row.get(col) for row in rows if row.get(col) is not None]
    seen: set[Any] = set()
    duplicates = 0
    for val in non_null:
        if val in seen:
            duplicates += 1
        else:
            seen.add(val)
    return ExpectationResult(
        expectation=exp,
        success=passes_threshold(len(non_null), duplicates, mostly),
        evaluated_count=len(non_null),
        unexpected_count=duplicates,
    )


def _eval_row_count(exp: Expectation, rows: Sequence[Mapping[str, Any]]) -> ExpectationResult:
    count = len(rows)
    min_val = exp.kwargs.get("min_value")
    max_val = exp.kwargs.get("max_value")
    ok = (min_val is None or count >= min_val) and (max_val is None or count <= max_val)
    return ExpectationResult(
        expectation=exp,
        success=ok,
        evaluated_count=count,
        unexpected_count=0 if ok else 1,
        details={"observed_row_count": count},
    )


_EVALUATORS: dict[str, Callable[[Expectation, Sequence[Mapping[str, Any]]], ExpectationResult]] = {
    "expect_column_to_exist": _eval_column_exists,
    "expect_column_values_to_not_be_null": _eval_not_null,
    "expect_column_values_to_be_in_set": _eval_in_set,
    "expect_column_values_to_be_between": _eval_between,
    "expect_column_values_to_match_regex": _eval_regex,
    "expect_column_values_to_be_unique": _eval_unique,
    "expect_table_row_count_to_be_between": _eval_row_count,
}


def _safe_extremes(values: list[Any]) -> tuple[Any, Any]:
    """Compute min/max over homogeneous values, returning (None, None) if incomparable."""
    if not values:
        return None, None
    try:
        return min(values), max(values)
    except TypeError:
        return None, None


class TabularQualityExecutor:
    """Connect-safe, pure-Python evaluator and profiler over tabular row mappings."""

    def evaluate(
        self,
        suite: ExpectationSuite,
        data: Sequence[Mapping[str, Any]],
        *,
        stage: QualityStage | str = QualityStage.ANY,
    ) -> SuiteResult:
        """Evaluate staged expectations from *suite* against *data*."""
        target_stage = QualityStage(stage) if not isinstance(stage, QualityStage) else stage
        results: list[ExpectationResult] = []
        for exp in suite.for_stage(target_stage):
            fn = _EVALUATORS.get(exp.expectation_type)
            if fn is None:
                results.append(
                    ExpectationResult(
                        expectation=exp,
                        success=False,
                        evaluated_count=len(data),
                        unexpected_count=0,
                        details={"error": f"unsupported expectation: {exp.expectation_type}"},
                    )
                )
            else:
                results.append(fn(exp, data))
        return SuiteResult(suite_name=suite.name, stage=target_stage, results=results)

    def profile_rows(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        table_name: str = "table",
    ) -> TableProfile:
        """Profile all observed columns across *rows*."""
        col_names = sorted({str(key) for row in rows for key in row})
        row_count = len(rows)
        profiles: dict[str, ColumnProfile] = {}
        for col in col_names:
            non_null = [row[col] for row in rows if row.get(col) is not None]
            distinct_vals: list[Any] = []
            seen: set[Any] = set()
            for val in non_null:
                try:
                    if val not in seen:
                        seen.add(val)
                        distinct_vals.append(val)
                except TypeError:
                    distinct_vals.append(val)
            min_val, max_val = _safe_extremes(non_null)
            profiles[col] = ColumnProfile(
                name=col,
                row_count=row_count,
                null_count=row_count - len(non_null),
                non_null_count=len(non_null),
                distinct_count=len(distinct_vals),
                min_value=min_val,
                max_value=max_val,
                sample_values=tuple(distinct_vals[:5]),
            )
        return TableProfile(table_name=table_name, row_count=row_count, columns=profiles)


__all__ = ["QualityExecutor", "TabularQualityExecutor"]

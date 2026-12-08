"""Connect-safe Spark DataFrame API quality executor with zero JVM or RDD calls."""

from __future__ import annotations

import importlib
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from umf_quality.evaluator import TabularQualityExecutor
from umf_quality.models import (
    Expectation,
    ExpectationResult,
    ExpectationSuite,
    QualityStage,
    SuiteResult,
    TableProfile,
)


def is_connect_dataframe(df: Any) -> bool:
    """Return True if *df* originates from ``pyspark.sql.connect``.

    Inspects ``type(df).__module__`` rather than process-global ``is_remote()``
    so classic and Spark Connect sessions can safely coexist in one process.
    """
    module = getattr(type(df), "__module__", "") or ""
    return module.startswith("pyspark.sql.connect")


def select_spark_functions(df: Any, *, functions_module: Any | None = None) -> Any:
    """Return the Spark ``functions`` module matching *df*'s execution engine."""
    if functions_module is not None:
        return functions_module
    if is_connect_dataframe(df):
        return importlib.import_module("pyspark.sql.connect.functions")
    return importlib.import_module("pyspark.sql.functions")


def _missing_column_result(exp: Expectation, column: str) -> ExpectationResult:
    """Build a fail-closed result when a referenced column is absent."""
    return ExpectationResult(
        expectation=exp,
        success=False,
        evaluated_count=0,
        unexpected_count=0,
        details={"error": f"missing column: {column}"},
    )


def _passes_threshold(evaluated: int, unexpected: int, mostly: float) -> bool:
    """Evaluate GX ``mostly`` threshold over *evaluated* and *unexpected* counts."""
    if mostly >= 1.0:
        return unexpected == 0
    if evaluated == 0:
        return True
    return ((evaluated - unexpected) / evaluated) >= mostly


def _eval_column_exists(exp: Expectation, df: Any, _fn: Any) -> ExpectationResult:
    col_name = str(exp.kwargs["column"])
    present = col_name in df.columns
    total = int(df.count())
    return ExpectationResult(
        expectation=exp,
        success=present,
        evaluated_count=total,
        unexpected_count=0 if present else total,
        details={"column_present": present},
    )


def _eval_not_null(exp: Expectation, df: Any, fn: Any) -> ExpectationResult:
    col_name = str(exp.kwargs["column"])
    if col_name not in df.columns:
        return _missing_column_result(exp, col_name)
    total = int(df.count())
    mostly = float(exp.kwargs.get("mostly", 1.0))
    unexpected = int(df.filter(fn.col(col_name).isNull()).count())
    return ExpectationResult(
        expectation=exp,
        success=_passes_threshold(total, unexpected, mostly),
        evaluated_count=total,
        unexpected_count=unexpected,
    )


def _eval_in_set(exp: Expectation, df: Any, fn: Any) -> ExpectationResult:
    col_name = str(exp.kwargs["column"])
    if col_name not in df.columns:
        return _missing_column_result(exp, col_name)
    allowed = list(exp.kwargs.get("value_set") or [])
    mostly = float(exp.kwargs.get("mostly", 1.0))
    col = fn.col(col_name)
    non_null = df.filter(col.isNotNull())
    evaluated = int(non_null.count())
    if not allowed:
        unexpected = evaluated
    else:
        unexpected = int(non_null.filter(~col.isin(allowed)).count())
    return ExpectationResult(
        expectation=exp,
        success=_passes_threshold(evaluated, unexpected, mostly),
        evaluated_count=evaluated,
        unexpected_count=unexpected,
    )


def _between_condition(col: Any, kwargs: Mapping[str, Any]) -> Any:
    """Build an out-of-bounds DataFrame column expression for ``between``."""
    min_val = kwargs.get("min_value")
    max_val = kwargs.get("max_value")
    strict_min = bool(kwargs.get("strict_min", False))
    strict_max = bool(kwargs.get("strict_max", False))

    cond = None
    if min_val is not None:
        cond = (col <= min_val) if strict_min else (col < min_val)
    if max_val is not None:
        upper = (col >= max_val) if strict_max else (col > max_val)
        cond = upper if cond is None else (cond | upper)
    return cond


def _eval_between(exp: Expectation, df: Any, fn: Any) -> ExpectationResult:
    col_name = str(exp.kwargs["column"])
    if col_name not in df.columns:
        return _missing_column_result(exp, col_name)
    mostly = float(exp.kwargs.get("mostly", 1.0))
    col = fn.col(col_name)
    non_null = df.filter(col.isNotNull())
    evaluated = int(non_null.count())
    cond = _between_condition(col, exp.kwargs)
    unexpected = 0 if cond is None else int(non_null.filter(cond).count())
    return ExpectationResult(
        expectation=exp,
        success=_passes_threshold(evaluated, unexpected, mostly),
        evaluated_count=evaluated,
        unexpected_count=unexpected,
    )


def _eval_regex(exp: Expectation, df: Any, fn: Any) -> ExpectationResult:
    col_name = str(exp.kwargs["column"])
    if col_name not in df.columns:
        return _missing_column_result(exp, col_name)
    regex = str(exp.kwargs["regex"])
    mostly = float(exp.kwargs.get("mostly", 1.0))
    col = fn.col(col_name)
    non_null = df.filter(col.isNotNull())
    evaluated = int(non_null.count())
    unexpected = int(non_null.filter(~col.rlike(regex)).count())
    return ExpectationResult(
        expectation=exp,
        success=_passes_threshold(evaluated, unexpected, mostly),
        evaluated_count=evaluated,
        unexpected_count=unexpected,
    )


def _eval_unique(exp: Expectation, df: Any, fn: Any) -> ExpectationResult:
    col_name = str(exp.kwargs["column"])
    if col_name not in df.columns:
        return _missing_column_result(exp, col_name)
    mostly = float(exp.kwargs.get("mostly", 1.0))
    non_null = df.filter(fn.col(col_name).isNotNull())
    evaluated = int(non_null.count())
    distinct_count = int(non_null.select(col_name).distinct().count())
    duplicates = max(0, evaluated - distinct_count)
    return ExpectationResult(
        expectation=exp,
        success=_passes_threshold(evaluated, duplicates, mostly),
        evaluated_count=evaluated,
        unexpected_count=duplicates,
    )


def _eval_row_count(exp: Expectation, df: Any, _fn: Any) -> ExpectationResult:
    count = int(df.count())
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


_SPARK_EVALUATORS: dict[str, Callable[[Expectation, Any, Any], ExpectationResult]] = {
    "expect_column_to_exist": _eval_column_exists,
    "expect_column_values_to_not_be_null": _eval_not_null,
    "expect_column_values_to_be_in_set": _eval_in_set,
    "expect_column_values_to_be_between": _eval_between,
    "expect_column_values_to_match_regex": _eval_regex,
    "expect_column_values_to_be_unique": _eval_unique,
    "expect_table_row_count_to_be_between": _eval_row_count,
}


class SparkNativeQualityExecutor:
    """Connect-safe Spark DataFrame API evaluator implementing :class:`QualityExecutor`."""

    def __init__(self, *, functions_module: Any | None = None) -> None:
        self._functions_module = functions_module

    def evaluate(
        self,
        suite: ExpectationSuite,
        data: Any,
        *,
        stage: QualityStage | str = QualityStage.ANY,
        functions_module: Any | None = None,
    ) -> SuiteResult:
        """Evaluate staged expectations from *suite* against Spark DataFrame *data*."""
        target_stage = QualityStage(stage) if not isinstance(stage, QualityStage) else stage
        staged = suite.for_stage(target_stage)
        if not staged:
            return SuiteResult(suite_name=suite.name, stage=target_stage, results=[])

        fn = select_spark_functions(
            data, functions_module=functions_module or self._functions_module
        )
        total_rows: int | None = None
        results: list[ExpectationResult] = []
        for exp in staged:
            evaluator = _SPARK_EVALUATORS.get(exp.expectation_type)
            if evaluator is None:
                if total_rows is None:
                    total_rows = int(data.count())
                results.append(
                    ExpectationResult(
                        expectation=exp,
                        success=False,
                        evaluated_count=total_rows,
                        unexpected_count=0,
                        details={"error": f"unsupported expectation: {exp.expectation_type}"},
                    )
                )
            else:
                results.append(evaluator(exp, data, fn))
        return SuiteResult(suite_name=suite.name, stage=target_stage, results=results)

    def profile_rows(
        self,
        rows: Sequence[Mapping[str, Any]] | Any,
        *,
        table_name: str = "table",
    ) -> TableProfile:
        """Profile a Spark DataFrame or fallback row sequence."""
        if hasattr(rows, "columns") and hasattr(rows, "agg") and hasattr(rows, "select"):
            from umf_quality.spark_profiler import SparkNativeProfiler

            return SparkNativeProfiler(functions_module=self._functions_module).profile(
                rows,
                table_name=table_name,
            )
        return TabularQualityExecutor().profile_rows(rows, table_name=table_name)


__all__ = [
    "SparkNativeQualityExecutor",
    "is_connect_dataframe",
    "select_spark_functions",
]

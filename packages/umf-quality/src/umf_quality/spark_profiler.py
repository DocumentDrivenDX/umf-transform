"""JVM-free, Connect-safe Spark DataFrame profiler and profile-to-expectations mapper."""

from __future__ import annotations

import math
from decimal import Decimal
from typing import Any

from umf_quality.models import ColumnProfile, Expectation, QualityStage, TableProfile
from umf_quality.spark_executor import select_spark_functions


def _is_numeric_bound(value: Any) -> bool:
    """Return True if *value* is a finite non-boolean numeric bound."""
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return False
    return math.isfinite(float(value))


def _normalize_bound(value: int | float | Decimal) -> int | float:
    """Normalize numeric bounds to JSON-serializable ``int`` or ``float``."""
    return float(value) if isinstance(value, Decimal) else value


def _empty_table_profile(table_name: str, col_names: list[str]) -> TableProfile:
    """Build an all-zero :class:`TableProfile` for an empty DataFrame."""
    columns = {
        col: ColumnProfile(
            name=col,
            row_count=0,
            null_count=0,
            non_null_count=0,
            distinct_count=0,
        )
        for col in col_names
    }
    return TableProfile(table_name=table_name, row_count=0, columns=columns)


def _collect_column_samples(df: Any, fn: Any, col_name: str, limit: int) -> tuple[Any, ...]:
    """Collect up to *limit* distinct non-null values for *col_name*."""
    distinct_df = df.filter(fn.col(col_name).isNotNull()).select(col_name).distinct()
    if hasattr(distinct_df, "limit"):
        distinct_df = distinct_df.limit(limit)
    rows = distinct_df.collect()[:limit]
    return tuple(row[col_name] for row in rows)


class SparkNativeProfiler:
    """JVM-free Spark-SQL profiler using only Connect-safe DataFrame API calls."""

    def __init__(
        self,
        *,
        sample_size: int = 5,
        enum_limit: int = 20,
        functions_module: Any | None = None,
    ) -> None:
        self._sample_size = sample_size
        self._enum_limit = enum_limit
        self._functions_module = functions_module

    def profile(
        self,
        df: Any,
        *,
        table_name: str = "table",
        functions_module: Any | None = None,
    ) -> TableProfile:
        """Compute :class:`TableProfile` for *df* using DataFrame SQL aggregations."""
        fn = select_spark_functions(df, functions_module=functions_module or self._functions_module)
        col_names = sorted(str(col) for col in df.columns)
        row_count = int(df.count())
        if not col_names or row_count == 0:
            return _empty_table_profile(table_name, col_names)

        agg_exprs: list[Any] = []
        for idx, col_name in enumerate(col_names):
            col = fn.col(col_name)
            agg_exprs.extend([
                fn.count(col).alias(f"_nn_{idx}"),
                fn.count_distinct(col).alias(f"_cd_{idx}"),
                fn.min(col).alias(f"_min_{idx}"),
                fn.max(col).alias(f"_max_{idx}"),
            ])

        agg_row = df.agg(*agg_exprs).collect()[0]
        columns: dict[str, ColumnProfile] = {}
        for idx, col_name in enumerate(col_names):
            non_null_count = int(agg_row[f"_nn_{idx}"] or 0)
            distinct_count = int(agg_row[f"_cd_{idx}"] or 0)
            sample_cap = (
                self._enum_limit if 0 < distinct_count <= self._enum_limit else self._sample_size
            )
            samples = (
                _collect_column_samples(df, fn, col_name, sample_cap) if non_null_count > 0 else ()
            )
            columns[col_name] = ColumnProfile(
                name=col_name,
                row_count=row_count,
                null_count=max(0, row_count - non_null_count),
                non_null_count=non_null_count,
                distinct_count=distinct_count,
                min_value=agg_row[f"_min_{idx}"],
                max_value=agg_row[f"_max_{idx}"],
                sample_values=samples,
            )

        return TableProfile(table_name=table_name, row_count=row_count, columns=columns)


def _column_profile_to_expectations(
    cp: ColumnProfile,
    *,
    min_completeness: float,
    max_distinct_enum: int,
    stage: QualityStage,
) -> list[Expectation]:
    """Convert one :class:`ColumnProfile` into baseline expectations."""
    out: list[Expectation] = [
        Expectation(
            expectation_type="expect_column_to_exist",
            kwargs={"column": cp.name},
            stage=stage,
            source="profile",
        )
    ]
    if cp.row_count > 0 and (cp.non_null_count / cp.row_count) >= min_completeness:
        nn_kwargs: dict[str, Any] = {"column": cp.name}
        if cp.null_count > 0 and min_completeness < 1.0:
            nn_kwargs["mostly"] = min_completeness
        out.append(
            Expectation(
                expectation_type="expect_column_values_to_not_be_null",
                kwargs=nn_kwargs,
                stage=stage,
                source="profile",
            )
        )
    if (
        cp.non_null_count > 0
        and 0 < cp.distinct_count <= max_distinct_enum
        and len(cp.sample_values) >= cp.distinct_count
    ):
        value_set = sorted(cp.sample_values, key=lambda v: (type(v).__name__, str(v)))
        out.append(
            Expectation(
                expectation_type="expect_column_values_to_be_in_set",
                kwargs={"column": cp.name, "value_set": value_set},
                stage=stage,
                source="profile",
            )
        )
    if (
        cp.non_null_count > 0
        and _is_numeric_bound(cp.min_value)
        and _is_numeric_bound(cp.max_value)
    ):
        out.append(
            Expectation(
                expectation_type="expect_column_values_to_be_between",
                kwargs={
                    "column": cp.name,
                    "min_value": _normalize_bound(cp.min_value),
                    "max_value": _normalize_bound(cp.max_value),
                },
                stage=stage,
                source="profile",
            )
        )
    return out


def profile_to_expectations(
    profile: TableProfile,
    *,
    min_completeness: float = 1.0,
    max_distinct_enum: int = 20,
    stage: QualityStage = QualityStage.INGESTED,
) -> list[Expectation]:
    """Convert any :class:`TableProfile` into deterministic baseline expectations."""
    expectations: list[Expectation] = []
    for col_name in sorted(profile.columns):
        expectations.extend(
            _column_profile_to_expectations(
                profile.columns[col_name],
                min_completeness=min_completeness,
                max_distinct_enum=max_distinct_enum,
                stage=stage,
            )
        )
    return expectations


__all__ = ["SparkNativeProfiler", "profile_to_expectations"]

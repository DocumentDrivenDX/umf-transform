# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Cross-engine conformance harness and Connect-safe Spark SQL engine."""

from __future__ import annotations

import datetime
import decimal
import importlib
import importlib.util
import json
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from umf_quality.spark_executor import is_connect_dataframe, select_spark_functions
from umf_transform.backbone import run_committed_artifacts
from umf_transform.provenance import PROVENANCE_COLUMNS
from umf_transform.sql_identifiers import quote_spark
from umf_transform.sql_runtime import SqlEngine, split_sql_statements

_CREATE_TABLE_OR_VIEW_RE = re.compile(
    r"^((?:\s|--[^\n]*\n|/\*[\s\S]*?\*/)*)CREATE\s+OR\s+REPLACE\s+(?:TABLE|VIEW)\s+",
    re.IGNORECASE,
)


def _canonical_json(value: Any) -> str:
    """Serialize *value* into a deterministic compact JSON string."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _canonicalize_decimal(value: decimal.Decimal) -> str:
    """Normalize a :class:`decimal.Decimal` into canonical fixed-point text."""
    if value.is_nan():
        return "NaN"
    if value.is_infinite():
        return "Infinity" if value > 0 else "-Infinity"
    if value == 0:
        return "0"
    text = format(value.normalize(), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def _canonicalize_float(value: float) -> float | str:
    """Normalize a float, handling ``-0.0``, ``NaN``, and infinities."""
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    return 0.0 if value == 0.0 else float(value)


def _canonicalize_temporal(value: datetime.date | datetime.datetime | datetime.time) -> str:
    """Normalize dates, datetimes, and times into deterministic ISO-8601 strings."""
    if isinstance(value, datetime.datetime):
        if value.tzinfo is not None:
            return value.astimezone(datetime.timezone.utc).isoformat()
        return value.isoformat()
    return value.isoformat()


def _canonicalize_container(value: Any) -> Any:
    """Normalize mappings, sequences, and sets recursively."""
    if isinstance(value, Mapping):
        return {
            str(k): _canonicalize_value(v)
            for k, v in sorted(value.items(), key=lambda item: str(item[0]))
        }
    if isinstance(value, (set, frozenset)):
        items = [_canonicalize_value(item) for item in value]
        return sorted(items, key=_canonical_json)
    return [_canonicalize_value(item) for item in value]


_UNHANDLED = object()


def _canonicalize_scalar(value: Any) -> Any:
    """Normalize scalar Python/SQL values into canonical JSON-compatible values."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return bool(value)
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float):
        return _canonicalize_float(value)
    if isinstance(value, decimal.Decimal):
        return _canonicalize_decimal(value)
    return _UNHANDLED


def _canonicalize_value(value: Any) -> Any:
    """Normalize an arbitrary cell value into a canonical JSON-compatible form."""
    scalar = _canonicalize_scalar(value)
    if scalar is not _UNHANDLED:
        return scalar
    if isinstance(value, (datetime.date, datetime.datetime, datetime.time)):
        return _canonicalize_temporal(value)
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    if isinstance(value, (Mapping, set, frozenset)) or isinstance(value, Sequence):
        return _canonicalize_container(value)
    return str(value)


def canonicalize_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Normalize row dicts for deterministic cross-engine parity comparisons."""
    normalized = [
        {
            str(key): _canonicalize_value(val)
            for key, val in sorted(row.items(), key=lambda item: str(item[0]))
        }
        for row in rows
    ]
    return sorted(normalized, key=_canonical_json)


@dataclass(frozen=True)
class ConformanceMismatch:
    """Parity discrepancy observed for one table across two execution engines."""

    table_name: str
    left_engine: str
    right_engine: str
    reason: str
    left_row_count: int = 0
    right_row_count: int = 0
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ConformanceReport:
    """Aggregate result of cross-engine canonical parity verification."""

    passed: bool
    tables_compared: tuple[str, ...]
    mismatches: tuple[ConformanceMismatch, ...]
    engine_names: tuple[str, ...]


def _first_row_diff(
    left_rows: Sequence[dict[str, Any]],
    right_rows: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """Summarize the first differing row index between two canonicalized tables."""
    for idx, (left_row, right_row) in enumerate(zip(left_rows, right_rows, strict=False)):
        if _canonical_json(left_row) != _canonical_json(right_row):
            return {"row_index": idx, "left": left_row, "right": right_row}
    return {"row_index": min(len(left_rows), len(right_rows))}


def _compare_single_table(
    table_name: str,
    left_name: str,
    left_tables: Mapping[str, Sequence[Mapping[str, Any]]],
    right_name: str,
    right_tables: Mapping[str, Sequence[Mapping[str, Any]]],
) -> ConformanceMismatch | None:
    """Return a :class:`ConformanceMismatch` if *table_name* differs, else None."""
    if table_name not in left_tables:
        right_count = len(right_tables[table_name])
        return ConformanceMismatch(
            table_name=table_name,
            left_engine=left_name,
            right_engine=right_name,
            reason=f"missing table in {left_name}",
            left_row_count=0,
            right_row_count=right_count,
        )
    if table_name not in right_tables:
        left_count = len(left_tables[table_name])
        return ConformanceMismatch(
            table_name=table_name,
            left_engine=left_name,
            right_engine=right_name,
            reason=f"missing table in {right_name}",
            left_row_count=left_count,
            right_row_count=0,
        )

    left_canon = canonicalize_rows(left_tables[table_name])
    right_canon = canonicalize_rows(right_tables[table_name])
    left_bytes = _canonical_json(left_canon).encode("utf-8")
    right_bytes = _canonical_json(right_canon).encode("utf-8")
    if left_bytes == right_bytes:
        return None

    reason = "row count mismatch" if len(left_canon) != len(right_canon) else "row content mismatch"
    return ConformanceMismatch(
        table_name=table_name,
        left_engine=left_name,
        right_engine=right_name,
        reason=reason,
        left_row_count=len(left_canon),
        right_row_count=len(right_canon),
        details=_first_row_diff(left_canon, right_canon),
    )


def compare_engine_outputs(
    left_name: str,
    left_tables: Mapping[str, Sequence[Mapping[str, Any]]],
    right_name: str,
    right_tables: Mapping[str, Sequence[Mapping[str, Any]]],
) -> ConformanceReport:
    """Compare canonicalized materialized tables byte-for-byte across two engines."""
    all_tables = tuple(sorted(set(left_tables) | set(right_tables)))
    mismatches: list[ConformanceMismatch] = []
    for table_name in all_tables:
        mismatch = _compare_single_table(
            table_name,
            left_name,
            left_tables,
            right_name,
            right_tables,
        )
        if mismatch is not None:
            mismatches.append(mismatch)
    return ConformanceReport(
        passed=not mismatches,
        tables_compared=all_tables,
        mismatches=tuple(mismatches),
        engine_names=(left_name, right_name),
    )


def _normalize_input_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Expand row mappings so every row shares a deterministic ordered key set."""
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            col = str(key)
            if col not in seen:
                seen.add(col)
                columns.append(col)
    return [{col: row.get(col) for col in columns} for row in rows]


def _row_to_dict(row: Any, columns: Sequence[str]) -> dict[str, Any]:
    """Convert a Spark ``Row`` or mapping into a plain dict without RDD access."""
    if isinstance(row, Mapping):
        return dict(row)
    if hasattr(row, "asDict"):
        return dict(row.asDict(recursive=True))
    return dict(zip(columns, row, strict=True))


class SparkSqlEngine:
    """Cleanroom :class:`SqlEngine` adapter wrapping a PySpark or Spark Connect session.

    Lazy-imports ``pyspark`` only when needed and avoids all JVM/RDD APIs so
    both classic PySpark and Spark Connect sessions work identically.
    """

    def __init__(
        self,
        spark: Any | None = None,
        *,
        functions_module: Any | None = None,
        use_temp_views: bool = False,
    ) -> None:
        if spark is None:
            spark_sql = importlib.import_module("pyspark.sql")
            spark_cls = spark_sql.SparkSession
            spark = spark_cls.getActiveSession() or spark_cls.builder.getOrCreate()
        self._spark = spark
        self._functions_module = functions_module
        self._use_temp_views = use_temp_views
        self._last_is_connect: bool | None = None

    @property
    def is_connect(self) -> bool | None:
        """Return whether the most recently inspected DataFrame used Spark Connect."""
        return self._last_is_connect

    def _track_dataframe(self, df: Any) -> None:
        self._last_is_connect = is_connect_dataframe(df)
        if self._functions_module is not None or importlib.util.find_spec("pyspark") is not None:
            self._functions_module = select_spark_functions(
                df,
                functions_module=self._functions_module,
            )

    def register_rows(
        self,
        table_name: str,
        rows: Sequence[Mapping[str, Any]],
    ) -> None:
        """Materialize *rows* as a Spark DataFrame and register temp view *table_name*."""
        if not rows:
            msg = f"cannot register empty row sequence for table {table_name!r}"
            raise ValueError(msg)
        normalized = _normalize_input_rows(rows)
        null_cols = [
            (name, sql_type)
            for name, sql_type in PROVENANCE_COLUMNS
            if name in normalized[0] and all(row[name] is None for row in normalized)
        ]
        normalized = [
            {k: v for k, v in row.items() if k not in dict(null_cols)} for row in normalized
        ]
        if importlib.util.find_spec("pyspark") is not None:
            row_cls = importlib.import_module("pyspark.sql").Row
            payload: list[Any] = [row_cls(**item) for item in normalized]
        else:
            payload = normalized
        df = self._spark.createDataFrame(payload)
        if null_cols:
            df = df.selectExpr(
                "*", *(f"CAST(NULL AS {t}) AS {quote_spark(n)}" for n, t in null_cols)
            )
        self._track_dataframe(df)
        df.createOrReplaceTempView(quote_spark(table_name, limit_bytes=False))

    def execute_model(self, node_id: str, sql: str) -> None:
        """Split and execute committed model SQL statements via ``spark.sql``."""
        del node_id
        for stmt in split_sql_statements(sql):
            rendered = (
                _CREATE_TABLE_OR_VIEW_RE.sub(
                    r"\1CREATE OR REPLACE TEMPORARY VIEW ",
                    stmt,
                    count=1,
                )
                if self._use_temp_views
                else stmt
            )
            self._spark.sql(rendered)

    def fetch_rows(self, table_name: str) -> list[dict[str, Any]]:
        """Collect all rows from *table_name* as plain dicts without RDD calls."""
        df = self._spark.table(quote_spark(table_name, limit_bytes=False))
        self._track_dataframe(df)
        columns = list(getattr(df, "columns", ()))
        return [_row_to_dict(row, columns) for row in df.collect()]


def run_conformance_suite(
    artifact_dir: Path | str,
    raw_inputs: Mapping[str, Sequence[Mapping[str, Any]]],
    engines: Mapping[str, Callable[[], SqlEngine]],
    *,
    fail_on_quality_error: bool = True,
) -> ConformanceReport:
    """Execute committed artifacts on each engine and verify canonical row parity."""
    if len(engines) < 2:
        msg = "run_conformance_suite requires at least two named engines"
        raise ValueError(msg)

    outputs: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for name, factory in engines.items():
        engine = factory()
        try:
            result = run_committed_artifacts(
                artifact_dir,
                raw_inputs,
                engine=engine,
                fail_on_quality_error=fail_on_quality_error,
            )
        finally:
            close_fn = getattr(engine, "close", None)
            if callable(close_fn):
                close_fn()
        outputs[name] = result.table_rows

    names = tuple(engines.keys())
    baseline_name = names[0]
    baseline_tables = outputs[baseline_name]
    compared: set[str] = set()
    mismatches: list[ConformanceMismatch] = []

    for other_name in names[1:]:
        pair_report = compare_engine_outputs(
            baseline_name,
            baseline_tables,
            other_name,
            outputs[other_name],
        )
        compared.update(pair_report.tables_compared)
        mismatches.extend(pair_report.mismatches)

    return ConformanceReport(
        passed=not mismatches,
        tables_compared=tuple(sorted(compared)),
        mismatches=tuple(mismatches),
        engine_names=names,
    )


__all__ = [
    "ConformanceMismatch",
    "ConformanceReport",
    "SparkSqlEngine",
    "canonicalize_rows",
    "compare_engine_outputs",
    "run_conformance_suite",
]

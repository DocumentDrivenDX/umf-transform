# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Cleanroom schema bootstrapper producing canonical UMF 0.10.0 + transform + quality docs."""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import Any

from umf_quality.evaluator import TabularQualityExecutor
from umf_quality.models import ColumnProfile, Expectation, QualityStage, TableProfile
from umf_quality.spark_profiler import SparkNativeProfiler, profile_to_expectations
from umf_transform.sql_identifiers import quote_ansi

_VALID_SOURCE_KINDS = frozenset({"delimited", "parquet", "json", "jdbc"})
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_TS_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$"
)
_DECIMAL_TYPE_RE = re.compile(r"^(?:DECIMAL|NUMERIC)\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)$", re.I)

_DUCKDB_SCALAR_MAP: dict[str, str] = {
    "BOOLEAN": "boolean",
    "BOOL": "boolean",
    "TINYINT": "integer",
    "SMALLINT": "integer",
    "INTEGER": "integer",
    "INT": "integer",
    "INT2": "integer",
    "INT4": "integer",
    "INT8": "integer",
    "BIGINT": "integer",
    "HUGEINT": "integer",
    "UTINYINT": "integer",
    "USMALLINT": "integer",
    "UINTEGER": "integer",
    "UBIGINT": "integer",
    "FLOAT": "float",
    "FLOAT4": "float",
    "FLOAT8": "float",
    "DOUBLE": "float",
    "REAL": "float",
    "DATE": "date",
    "TIME": "time",
    "TIMESTAMP": "timestamp",
    "TIMESTAMPTZ": "timestamp",
    "TIMESTAMP_NS": "timestamp",
    "TIMESTAMP_MS": "timestamp",
    "TIMESTAMP_S": "timestamp",
    "BLOB": "binary",
    "BYTEA": "binary",
    "UUID": "uuid",
    "JSON": "json",
    "VARCHAR": "string",
    "TEXT": "string",
    "CHAR": "string",
}

_SPARK_SCALAR_MAP: dict[str, str] = {
    "boolean": "boolean",
    "bool": "boolean",
    "byte": "integer",
    "tinyint": "integer",
    "short": "integer",
    "smallint": "integer",
    "int": "integer",
    "integer": "integer",
    "long": "integer",
    "bigint": "integer",
    "float": "float",
    "double": "float",
    "decimal": "decimal",
    "date": "date",
    "timestamp": "timestamp",
    "timestamp_ntz": "timestamp",
    "binary": "binary",
    "string": "string",
    "varchar": "string",
    "char": "string",
}


def _to_pascal_case(name: str) -> str:
    parts = [part for part in name.replace("-", "_").split("_") if part]
    return "".join(part[:1].upper() + part[1:] for part in parts) or "Record"


def _normalize_primary_key(
    primary_key: str | Sequence[str] | None,
    valid_columns: set[str],
) -> list[str]:
    if primary_key is None:
        return []
    cols = [primary_key] if isinstance(primary_key, str) else [str(c) for c in primary_key]
    cleaned = [c.strip() for c in cols if isinstance(c, str) and c.strip()]
    unknown = [c for c in cleaned if c not in valid_columns]
    if unknown:
        msg = f"primary_key references unknown column(s): {', '.join(unknown)}"
        raise ValueError(msg)
    return cleaned


def _is_iso_date(text: str) -> bool:
    if _ISO_DATE_RE.match(text) is None:
        return False
    try:
        dt.date.fromisoformat(text)
    except ValueError:
        return False
    return True


def _is_iso_timestamp(text: str) -> bool:
    if _ISO_TS_RE.match(text) is None:
        return False
    try:
        dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


def _infer_string_scalar_type(values: list[str]) -> str:
    if all(_is_iso_date(val) for val in values):
        return "date"
    if all(_is_iso_timestamp(val) for val in values):
        return "timestamp"
    return "string"


_ROW_TYPE_RULES: tuple[tuple[Any, str], ...] = (
    (lambda v: isinstance(v, bool), "boolean"),
    (lambda v: isinstance(v, int) and not isinstance(v, bool), "integer"),
    (lambda v: isinstance(v, (int, float, Decimal)) and not isinstance(v, bool), "float"),
    (lambda v: isinstance(v, dt.datetime), "timestamp"),
    (lambda v: isinstance(v, dt.date) and not isinstance(v, dt.datetime), "date"),
)


def _infer_row_scalar_type(values: Sequence[Any]) -> str:
    non_null = [v for v in values if v is not None]
    if not non_null:
        return "string"
    for pred, scalar_type in _ROW_TYPE_RULES:
        if all(pred(v) for v in non_null):
            return scalar_type
    if all(isinstance(v, str) for v in non_null):
        return _infer_string_scalar_type(non_null)
    return "string"


def _build_field_element(
    col_name: str,
    scalar_type: str,
    *,
    required: bool,
    facets: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    elem: dict[str, Any] = {
        "id": col_name,
        "name": col_name,
        "kind": "field",
        "scalarType": scalar_type,
        "cardinality": "one",
        "nullability": "required" if required else "absent-allowed",
        "extensions": {},
    }
    if facets:
        elem["facets"] = dict(facets)
    return elem


def _json_safe_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.hex()
    return value


def _serialize_expectations(
    expectations: Sequence[Expectation],
    table_name: str,
    col_types: Mapping[str, str],
) -> list[dict[str, Any]]:
    serialized: list[dict[str, Any]] = []
    for idx, exp in enumerate(expectations, start=1):
        col = exp.column
        if (
            exp.expectation_type == "expect_column_values_to_be_in_set"
            and col is not None
            and col_types.get(col) in {"date", "timestamp", "time", "binary"}
        ):
            continue
        kwargs = {k: _json_safe_value(v) for k, v in sorted(exp.kwargs.items())}
        if "value_set" in kwargs and isinstance(kwargs["value_set"], list):
            kwargs["value_set"] = [_json_safe_value(v) for v in kwargs["value_set"]]
        col_part = f"-{col}" if col else ""
        serialized.append({
            "id": f"{table_name}{col_part}-{idx:03d}",
            "expectationType": exp.expectation_type,
            "kwargs": kwargs,
            "stage": exp.stage.value,
            "severity": exp.severity.value,
        })
    return serialized


def _assemble_umf_document(
    *,
    table_name: str,
    namespace: str,
    field_elements: list[dict[str, Any]],
    pk_cols: list[str],
    source_spec: dict[str, Any],
    profile: TableProfile,
    expectations: Sequence[Expectation],
) -> dict[str, Any]:
    if not table_name.strip():
        msg = "table_name must be a non-empty string"
        raise ValueError(msg)
    if not namespace.strip():
        msg = "namespace must be a non-empty string"
        raise ValueError(msg)

    record_id = _to_pascal_case(table_name)
    record_element: dict[str, Any] = {
        "id": record_id,
        "name": record_id,
        "kind": "record",
        "extensions": {},
    }
    if field_elements:
        record_element["members"] = [
            {"module": table_name, "element": str(elem["id"])} for elem in field_elements
        ]
    if pk_cols:
        record_element["keys"] = [
            {
                "id": f"pk_{table_name}",
                "name": f"pk_{table_name}",
                "primary": True,
                "fields": [{"module": table_name, "element": col} for col in pk_cols],
            }
        ]

    col_types = {str(elem["name"]): str(elem["scalarType"]) for elem in field_elements}
    quality_ext = {
        "expectations": _serialize_expectations(expectations, table_name, col_types),
        "baseline": {
            "generatedBy": "umf-transform.bootstrap",
            "profileVersion": "0.1.0",
            "generatedAt": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "rowCount": profile.row_count,
            "columnCount": len(field_elements),
        },
    }
    transform_ext = {
        "stage": "ingested",
        "output": {"tableName": table_name},
        "source": source_spec,
        "ingestion": {"mode": "overwrite"},
    }
    module_id = table_name
    doc_id = f"{namespace}.{table_name}"
    return {
        "umf": "0.10.0",
        "id": doc_id,
        "vocabularies": {
            "umf.transform": {"version": "0.2.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": module_id,
                "namespace": doc_id,
                "elements": [*field_elements, record_element],
                "extensions": {
                    "umf.transform": transform_ext,
                    "umf.quality": quality_ext,
                },
            }
        ],
    }


def _ordered_columns(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            name = str(key)
            if name not in seen:
                seen.add(name)
                columns.append(name)
    return columns


def _build_source_dict(
    table_name: str,
    source_kind: str,
    source_location: str | None,
) -> dict[str, Any]:
    kind = source_kind.strip().lower()
    if kind not in _VALID_SOURCE_KINDS:
        msg = f"unsupported source_kind {source_kind!r}"
        raise ValueError(msg)
    source: dict[str, Any] = {"kind": kind, "relation": f"raw_{table_name}"}
    if source_location is not None and source_location.strip():
        source["location"] = source_location.strip()
    return source


def bootstrap_from_rows(
    table_name: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    namespace: str = "default",
    primary_key: str | Sequence[str] | None = None,
    source_kind: str = "delimited",
    source_location: str | None = None,
    max_distinct_enum: int = 12,
) -> dict[str, Any]:
    """Infer a canonical UMF 0.10.0 + ``umf.transform`` + ``umf.quality`` doc from rows."""
    col_names = _ordered_columns(rows)
    pk_cols = _normalize_primary_key(primary_key, set(col_names))
    pk_set = set(pk_cols)
    row_count = len(rows)

    field_elements: list[dict[str, Any]] = []
    for col in col_names:
        values = [row.get(col) for row in rows]
        scalar_type = _infer_row_scalar_type(values)
        has_nulls = any(v is None for v in values)
        required = (row_count > 0 and not has_nulls) or col in pk_set
        field_elements.append(_build_field_element(col, scalar_type, required=required))

    profile = TabularQualityExecutor().profile_rows(rows, table_name=table_name)
    expectations = profile_to_expectations(
        profile,
        max_distinct_enum=max_distinct_enum,
        stage=QualityStage.INGESTED,
    )
    return _assemble_umf_document(
        table_name=table_name,
        namespace=namespace,
        field_elements=field_elements,
        pk_cols=pk_cols,
        source_spec=_build_source_dict(table_name, source_kind, source_location),
        profile=profile,
        expectations=expectations,
    )


def _map_duckdb_type(raw_type: str) -> tuple[str, dict[str, Any]]:
    normalized = str(raw_type or "VARCHAR").strip().upper()
    dec_match = _DECIMAL_TYPE_RE.match(normalized)
    if dec_match is not None:
        precision = int(dec_match.group(1))
        scale = int(dec_match.group(2))
        return "decimal", {"precision": precision, "scale": min(scale, precision)}
    if normalized.startswith("TIMESTAMP WITH TIME ZONE"):
        return "timestamp", {}
    base = normalized.split("(", 1)[0].strip()
    return _DUCKDB_SCALAR_MAP.get(base, "string"), {}


def _empty_profile(table_name: str, col_names: Sequence[str]) -> TableProfile:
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


def bootstrap_from_duckdb(
    connection: Any,
    table_name: str,
    *,
    namespace: str = "default",
    primary_key: str | Sequence[str] | None = None,
    source_location: str | None = None,
    max_distinct_enum: int = 12,
) -> dict[str, Any]:
    """Inspect a DuckDB table via ``DESCRIBE`` + row sampling into a canonical UMF 0.10.0 doc."""
    quoted = quote_ansi(table_name, limit_bytes=False)
    describe_rows = connection.execute(f"DESCRIBE {quoted}").fetchall()
    if not describe_rows:
        msg = f"DuckDB table {table_name!r} returned no columns from DESCRIBE"
        raise ValueError(msg)

    col_names = [str(row[0]) for row in describe_rows]
    inferred_pk = [str(row[0]) for row in describe_rows if len(row) > 3 and row[3] == "PRI"]
    pk_cols = _normalize_primary_key(
        primary_key if primary_key is not None else (inferred_pk or None),
        set(col_names),
    )
    pk_set = set(pk_cols)

    cursor = connection.execute(f"SELECT * FROM {quoted}")
    result_cols = [str(desc[0]) for desc in (cursor.description or ())]
    raw_rows = [dict(zip(result_cols, row, strict=True)) for row in cursor.fetchall()]

    profile = (
        TabularQualityExecutor().profile_rows(raw_rows, table_name=table_name)
        if raw_rows
        else _empty_profile(table_name, col_names)
    )
    expectations = profile_to_expectations(
        profile,
        max_distinct_enum=max_distinct_enum,
        stage=QualityStage.INGESTED,
    )

    field_elements: list[dict[str, Any]] = []
    for desc_row in describe_rows:
        col = str(desc_row[0])
        scalar_type, facets = _map_duckdb_type(str(desc_row[1]))
        not_null_ddl = len(desc_row) > 2 and str(desc_row[2]).upper() == "NO"
        cp = profile.columns.get(col)
        no_observed_nulls = cp is not None and cp.row_count > 0 and cp.null_count == 0
        required = not_null_ddl or no_observed_nulls or col in pk_set
        field_elements.append(
            _build_field_element(col, scalar_type, required=required, facets=facets)
        )

    return _assemble_umf_document(
        table_name=table_name,
        namespace=namespace,
        field_elements=field_elements,
        pk_cols=pk_cols,
        source_spec=_build_source_dict(table_name, "delimited", source_location),
        profile=profile,
        expectations=expectations,
    )


def _spark_type_to_umf(data_type: Any) -> tuple[str, dict[str, Any]]:
    if hasattr(data_type, "typeName") and callable(data_type.typeName):
        raw = str(data_type.typeName()).lower()
    elif hasattr(data_type, "simpleString") and callable(data_type.simpleString):
        raw = str(data_type.simpleString()).lower()
    else:
        raw = str(data_type).lower()

    dec_match = _DECIMAL_TYPE_RE.match(raw)
    if dec_match is not None:
        precision = int(dec_match.group(1))
        scale = int(dec_match.group(2))
        return "decimal", {"precision": precision, "scale": min(scale, precision)}
    if raw == "decimal" and hasattr(data_type, "precision") and hasattr(data_type, "scale"):
        precision = int(data_type.precision)
        scale = int(data_type.scale)
        return "decimal", {"precision": precision, "scale": min(scale, precision)}
    base = raw.split("(", 1)[0].strip()
    return _SPARK_SCALAR_MAP.get(base, "string"), {}


def _spark_schema_fields(df: Any) -> list[tuple[str, Any, bool]]:
    schema = getattr(df, "schema", None)
    raw_fields = getattr(schema, "fields", None) if schema is not None else None
    if raw_fields is None and isinstance(schema, Sequence):
        raw_fields = schema
    if not raw_fields:
        return [(str(col), "string", True) for col in getattr(df, "columns", ())]

    parsed: list[tuple[str, Any, bool]] = []
    for field_obj in raw_fields:
        if isinstance(field_obj, Mapping):
            name = str(field_obj["name"])
            dtype = field_obj.get("dataType") or field_obj.get("data_type") or "string"
            nullable = bool(field_obj.get("nullable", True))
        else:
            name = str(field_obj.name)
            dtype = getattr(field_obj, "dataType", "string")
            nullable = bool(getattr(field_obj, "nullable", True))
        parsed.append((name, dtype, nullable))
    return parsed


def bootstrap_from_spark_df(
    df: Any,
    table_name: str,
    *,
    namespace: str = "default",
    primary_key: str | Sequence[str] | None = None,
    source_location: str | None = None,
    max_distinct_enum: int = 12,
    functions_module: Any | None = None,
) -> dict[str, Any]:
    """Profile a Spark (or duck-typed) DataFrame into a canonical UMF 0.10.0 document."""
    schema_fields = _spark_schema_fields(df)
    col_names = [name for name, _, _ in schema_fields]
    pk_cols = _normalize_primary_key(primary_key, set(col_names))
    pk_set = set(pk_cols)

    profile = SparkNativeProfiler(
        enum_limit=max_distinct_enum,
        functions_module=functions_module,
    ).profile(df, table_name=table_name)
    expectations = profile_to_expectations(
        profile,
        max_distinct_enum=max_distinct_enum,
        stage=QualityStage.INGESTED,
    )

    field_elements: list[dict[str, Any]] = []
    for col_name, dtype, nullable in schema_fields:
        scalar_type, facets = _spark_type_to_umf(dtype)
        cp = profile.columns.get(col_name)
        no_observed_nulls = cp is not None and cp.row_count > 0 and cp.null_count == 0
        required = (not nullable) or no_observed_nulls or col_name in pk_set
        field_elements.append(
            _build_field_element(col_name, scalar_type, required=required, facets=facets)
        )

    return _assemble_umf_document(
        table_name=table_name,
        namespace=namespace,
        field_elements=field_elements,
        pk_cols=pk_cols,
        source_spec=_build_source_dict(table_name, "parquet", source_location),
        profile=profile,
        expectations=expectations,
    )


__all__ = [
    "bootstrap_from_duckdb",
    "bootstrap_from_rows",
    "bootstrap_from_spark_df",
]

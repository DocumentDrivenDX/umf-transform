"""Deterministic SQL emitter for raw->ingested casts and curated/gold models."""

from __future__ import annotations

from collections.abc import Callable, Mapping

from umf_transform.adapter import ColumnTransform, TableTransformSpec
from umf_transform.ir import LogicalPlan, NodeRole

_SQL_SCALAR_TYPE = {
    "string": "STRING",
    "integer": "BIGINT",
    "float": "DOUBLE",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "time": "STRING",
    "timestamp": "TIMESTAMP",
    "binary": "BINARY",
    "uuid": "STRING",
    "bits128": "BINARY",
}

_TYPED_SOURCE_KINDS = {"parquet", "delta", "table"}


def sql_type_for(col: ColumnTransform) -> str:
    """Map a :class:`ColumnTransform` scalar type and facets to target SQL type."""
    if col.scalar_type == "decimal":
        precision = col.precision or 18
        scale = col.scale if col.scale is not None else 2
        return f"DECIMAL({precision}, {scale})"
    return _SQL_SCALAR_TYPE.get(col.scalar_type, "STRING")


def _temporal_cast_sql(
    src: str,
    scalar_type: str,
    formats: list[str],
) -> str:
    # Both Spark and Sail can try each format without aborting on a mismatch.
    escaped_formats = [fmt.replace("'", "''") for fmt in formats]
    attempts = [f"TRY_TO_TIMESTAMP({src}, '{fmt}')" for fmt in escaped_formats]
    parsed = attempts[0] if len(attempts) == 1 else f"COALESCE({', '.join(attempts)})"
    return f"CAST({parsed} AS DATE)" if scalar_type == "date" else parsed


def cast_column_sql(col: ColumnTransform, *, source_kind: str = "delimited") -> str:
    """Build deterministic SQL cast expression for one column."""
    src = col.source_column or col.name
    if col.expression:
        return col.expression
    formats = [fmt for fmt in (col.cast_format, *col.fallback_formats) if fmt]
    if col.scalar_type in {"date", "timestamp"} and formats:
        return _temporal_cast_sql(src, col.scalar_type, formats)
    target_type = sql_type_for(col)
    if source_kind in _TYPED_SOURCE_KINDS:
        return f"CAST({src} AS {target_type})"
    return f"TRY_CAST({src} AS {target_type})"


def render_ingested_select_sql(
    spec: TableTransformSpec,
    *,
    from_relation: str,
) -> str:
    """Render the raw->ingested SELECT query (shared by SQL and dbt emitters)."""
    source_kind = spec.source.kind if spec.source is not None else "delimited"
    projections = [
        f"    {cast_column_sql(col, source_kind=source_kind)} AS {col.name}" for col in spec.columns
    ]
    select_body = ",\n".join(projections) if projections else "    *"
    has_dedup = (
        spec.source is not None and spec.source.mode == "incremental" and bool(spec.primary_key)
    )
    if not has_dedup or spec.source is None:
        return f"SELECT\n{select_body}\nFROM {from_relation}"

    pk_cols = ", ".join(spec.primary_key)
    order_cols = ", ".join(f"{col} DESC" for col in spec.source.order_by)
    col_names = ", ".join(col.name for col in spec.columns) if spec.columns else "*"
    return (
        "WITH typed AS (\n"
        "    SELECT\n"
        f"{select_body},\n"
        f"        ROW_NUMBER() OVER (PARTITION BY {pk_cols} ORDER BY {order_cols}) AS _rn\n"
        f"    FROM {from_relation}\n"
        ")\n"
        f"SELECT {col_names}\n"
        "FROM typed\n"
        "WHERE _rn = 1"
    )


def _survivorship_expr_map(spec: TableTransformSpec) -> dict[str, str]:
    if spec.survivorship is None:
        return {}
    out: dict[str, str] = {}
    for rule in spec.survivorship.rules:
        parts = [*rule.sources]
        if rule.default is not None:
            parts.append(rule.default)
        if not parts:
            continue
        out[rule.column] = f"COALESCE({', '.join(parts)})" if len(parts) > 1 else parts[0]
    return out


def _resolved_relation(ref: str, original: str, alias: str | None) -> str:
    if alias:
        return f"{ref} AS {alias}"
    if ref != original:
        # Keep qualifiers in 'on'/expressions usable after a physical-name rewrite.
        return f"{ref} AS {original}"
    return ref


def render_curated_select_sql(
    spec: TableTransformSpec,
    *,
    relation_resolver: Callable[[str], str],
) -> str:
    """Render a curated/gold derivation & survivorship SELECT query."""
    surv_map = _survivorship_expr_map(spec)
    projections: list[str] = []
    for col in spec.columns:
        expr = surv_map.get(col.name) or col.expression or col.source_column or col.name
        projections.append(f"    {expr} AS {col.name}")
    select_body = ",\n".join(projections) if projections else "    *"

    base_source = spec.base_table or (
        spec.dependencies[0] if spec.dependencies else spec.table_name
    )
    base_ref = relation_resolver(base_source)
    from_clause = f"FROM {_resolved_relation(base_ref, base_source, spec.base_alias)}"

    lines = [f"SELECT\n{select_body}", from_clause]
    for join in spec.joins:
        join_ref = relation_resolver(join.table)
        target = _resolved_relation(join_ref, join.table, join.alias)
        clause = f"{join.join_type} JOIN {target}"
        if join.on:
            clause = f"{clause} ON {join.on}"
        lines.append(clause)
    if spec.where:
        lines.append(f"WHERE {spec.where}")
    if spec.group_by:
        lines.append(f"GROUP BY {', '.join(spec.group_by)}")
    return "\n".join(lines)


def emit_ingested_sql(spec: TableTransformSpec, *, source_expr: str | None = None) -> str:
    """Emit a standalone committed SQL script for an ingested model."""
    from_rel = source_expr or (
        spec.source.relation if spec.source is not None else f"raw_{spec.table_name}"
    )
    select_sql = render_ingested_select_sql(spec, from_relation=from_rel)
    return (
        f"-- Model: {spec.node_id}\n"
        f"-- Role: {spec.role.value}\n"
        f"-- Source: {from_rel}\n"
        f"CREATE OR REPLACE TABLE {spec.node_id} AS\n"
        f"{select_sql};\n"
    )


def emit_curated_sql(
    spec: TableTransformSpec,
    *,
    relation_resolver: Callable[[str], str] | None = None,
) -> str:
    """Emit a standalone committed SQL script for a curated/gold model."""
    resolver = relation_resolver or (lambda dep: dep)
    select_sql = render_curated_select_sql(spec, relation_resolver=resolver)
    deps_comment = ", ".join(spec.dependencies) if spec.dependencies else "none"
    return (
        f"-- Model: {spec.node_id}\n"
        f"-- Role: {spec.role.value}\n"
        f"-- Dependencies: {deps_comment}\n"
        f"CREATE OR REPLACE TABLE {spec.node_id} AS\n"
        f"{select_sql};\n"
    )


def emit_sql_for_spec(
    spec: TableTransformSpec,
    plan: LogicalPlan,
    specs_by_node: Mapping[str, TableTransformSpec],
) -> str:
    """Dispatch deterministic SQL emission for *spec* using *plan*."""
    del plan
    by_table = {s.table_name: s.node_id for s in specs_by_node.values()}
    if spec.role == NodeRole.INGESTED:
        return emit_ingested_sql(spec)
    return emit_curated_sql(
        spec,
        relation_resolver=lambda dep: dep if dep in specs_by_node else by_table.get(dep, dep),
    )


__all__ = [
    "cast_column_sql",
    "emit_curated_sql",
    "emit_ingested_sql",
    "emit_sql_for_spec",
    "render_curated_select_sql",
    "render_ingested_select_sql",
    "sql_type_for",
]

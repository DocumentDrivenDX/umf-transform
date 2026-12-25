"""Deterministic SQL emitter for raw->ingested casts and curated/gold models."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping

from umf_transform.adapter import (
    ColumnTransform,
    TableTransformSpec,
    record_survivorship_not_compiled,
)
from umf_transform.ir import LogicalPlan, NodeRole
from umf_transform.provenance import PROVENANCE_COLUMNS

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

_IDENTIFIER = r'"(?:[^"]|"")+"|`(?:[^`]|``)+`|[\w$]+'


def sql_type_for(col: ColumnTransform) -> str:
    """Map a :class:`ColumnTransform` scalar type and facets to target SQL type."""
    if col.scalar_type == "decimal":
        precision = 18 if col.precision is None else col.precision
        scale = 2 if col.scale is None else col.scale
        if type(precision) is not int or type(scale) is not int:
            msg = f"column {col.name!r}: decimal precision and scale must be integers"
            raise ValueError(msg)
        if not (1 <= precision <= 38 and 0 <= scale <= precision):
            msg = (
                f"column {col.name!r}: DECIMAL({precision}, {scale}) needs precision 1 to 38 "
                "and scale 0 to precision"
            )
            raise ValueError(msg)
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


def _temporal_formats(col: ColumnTransform) -> list[str]:
    if col.scalar_type not in {"date", "timestamp"}:
        return []
    return [fmt for fmt in (col.cast_format, *col.fallback_formats) if fmt]


def cast_column_sql(col: ColumnTransform, *, source_kind: str = "delimited") -> str:
    """Build deterministic SQL cast expression for one column."""
    src = col.source_column or col.name
    target_type = sql_type_for(col)
    if col.expression:
        return col.expression
    formats = _temporal_formats(col)
    if formats:
        return _temporal_cast_sql(src, col.scalar_type, formats)
    if source_kind in _TYPED_SOURCE_KINDS:
        return f"CAST({src} AS {target_type})"
    return f"TRY_CAST({src} AS {target_type})"


def _name_parts(reference: str) -> list[str]:
    """Unquoted parts of a dotted SQL name; empty if *reference* is anything else."""
    if not re.fullmatch(rf"\s*(?:{_IDENTIFIER})(?:\s*\.\s*(?:{_IDENTIFIER}))*\s*", reference):
        return []
    return [
        part[1:-1].replace(part[0] * 2, part[0]) if part[0] in '"`' else part
        for part in re.findall(_IDENTIFIER, reference)
    ]


def _raw_column_name(col: ColumnTransform, relation: str) -> str | None:
    *qualifier, name = _name_parts(col.source_column or col.name) or [""]
    table = [part.casefold() for part in _name_parts(relation)]
    if qualifier and [part.casefold() for part in qualifier] != table[-len(qualifier) :]:
        return None
    return name


def raw_column_types(spec: TableTransformSpec) -> list[list[str]] | None:
    """Raw column name and SQL type per plain model column; ``None`` if the source is text."""
    if spec.source is None or spec.source.kind not in _TYPED_SOURCE_KINDS:
        return None
    provenance = {name for name, _ in PROVENANCE_COLUMNS}
    found: list[list[str]] = []
    for col in spec.columns:
        name = _raw_column_name(col, spec.source.relation)
        if col.expression or not col.type_declared or not name or name.casefold() in provenance:
            continue
        found.append([name, "STRING" if _temporal_formats(col) else sql_type_for(col)])
    return found


def _refuse_not_compiled(spec: TableTransformSpec) -> None:
    found = list(spec.not_compiled)
    survivorship = spec.survivorship
    if not found and survivorship is not None:
        settings: dict[str, object] = {"strategy": survivorship.strategy}
        if survivorship.partition_by:
            settings["partitionBy"] = survivorship.partition_by
        if survivorship.order_by:
            settings["orderBy"] = survivorship.order_by
        found = record_survivorship_not_compiled(settings, spec.role)
    if found:
        raise ValueError(f"table {spec.table_name!r}: {'; '.join(found)}")


def render_ingested_select_sql(
    spec: TableTransformSpec,
    *,
    from_relation: str,
) -> str:
    """Render the raw->ingested SELECT query (shared by SQL and dbt emitters)."""
    _refuse_not_compiled(spec)
    source_kind = spec.source.kind if spec.source is not None else "delimited"
    projections = [
        f"    {cast_column_sql(col, source_kind=source_kind)} AS {col.name}" for col in spec.columns
    ]
    if projections:
        projections += [
            f"    CAST({name} AS {sql_type}) AS {name}" for name, sql_type in PROVENANCE_COLUMNS
        ]
    select_body = ",\n".join(projections) if projections else "    *"
    has_dedup = (
        spec.source is not None and spec.source.mode == "incremental" and bool(spec.primary_key)
    )
    if not has_dedup or spec.source is None:
        return f"SELECT\n{select_body}\nFROM {from_relation}"

    return _render_merge_select(spec, select_body, from_relation)


def _render_merge_select(spec: TableTransformSpec, select_body: str, from_relation: str) -> str:
    """One row per key in a batch, failing the statement on bad keys or undecided ties."""
    assert spec.source is not None
    by_name = {col.name: col for col in spec.columns}
    pk = list(spec.primary_key)
    order = spec.source.order_by
    extras = [e.column for e in order if spec.columns and e.column not in by_name]
    typed_body = ",\n".join([select_body, *(f"    {c} AS {c}" for c in extras)])
    col_names = (
        ", ".join([*(col.name for col in spec.columns), *(n for n, _ in PROVENANCE_COLUMNS)])
        if spec.columns
        else "*"
    )

    bad: list[str] = []
    for key in pk:
        bad.append(f"{key} IS NULL")
        col = by_name.get(key)
        if col is None or sql_type_for(col) == "STRING":
            bad.append(f"CAST({key} AS STRING) = ''")
    pk_cols = ", ".join(pk)
    if order:
        order_sql = ", ".join(e.sql() for e in order)
        order_cols = ", ".join(e.column for e in order)
        rank = f"RANK() OVER (PARTITION BY {pk_cols} ORDER BY {order_sql})"
        ties = f"COUNT(*) OVER (PARTITION BY {pk_cols}, {order_cols})"
    else:
        rank = "1"
        ties = f"COUNT(*) OVER (PARTITION BY {pk_cols})"
    node = spec.node_id
    return (
        "WITH typed AS (\n"
        "    SELECT\n"
        f"{typed_body}\n"
        f"    FROM {from_relation}\n"
        "),\n"
        "ranked AS (\n"
        f"    SELECT {col_names},\n"
        f"        ({' OR '.join(bad)}) AS _key_bad,\n"
        f"        {rank} AS _rk,\n"
        f"        {ties} AS _ties\n"
        "    FROM typed\n"
        ")\n"
        f"SELECT {col_names}\n"
        "FROM ranked\n"
        "WHERE _rk = 1 AND CASE\n"
        f"    WHEN _key_bad THEN raise_error('{node}: NULL or empty primary key value after casting"
        f" ({', '.join(pk)})')\n"
        f"    WHEN _ties > 1 THEN raise_error('{node}: duplicate key in one batch not decided by"
        " orderBy')\n"
        "    ELSE TRUE\n"
        "END"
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


def _curated_cast_sql(col: ColumnTransform, expr: str) -> str:
    """Cast *expr* to the declared type, or keep it where a cast would lose or change data."""
    target_type = sql_type_for(col)
    unsized_decimal = col.scalar_type == "decimal" and None in (col.precision, col.scale)
    if not col.type_declared or col.scalar_type == "time" or unsized_decimal:
        return expr
    formats = _temporal_formats(col)
    if formats:
        return _temporal_cast_sql(expr, col.scalar_type, formats)
    return f"CAST({expr} AS {target_type})"


def render_curated_select_sql(
    spec: TableTransformSpec,
    *,
    relation_resolver: Callable[[str], str],
) -> str:
    """Render a curated/gold derivation & survivorship SELECT query."""
    _refuse_not_compiled(spec)
    surv_map = _survivorship_expr_map(spec)
    projections: list[str] = []
    for col in spec.columns:
        expr = surv_map.get(col.name) or col.expression or col.source_column
        if not expr and col.uncompiled_derivation:
            msg = (
                f"model {spec.table_name!r}, column {col.name!r}: candidates, joinVia and "
                "structured expressions are not compiled; give the column an expression"
            )
            raise ValueError(msg)
        projections.append(f"    {_curated_cast_sql(col, expr or col.name)} AS {col.name}")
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
    "raw_column_types",
    "render_curated_select_sql",
    "render_ingested_select_sql",
    "sql_type_for",
]

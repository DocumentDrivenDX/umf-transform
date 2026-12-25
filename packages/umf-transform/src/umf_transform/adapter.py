"""Canonical UMF 0.10.0 adapter for ``umf.transform`` and ``umf.quality``."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from umf_quality.canonical import (
    extract_module,
    extract_record_and_fields,
    is_field_nullable,
    load_umf_document,
)
from umf_transform.ir import LogicalPlan, NodeRole, PlanNode
from umf_transform.provenance import reject_reserved_columns


@dataclass(frozen=True)
class OrderByEntry:
    """One ``orderBy`` entry, following SQL ``ORDER BY`` semantics.

    ``asc`` keeps the smallest value, ``desc`` the largest. ``nulls`` places NULLs
    first or last in that order; the first row under the order wins.
    """

    column: str
    direction: str = "desc"
    nulls: str = "last"

    def sql(self) -> str:
        """Render as an explicit SQL ``ORDER BY`` term."""
        return f"{self.column} {self.direction.upper()} NULLS {self.nulls.upper()}"


_ORDER_COLUMN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _order_column(name: str, context: str) -> str:
    if not _ORDER_COLUMN_RE.fullmatch(name):
        raise ValueError(
            f"{context}: column {name!r} must be a plain identifier (letters, digits, underscore)"
        )
    return name


def _parse_order_entry(item: Any, context: str) -> OrderByEntry:
    if isinstance(item, str):
        if not item.strip():
            raise ValueError(f"{context}: empty column name")
        return OrderByEntry(_order_column(item.strip(), context))
    if not isinstance(item, Mapping):
        raise ValueError(f"{context}: entry must be a column name or an object")
    unknown = sorted(set(item) - {"column", "direction", "nulls"})
    if unknown:
        raise ValueError(f"{context}: unknown key(s) {', '.join(unknown)}")
    column = item.get("column")
    if not isinstance(column, str) or not column.strip():
        raise ValueError(f"{context}: entry needs a non-empty 'column'")
    direction = str(item.get("direction", "desc")).lower()
    nulls = str(item.get("nulls", "last")).lower()
    if direction not in {"asc", "desc"}:
        raise ValueError(f"{context}: direction must be asc or desc, got {direction!r}")
    if nulls not in {"first", "last"}:
        raise ValueError(f"{context}: nulls must be first or last, got {nulls!r}")
    return OrderByEntry(_order_column(column.strip(), context), direction, nulls)


def parse_order_by(raw: Any, *, context: str = "orderBy") -> tuple[OrderByEntry, ...]:
    """Parse an ``orderBy`` list; a bare string entry names a column with the defaults."""
    if raw is None:
        return ()
    items = [raw] if isinstance(raw, (str, Mapping)) else list(raw)
    return tuple(_parse_order_entry(item, context) for item in items)


@dataclass(frozen=True)
class SourceSpec:
    """Landing source descriptor for an ingested table."""

    relation: str
    kind: str = "delimited"
    mode: str = "snapshot"
    order_by: tuple[OrderByEntry, ...] = ()
    external: bool = True


@dataclass(frozen=True)
class ColumnTransform:
    """Typed projection/cast specification for one target column."""

    name: str
    scalar_type: str = "string"
    source_column: str | None = None
    expression: str | None = None
    cast_format: str | None = None
    fallback_formats: tuple[str, ...] = ()
    precision: int | None = None
    scale: int | None = None
    length: int | None = None
    nullable: bool = True
    type_declared: bool = True
    uncompiled_derivation: bool = False


_JOIN_TYPES = frozenset({"INNER", "LEFT", "RIGHT", "FULL", "CROSS"})


@dataclass(frozen=True)
class JoinSpec:
    """Upstream relation join clause for curated/gold models."""

    table: str
    alias: str | None = None
    join_type: str = "LEFT"
    on: str = ""

    def __post_init__(self) -> None:
        if self.join_type not in _JOIN_TYPES:
            msg = f"unsupported join_type {self.join_type!r} for join to {self.table!r}"
            raise ValueError(msg)
        if self.join_type == "CROSS" and self.on:
            msg = f"CROSS join to {self.table!r} must not have an 'on' condition"
            raise ValueError(msg)
        if self.join_type != "CROSS" and not self.on.strip():
            msg = f"{self.join_type} join to {self.table!r} requires an 'on' condition"
            raise ValueError(msg)


@dataclass(frozen=True)
class SurvivorshipRule:
    """Column-level survivorship expression rule (priority/coalesce)."""

    column: str
    sources: tuple[str, ...]
    default: str | None = None


@dataclass(frozen=True)
class SurvivorshipSpec:
    """Record-level survivorship strategy across upstream sources."""

    strategy: str = "coalesce"
    partition_by: tuple[str, ...] = ()
    order_by: tuple[str, ...] = ()
    rules: tuple[SurvivorshipRule, ...] = ()


@dataclass
class TableTransformSpec:
    """Parsed transformation specification for one UMF table/model."""

    table_name: str
    node_id: str
    role: NodeRole
    document_id: str
    module_id: str
    record_name: str
    primary_key: tuple[str, ...] = ()
    columns: tuple[ColumnTransform, ...] = ()
    source: SourceSpec | None = None
    dependencies: tuple[str, ...] = ()
    joins: tuple[JoinSpec, ...] = ()
    base_table: str | None = None
    base_alias: str | None = None
    group_by: tuple[str, ...] = ()
    where: str | None = None
    survivorship: SurvivorshipSpec | None = None
    materialization: str = "table"
    document: dict[str, Any] = field(default_factory=dict)
    not_compiled: tuple[str, ...] = ()


def _transform_ext(node: Mapping[str, Any] | None) -> dict[str, Any]:
    if not isinstance(node, Mapping):
        return {}
    ext = (node.get("extensions") or {}).get("umf.transform")
    return dict(ext) if isinstance(ext, Mapping) else {}


def _merged_transform_ext(
    document: Mapping[str, Any],
    module: Mapping[str, Any],
    record: Mapping[str, Any] | None,
) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    for layer in (document, module, record):
        merged.update(_transform_ext(layer))
    return merged


def _resolve_role(raw_role: Any) -> NodeRole:
    text = str(raw_role or "ingested").lower()
    if text == "curated":
        return NodeRole.GOLD
    return NodeRole(text)


def _default_node_id(table_name: str, role: NodeRole, explicit: Any) -> str:
    if isinstance(explicit, str) and explicit:
        return explicit
    if role == NodeRole.INGESTED:
        return f"ingested_{table_name}"
    if role == NodeRole.GOLD:
        return table_name if table_name.startswith("gold_") else f"gold_{table_name}"
    if role == NodeRole.INTERMEDIATE:
        return f"int_{table_name}"
    return table_name


def _check_path_name(value: str, label: str, document_id: str) -> None:
    if value in {"", ".", ".."} or any(ch in value for ch in "/\\\0"):
        msg = (
            f"document {document_id!r}: {label} {value!r} must be a plain file name "
            "without path separators"
        )
        raise ValueError(msg)


def _primary_key_fields(
    record: Mapping[str, Any] | None,
    module: Mapping[str, Any],
) -> list[Mapping[str, Any]]:
    if not isinstance(record, Mapping):
        return []
    by_id = {
        str(e["id"]): e
        for e in module.get("elements") or []
        if isinstance(e, Mapping) and e.get("id")
    }
    keys = [k for k in record.get("keys") or [] if isinstance(k, Mapping)]
    primary = next((k for k in keys if k.get("primary")), keys[0] if keys else None)
    if primary is None:
        return []
    found: list[Mapping[str, Any]] = []
    for ref in primary.get("fields") or []:
        if not isinstance(ref, Mapping):
            continue
        elem = by_id.get(str(ref.get("element", "")))
        if elem is not None:
            found.append(elem)
    return found


def _extract_cast_pattern(raw: Any) -> str | None:
    if isinstance(raw, str) and raw:
        return raw
    if isinstance(raw, Mapping) and isinstance(raw.get("pattern"), str):
        return raw["pattern"]
    return None


def _parse_source(ext: Mapping[str, Any], table_name: str, role: NodeRole) -> SourceSpec | None:
    raw_source = ext.get("source")
    if role != NodeRole.INGESTED and not isinstance(raw_source, Mapping):
        return None
    src = raw_source if isinstance(raw_source, Mapping) else {}
    ingestion = ext.get("ingestion") if isinstance(ext.get("ingestion"), Mapping) else {}
    raw_mode = src.get("mode") or ingestion.get("mode") or "snapshot"
    mode = "incremental" if str(raw_mode).lower() == "merge" else str(raw_mode).lower()
    return SourceSpec(
        relation=str(src.get("relation") or src.get("location") or f"raw_{table_name}"),
        kind=str(src.get("kind") or "delimited").lower(),
        mode=mode,
        order_by=parse_order_by(
            src.get("orderBy") or ingestion.get("orderBy"), context=f"{table_name}: orderBy"
        ),
        external=bool(src.get("external", True)),
    )


def _parse_columns(
    fields: Sequence[Mapping[str, Any]],
    ext: Mapping[str, Any],
    context: str,
) -> tuple[ColumnTransform, ...]:
    overrides: dict[str, Mapping[str, Any]] = {}
    for entry in ext.get("columns") or []:
        if isinstance(entry, Mapping) and entry.get("name"):
            overrides[str(entry["name"])] = entry

    parsed: list[ColumnTransform] = []
    reject_reserved_columns(context, (str(f.get("name") or f["id"]) for f in fields))
    for field_elem in fields:
        name = str(field_elem.get("name") or field_elem["id"])
        col_ext = _transform_ext(field_elem)
        deriv = col_ext.get("derivation") if isinstance(col_ext.get("derivation"), Mapping) else {}
        ov = overrides.get(name, {})
        facets = field_elem.get("facets")
        facets_map = facets if isinstance(facets, Mapping) else {}
        length_spec = facets_map.get("length")
        length = length_spec.get("max") if isinstance(length_spec, Mapping) else None
        raw_fallbacks = ov.get("fallbackFormats") or col_ext.get("fallbackFormats") or ()
        fallbacks = tuple(
            p for p in (_extract_cast_pattern(item) for item in raw_fallbacks) if p is not None
        )
        expr = ov.get("expression") or col_ext.get("expression") or deriv.get("expression")
        uncompiled = (
            "candidates" in deriv
            or "joinVia" in deriv
            or not (expr is None or isinstance(expr, str))
        )
        cast_fmt = _extract_cast_pattern(ov.get("castFormat") or col_ext.get("castFormat"))
        parsed.append(
            ColumnTransform(
                name=name,
                scalar_type=str(field_elem.get("scalarType") or "string").lower(),
                source_column=ov.get("sourceColumn") or col_ext.get("sourceColumn"),
                expression=expr if isinstance(expr, str) else None,
                cast_format=cast_fmt,
                fallback_formats=fallbacks,
                precision=facets_map.get("precision"),
                scale=facets_map.get("scale"),
                length=length,
                nullable=is_field_nullable(field_elem, context=context),
                uncompiled_derivation=uncompiled,
                type_declared=bool(field_elem.get("scalarType")),
            )
        )
    return tuple(parsed)


def _parse_joins(
    ext: Mapping[str, Any],
    *,
    document_id: str,
    table_name: str,
) -> tuple[JoinSpec, ...]:
    raw_joins = ext.get("joins")
    if raw_joins is None:
        return ()
    model = f"model {table_name!r} of document {document_id!r}"
    if not isinstance(raw_joins, list | tuple):
        msg = f"'joins' in {model} must be a list, got {type(raw_joins).__name__}"
        raise ValueError(msg)
    return tuple(_parse_join(item, index, model) for index, item in enumerate(raw_joins))


def _parse_join_target(item: Any, index: int, model: str) -> tuple[str, str | None]:
    if not isinstance(item, Mapping):
        msg = f"join #{index} in {model} must be a mapping, got {type(item).__name__}"
        raise ValueError(msg)
    raw_table = item.get("table")
    if not isinstance(raw_table, str) or not raw_table.strip():
        msg = f"join #{index} in {model} needs a non-empty string 'table'"
        raise ValueError(msg)
    table = raw_table.strip()
    raw_alias = item.get("alias")
    if raw_alias is None:
        return table, None
    if not isinstance(raw_alias, str) or not raw_alias.strip():
        msg = (
            f"join to {table!r} in {model} has an invalid 'alias' {raw_alias!r}: "
            "expected a non-empty string (quote YAML booleans such as off/on/yes/no)"
        )
        raise ValueError(msg)
    return table, raw_alias.strip()


def _parse_join_condition(item: Mapping[Any, Any], where: str) -> str:
    # YAML 1.1 (PyYAML) reads a bare ``on:`` key as boolean ``true``. Check with
    # ``is True`` so an integer key ``1`` is not mistaken for it.
    if any(k is True for k in item):
        msg = (
            f"{where} has a boolean key True instead of 'on': quote the key "
            f'as "on" so YAML does not read it as a boolean'
        )
        raise ValueError(msg)
    raw_on = item.get("on")
    if raw_on is not None and not isinstance(raw_on, str):
        msg = f"{where} has a non-string 'on' condition ({type(raw_on).__name__})"
        raise ValueError(msg)
    return raw_on.strip() if raw_on is not None else ""


def _parse_join(item: Any, index: int, model: str) -> JoinSpec:
    table, alias = _parse_join_target(item, index, model)
    where = f"join to {table!r} (alias {alias!r}) in {model}"
    raw_type = item.get("joinType", "LEFT")
    if not isinstance(raw_type, str) or raw_type.strip().upper() not in _JOIN_TYPES:
        msg = (
            f"{where} has unsupported joinType {raw_type!r}; "
            f"expected one of {', '.join(sorted(_JOIN_TYPES))}"
        )
        raise ValueError(msg)
    join_type = raw_type.strip().upper()
    on = _parse_join_condition(item, where)
    if join_type == "CROSS" and on:
        msg = f"{where} is a CROSS join and must not have an 'on' condition"
        raise ValueError(msg)
    if join_type != "CROSS" and not on:
        msg = (
            f"{where} has no 'on' condition; every {join_type} join needs one "
            "(only joinType CROSS may omit it)"
        )
        raise ValueError(msg)
    return JoinSpec(table=table, alias=alias, join_type=join_type, on=on)


def _names(raw: Any) -> tuple[str, ...]:
    return tuple(str(c) for c in raw) if isinstance(raw, Iterable) else ()


def _parse_survivorship(ext: Mapping[str, Any]) -> SurvivorshipSpec | None:
    raw = ext.get("survivorship")
    if not isinstance(raw, Mapping):
        return None
    rules = tuple(
        SurvivorshipRule(
            column=str(r["column"]),
            sources=tuple(str(s) for s in r.get("sources") or ()),
            default=str(r["default"]) if r.get("default") is not None else None,
        )
        for r in raw.get("rules") or []
        if isinstance(r, Mapping) and r.get("column")
    )
    return SurvivorshipSpec(
        strategy=str(raw.get("strategy") or "coalesce").lower(),
        partition_by=_names(raw.get("partitionBy")),
        order_by=_names(raw.get("orderBy")),
        rules=rules,
    )


def _names_primary_key(key_fields: Any, module_id: Any, key_ids: list[str]) -> bool:
    if not isinstance(key_fields, list | tuple):
        return False
    ids = [
        ref.get("element") if isinstance(ref, Mapping) and ref.get("module") == module_id else ref
        for ref in key_fields
    ]
    return all(isinstance(i, str) for i in ids) and sorted(ids) == sorted(key_ids)


def _ingestion_not_compiled(
    ext: Mapping[str, Any],
    module_id: Any,
    key_ids: list[str],
    role: NodeRole,
    source: SourceSpec | None,
) -> list[str]:
    raw = ext.get("ingestion")
    ingestion = raw if isinstance(raw, Mapping) else {}
    found: list[str] = []
    if "mode" in ingestion and source is None:
        found.append(
            f"ingestion.mode {ingestion['mode']!r} is not compiled in stage {role.value} "
            "without a source mapping"
        )
    if "keyFields" in ingestion:
        key_fields = ingestion["keyFields"]
        if not _names_primary_key(key_fields, module_id, key_ids):
            found.append(
                f"ingestion.keyFields {key_fields!r} is not a list of the field ids of "
                f"the primary key {key_ids!r}, which is the merge key"
            )
    for name in ("exclusionRules", "postUpsertRules"):
        if name in ingestion:
            found.append(f"ingestion.{name} {ingestion[name]!r} is not compiled")
    return found


def record_survivorship_not_compiled(survivorship: Mapping[str, Any], role: NodeRole) -> list[str]:
    """List the settings present in a whole-record ``survivorship`` that no emitter compiles."""
    found: list[str] = []
    strategy = survivorship.get("strategy", "coalesce")
    compiled = {"coalesce", "first_non_null"} if role != NodeRole.INGESTED else set()
    if str(strategy).lower() not in compiled:
        found.append(f"survivorship.strategy {strategy!r} is not compiled in stage {role.value}")
    for name in ("partitionBy", "orderBy", "priorityOrder"):
        if name in survivorship:
            found.append(f"survivorship.{name} {survivorship[name]!r} is not compiled")
    return found


def _survivorship_not_compiled(
    ext: Mapping[str, Any], fields: Sequence[Mapping[str, Any]], role: NodeRole
) -> list[str]:
    found: list[str] = []
    if "survivorship" in ext:
        raw = ext["survivorship"]
        if isinstance(raw, Mapping):
            found.extend(record_survivorship_not_compiled(raw, role))
        else:
            found.append(f"survivorship {raw!r} is not compiled")
    for field_elem in fields:
        derivation = _transform_ext(field_elem).get("derivation")
        if isinstance(derivation, Mapping) and "survivorship" in derivation:
            found.append(
                f"column {str(field_elem.get('name') or field_elem['id'])!r}: "
                f"derivation.survivorship {derivation['survivorship']!r} is not compiled"
            )
    return found


def _collect_dependencies(
    ext: Mapping[str, Any],
    base_table: str | None,
    joins: Sequence[JoinSpec],
) -> tuple[str, ...]:
    deps: list[str] = []
    for raw_dep in ext.get("dependencies") or ():
        dep_name = (
            str(raw_dep["module"])
            if isinstance(raw_dep, Mapping) and raw_dep.get("module")
            else str(raw_dep)
        )
        if dep_name and dep_name not in deps:
            deps.append(dep_name)
    if base_table and base_table not in deps:
        deps.append(base_table)
    for join in joins:
        if join.table not in deps:
            deps.append(join.table)
    return tuple(deps)


def parse_transform_document(
    document: Mapping[str, Any] | str | Path,
    *,
    module_id: str | None = None,
) -> TableTransformSpec:
    """Parse a canonical UMF 0.10.0 document into a :class:`TableTransformSpec`."""
    doc = load_umf_document(document)
    module = extract_module(doc, module_id=module_id)
    record, fields = extract_record_and_fields(module)
    ext = _merged_transform_ext(doc, module, record)
    output = ext.get("output") if isinstance(ext.get("output"), Mapping) else {}

    record_name = str((record.get("name") or record["id"]) if record is not None else module["id"])
    table_name = str(output.get("tableName") or ext.get("tableName") or record_name.lower())
    role = _resolve_role(ext.get("stage") or ext.get("role") or ext.get("layer"))
    node_id = _default_node_id(table_name, role, ext.get("nodeId"))
    document_id = str(doc.get("id") or module["id"])
    _check_path_name(table_name, "tableName", document_id)
    _check_path_name(node_id, "nodeId", document_id)
    joins = _parse_joins(ext, document_id=document_id, table_name=table_name)
    base_table = str(ext["baseTable"]) if ext.get("baseTable") else None
    deps = _collect_dependencies(ext, base_table, joins)

    key_fields = _primary_key_fields(record, module)
    primary_key = tuple(str(f.get("name") or f["id"]) for f in key_fields)
    source = _parse_source(ext, table_name, role)
    if source is not None and source.mode == "incremental" and not primary_key:
        raise ValueError(f"{table_name}: merge ingestion requires a declared primary key")

    return TableTransformSpec(
        table_name=table_name,
        node_id=node_id,
        role=role,
        document_id=document_id,
        module_id=str(module["id"]),
        record_name=record_name,
        primary_key=primary_key,
        columns=_parse_columns(fields, ext, context=role.value),
        source=source,
        dependencies=deps,
        joins=joins,
        base_table=base_table,
        base_alias=str(ext["baseAlias"]) if ext.get("baseAlias") else None,
        group_by=tuple(str(g) for g in ext.get("groupBy") or ()),
        where=str(ext["where"]) if ext.get("where") else None,
        survivorship=_parse_survivorship(ext),
        materialization=str(ext.get("materialization") or "table").lower(),
        not_compiled=(
            *_survivorship_not_compiled(ext, fields, role),
            *_ingestion_not_compiled(
                ext, module["id"], [str(f["id"]) for f in key_fields], role, source
            ),
        ),
        document=doc,
    )


def _resolve_dependency(
    dep: str,
    consumer_id: str,
    by_node: Mapping[str, TableTransformSpec],
    by_table: Mapping[str, TableTransformSpec],
) -> str:
    if dep in by_node:
        return dep
    if dep in by_table:
        return by_table[dep].node_id
    msg = f"unknown upstream dependency {dep!r} referenced by {consumer_id!r}"
    raise ValueError(msg)


def _reject_shared_names(specs: Sequence[TableTransformSpec]) -> None:
    owners: dict[str, tuple[int, str]] = {}
    for index, spec in enumerate(specs):
        for label, name in (("tableName", spec.table_name), ("nodeId", spec.node_id)):
            owner, owner_label = owners.setdefault(name.casefold(), (index, label))
            if owner != index:
                msg = (
                    f"{owner_label} of document {specs[owner].document_id!r} and {label} of "
                    f"document {spec.document_id!r} are both {name!r} (compared without case)"
                )
                raise ValueError(msg)


def _name_module_dependencies(specs: Sequence[TableTransformSpec]) -> None:
    """Replace dependencies that match only a module id with that module's table name."""
    known = {name for spec in specs for name in (spec.node_id, spec.table_name)}
    specs_by_module: dict[str, list[TableTransformSpec]] = {}
    for spec in specs:
        specs_by_module.setdefault(spec.module_id, []).append(spec)

    for spec in specs:
        table_refs = {spec.base_table, *(join.table for join in spec.joins)}
        names: list[str] = []
        for dep in spec.dependencies:
            owners = specs_by_module.get(dep, [])
            if dep in known or dep in table_refs or not owners:
                names.append(dep)
                continue
            if len(owners) > 1:
                msg = (
                    f"ambiguous module dependency {dep!r} referenced by {spec.node_id!r}; "
                    f"candidate tables: {', '.join(sorted(owner.table_name for owner in owners))}"
                )
                raise ValueError(msg)
            names.append(owners[0].table_name)
        spec.dependencies = tuple(dict.fromkeys(names))


def build_logical_plan(specs: Sequence[TableTransformSpec]) -> LogicalPlan:
    """Build and cycle-check a :class:`LogicalPlan` from parsed table specs."""
    _reject_shared_names(specs)
    plan = LogicalPlan()
    by_node = {spec.node_id: spec for spec in specs}
    by_table = {spec.table_name: spec for spec in specs}

    for spec in specs:
        deps: set[str] = set()
        if spec.source is not None:
            relation = spec.source.relation
            model = by_node.get(relation)
            if model is None or model.role == NodeRole.SOURCE:
                plan.add(
                    PlanNode(
                        node_id=relation,
                        role=NodeRole.SOURCE,
                        physical_names={relation},
                        external=spec.source.external,
                    )
                )
            deps.add(relation)

        for dep in spec.dependencies:
            deps.add(_resolve_dependency(dep, spec.node_id, by_node, by_table))

        expensive = bool(spec.joins or spec.group_by or spec.survivorship)
        plan.add(
            PlanNode(
                node_id=spec.node_id,
                role=spec.role,
                physical_names={spec.node_id, spec.table_name},
                depends_on=deps,
                expensive=expensive,
            )
        )

    cycle = plan.detect_cycle()
    if cycle is not None:
        msg = f"cycle detected in logical plan: {' -> '.join(cycle)}"
        raise ValueError(msg)
    return plan


def parse_documents(
    documents: Sequence[Mapping[str, Any] | str | Path],
) -> tuple[list[TableTransformSpec], LogicalPlan]:
    """Parse canonical UMF 0.10.0 documents and return specs + validated plan."""
    specs = [parse_transform_document(doc) for doc in documents]
    _name_module_dependencies(specs)
    plan = build_logical_plan(specs)
    return specs, plan


__all__ = [
    "ColumnTransform",
    "JoinSpec",
    "SourceSpec",
    "SurvivorshipRule",
    "SurvivorshipSpec",
    "TableTransformSpec",
    "build_logical_plan",
    "parse_documents",
    "parse_transform_document",
]

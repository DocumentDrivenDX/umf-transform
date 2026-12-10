"""Engine-agnostic derivation of per-column tests and data contracts from UMF 0.10.0.

This module is strictly core-only: it NEVER imports ``umf_transform.emitters`` or
any ``dbt`` package. Target model resolution is injected via ``resolve_target``.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from umf_quality.canonical import (
    decode_umf_literal,
    extract_declared_expectations,
    extract_module,
    extract_record_and_fields,
    is_field_nullable,
    resolve_key_columns,
)

_SET_MEMBERSHIP_TYPE = "expect_column_values_to_be_in_set"

_SCALAR_TO_LOGICAL_TYPE = {
    "string": "VARCHAR",
    "integer": "INTEGER",
    "decimal": "DECIMAL",
    "float": "FLOAT",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "time": "TIME",
    "timestamp": "TIMESTAMP",
    "binary": "BINARY",
    "uuid": "UUID",
    "bits128": "BITS128",
}

ResolveTarget = Callable[[str], str | None]


@dataclass(frozen=True)
class ColumnTest:
    """Engine-agnostic schema test attached to a single column."""

    column: str
    kind: str
    to_model: str | None = None
    to_field: str | None = None
    values: tuple[Any, ...] | None = None

    @classmethod
    def relationship(cls, column: str, *, to_model: str, to_field: str) -> ColumnTest:
        """Create a referential-integrity test ``column -> to_model.to_field``."""
        return cls(
            column=column,
            kind="relationship",
            to_model=to_model,
            to_field=to_field,
        )

    @classmethod
    def unique(cls, column: str) -> ColumnTest:
        """Create a uniqueness test for a single-column record key."""
        return cls(column=column, kind="unique")

    @classmethod
    def accepted_values(cls, column: str, *, values: list[Any]) -> ColumnTest:
        """Create a set-membership test preserving native scalar types."""
        return cls(
            column=column,
            kind="accepted_values",
            values=tuple(values),
        )


@dataclass(frozen=True)
class ColumnContract:
    """Engine-agnostic data contract for one column."""

    name: str
    data_type: str
    not_null: bool
    length: int | None = None
    precision: int | None = None
    scale: int | None = None


def column_contracts(
    document: Mapping[str, Any],
    *,
    module_id: str | None = None,
    context: str | None = None,
) -> list[ColumnContract]:
    """Derive a :class:`ColumnContract` for each ordered field in the UMF record."""
    module = extract_module(document, module_id=module_id)
    _, fields = extract_record_and_fields(module)
    out: list[ColumnContract] = []
    for field_elem in fields:
        name = str(field_elem.get("name") or field_elem["id"])
        scalar = str(field_elem.get("scalarType", "string")).lower()
        facets = field_elem.get("facets")
        facets_map = facets if isinstance(facets, Mapping) else {}
        length_spec = facets_map.get("length")
        length = length_spec.get("max") if isinstance(length_spec, Mapping) else None
        out.append(
            ColumnContract(
                name=name,
                data_type=_SCALAR_TO_LOGICAL_TYPE.get(scalar, scalar.upper()),
                not_null=not is_field_nullable(field_elem, context=context),
                length=length,
                precision=facets_map.get("precision"),
                scale=facets_map.get("scale"),
            )
        )
    return out


def _transform_fks_from_node(node: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    """Extract explicit ``umf.transform.foreignKeys`` entries from a node."""
    if not isinstance(node, Mapping):
        return []
    ext = (node.get("extensions") or {}).get("umf.transform")
    if not isinstance(ext, Mapping):
        return []
    return [fk for fk in ext.get("foreignKeys") or [] if isinstance(fk, Mapping)]


def _canonical_relationships(
    module: Mapping[str, Any],
    record: Mapping[str, Any] | None,
) -> list[dict[str, Any]]:
    """Normalize canonical UMF 0.10.0 module relationships into FK dicts."""
    record_ids = {record.get("id"), record.get("name")} if record else set()
    out: list[dict[str, Any]] = []
    for rel in module.get("relationships") or []:
        if not isinstance(rel, Mapping):
            continue
        sources = rel.get("source") or []
        targets = rel.get("target") or []
        if not sources or not targets:
            continue
        src = sources[0]
        tgt = targets[0]
        if record_ids and src.get("element") not in record_ids:
            continue
        rel_ext = (rel.get("extensions") or {}).get("umf.transform") or {}
        src_field = src.get("field") or rel_ext.get("sourceField")
        tgt_table = tgt.get("table") or tgt.get("element")
        tgt_field = tgt.get("field") or src_field
        if src_field and tgt_table and tgt_field:
            out.append({
                "column": src_field,
                "referencesTable": tgt_table,
                "referencesColumn": tgt_field,
                "crossPipeline": bool(rel_ext.get("crossPipeline", False)),
            })
    return out


def relationship_tests(
    document: Mapping[str, Any],
    resolve_target: ResolveTarget,
    *,
    module_id: str | None = None,
) -> list[ColumnTest]:
    """Derive FK ``relationship`` tests, skipping cross-pipeline or unresolvable targets."""
    module = extract_module(document, module_id=module_id)
    record, _ = extract_record_and_fields(module)
    fk_entries = (
        _canonical_relationships(module, record)
        + _transform_fks_from_node(module)
        + _transform_fks_from_node(record)
    )
    seen: set[tuple[str, str, str]] = set()
    out: list[ColumnTest] = []
    for fk in fk_entries:
        if fk.get("crossPipeline") or fk.get("cross_pipeline"):
            continue
        column = fk.get("column")
        ref_table = fk.get("referencesTable") or fk.get("references_table")
        ref_col = fk.get("referencesColumn") or fk.get("references_column")
        if not column or not ref_table or not ref_col:
            continue
        to_model = resolve_target(str(ref_table))
        if to_model is None:
            continue
        key = (str(column), to_model, str(ref_col))
        if key not in seen:
            seen.add(key)
            out.append(
                ColumnTest.relationship(str(column), to_model=to_model, to_field=str(ref_col))
            )
    return sorted(out, key=lambda t: (t.column, t.to_model or "", t.to_field or ""))


def accepted_values_tests(
    document: Mapping[str, Any],
    *,
    module_id: str | None = None,
) -> list[ColumnTest]:
    """Derive ``accepted_values`` tests from field ``allowedValues`` and ``umf.quality``."""
    module = extract_module(document, module_id=module_id)
    _, fields = extract_record_and_fields(module)
    by_column: dict[str, ColumnTest] = {}

    for field_elem in fields:
        col = str(field_elem.get("name") or field_elem["id"])
        allowed = field_elem.get("allowedValues")
        if isinstance(allowed, list) and allowed and col not in by_column:
            by_column[col] = ColumnTest.accepted_values(
                col, values=[decode_umf_literal(v) for v in allowed]
            )

    for exp in extract_declared_expectations(document, module_id=module_id):
        if exp.expectation_type != _SET_MEMBERSHIP_TYPE:
            continue
        col = exp.kwargs.get("column")
        value_set = exp.kwargs.get("value_set")
        if col and value_set and str(col) not in by_column:
            by_column[str(col)] = ColumnTest.accepted_values(str(col), values=list(value_set))
    return [by_column[c] for c in sorted(by_column)]


def unique_key_tests(
    document: Mapping[str, Any],
    *,
    module_id: str | None = None,
) -> list[ColumnTest]:
    """Derive ``unique`` tests for single-column record keys (primary or not).

    Mirrors the ``expect_column_values_to_be_unique`` baseline that
    ``umf_quality`` synthesizes from record keys. Composite keys yield no test
    here, as they yield no column-level uniqueness expectation there.
    """
    module = extract_module(document, module_id=module_id)
    record, fields = extract_record_and_fields(module)
    if not isinstance(record, Mapping):
        return []
    fields_by_id = {str(f["id"]): f for f in fields if f.get("id")}
    columns: set[str] = set()
    for key in record.get("keys") or []:
        if not isinstance(key, Mapping):
            continue
        key_cols, complete = resolve_key_columns(key, fields_by_id, module.get("id"))
        if complete and len(key_cols) == 1:
            columns.add(key_cols[0])
    return [ColumnTest.unique(c) for c in sorted(columns)]


def primary_key_columns(
    document: Mapping[str, Any],
    *,
    module_id: str | None = None,
) -> frozenset[str]:
    """Columns of the record's ``primary`` keys, which must never be NULL.

    Mirrors the ``expect_column_values_to_not_be_null`` baseline that
    ``umf_quality`` synthesizes for primary-key columns, independent of the
    field's declared nullability.
    """
    module = extract_module(document, module_id=module_id)
    record, fields = extract_record_and_fields(module)
    if not isinstance(record, Mapping):
        return frozenset()
    fields_by_id = {str(f["id"]): f for f in fields if f.get("id")}
    columns: set[str] = set()
    for key in record.get("keys") or []:
        if isinstance(key, Mapping) and key.get("primary"):
            columns.update(resolve_key_columns(key, fields_by_id, module.get("id"))[0])
    return frozenset(columns)


def column_tests(
    document: Mapping[str, Any],
    resolve_target: ResolveTarget,
    *,
    module_id: str | None = None,
) -> list[ColumnTest]:
    """Return all deterministic column tests (relationships, accepted_values, unique)."""
    tests = (
        relationship_tests(document, resolve_target, module_id=module_id)
        + accepted_values_tests(document, module_id=module_id)
        + unique_key_tests(document, module_id=module_id)
    )
    return sorted(tests, key=lambda t: (t.column, t.kind))


__all__ = [
    "ColumnContract",
    "ColumnTest",
    "ResolveTarget",
    "accepted_values_tests",
    "column_contracts",
    "column_tests",
    "primary_key_columns",
    "relationship_tests",
    "unique_key_tests",
]

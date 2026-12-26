"""Canonical UMF 0.10.0 loading and ``umf.quality`` extraction helpers."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from umf import read_json_value

from umf_quality.models import Expectation, QualityStage, Severity

_LITERAL_KEYS = {
    "string": str,
    "boolean": bool,
    "integerToken": int,
    "decimalToken": float,
    "floatToken": float,
    "date": str,
    "time": str,
    "timestamp": str,
}

_VALID_STAGES = {stage.value for stage in QualityStage}


def load_umf_document(source: Mapping[str, Any] | str | Path) -> dict[str, Any]:
    """Load a canonical UMF 0.10.0 document from a mapping, path, or JSON/YAML text.

    Text is read by the ``umf-core`` reader: a ``.json`` path as JSON, anything
    else as YAML 1.2. Its ``UmfCoreError`` is a ``ValueError``.
    """
    if isinstance(source, Mapping):
        return dict(source)
    if isinstance(source, Path):
        fmt = "json" if source.suffix == ".json" else "yaml"
        data = read_json_value(source.read_text(encoding="utf-8"), fmt)
    else:
        data = read_json_value(source, "yaml")
    if not isinstance(data, dict):
        msg = "UMF document must deserialize to a mapping"
        raise ValueError(msg)
    return data


def decode_umf_literal(value: Any) -> Any:
    """Decode a canonical UMF 0.10.0 literal wrapper or pass through plain scalars."""
    if not isinstance(value, Mapping):
        return value
    for key, converter in _LITERAL_KEYS.items():
        if key in value:
            return converter(value[key])
    return dict(value)


def _quality_ext(node: Mapping[str, Any] | None) -> Mapping[str, Any]:
    """Return the ``extensions['umf.quality']`` mapping or an empty dict."""
    if not isinstance(node, Mapping):
        return {}
    extensions = node.get("extensions")
    if not isinstance(extensions, Mapping):
        return {}
    quality = extensions.get("umf.quality")
    return quality if isinstance(quality, Mapping) else {}


def is_field_nullable(field_elem: Mapping[str, Any], *, context: str | None = None) -> bool:
    """Resolve field nullability, checking generic ``contextualNullability`` first.

    Raises ``ValueError`` naming the field and context when a ``contextualNullability``
    value is not a boolean.
    """
    qext = _quality_ext(field_elem)
    ctx_map = qext.get("contextualNullability")
    if isinstance(ctx_map, Mapping):
        for ctx_name, flag in ctx_map.items():
            if not isinstance(flag, bool):
                msg = (
                    f"Field {field_elem.get('name')!r}: contextualNullability value for "
                    f"context {ctx_name!r} must be a boolean, got {flag!r}"
                )
                raise ValueError(msg)
        if context is not None and context in ctx_map:
            return ctx_map[context]
    return field_elem.get("nullability") != "required"


def extract_module(
    document: Mapping[str, Any],
    module_id: str | None = None,
) -> dict[str, Any]:
    """Select the target module from a canonical UMF 0.10.0 document."""
    modules = [m for m in document.get("modules") or [] if isinstance(m, Mapping)]
    if not modules:
        msg = "UMF document contains no modules"
        raise ValueError(msg)
    if module_id is None:
        return dict(modules[0])
    for mod in modules:
        if mod.get("id") == module_id:
            return dict(mod)
    msg = f"module {module_id!r} not found in document"
    raise ValueError(msg)


def _element_index(module: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Index module elements by element ``id``."""
    return {
        str(elem["id"]): dict(elem)
        for elem in module.get("elements") or []
        if isinstance(elem, Mapping) and elem.get("id")
    }


def extract_record_and_fields(
    module: Mapping[str, Any],
    record_id: str | None = None,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Return the target record element and its ordered field elements."""
    by_id = _element_index(module)
    records = [e for e in by_id.values() if e.get("kind") == "record"]
    target_record: dict[str, Any] | None = None
    if record_id is not None:
        target_record = next((r for r in records if r.get("id") == record_id), None)
    elif records:
        target_record = records[0]

    fields: list[dict[str, Any]] = []
    if target_record is not None and target_record.get("members"):
        for member in target_record["members"]:
            if not isinstance(member, Mapping):
                continue
            elem = by_id.get(str(member.get("element", "")))
            if elem is not None and elem.get("kind") == "field":
                fields.append(elem)
    else:
        fields = [e for e in by_id.values() if e.get("kind") == "field"]
    return target_record, fields


def _parse_stage(raw: Any, default: QualityStage = QualityStage.INGESTED) -> QualityStage:
    """Convert a stage value into :class:`QualityStage`, falling back cleanly."""
    if isinstance(raw, str) and raw in _VALID_STAGES:
        return QualityStage(raw)
    return default


def _parse_severity(raw: Any, default: Severity = Severity.ERROR) -> Severity:
    """Convert a severity value into :class:`Severity`."""
    if isinstance(raw, str) and raw in {s.value for s in Severity}:
        return Severity(raw)
    return default


def _parse_declared_item(
    raw: Mapping[str, Any],
    *,
    default_column: str | None = None,
    default_stage: QualityStage = QualityStage.INGESTED,
) -> Expectation | None:
    """Normalize one declared expectation dict into an :class:`Expectation`."""
    etype = raw.get("expectationType") or raw.get("type") or raw.get("expectation_type")
    if not isinstance(etype, str) or not etype:
        return None
    kwargs = dict(raw.get("kwargs") or {})
    if default_column is not None and "column" not in kwargs:
        kwargs["column"] = default_column
    return Expectation(
        expectation_type=etype,
        kwargs=kwargs,
        stage=_parse_stage(raw.get("stage"), default_stage),
        severity=_parse_severity(raw.get("severity"), Severity.ERROR),
        description=raw.get("description"),
        source="declared",
    )


def _declared_from_node(
    node: Mapping[str, Any] | None,
    *,
    default_column: str | None = None,
) -> list[Expectation]:
    """Extract declared expectations from one document/module/record/field node."""
    qext = _quality_ext(node)
    out: list[Expectation] = []
    default_stage = _parse_stage(qext.get("stage"), QualityStage.INGESTED)
    for item in qext.get("expectations") or []:
        if not isinstance(item, Mapping):
            continue
        parsed = _parse_declared_item(
            item,
            default_column=default_column,
            default_stage=default_stage,
        )
        if parsed is not None:
            out.append(parsed)

    row_bounds = qext.get("rowCountBetween")
    if isinstance(row_bounds, Mapping):
        kwargs = {
            k: v
            for k, v in (("min_value", row_bounds.get("min")), ("max_value", row_bounds.get("max")))
            if v is not None
        }
        out.append(
            Expectation(
                expectation_type="expect_table_row_count_to_be_between",
                kwargs=kwargs,
                stage=_parse_stage(row_bounds.get("stage"), default_stage),
                severity=_parse_severity(row_bounds.get("severity"), Severity.ERROR),
                source="declared",
            )
        )

    pattern = qext.get("pattern")
    if isinstance(pattern, str) and pattern and default_column is not None:
        out.append(
            Expectation(
                expectation_type="expect_column_values_to_match_regex",
                kwargs={"column": default_column, "regex": pattern},
                stage=default_stage,
                severity=Severity.ERROR,
                source="declared",
            )
        )
    return out


def extract_declared_expectations(
    document: Mapping[str, Any],
    *,
    module_id: str | None = None,
) -> list[Expectation]:
    """Extract all declarative ``umf.quality`` expectations from a document."""
    module = extract_module(document, module_id=module_id)
    record, fields = extract_record_and_fields(module)
    found: list[Expectation] = []
    found.extend(_declared_from_node(document))
    found.extend(_declared_from_node(module))
    found.extend(_declared_from_node(record))
    for field_elem in fields:
        col_name = str(field_elem.get("name") or field_elem["id"])
        found.extend(_declared_from_node(field_elem, default_column=col_name))
    return found


def _field_baseline_expectations(
    field_elem: Mapping[str, Any],
    *,
    context: str | None,
) -> list[Expectation]:
    """Synthesize baseline expectations from one UMF field element."""
    col = str(field_elem.get("name") or field_elem["id"])
    out: list[Expectation] = [
        Expectation(
            expectation_type="expect_column_to_exist",
            kwargs={"column": col},
            stage=QualityStage.RAW,
        ),
        Expectation(
            expectation_type="expect_column_to_exist",
            kwargs={"column": col},
            stage=QualityStage.INGESTED,
        ),
    ]
    if not is_field_nullable(field_elem, context=context):
        out.append(
            Expectation(
                expectation_type="expect_column_values_to_not_be_null",
                kwargs={"column": col},
                stage=QualityStage.INGESTED,
            )
        )
    allowed = field_elem.get("allowedValues")
    if isinstance(allowed, list) and allowed:
        out.append(
            Expectation(
                expectation_type="expect_column_values_to_be_in_set",
                kwargs={"column": col, "value_set": [decode_umf_literal(v) for v in allowed]},
                stage=QualityStage.INGESTED,
            )
        )
    facets = field_elem.get("facets")
    if isinstance(facets, Mapping) and isinstance(facets.get("range"), Mapping):
        rng = facets["range"]
        kwargs: dict[str, Any] = {"column": col}
        if "min" in rng:
            kwargs["min_value"] = decode_umf_literal(rng["min"])
            if "minInclusive" in rng:
                kwargs["strict_min"] = not bool(rng["minInclusive"])
        if "max" in rng:
            kwargs["max_value"] = decode_umf_literal(rng["max"])
            if "maxInclusive" in rng:
                kwargs["strict_max"] = not bool(rng["maxInclusive"])
        out.append(
            Expectation(
                expectation_type="expect_column_values_to_be_between",
                kwargs=kwargs,
                stage=QualityStage.INGESTED,
            )
        )
    return out


def resolve_key_columns(
    key: Mapping[str, Any],
    fields_by_id: Mapping[str, Mapping[str, Any]],
    module_id: str | None,
) -> tuple[list[str], bool]:
    """Resolve a record key's field refs to column names.

    ``fields_by_id`` must index only the target record's field elements. A ref
    whose ``module`` names another module, or whose ``element`` is not one of
    those fields, is unresolved. Returns the resolved column names plus whether
    *every* ref resolved, so callers never treat a partially resolved composite
    key as a single-column key.
    """
    columns: list[str] = []
    complete = True
    for ref in key.get("fields") or []:
        ref_module = ref.get("module") if isinstance(ref, Mapping) else None
        elem = None
        if isinstance(ref, Mapping) and (not ref_module or ref_module == module_id):
            elem = fields_by_id.get(str(ref.get("element", "")))
        if elem is None:
            complete = False
        else:
            columns.append(str(elem.get("name") or elem["id"]))
    return columns, complete


def _key_baseline_expectations(
    record: Mapping[str, Any] | None,
    fields_by_id: Mapping[str, Mapping[str, Any]],
    module_id: str | None,
) -> list[Expectation]:
    """Synthesize uniqueness and primary-key non-null checks from record keys."""
    if not isinstance(record, Mapping):
        return []
    out: list[Expectation] = []
    for key in record.get("keys") or []:
        if not isinstance(key, Mapping):
            continue
        key_cols, complete = resolve_key_columns(key, fields_by_id, module_id)
        if complete and len(key_cols) == 1:
            out.append(
                Expectation(
                    expectation_type="expect_column_values_to_be_unique",
                    kwargs={"column": key_cols[0]},
                    stage=QualityStage.INGESTED,
                )
            )
        if key.get("primary"):
            for col in key_cols:
                out.append(
                    Expectation(
                        expectation_type="expect_column_values_to_not_be_null",
                        kwargs={"column": col},
                        stage=QualityStage.INGESTED,
                    )
                )
    return out


def extract_baseline_expectations(
    document: Mapping[str, Any],
    *,
    module_id: str | None = None,
    context: str | None = None,
) -> list[Expectation]:
    """Synthesize structural and constraint baseline checks from canonical UMF core."""
    module = extract_module(document, module_id=module_id)
    record, fields = extract_record_and_fields(module)
    fields_by_id = {str(f["id"]): f for f in fields if f.get("id")}
    out: list[Expectation] = []
    for field_elem in fields:
        out.extend(_field_baseline_expectations(field_elem, context=context))
    out.extend(_key_baseline_expectations(record, fields_by_id, module.get("id")))
    return out


__all__ = [
    "decode_umf_literal",
    "extract_baseline_expectations",
    "extract_declared_expectations",
    "extract_module",
    "extract_record_and_fields",
    "resolve_key_columns",
    "is_field_nullable",
    "load_umf_document",
]

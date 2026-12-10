# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Cleanroom migration converter from legacy TableSpec v1.0 to canonical UMF 0.10.0."""

from __future__ import annotations

import datetime
from collections.abc import Mapping, Sequence
from typing import Any

_SCALAR_TYPE_MAP: dict[str, str] = {
    "VARCHAR": "string",
    "CHAR": "string",
    "TEXT": "string",
    "STRING": "string",
    "INTEGER": "integer",
    "INT": "integer",
    "BIGINT": "integer",
    "SMALLINT": "integer",
    "TINYINT": "integer",
    "DECIMAL": "decimal",
    "NUMERIC": "decimal",
    "FLOAT": "float",
    "DOUBLE": "float",
    "REAL": "float",
    "DATE": "date",
    "TIMESTAMP": "timestamp",
    "DATETIME": "timestamp",
    "TIME": "time",
    "BOOLEAN": "boolean",
    "BOOL": "boolean",
    "BINARY": "binary",
    "VARBINARY": "binary",
    "BYTES": "binary",
    "UUID": "uuid",
}

_VALID_STAGES = {"raw", "ingested", "curated", "any"}
_VALID_SEVERITIES = {"info", "warning", "error", "critical"}
_VALID_SOURCE_KINDS = {"delimited", "parquet", "json", "jdbc"}
_VALID_SURVIVORSHIP_STRATEGIES = {
    "first_non_null",
    "latest",
    "highest_priority",
    "coalesce",
    "custom",
}


def _to_pascal_case(name: str) -> str:
    parts = [part for part in name.replace("-", "_").split("_") if part]
    return "".join(part[:1].upper() + part[1:] for part in parts) or "Record"


def _map_scalar_type(raw_type: Any) -> str:
    upper = str(raw_type or "VARCHAR").strip().upper()
    base = upper.split("(", 1)[0].strip()
    return _SCALAR_TYPE_MAP.get(base, "string")


_LITERAL_ENCODERS = {
    "boolean": lambda v: {"boolean": bool(v)},
    "integer": lambda v: {"integerToken": str(int(v))},
    "decimal": lambda v: {"decimalToken": str(v)},
    "float": lambda v: {"floatToken": str(float(v))},
    "date": lambda v: {"date": str(v)},
    "time": lambda v: {"time": str(v)},
    "timestamp": lambda v: {"timestamp": str(v)},
}


def _encode_umf_literal(value: Any, scalar_type: str) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return {"boolean": value}
    encoder = _LITERAL_ENCODERS.get(scalar_type)
    return encoder(value) if encoder is not None else {"string": str(value)}


def _build_facets(col: Mapping[str, Any], scalar_type: str) -> dict[str, Any]:
    facets: dict[str, Any] = {}
    length = col.get("length")
    if isinstance(length, int) and length >= 1 and scalar_type in {"string", "binary"}:
        unit = "unicode-scalar" if scalar_type == "string" else "byte"
        facets["length"] = {"max": length, "unit": unit}

    precision = col.get("precision")
    if isinstance(precision, int) and precision >= 1 and scalar_type == "decimal":
        scale_raw = col.get("scale")
        scale = int(scale_raw) if isinstance(scale_raw, int) and scale_raw >= 0 else 0
        facets["precision"] = precision
        facets["scale"] = min(scale, precision)

    return facets


def _convert_nullability(raw_nullable: Any) -> tuple[str, dict[str, bool] | None]:
    if raw_nullable is False:
        return "required", None
    if isinstance(raw_nullable, Mapping):
        ctx_map = {str(k): bool(v) for k, v in raw_nullable.items() if str(k)}
        if not ctx_map:
            return "absent-allowed", None
        core = "required" if all(not flag for flag in ctx_map.values()) else "absent-allowed"
        return core, ctx_map
    return "absent-allowed", None


def _convert_candidate(cand: Mapping[str, Any], fallback_col: str) -> dict[str, Any]:
    if isinstance(cand.get("sourceRef"), (str, Mapping)):
        source_ref: Any = cand["sourceRef"]
    elif cand.get("table") and cand.get("column"):
        source_ref = {"module": str(cand["table"]), "element": str(cand["column"])}
    elif cand.get("column"):
        source_ref = str(cand["column"])
    else:
        source_ref = fallback_col

    out: dict[str, Any] = {"sourceRef": source_ref}
    if isinstance(cand.get("priority"), int) and cand["priority"] >= 0:
        out["priority"] = cand["priority"]
    if isinstance(cand.get("condition"), str) and cand["condition"]:
        out["condition"] = cand["condition"]
    return out


def _convert_survivorship(raw_surv: Mapping[str, Any]) -> dict[str, Any]:
    raw_strat = str(raw_surv.get("strategy") or "coalesce").lower()
    strategy = "latest" if raw_strat == "most_recent" else raw_strat
    if strategy not in _VALID_SURVIVORSHIP_STRATEGIES:
        strategy = "custom"
    surv: dict[str, Any] = {"strategy": strategy}
    order_by = raw_surv.get("orderBy") or raw_surv.get("order_by")
    if isinstance(order_by, str) and order_by:
        surv["orderBy"] = order_by
    priority_order = raw_surv.get("priorityOrder") or raw_surv.get("priority_order")
    if isinstance(priority_order, list) and priority_order:
        surv["priorityOrder"] = [str(item) for item in priority_order if str(item)]
    return surv


def _convert_derivation(col: Mapping[str, Any], col_name: str) -> dict[str, Any] | None:
    raw = col.get("derivation")
    if not isinstance(raw, Mapping):
        expr = col.get("derivation_expression")
        return {"expression": expr} if isinstance(expr, str) and expr else None

    out: dict[str, Any] = {}
    if isinstance(raw.get("expression"), (str, Mapping)) and raw["expression"]:
        out["expression"] = raw["expression"]
    raw_cands = raw.get("candidates")
    if isinstance(raw_cands, Sequence) and not isinstance(raw_cands, (str, bytes)):
        cands = [_convert_candidate(c, col_name) for c in raw_cands if isinstance(c, Mapping)]
        if cands:
            out["candidates"] = cands
    if raw.get("joinVia") or raw.get("join_via"):
        out["joinVia"] = raw.get("joinVia") or raw.get("join_via")
    if isinstance(raw.get("survivorship"), Mapping):
        out["survivorship"] = _convert_survivorship(raw["survivorship"])
    return out or dict(raw) or None


def _build_element_transform_ext(col: Mapping[str, Any], col_name: str) -> dict[str, Any]:
    transform_ext: dict[str, Any] = {}
    fmt = col.get("format")
    if isinstance(fmt, str) and fmt:
        transform_ext["castFormat"] = fmt
    elif isinstance(fmt, Mapping) and isinstance(fmt.get("pattern"), str) and fmt["pattern"]:
        transform_ext["castFormat"] = dict(fmt)

    fallbacks = col.get("fallback_formats")
    if isinstance(fallbacks, list):
        cleaned = [str(f) for f in fallbacks if isinstance(f, str) and f]
        if cleaned:
            transform_ext["fallbackFormats"] = cleaned

    derivation = _convert_derivation(col, col_name)
    if derivation is not None:
        transform_ext["derivation"] = derivation

    if transform_ext and isinstance(col.get("source_column"), str) and col["source_column"]:
        transform_ext["sourceColumn"] = col["source_column"]
    return transform_ext


def _convert_column_element(col: Mapping[str, Any]) -> dict[str, Any]:
    col_name = str(col["name"])
    scalar_type = _map_scalar_type(col.get("data_type"))
    nullability, ctx_null = _convert_nullability(col.get("nullable"))

    extensions: dict[str, Any] = {}
    transform_ext = _build_element_transform_ext(col, col_name)
    if transform_ext:
        extensions["umf.transform"] = transform_ext
    if ctx_null is not None:
        extensions["umf.quality"] = {"contextualNullability": ctx_null}

    elem: dict[str, Any] = {
        "id": col_name,
        "name": col_name,
        "kind": "field",
        "scalarType": scalar_type,
        "cardinality": "one",
        "nullability": nullability,
        "extensions": extensions,
    }
    if isinstance(col.get("description"), str) and col["description"]:
        elem["description"] = col["description"]
    facets = _build_facets(col, scalar_type)
    if facets:
        elem["facets"] = facets
    raw_values = col.get("values") or col.get("allowed_values")
    if isinstance(raw_values, list) and raw_values:
        encoded = [_encode_umf_literal(v, scalar_type) for v in raw_values]
        non_null = [v for v in encoded if v is not None]
        if non_null:
            elem["allowedValues"] = non_null
    return elem


def _convert_source(
    legacy: Mapping[str, Any], table_name: str, stage: str
) -> dict[str, Any] | None:
    raw_src = legacy.get("source")
    raw_fmt = legacy.get("file_format")
    if not isinstance(raw_src, Mapping) and not isinstance(raw_fmt, Mapping):
        if stage != "ingested":
            return None
        return {"kind": "delimited", "relation": f"raw_{table_name}"}

    src_map = raw_src if isinstance(raw_src, Mapping) else {}
    fmt_map = raw_fmt if isinstance(raw_fmt, Mapping) else {}
    kind = str(src_map.get("kind") or "delimited").lower()
    if kind not in _VALID_SOURCE_KINDS:
        kind = "delimited"

    out: dict[str, Any] = {
        "kind": kind,
        "relation": str(src_map.get("relation") or f"raw_{table_name}"),
    }
    location = src_map.get("location") or src_map.get("path")
    if isinstance(location, str) and location:
        out["location"] = location
    delimiter = src_map.get("delimiter") if "delimiter" in src_map else fmt_map.get("delimiter")
    if isinstance(delimiter, str) and delimiter:
        out["delimiter"] = delimiter
    header = src_map.get("header") if "header" in src_map else fmt_map.get("header")
    if isinstance(header, bool):
        out["header"] = header
    encoding = src_map.get("encoding") if "encoding" in src_map else fmt_map.get("encoding")
    if isinstance(encoding, str) and encoding:
        out["encoding"] = encoding
    return out


def _convert_ingestion(legacy: Mapping[str, Any], has_pk: bool) -> dict[str, Any] | None:
    raw = legacy.get("ingestion")
    if not isinstance(raw, Mapping):
        return None
    raw_mode = str(raw.get("mode") or "incremental").lower()
    if raw_mode == "incremental":
        mode = "merge" if has_pk else "append"
    elif raw_mode == "snapshot":
        mode = "overwrite"
    elif raw_mode in {"append", "overwrite", "merge"}:
        mode = raw_mode
    else:
        mode = "merge" if has_pk else "append"

    out: dict[str, Any] = {"mode": mode}
    order_by = raw.get("orderBy") or raw.get("order_by")
    if isinstance(order_by, list) and order_by:
        out["orderBy"] = [str(item) for item in order_by if str(item)]
    return out


def _extract_mappings(raw_list: Any) -> list[Mapping[str, Any]]:
    return [item for item in (raw_list or []) if isinstance(item, Mapping)]


def _collect_raw_expectations(legacy: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    items: list[Mapping[str, Any]] = []
    val_rules = legacy.get("validation_rules")
    if isinstance(val_rules, Mapping):
        items.extend(_extract_mappings(val_rules.get("expectations")))

    raw_exps = legacy.get("expectations")
    if isinstance(raw_exps, Mapping):
        items.extend(_extract_mappings(raw_exps.get("expectations")))
    elif isinstance(raw_exps, list):
        items.extend(_extract_mappings(raw_exps))

    qc = legacy.get("quality_checks")
    for check in _extract_mappings(qc.get("checks") if isinstance(qc, Mapping) else None):
        if isinstance(check.get("expectation"), Mapping):
            merged = dict(check["expectation"])
            for key in ("severity", "description", "tags"):
                merged.setdefault(key, check.get(key))
            items.append(merged)
    return items


def _convert_expectations(legacy: Mapping[str, Any], table_name: str) -> list[dict[str, Any]]:
    converted: list[dict[str, Any]] = []
    for idx, raw in enumerate(_collect_raw_expectations(legacy), start=1):
        etype = raw.get("expectationType") or raw.get("type") or raw.get("expectation_type")
        if not isinstance(etype, str) or not etype:
            continue
        meta = raw.get("meta") if isinstance(raw.get("meta"), Mapping) else {}
        raw_stage = raw.get("stage") or meta.get("validation_stage") or meta.get("stage")
        stage = str(raw_stage).lower() if raw_stage else "ingested"
        if stage not in _VALID_STAGES:
            stage = "ingested"

        raw_sev = raw.get("severity") or meta.get("severity")
        severity = str(raw_sev).lower() if raw_sev else "error"
        if severity not in _VALID_SEVERITIES:
            severity = "error"

        kwargs = dict(raw.get("kwargs") or {})
        col_part = f"-{kwargs['column']}" if kwargs.get("column") else ""
        exp_id = str(raw.get("id") or f"{table_name}{col_part}-{idx:03d}")
        entry: dict[str, Any] = {
            "id": exp_id,
            "expectationType": etype,
            "kwargs": kwargs,
            "stage": stage,
            "severity": severity,
        }
        desc = raw.get("description") or meta.get("description")
        if isinstance(desc, str):
            entry["description"] = desc
        tags = raw.get("tags") or meta.get("tags")
        if isinstance(tags, list):
            clean_tags = [str(t) for t in tags if isinstance(t, str) and t]
            if clean_tags:
                entry["tags"] = clean_tags
        converted.append(entry)
    return converted


def _convert_foreign_keys(legacy: Mapping[str, Any]) -> list[dict[str, Any]]:
    rels_block = legacy.get("relationships")
    if not isinstance(rels_block, Mapping):
        return []
    out: list[dict[str, Any]] = []
    for fk in rels_block.get("foreign_keys") or []:
        if not isinstance(fk, Mapping):
            continue
        src_col = fk.get("column")
        ref_table = fk.get("references_table") or fk.get("referencesTable")
        ref_col = fk.get("references_column") or fk.get("referencesColumn")
        if (not ref_table or not ref_col) and isinstance(fk.get("references"), str):
            parts = fk["references"].split(".", 1)
            if len(parts) == 2:
                ref_table, ref_col = parts
        if not src_col or not ref_table or not ref_col:
            continue
        entry: dict[str, Any] = {
            "column": str(src_col),
            "referencesTable": str(ref_table),
            "referencesColumn": str(ref_col),
        }
        if fk.get("cross_pipeline") or fk.get("crossPipeline"):
            entry["crossPipeline"] = True
        out.append(entry)
    return out


def _build_record_keys(
    legacy: Mapping[str, Any],
    table_name: str,
    module_id: str,
    field_ids: set[str],
) -> list[dict[str, Any]]:
    keys: list[dict[str, Any]] = []
    pk_cols = [str(c) for c in legacy.get("primary_key") or [] if str(c) in field_ids]
    if pk_cols:
        keys.append({
            "id": f"pk_{table_name}",
            "name": f"pk_{table_name}",
            "primary": True,
            "fields": [{"module": module_id, "element": col} for col in pk_cols],
        })
    for idx, raw_uc in enumerate(legacy.get("unique_constraints") or [], start=1):
        cols = raw_uc if isinstance(raw_uc, list) else [raw_uc]
        uc_cols = [str(c) for c in cols if str(c) in field_ids]
        if uc_cols:
            keys.append({
                "id": f"uq_{table_name}_{idx}",
                "name": f"uq_{table_name}_{idx}",
                "primary": False,
                "fields": [{"module": module_id, "element": col} for col in uc_cols],
            })
    return keys


def _collect_gold_dependencies(
    legacy: Mapping[str, Any], columns: Sequence[Mapping[str, Any]]
) -> list[str]:
    deps: list[str] = []
    derivs = legacy.get("derivations") if isinstance(legacy.get("derivations"), Mapping) else {}
    for candidate in (derivs.get("base_table"), *(derivs.get("source_tables") or ())):
        if isinstance(candidate, str) and candidate and candidate not in deps:
            deps.append(candidate)
    for col in columns:
        deriv = col.get("derivation")
        if not isinstance(deriv, Mapping):
            continue
        for cand in deriv.get("candidates") or []:
            if isinstance(cand, Mapping) and isinstance(cand.get("table"), str):
                tbl = cand["table"]
                if tbl and tbl not in deps:
                    deps.append(tbl)
    return deps


def _domain_type_diagnostic(severity: str, code: str, path: str, message: str) -> dict[str, str]:
    return {"severity": severity, "code": code, "path": path, "message": message}


def _json_safe(value: Any) -> Any:
    """Return a fresh, JSON-serialisable, key-sortable copy of a YAML/JSON value.

    Mapping keys become strings (booleans as ``"true"``/``"false"``), dates and
    times become ISO-8601 strings, and sequences become lists, so the result
    never aliases caller data and always survives ``json.dumps(sort_keys=True)``.
    """
    if isinstance(value, Mapping):
        return {_json_key(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, list | tuple | set | frozenset):
        items = sorted(value, key=repr) if isinstance(value, set | frozenset) else value
        return [_json_safe(v) for v in items]
    if isinstance(value, datetime.datetime | datetime.date | datetime.time):
        return value.isoformat()
    if value is None or isinstance(value, bool | int | float | str):
        return value
    return str(value)


def _json_key(key: Any) -> str:
    if isinstance(key, bool):
        return "true" if key else "false"
    if isinstance(key, datetime.datetime | datetime.date | datetime.time):
        return key.isoformat()
    return str(key)


def _select_domain_types(
    all_cols: Sequence[Any],
) -> tuple[dict[str, tuple[int, str]], list[dict[str, str]]]:
    """Pick each named column's final ``domain_type`` and report invalid values.

    A blank value is treated as absent; a non-string value (for example a YAML
    1.1 boolean from an unquoted ``no``) is reported and dropped. When a column
    name repeats, the last entry wins, so the result and the diagnostics agree.
    """
    diagnostics: list[dict[str, str]] = []
    winners: dict[str, tuple[int, str]] = {}
    for index, col in enumerate(all_cols):
        if not isinstance(col, Mapping) or not col.get("name"):
            continue
        name = str(col["name"])
        value = col.get("domain_type")
        winners.pop(name, None)
        if value is None or (isinstance(value, str) and not value.strip()):
            continue
        if isinstance(value, str):
            winners[name] = (index, value)
            continue
        diagnostics.append(
            _domain_type_diagnostic(
                "warning",
                "TABLESPEC_DOMAIN_TYPE_INVALID",
                f"/columns/{index}/domain_type",
                f"domain_type {value!r} on column {name!r} is not a string and is not "
                "retained (quote YAML booleans such as no/yes/on/off).",
            )
        )
    for name, (index, value) in winners.items():
        diagnostics.append(
            _domain_type_diagnostic(
                "info",
                "TABLESPEC_DOMAIN_TYPE_RETAINED",
                f"/columns/{index}/domain_type",
                f"domain_type {value!r} on column {name!r} is retained verbatim under "
                "umf.transform legacyTableSpec.domainTypes; no semanticTypes reference, "
                "validation rule or sample generator is inferred from it (CONTRACT-078).",
            )
        )
    diagnostics.sort(key=lambda d: (int(d["path"].split("/")[2]), d["code"]))
    return winners, diagnostics


def _resolve_domain_type_definitions(
    referenced: Sequence[str],
    domain_types: Mapping[str, Any],
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    definitions: dict[str, Any] = {}
    diagnostics: list[dict[str, str]] = []
    for name in referenced:
        if name not in domain_types:
            code = "TABLESPEC_DOMAIN_TYPE_UNDEFINED"
            message = f"domain type {name!r} is not defined in the supplied domain registry."
        elif not isinstance(domain_types[name], Mapping):
            code = "TABLESPEC_DOMAIN_TYPE_DEFINITION_INVALID"
            message = f"domain type {name!r} has a definition that is not a mapping."
        else:
            definitions[name] = _json_safe(domain_types[name])
            continue
        diagnostics.append(_domain_type_diagnostic("warning", code, "/columns", message))
    return definitions, diagnostics


def _retain_domain_types(
    all_cols: Sequence[Any],
    domain_types: Mapping[str, Any] | None,
) -> tuple[dict[str, Any] | None, list[dict[str, str]]]:
    """Carry TableSpec ``domain_type`` annotations into ``legacyTableSpec``.

    CONTRACT-078 forbids inferring a core ``semanticTypes`` reference from a
    native ``domain_type``, so the values are retained verbatim under the
    module-scope ``umf.transform`` member ``legacyTableSpec`` and every one is
    reported. Definitions (descriptions) live in the domain registry, not the
    table, and are retained only when the caller supplies that registry.
    """
    if domain_types is not None and not isinstance(domain_types, Mapping):
        msg = (
            "domain_types must be a mapping of type name to definition, "
            f"got {type(domain_types).__name__}"
        )
        raise TypeError(msg)
    winners, diagnostics = _select_domain_types(all_cols)
    if not winners:
        return None, diagnostics

    by_column = {name: value for name, (_, value) in winners.items()}
    retained: dict[str, Any] = {"domainTypes": by_column}
    referenced = sorted(set(by_column.values()))
    if domain_types is None:
        diagnostics.append(
            _domain_type_diagnostic(
                "warning",
                "TABLESPEC_DOMAIN_TYPE_DEFINITIONS_NOT_SUPPLIED",
                "/columns",
                "domain type definitions (descriptions) live in the domain registry, not "
                f"the table, and were not supplied for {', '.join(referenced)}; pass the "
                "domain registry (a domain pack's domain_types) to retain them.",
            )
        )
        return retained, diagnostics

    definitions, def_diagnostics = _resolve_domain_type_definitions(referenced, domain_types)
    diagnostics.extend(def_diagnostics)
    if definitions:
        retained["domainTypeDefinitions"] = definitions
    return retained, diagnostics


def _build_module_transform_ext(
    legacy: Mapping[str, Any],
    table_name: str,
    stage: str,
    raw_cols: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    transform_ext: dict[str, Any] = {
        "stage": stage,
        "output": {"tableName": table_name},
    }
    source_spec = _convert_source(legacy, table_name, stage)
    if source_spec is not None:
        transform_ext["source"] = source_spec
    ingestion_spec = _convert_ingestion(legacy, has_pk=bool(legacy.get("primary_key")))
    if ingestion_spec is not None:
        transform_ext["ingestion"] = ingestion_spec
    if stage == "gold":
        deps = _collect_gold_dependencies(legacy, raw_cols)
        if deps:
            transform_ext["dependencies"] = deps
    foreign_keys = _convert_foreign_keys(legacy)
    if foreign_keys:
        transform_ext["foreignKeys"] = foreign_keys
    return transform_ext


def convert_legacy_tablespec_with_report(
    legacy: Mapping[str, Any],
    *,
    domain_types: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    """Convert a legacy TableSpec v1.0 mapping and report what was not interpreted.

    ``domain_types`` is the domain registry (for example a domain pack's
    ``domain_types`` mapping); definitions of the domain types the table uses
    are retained with the converted document. The report lists one diagnostic
    (``severity``, ``code``, ``path``, ``message``) per retained-but-uninterpreted
    native value.
    """
    table_name = str(legacy["table_name"])
    module_id = table_name
    record_id = _to_pascal_case(table_name)
    all_cols = list(legacy.get("columns") or [])
    raw_cols = [c for c in all_cols if isinstance(c, Mapping) and c.get("name")]

    has_derivations = bool(legacy.get("derivations")) or any(
        isinstance(c.get("derivation"), Mapping)
        or bool(c.get("derivation_expression"))
        or c.get("source") == "derived"
        for c in raw_cols
    )
    stage = "gold" if has_derivations else "ingested"

    field_elements = [_convert_column_element(col) for col in raw_cols]
    field_ids = {str(elem["id"]) for elem in field_elements}
    keys = _build_record_keys(legacy, table_name, module_id, field_ids)

    record_element: dict[str, Any] = {
        "id": record_id,
        "name": record_id,
        "kind": "record",
        "members": [
            {"module": module_id, "element": fid} for fid in [e["id"] for e in field_elements]
        ],
        "extensions": {},
    }
    if keys:
        record_element["keys"] = keys
    if isinstance(legacy.get("description"), str) and legacy["description"]:
        record_element["description"] = legacy["description"]

    transform_ext = _build_module_transform_ext(legacy, table_name, stage, raw_cols)
    legacy_retained, diagnostics = _retain_domain_types(all_cols, domain_types)
    if legacy_retained is not None:
        transform_ext["legacyTableSpec"] = legacy_retained

    module_extensions: dict[str, Any] = {"umf.transform": transform_ext}
    expectations = _convert_expectations(legacy, table_name)
    if expectations:
        module_extensions["umf.quality"] = {"expectations": expectations}

    module: dict[str, Any] = {
        "id": module_id,
        "namespace": f"migrated.{table_name}",
        "elements": [*field_elements, record_element],
        "extensions": module_extensions,
    }

    doc: dict[str, Any] = {
        "umf": "0.10.0",
        "id": f"migrated.{table_name}",
        "vocabularies": {
            "umf.transform": {"version": "0.1.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [module],
    }
    if isinstance(legacy.get("description"), str) and legacy["description"]:
        doc["title"] = legacy["description"]
    return doc, diagnostics


def convert_legacy_tablespec(
    legacy: Mapping[str, Any],
    *,
    domain_types: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Convert a legacy TableSpec v1.0 mapping into a canonical UMF 0.10.0 document.

    See :func:`convert_legacy_tablespec_with_report` for the diagnostics.
    """
    doc, _ = convert_legacy_tablespec_with_report(legacy, domain_types=domain_types)
    return doc


__all__ = ["convert_legacy_tablespec", "convert_legacy_tablespec_with_report"]

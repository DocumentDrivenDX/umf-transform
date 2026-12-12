# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Cleanroom bidirectional Excel workbook converter for canonical UMF 0.10.0.

Export writes a review workbook that keeps the whole document (see
:mod:`umf_transform.excel_review`). Import also still reads the older four-sheet
workbook, which holds only part of the settings, exactly as it did before.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from umf_quality.canonical import extract_module, load_umf_document
from umf_transform.excel_review import (
    INSTRUCTIONS,
    OVERVIEW_FIELDS,
    REVIEW_SHEETS,
    SHEET_HEADERS,
    SHEET_ORIGINAL,
    SHEET_README,
    SHEET_SETTINGS,
    WORKBOOK_MARKER,
    import_review,
    original_rows,
    review_sheets,
)

SHEET_OVERVIEW = "Overview"
SHEET_COLUMNS = "Columns"
SHEET_QUALITY = "Quality"
SHEET_RELATIONSHIPS = "Relationships"
REQUIRED_SHEETS = REVIEW_SHEETS
COLUMNS_HEADERS = SHEET_HEADERS[SHEET_COLUMNS]
QUALITY_HEADERS = SHEET_HEADERS[SHEET_QUALITY]
RELATIONSHIPS_HEADERS = SHEET_HEADERS[SHEET_RELATIONSHIPS]
_LEGACY_SHEETS = (SHEET_OVERVIEW, SHEET_COLUMNS, SHEET_QUALITY, SHEET_RELATIONSHIPS)

_VALID_TRANSFORM_STAGES = frozenset({"raw", "ingested", "curated", "gold"})
_VALID_QUALITY_STAGES = frozenset({"raw", "ingested", "curated", "any"})
_VALID_SEVERITIES = frozenset({"info", "warning", "error", "critical"})
_VALID_SOURCE_KINDS = frozenset({"delimited", "parquet", "json", "jdbc"})
_VALID_INGESTION_MODES = frozenset({"append", "overwrite", "merge"})
_VALID_NULLABILITY = frozenset({"required", "absent-allowed", "unspecified"})

_LITERAL_ENCODERS = {
    "boolean": lambda v: {"boolean": bool(v)},
    "integer": lambda v: {"integerToken": str(int(v))},
    "decimal": lambda v: {"decimalToken": str(v)},
    "float": lambda v: {"floatToken": str(float(v))},
    "date": lambda v: {"date": str(v)},
    "time": lambda v: {"time": str(v)},
    "timestamp": lambda v: {"timestamp": str(v)},
    "uuid": lambda v: {"uuid": str(v)},
}


def _load_openpyxl() -> tuple[Any, tuple[Any, Any, Any, Any]]:
    try:
        import openpyxl
        from openpyxl.styles import Alignment, Font, PatternFill
        from openpyxl.utils import get_column_letter
    except ImportError as exc:
        msg = (
            "openpyxl is required for Excel workbook export and import; "
            "install it with `pip install umf-transform[excel]`"
        )
        raise ImportError(msg) from exc
    return openpyxl, (Alignment, Font, PatternFill, get_column_letter)


def _to_pascal_case(name: str) -> str:
    parts = [part for part in name.replace("-", "_").split("_") if part]
    return "".join(part[:1].upper() + part[1:] for part in parts) or "Record"


def _resolve_document_source(
    document: Mapping[str, Any] | str | Path,
) -> Mapping[str, Any] | Path | str:
    if isinstance(document, str) and "\n" not in document and not document.lstrip().startswith("{"):
        candidate = Path(document)
        if candidate.is_file():
            return candidate
    return document


def _is_blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def _clean_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _encode_umf_literal(value: Any, scalar_type: str) -> Any:
    if value is None:
        return None
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, bool):
        return {"boolean": value}
    encoder = _LITERAL_ENCODERS.get(scalar_type)
    return encoder(value) if encoder is not None else {"string": str(value)}


def _coerce_range_scalar(value: Any, scalar_type: str) -> Any:
    if isinstance(value, dt.datetime):
        return value.date().isoformat() if scalar_type == "date" else value.isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    if scalar_type == "integer":
        return int(value) if isinstance(value, (int, float)) else int(str(value).strip())
    if scalar_type == "float":
        return float(value) if isinstance(value, (int, float)) else float(str(value).strip())
    if scalar_type == "decimal":
        return str(value).strip()
    return str(value).strip() if isinstance(value, str) else value


def _write_sheet(
    ws: Any,
    headers: Sequence[str],
    rows: Sequence[Sequence[Any]],
    styles: tuple[Any, Any, Any, Any],
) -> None:
    alignment_cls, font_cls, fill_cls, get_column_letter = styles
    header_fill = fill_cls(fill_type="solid", start_color="1F4E78", end_color="1F4E78")
    header_font = font_cls(bold=True, color="FFFFFF", size=11)
    header_align = alignment_cls(horizontal="left", vertical="center")
    body_align = alignment_cls(horizontal="left", vertical="top", wrap_text=True)

    for row_idx, row in enumerate([headers, *rows], start=1):
        for col_idx, value in enumerate(row, start=1):
            cell = ws.cell(row=row_idx, column=col_idx)
            if value is not None:
                cell.value = value
            if isinstance(value, str):
                # Keep text as text, even "=1+1" or "#N/A".
                cell.data_type = "s"
                cell.quotePrefix = value.startswith("=")
            if row_idx == 1:
                cell.fill, cell.font, cell.alignment = header_fill, header_font, header_align
            else:
                cell.alignment = body_align
                # Excel shows "####" for a Text-formatted cell over 255 characters.
                if not isinstance(value, str) or len(value) <= 255:
                    cell.number_format = "@"

    ws.freeze_panes = "A2"
    for col_idx, header in enumerate(headers, start=1):
        max_len = len(str(header))
        for row in rows:
            val = row[col_idx - 1]
            line_max = max((len(line) for line in str(val or "").splitlines()), default=0)
            max_len = max(max_len, line_max)
        column = ws.column_dimensions[get_column_letter(col_idx)]
        column.width = min(max(max_len + 3, 14), 54)
        # What a reviewer types stays text: no dates, numbers or lost leading zeros.
        column.number_format = "@"


def _add_table(ws: Any, headers: Sequence[str], rows: int, get_column_letter: Any) -> None:
    """Make the sheet one Excel table, so sorting from its header carries ``row_ref``."""
    from openpyxl.worksheet.table import Table

    # A table needs a body row, even an empty one.
    ref = f"A1:{get_column_letter(len(headers))}{max(rows, 1) + 1}"
    ws.add_table(Table(displayName=f"review_{ws.title.replace(' ', '_')}", ref=ref))


def export_umf_to_workbook(
    document: Mapping[str, Any] | str | Path,
    output_path: str | Path,
    *,
    module_id: str | None = None,
) -> Path:
    """Export a canonical UMF 0.10.0 document to a review workbook that keeps all of it."""
    openpyxl, styles = _load_openpyxl()
    doc = load_umf_document(_resolve_document_source(document))
    selected = str(extract_module(doc, module_id=module_id)["id"])
    original = original_rows(doc, selected)

    wb = openpyxl.Workbook()
    wb.properties.creator = "umf-transform"
    wb.properties.keywords = WORKBOOK_MARKER
    wb.properties.created = dt.datetime(2026, 1, 1, 0, 0, 0)
    wb.properties.modified = dt.datetime(2026, 1, 1, 0, 0, 0)

    wb.remove(wb.active)
    for title, headers, rows in review_sheets(doc, selected):
        ws = wb.create_sheet(title=title)
        _write_sheet(ws, headers, rows, styles)
        _add_table(ws, headers, len(rows), styles[3])
    ws_readme = wb.create_sheet(title=SHEET_README)
    _write_sheet(ws_readme, ("How to edit this workbook",), [[t] for t in INSTRUCTIONS], styles)
    ws_readme.column_dimensions["A"].width = 100
    ws_original = wb.create_sheet(title=SHEET_ORIGINAL)
    for row_idx, row in enumerate(original, start=1):
        for col_idx, value in enumerate(row, start=1):
            cell = ws_original.cell(row=row_idx, column=col_idx, value=value)
            cell.data_type = "s"
    ws_original.sheet_state = "hidden"

    out_path = Path(output_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(out_path)
    return out_path


def _parse_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    return _clean_str(value).lower() in {"true", "yes", "y", "1"}


def _parse_nullability(value: Any) -> str:
    text = _clean_str(value).lower()
    if not text:
        return "absent-allowed"
    if text in _VALID_NULLABILITY:
        return text
    if text in {"false", "no", "not null", "not_null"}:
        return "required"
    if text in {"true", "yes", "nullable"}:
        return "absent-allowed"
    msg = f"Invalid nullability value {value!r}; expected required, absent-allowed, or unspecified"
    raise ValueError(msg)


def _parse_json_value(raw: Any, *, field: str) -> Any:
    if _is_blank(raw):
        return None
    if isinstance(raw, (dict, list)):
        return raw
    try:
        return json.loads(str(raw))
    except json.JSONDecodeError as exc:
        msg = f"Invalid JSON in {field}: {exc}"
        raise ValueError(msg) from exc


def _parse_json_list(raw: Any, *, field: str) -> list[Any]:
    parsed = _parse_json_value(raw, field=field)
    if parsed is None:
        return []
    if not isinstance(parsed, list):
        msg = f"{field} must be a JSON array"
        raise ValueError(msg)
    return parsed


def _parse_json_dict(raw: Any, *, field: str) -> dict[str, Any]:
    parsed = _parse_json_value(raw, field=field)
    if parsed is None:
        return {}
    if not isinstance(parsed, dict):
        msg = f"{field} must be a JSON object"
        raise ValueError(msg)
    return parsed


def _parse_primary_key_list(raw: Any) -> list[str]:
    if _is_blank(raw):
        return []
    text = _clean_str(raw)
    if text.startswith("["):
        items = _parse_json_list(text, field="primary_key")
        return [str(item).strip() for item in items if str(item).strip()]
    return [part.strip() for part in text.split(",") if part.strip()]


def _read_table_rows(ws: Any) -> list[dict[str, Any]]:
    raw_rows = list(ws.iter_rows(values_only=True))
    if not raw_rows:
        return []
    headers = [_clean_str(cell).lower() for cell in raw_rows[0]]
    records: list[dict[str, Any]] = []
    for row in raw_rows[1:]:
        if all(_is_blank(cell) for cell in row):
            continue
        item = {
            headers[idx]: row[idx] if idx < len(row) else None
            for idx in range(len(headers))
            if headers[idx]
        }
        records.append(item)
    return records


def _read_overview_sheet(ws: Any) -> dict[str, Any]:
    raw_rows = [row for row in ws.iter_rows(values_only=True) if not all(_is_blank(c) for c in row)]
    if not raw_rows:
        msg = "Overview sheet cannot be empty"
        raise ValueError(msg)
    first = [_clean_str(c).lower() for c in raw_rows[0]]
    if len(first) >= 2 and first[0] in {"field", "key", "property"} and first[1] == "value":
        return {
            _clean_str(row[0]).lower(): (row[1] if len(row) > 1 else None)
            for row in raw_rows[1:]
            if not _is_blank(row[0])
        }
    rows = _read_table_rows(ws)
    if not rows:
        msg = "Overview sheet must contain at least one metadata row"
        raise ValueError(msg)
    return rows[0]


def _parse_overview_metadata(overview: Mapping[str, Any]) -> dict[str, Any]:
    module_id = _clean_str(overview.get("module_id"))
    table_name = _clean_str(overview.get("table_name")) or module_id
    module_id = module_id or table_name
    if not table_name:
        msg = "Overview sheet must specify module_id or table_name"
        raise ValueError(msg)

    stage = (_clean_str(overview.get("stage")) or "ingested").lower()
    if stage not in _VALID_TRANSFORM_STAGES:
        msg = f"Invalid stage {stage!r}; expected one of {sorted(_VALID_TRANSFORM_STAGES)}"
        raise ValueError(msg)

    source_kind = _clean_str(overview.get("source_kind")).lower()
    if source_kind and source_kind not in _VALID_SOURCE_KINDS:
        msg = f"Invalid source_kind {source_kind!r}"
        raise ValueError(msg)

    ingestion_mode = _clean_str(overview.get("ingestion_mode")).lower()
    if ingestion_mode and ingestion_mode not in _VALID_INGESTION_MODES:
        msg = f"Invalid ingestion_mode {ingestion_mode!r}"
        raise ValueError(msg)

    return {
        "document_id": _clean_str(overview.get("document_id")) or f"urn:umf:{module_id}",
        "module_id": module_id,
        "namespace": _clean_str(overview.get("namespace")) or f"urn:umf:{module_id}:",
        "record_name": _clean_str(overview.get("record_name")) or _to_pascal_case(table_name),
        "table_name": table_name,
        "stage": stage,
        "primary_key": _parse_primary_key_list(overview.get("primary_key")),
        "source_kind": source_kind,
        "source_relation": _clean_str(overview.get("source_relation")),
        "ingestion_mode": ingestion_mode,
        "legacy_table_spec": _parse_json_dict(
            overview.get("legacy_table_spec"), field="legacy_table_spec"
        ),
    }


def _build_column_extensions(row: Mapping[str, Any]) -> dict[str, Any]:
    extensions: dict[str, Any] = {}
    transform_ext: dict[str, Any] = {}

    cast_raw = _clean_str(row.get("cast_format"))
    if cast_raw:
        transform_ext["castFormat"] = (
            _parse_json_dict(cast_raw, field="cast_format")
            if cast_raw.startswith("{")
            else cast_raw
        )

    fallbacks = _parse_json_list(row.get("fallback_formats"), field="fallback_formats")
    if fallbacks:
        transform_ext["fallbackFormats"] = fallbacks

    deriv_raw = _clean_str(row.get("derivation_expression"))
    if deriv_raw:
        expr: Any = (
            _parse_json_dict(deriv_raw, field="derivation_expression")
            if deriv_raw.startswith("{")
            else deriv_raw
        )
        transform_ext["derivation"] = {"expression": expr}

    if transform_ext:
        extensions["umf.transform"] = transform_ext

    ctx_raw = _parse_json_dict(row.get("contextual_nullability"), field="contextual_nullability")
    ctx_clean = {str(k).strip(): _parse_bool(v) for k, v in ctx_raw.items() if str(k).strip()}
    if ctx_clean:
        extensions["umf.quality"] = {"contextualNullability": ctx_clean}
    return extensions


def _build_column_range(row: Mapping[str, Any], scalar_type: str) -> dict[str, Any] | None:
    rng: dict[str, Any] = {}
    if not _is_blank(row.get("range_min")):
        coerced_min = _coerce_range_scalar(row["range_min"], scalar_type)
        rng["min"] = _encode_umf_literal(coerced_min, scalar_type)
    if not _is_blank(row.get("range_max")):
        coerced_max = _coerce_range_scalar(row["range_max"], scalar_type)
        rng["max"] = _encode_umf_literal(coerced_max, scalar_type)
    return rng or None


def _parse_column_row(row: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
    name = _clean_str(row.get("name"))
    if not name:
        msg = "Columns row is missing required 'name' value"
        raise ValueError(msg)

    scalar_type = (_clean_str(row.get("scalar_type")) or "string").lower()
    elem: dict[str, Any] = {
        "id": name,
        "name": name,
        "kind": "field",
        "scalarType": scalar_type,
        "cardinality": "one",
        "nullability": _parse_nullability(row.get("nullability")),
        "extensions": _build_column_extensions(row),
    }
    desc = _clean_str(row.get("description"))
    if desc:
        elem["description"] = desc

    allowed = _parse_json_list(row.get("allowed_values"), field="allowed_values")
    if allowed:
        elem["allowedValues"] = [_encode_umf_literal(val, scalar_type) for val in allowed]

    rng = _build_column_range(row, scalar_type)
    if rng is not None:
        elem["facets"] = {"range": rng}

    return elem, _parse_bool(row.get("primary_key"))


def _parse_quality_rows(rows: Sequence[Mapping[str, Any]], table_name: str) -> list[dict[str, Any]]:
    expectations: list[dict[str, Any]] = []
    for idx, row in enumerate(rows, start=1):
        exp_type = _clean_str(row.get("expectation_type"))
        if not exp_type:
            msg = f"Quality row {idx} is missing required 'expectation_type'"
            raise ValueError(msg)
        stage = (_clean_str(row.get("stage")) or "ingested").lower()
        if stage not in _VALID_QUALITY_STAGES:
            msg = f"Invalid quality stage {stage!r} in row {idx}"
            raise ValueError(msg)
        severity = (_clean_str(row.get("severity")) or "error").lower()
        if severity not in _VALID_SEVERITIES:
            msg = f"Invalid quality severity {severity!r} in row {idx}"
            raise ValueError(msg)
        entry: dict[str, Any] = {
            "id": _clean_str(row.get("id")) or f"{table_name}-exp-{idx:03d}",
            "expectationType": exp_type,
            "kwargs": _parse_json_dict(row.get("kwargs"), field="kwargs"),
            "stage": stage,
            "severity": severity,
        }
        desc = _clean_str(row.get("description"))
        if desc:
            entry["description"] = desc
        expectations.append(entry)
    return expectations


def _parse_relationship_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    foreign_keys: list[dict[str, Any]] = []
    for idx, row in enumerate(rows, start=1):
        col = _clean_str(row.get("column"))
        ref_table = _clean_str(row.get("references_table"))
        ref_col = _clean_str(row.get("references_column"))
        if not col or not ref_table or not ref_col:
            msg = (
                f"Relationships row {idx} requires column, references_table, and references_column"
            )
            raise ValueError(msg)
        foreign_keys.append({
            "column": col,
            "referencesTable": ref_table,
            "referencesColumn": ref_col,
        })
    return foreign_keys


def _build_module_extensions(
    meta: Mapping[str, Any],
    foreign_keys: list[dict[str, Any]],
    expectations: list[dict[str, Any]],
) -> dict[str, Any]:
    transform_ext: dict[str, Any] = {
        "stage": meta["stage"],
        "output": {"tableName": meta["table_name"]},
    }
    if meta["source_kind"] or meta["source_relation"]:
        src_spec: dict[str, Any] = {"kind": meta["source_kind"] or "delimited"}
        if meta["source_relation"]:
            src_spec["relation"] = meta["source_relation"]
        transform_ext["source"] = src_spec
    if meta["ingestion_mode"]:
        transform_ext["ingestion"] = {"mode": meta["ingestion_mode"]}
    if foreign_keys:
        transform_ext["foreignKeys"] = foreign_keys
    if meta["legacy_table_spec"]:
        transform_ext["legacyTableSpec"] = meta["legacy_table_spec"]

    extensions: dict[str, Any] = {"umf.transform": transform_ext}
    if expectations:
        extensions["umf.quality"] = {"expectations": expectations}
    return extensions


def _is_review_workbook(wb: Any) -> bool:
    """True for a workbook that holds its original, or says that it did."""
    names = {SHEET_ORIGINAL, SHEET_SETTINGS}.intersection(wb.sheetnames)
    if names or wb.properties.keywords == WORKBOOK_MARKER:
        return True
    return any(
        "row_ref" in next(wb[name].iter_rows(max_row=1, values_only=True), ())
        for name in SHEET_HEADERS
        if name in wb.sheetnames
    )


def import_workbook_to_umf(workbook_path: str | Path) -> dict[str, Any]:
    """Import a reviewed Excel workbook into a canonical UMF 0.10.0 document.

    A review workbook returns the exported document with the edited cells and rows
    applied. An older four-sheet workbook is rebuilt from its cells alone.
    """
    openpyxl, _ = _load_openpyxl()
    path = Path(workbook_path)
    if not path.is_file():
        msg = f"Workbook not found: {path}"
        raise FileNotFoundError(msg)

    # Formulas are read as formulas so a review workbook can refuse them.
    wb = openpyxl.load_workbook(path)
    if _is_review_workbook(wb):
        return import_review(wb)
    return _import_legacy_workbook(openpyxl.load_workbook(path, data_only=True))


def _import_legacy_workbook(wb: Any) -> dict[str, Any]:
    missing = [name for name in _LEGACY_SHEETS if name not in wb.sheetnames]
    if missing:
        msg = f"Workbook is missing required sheet(s): {', '.join(missing)}"
        raise ValueError(msg)

    meta = _parse_overview_metadata(_read_overview_sheet(wb[SHEET_OVERVIEW]))
    parsed_cols = [_parse_column_row(row) for row in _read_table_rows(wb[SHEET_COLUMNS])]
    field_elements = [elem for elem, _ in parsed_cols]
    pk_cols = list(
        dict.fromkeys([
            *meta["primary_key"],
            *(elem["id"] for elem, is_pk in parsed_cols if is_pk),
        ])
    )

    record_element: dict[str, Any] = {
        "id": meta["record_name"],
        "name": meta["record_name"],
        "kind": "record",
        "members": [{"module": meta["module_id"], "element": e["id"]} for e in field_elements],
        "extensions": {},
    }
    if pk_cols:
        record_element["keys"] = [
            {
                "id": f"pk_{meta['table_name']}",
                "name": f"pk_{meta['table_name']}",
                "primary": True,
                "fields": [{"module": meta["module_id"], "element": col} for col in pk_cols],
            }
        ]

    foreign_keys = _parse_relationship_rows(_read_table_rows(wb[SHEET_RELATIONSHIPS]))
    expectations = _parse_quality_rows(_read_table_rows(wb[SHEET_QUALITY]), meta["table_name"])
    module_extensions = _build_module_extensions(meta, foreign_keys, expectations)

    return {
        "umf": "0.10.0",
        "id": meta["document_id"],
        "vocabularies": {
            "umf.transform": {"version": "0.2.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": meta["module_id"],
                "namespace": meta["namespace"],
                "elements": [*field_elements, record_element],
                "extensions": module_extensions,
            }
        ],
    }


__all__ = [
    "COLUMNS_HEADERS",
    "OVERVIEW_FIELDS",
    "QUALITY_HEADERS",
    "RELATIONSHIPS_HEADERS",
    "REQUIRED_SHEETS",
    "SHEET_COLUMNS",
    "SHEET_OVERVIEW",
    "SHEET_QUALITY",
    "SHEET_RELATIONSHIPS",
    "export_umf_to_workbook",
    "import_workbook_to_umf",
]

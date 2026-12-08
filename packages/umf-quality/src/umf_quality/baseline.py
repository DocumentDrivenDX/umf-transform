"""Deterministic baseline expectation suite synthesis for canonical UMF 0.10.0."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from umf_quality.canonical import (
    extract_baseline_expectations,
    extract_declared_expectations,
    extract_module,
    extract_record_and_fields,
    load_umf_document,
)
from umf_quality.models import Expectation, ExpectationSuite, QualityStage

_STAGE_ORDER = {
    QualityStage.RAW: 0,
    QualityStage.INGESTED: 1,
    QualityStage.CURATED: 2,
    QualityStage.ANY: 3,
}


def _dedup_key(exp: Expectation) -> tuple[str, str, str]:
    """Canonical deduplication key for an expectation."""
    serialized_kwargs = json.dumps(exp.kwargs, sort_keys=True, separators=(",", ":"))
    return (exp.stage.value, exp.expectation_type, serialized_kwargs)


def _sort_key(exp: Expectation) -> tuple[int, str, str, str]:
    """Canonical deterministic sort key for an expectation."""
    serialized_kwargs = json.dumps(exp.kwargs, sort_keys=True, separators=(",", ":"))
    return (
        _STAGE_ORDER.get(exp.stage, 99),
        exp.column or "",
        exp.expectation_type,
        serialized_kwargs,
    )


def generate_baseline_suite(
    document: Mapping[str, Any] | str | Path,
    *,
    module_id: str | None = None,
    context: str | None = None,
    suite_name: str | None = None,
) -> ExpectationSuite:
    """Build a deduplicated, canonically ordered :class:`ExpectationSuite`."""
    doc = load_umf_document(document)
    module = extract_module(doc, module_id=module_id)
    record, _ = extract_record_and_fields(module)
    record_name = str((record.get("name") or record["id"]) if record is not None else module["id"])
    doc_id = str(doc.get("id") or module["id"])

    combined = extract_declared_expectations(
        doc, module_id=module_id
    ) + extract_baseline_expectations(doc, module_id=module_id, context=context)

    deduped: dict[tuple[str, str, str], Expectation] = {}
    for exp in combined:
        key = _dedup_key(exp)
        if key not in deduped:
            deduped[key] = exp

    ordered = sorted(deduped.values(), key=_sort_key)
    resolved_name = suite_name or f"{record_name}_quality_suite"
    return ExpectationSuite(
        name=resolved_name,
        document_id=doc_id,
        record_name=record_name,
        expectations=ordered,
        context=context,
        metadata={"module_id": str(module["id"]), "umf": str(doc.get("umf", "0.10.0"))},
    )


__all__ = ["generate_baseline_suite"]

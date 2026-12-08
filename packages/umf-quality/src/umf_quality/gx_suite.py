"""Pure-Python Great Expectations suite JSON exporter and importer."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from umf_quality.models import Expectation, ExpectationSuite, QualityStage, Severity

_VALID_STAGES = {stage.value for stage in QualityStage}
_VALID_SEVERITIES = {severity.value for severity in Severity}
_RESERVED_META_KEYS = frozenset({"document_id", "record_name", "context", "metadata"})


def _export_expectation(exp: Expectation) -> dict[str, Any]:
    """Serialize one :class:`Expectation` into a deterministic GX expectation dict."""
    return {
        "expectation_type": exp.expectation_type,
        "kwargs": dict(sorted(exp.kwargs.items())),
        "meta": {
            "stage": exp.stage.value,
            "severity": exp.severity.value,
            "description": exp.description,
            "source": exp.source,
        },
    }


def export_gx_suite(
    suite: ExpectationSuite,
    *,
    data_asset_type: str | None = None,
) -> dict[str, Any]:
    """Export an :class:`ExpectationSuite` to deterministic GX JSON suite format."""
    meta: dict[str, Any] = {
        "document_id": suite.document_id,
        "record_name": suite.record_name,
    }
    if suite.context is not None:
        meta["context"] = suite.context
    if suite.metadata:
        meta["metadata"] = dict(sorted(suite.metadata.items()))

    return {
        "expectation_suite_name": suite.name,
        "data_asset_type": data_asset_type,
        "meta": dict(sorted(meta.items())),
        "expectations": [_export_expectation(exp) for exp in suite.expectations],
    }


def _import_expectation(raw: Mapping[str, Any]) -> Expectation:
    """Parse one GX expectation entry into an :class:`Expectation`."""
    etype = raw.get("expectation_type") or raw.get("type")
    if not isinstance(etype, str) or not etype:
        msg = "GX expectation entry must define a non-empty 'expectation_type'"
        raise ValueError(msg)

    raw_kwargs = raw.get("kwargs")
    kwargs = dict(sorted(raw_kwargs.items())) if isinstance(raw_kwargs, Mapping) else {}

    raw_meta = raw.get("meta")
    exp_meta = raw_meta if isinstance(raw_meta, Mapping) else {}

    raw_stage = exp_meta.get("stage")
    stage = (
        QualityStage(raw_stage)
        if isinstance(raw_stage, str) and raw_stage in _VALID_STAGES
        else QualityStage.INGESTED
    )

    raw_severity = exp_meta.get("severity")
    severity = (
        Severity(raw_severity)
        if isinstance(raw_severity, str) and raw_severity in _VALID_SEVERITIES
        else Severity.ERROR
    )

    raw_desc = exp_meta.get("description")
    description = str(raw_desc) if raw_desc is not None else None

    raw_source = exp_meta.get("source")
    source = str(raw_source) if isinstance(raw_source, str) and raw_source else "gx_import"

    return Expectation(
        expectation_type=etype,
        kwargs=kwargs,
        stage=stage,
        severity=severity,
        description=description,
        source=source,
    )


def import_gx_suite(
    payload: Mapping[str, Any],
    *,
    suite_name: str | None = None,
    document_id: str | None = None,
    record_name: str | None = None,
    context: str | None = None,
) -> ExpectationSuite:
    """Import a GX JSON suite mapping into an :class:`ExpectationSuite`."""
    raw_name = payload.get("expectation_suite_name") or payload.get("name") or "imported_suite"
    resolved_name = suite_name or str(raw_name)

    raw_meta = payload.get("meta")
    meta = raw_meta if isinstance(raw_meta, Mapping) else {}

    resolved_doc_id = (
        document_id if document_id is not None else str(meta.get("document_id") or resolved_name)
    )
    resolved_record = (
        record_name if record_name is not None else str(meta.get("record_name") or resolved_name)
    )
    resolved_context = (
        context
        if context is not None
        else (str(meta["context"]) if meta.get("context") is not None else None)
    )

    suite_metadata: dict[str, Any] = {}
    nested_meta = meta.get("metadata")
    if isinstance(nested_meta, Mapping):
        suite_metadata.update(nested_meta)
    for key, value in meta.items():
        if key not in _RESERVED_META_KEYS:
            suite_metadata[str(key)] = value

    raw_expectations = payload.get("expectations") or []
    expectations = [
        _import_expectation(item) for item in raw_expectations if isinstance(item, Mapping)
    ]

    return ExpectationSuite(
        name=resolved_name,
        document_id=resolved_doc_id,
        record_name=resolved_record,
        expectations=expectations,
        context=resolved_context,
        metadata=dict(sorted(suite_metadata.items())),
    )


__all__ = ["export_gx_suite", "import_gx_suite"]

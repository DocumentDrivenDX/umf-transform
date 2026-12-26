# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Committed-artifact runtime backbone.

Consumes ONLY ``manifest.json``, committed ``sql/*.sql`` scripts, and committed
``quality/*.json`` expectation suites from disk after verifying SHA-256 digests.
This module intentionally never imports ``umf_transform.adapter``,
``umf_transform.emitters``, or ``umf_transform.compile``.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from umf_quality.evaluator import QualityExecutor, TabularQualityExecutor
from umf_quality.models import (
    Expectation,
    ExpectationSuite,
    QualityStage,
    Severity,
    SuiteResult,
)
from umf_transform.artifact_names import artifact_stem
from umf_transform.incremental import LoadPlan, load_batch
from umf_transform.provenance import with_provenance
from umf_transform.raw_rows import fold_ascii_case
from umf_transform.sql_identifiers import quote_spark
from umf_transform.sql_runtime import DuckDbEngine, SqlEngine


@dataclass(frozen=True)
class StageExecutionReport:
    """Execution and data-quality outcome for one materialized pipeline node."""

    node_id: str
    table_name: str
    role: str
    row_count: int
    raw_quality: SuiteResult | None = None
    output_quality: SuiteResult | None = None
    passed: bool = True
    diagnostics: tuple[str, ...] = ()
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class BackboneRunResult:
    """Complete execution outcome from :func:`run_committed_artifacts`."""

    success: bool
    stage_reports: tuple[StageExecutionReport, ...]
    table_rows: dict[str, list[dict[str, Any]]]
    verified_digests: dict[str, str]
    project_name: str = ""


def _validate_manifest_file(
    root: Path,
    resolved_root: Path,
    relpath: str,
    info: Any,
) -> None:
    if not isinstance(info, Mapping) or not isinstance(info.get("sha256"), str):
        msg = f"invalid manifest entry for {relpath!r}"
        raise ValueError(msg)

    rel = Path(relpath)
    if rel.is_absolute():
        msg = f"manifest path must be relative: {relpath!r}"
        raise ValueError(msg)

    target = (root / rel).resolve()
    try:
        target.relative_to(resolved_root)
    except ValueError as exc:
        msg = f"manifest path escapes artifact directory: {relpath!r}"
        raise ValueError(msg) from exc

    if not target.is_file():
        msg = f"missing committed artifact: {relpath}"
        raise ValueError(msg)

    payload = target.read_bytes()
    actual_sha = hashlib.sha256(payload).hexdigest()
    expected_sha = info["sha256"]
    if actual_sha != expected_sha:
        msg = f"SHA-256 mismatch for {relpath}: expected {expected_sha}, got {actual_sha}"
        raise ValueError(msg)

    expected_bytes = info.get("bytes")
    if expected_bytes is not None and len(payload) != int(expected_bytes):
        msg = f"byte length mismatch for {relpath}: expected {expected_bytes}, got {len(payload)}"
        raise ValueError(msg)


def verify_manifest_digests(artifact_dir: Path | str) -> dict[str, Any]:
    """Load ``manifest.json`` and verify SHA-256 digests of every committed artifact.

    Raises :class:`ValueError` on any missing file, malformed manifest, or
    digest/size mismatch (fail-closed).
    """
    root = Path(artifact_dir)
    manifest_path = root / "manifest.json"
    if not manifest_path.is_file():
        msg = f"missing manifest.json in {root}"
        raise ValueError(msg)

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        msg = f"invalid JSON in {manifest_path}: {exc}"
        raise ValueError(msg) from exc

    if not isinstance(manifest, dict) or not isinstance(manifest.get("files"), Mapping):
        msg = "manifest.json must be an object with a 'files' mapping"
        raise ValueError(msg)

    resolved_root = root.resolve()
    for relpath, info in sorted(manifest["files"].items()):
        _validate_manifest_file(root, resolved_root, str(relpath), info)

    return manifest


def _load_quality_suite(root: Path, table_name: str, files: Mapping[str, Any]) -> ExpectationSuite:
    relpath = f"quality/{artifact_stem(table_name)}.json"
    if relpath not in files:
        msg = f"manifest lists no {relpath!r}; recompile the documents"
        raise ValueError(msg)
    payload = json.loads((root / relpath).read_text(encoding="utf-8"))
    expectations = [
        Expectation(
            expectation_type=item["type"],
            kwargs=item.get("kwargs", {}),
            stage=QualityStage(item["stage"]),
            severity=Severity(item.get("severity", "error")),
            description=item.get("description"),
            source=item.get("source", "baseline"),
        )
        for item in payload.get("expectations", [])
    ]
    return ExpectationSuite(
        name=payload["name"],
        document_id=payload["document_id"],
        record_name=payload["record_name"],
        context=payload.get("context"),
        metadata=payload.get("metadata", {}),
        expectations=expectations,
    )


def _format_failures(result: SuiteResult) -> str:
    items = [
        f"{res.expectation.expectation_type}({res.expectation.column or '*'})"
        for res in result.failed_results()
        if res.expectation.severity == Severity.ERROR
    ]
    return ", ".join(items) if items else "unknown failure"


def _evaluate_gate(
    executor: QualityExecutor,
    suite: ExpectationSuite,
    rows: Sequence[Mapping[str, Any]],
    *,
    stage: QualityStage,
    node_id: str,
    fail_on_quality_error: bool,
) -> SuiteResult:
    result = executor.evaluate(suite, rows, stage=stage)
    if not result.passed and fail_on_quality_error:
        msg = f"{stage.value} quality check failed for {node_id}: {_format_failures(result)}"
        raise ValueError(msg)
    return result


def _raw_input_names(
    node: Mapping[str, Any], nodes_by_id: Mapping[str, Mapping[str, Any]]
) -> tuple[str | None, tuple[str, str]]:
    """Source relation of an ingested node, and the raw input names it accepts in order."""
    table_name = str(node.get("table_name"))
    for dep in node.get("depends_on", []):
        if str(nodes_by_id.get(dep, {}).get("role", "")).lower() == "source":
            return str(dep), (str(dep), table_name)
    return None, (table_name, f"raw_{table_name}")


def _node_raw_input_name(
    node: Mapping[str, Any],
    nodes_by_id: Mapping[str, Mapping[str, Any]],
    raw_inputs: Mapping[str, Sequence[Mapping[str, Any]]],
) -> str | None:
    load = node.get("load")
    relation = load.get("source_relation") if isinstance(load, Mapping) else None
    if (
        isinstance(relation, str)
        and relation in nodes_by_id
        and str(nodes_by_id[relation].get("role", "")).lower() != "source"
    ):
        return None
    return next((n for n in _raw_input_names(node, nodes_by_id)[1] if n in raw_inputs), None)


def _merge_raw_column_types(
    name: str, known: dict[str, str], declared: Sequence[Sequence[str]]
) -> None:
    for column, sql_type in declared:
        first = known.setdefault(fold_ascii_case(column), sql_type)
        if first != sql_type:
            msg = (
                f"raw input {name!r}: column {column!r} is declared as both {first} and "
                f"{sql_type}; declare it once and compute the other column with an expression"
            )
            raise ValueError(msg)


def _raw_input_types(
    nodes_by_id: Mapping[str, Mapping[str, Any]],
    raw_inputs: Mapping[str, Sequence[Mapping[str, Any]]],
) -> dict[str, dict[str, str] | None]:
    """Declared column types per raw input that a model reads; ``None`` for a text source."""
    types: dict[str, dict[str, str] | None] = {}
    owners: dict[str, str] = {}
    for node_id, node in nodes_by_id.items():
        if str(node.get("role", "")).lower() != "ingested":
            continue
        if "raw_types" not in node:
            msg = f"manifest node {node_id!r} has no raw_types; recompile the documents"
            raise ValueError(msg)
        name = _node_raw_input_name(node, nodes_by_id, raw_inputs)
        if name is None:
            continue
        declared = node["raw_types"]
        doc_name = str(node.get("document_id") or node_id)
        if name not in types:
            types[name] = None if declared is None else {}
            owners[name] = doc_name
        known = types[name]
        if (known is None) != (declared is None):
            first_kind = "a text source" if known is None else "a typed source"
            second_kind = "a text source" if declared is None else "a typed source"
            msg = (
                f"raw input {name!r} is {first_kind} in document {owners[name]!r} "
                f"and {second_kind} in document {doc_name!r}"
            )
            raise ValueError(msg)
        if known is not None:
            _merge_raw_column_types(name, known, declared or ())
    return types


def _find_raw_rows(
    node: Mapping[str, Any],
    nodes_by_id: Mapping[str, Mapping[str, Any]],
    raw_inputs: Mapping[str, Sequence[Mapping[str, Any]]],
    raw_types: Mapping[str, Mapping[str, str] | None],
    engine: SqlEngine,
) -> tuple[str, Sequence[Mapping[str, Any]]]:
    load = node.get("load")
    if isinstance(load, Mapping):
        relation = load.get("source_relation")
        if not isinstance(relation, str):
            msg = f"manifest node {node['node_id']!r} has no load source_relation; recompile the documents"
            raise ValueError(msg)
        if str(nodes_by_id[relation]["role"]).lower() != "source":
            return relation, engine.fetch_rows(relation)

    source_id, names = _raw_input_names(node, nodes_by_id)
    name = next((n for n in names if n in raw_inputs), None)
    if name is None:
        msg = (
            f"missing raw input for ingested table {node['table_name']!r}; "
            f"expected {names[0]!r} or {names[1]!r}"
        )
        raise ValueError(msg)
    if source_id is not None and name != source_id:
        engine.register_rows(source_id, with_provenance(raw_inputs[name]), raw_types[name])
    return source_id or name, raw_inputs[name]


def _execute_ingested_node(
    root: Path,
    node: Mapping[str, Any],
    table_name: str,
    suite: ExpectationSuite,
    *,
    nodes_by_id: Mapping[str, Mapping[str, Any]],
    raw_inputs: Mapping[str, Sequence[Mapping[str, Any]]],
    raw_types: Mapping[str, Mapping[str, str] | None],
    engine: SqlEngine,
    executor: QualityExecutor,
    fail_on_quality_error: bool,
) -> tuple[StageExecutionReport, list[dict[str, Any]]]:
    node_id = str(node["node_id"])
    raw_table, raw_rows = _find_raw_rows(node, nodes_by_id, raw_inputs, raw_types, engine)
    raw_quality = _evaluate_gate(
        executor,
        suite,
        raw_rows,
        stage=QualityStage.RAW,
        node_id=node_id,
        fail_on_quality_error=fail_on_quality_error,
    )

    sql_text = (root / f"sql/{artifact_stem(node_id)}.sql").read_text(encoding="utf-8")
    alias_sql = (
        f"CREATE OR REPLACE VIEW {quote_spark(table_name)} AS SELECT * FROM {quote_spark(node_id)};"
        if "." not in table_name
        and table_name.casefold() not in {name.casefold() for name in nodes_by_id}
        else None
    )
    diagnostics: tuple[str, ...] = ()
    load = node.get("load")
    if isinstance(load, Mapping):
        outcome = load_batch(
            engine=engine,
            node_id=node_id,
            plan=LoadPlan.from_manifest(load),
            batch_sql=sql_text,
            raw_rows=raw_rows,
            raw_table=raw_table,
            evaluate=lambda result: _evaluate_gate(
                executor,
                suite,
                result,
                stage=QualityStage.INGESTED,
                node_id=node_id,
                fail_on_quality_error=fail_on_quality_error,
            ),
            alias_sql=alias_sql,
        )
        rows, output_quality, diagnostics = outcome.rows, outcome.gate, outcome.diagnostics
    else:
        engine.execute_model(node_id, sql_text)
        if alias_sql:
            engine.execute_model(table_name, alias_sql)
        rows = engine.fetch_rows(node_id)
        output_quality = _evaluate_gate(
            executor,
            suite,
            rows,
            stage=QualityStage.INGESTED,
            node_id=node_id,
            fail_on_quality_error=fail_on_quality_error,
        )
    passed = raw_quality.passed and (output_quality is None or output_quality.passed)
    report = StageExecutionReport(
        node_id=node_id,
        table_name=table_name,
        role=str(node.get("role", "ingested")),
        row_count=len(rows),
        raw_quality=raw_quality,
        output_quality=output_quality,
        passed=passed,
        diagnostics=diagnostics,
    )
    return report, rows


def _execute_curated_node(
    root: Path,
    node: Mapping[str, Any],
    table_name: str,
    suite: ExpectationSuite,
    *,
    engine: SqlEngine,
    executor: QualityExecutor,
    fail_on_quality_error: bool,
) -> tuple[StageExecutionReport, list[dict[str, Any]]]:
    node_id = str(node["node_id"])
    role = str(node.get("role", "gold"))
    sql_text = (root / f"sql/{artifact_stem(node_id)}.sql").read_text(encoding="utf-8")
    engine.execute_model(node_id, sql_text)
    rows = engine.fetch_rows(node_id)

    output_quality = _evaluate_gate(
        executor,
        suite,
        rows,
        stage=QualityStage.ANY,
        node_id=node_id,
        fail_on_quality_error=fail_on_quality_error,
    )
    report = StageExecutionReport(
        node_id=node_id,
        table_name=table_name,
        role=role,
        row_count=len(rows),
        output_quality=output_quality,
        passed=output_quality.passed,
    )
    return report, rows


def run_committed_artifacts(
    artifact_dir: Path | str,
    raw_inputs: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    engine: SqlEngine | None = None,
    fail_on_quality_error: bool = True,
) -> BackboneRunResult:
    """Verify committed artifacts and execute the staged pipeline end to end."""
    root = Path(artifact_dir)
    manifest = verify_manifest_digests(root)
    files: Mapping[str, Any] = manifest["files"]
    verified_digests = {str(rel): str(info["sha256"]) for rel, info in files.items()}

    nodes = [n for n in manifest.get("nodes", []) if isinstance(n, Mapping)]
    nodes_by_id = {str(n["node_id"]): n for n in nodes if "node_id" in n}
    ordered_ids = [
        str(nid)
        for nid in (manifest.get("topological_order") or list(nodes_by_id))
        if str(nid) in nodes_by_id
    ]

    active_engine = engine if engine is not None else DuckDbEngine()
    executor: QualityExecutor = TabularQualityExecutor()

    raw_types = _raw_input_types(nodes_by_id, raw_inputs)
    for rel_name, rows in raw_inputs.items():
        active_engine.register_rows(rel_name, with_provenance(rows), raw_types.get(rel_name))

    reports: list[StageExecutionReport] = []
    table_rows: dict[str, list[dict[str, Any]]] = {}

    for nid in ordered_ids:
        node = nodes_by_id[nid]
        role = str(node.get("role", "")).lower()
        if role == "source":
            continue

        sql_rel = f"sql/{artifact_stem(nid)}.sql"
        if sql_rel not in files:
            msg = f"missing committed SQL artifact {sql_rel!r} in manifest"
            raise ValueError(msg)

        table_name = node.get("table_name")
        if not isinstance(table_name, str) or not table_name:
            msg = f"manifest node {nid!r} has no table_name; recompile the documents"
            raise ValueError(msg)
        suite = _load_quality_suite(root, table_name, files)

        if role == "ingested":
            report, rows = _execute_ingested_node(
                root,
                node,
                table_name,
                suite,
                nodes_by_id=nodes_by_id,
                raw_inputs=raw_inputs,
                raw_types=raw_types,
                engine=active_engine,
                executor=executor,
                fail_on_quality_error=fail_on_quality_error,
            )
        else:
            report, rows = _execute_curated_node(
                root,
                node,
                table_name,
                suite,
                engine=active_engine,
                executor=executor,
                fail_on_quality_error=fail_on_quality_error,
            )

        reports.append(report)
        table_rows[nid] = rows

    return BackboneRunResult(
        success=all(r.passed for r in reports),
        stage_reports=tuple(reports),
        table_rows=table_rows,
        verified_digests=verified_digests,
        project_name=str(manifest.get("project_name", "")),
    )


__all__ = [
    "BackboneRunResult",
    "StageExecutionReport",
    "run_committed_artifacts",
    "verify_manifest_digests",
]

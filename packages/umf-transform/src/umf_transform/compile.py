"""Deterministic committed-artifact compile orchestrator."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from umf_quality.baseline import generate_baseline_suite
from umf_quality.gx_suite import export_gx_suite
from umf_quality.models import Expectation, ExpectationSuite, QualityStage
from umf_transform.adapter import TableTransformSpec, parse_documents
from umf_transform.emitters.dbt import emit_dbt_project
from umf_transform.emitters.ldp import emit_ldp_project
from umf_transform.emitters.sql import emit_sql_for_spec
from umf_transform.ir import NodeRole

OUTPUTS = ("sql", "dbt", "quality", "ldp")


def _select_outputs(files: Mapping[str, str], outputs: Sequence[str]) -> dict[str, str]:
    if not outputs or not set(outputs) <= set(OUTPUTS):
        msg = f"outputs must be one or more of {', '.join(OUTPUTS)}; got {outputs!r}"
        raise ValueError(msg)
    return {path: text for path, text in files.items() if path.split("/")[0] in outputs}


def _write_deterministic(path: Path, content: str) -> tuple[str, int]:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = content.encode("utf-8")
    path.write_bytes(encoded)
    return hashlib.sha256(encoded).hexdigest(), len(encoded)


def _check_contained(out_root: Path, relpaths: Iterable[str]) -> None:
    resolved_root = out_root.resolve()
    for relpath in relpaths:
        if not (out_root / relpath).resolve().is_relative_to(resolved_root):
            msg = f"output path {relpath!r} is outside the output directory"
            raise ValueError(msg)


def _spec_entry(spec: TableTransformSpec | None) -> dict[str, Any]:
    if spec is None:
        return {}
    entry: dict[str, Any] = {"table_name": spec.table_name}
    if spec.source is None or spec.source.mode not in {"incremental", "append"}:
        return entry
    merge = spec.source.mode == "incremental"
    has_expression = any(col.expression for col in spec.columns)
    entry["load"] = {
        "mode": "merge" if merge else "append",
        "source_relation": spec.source.relation,
        "keys": list(spec.primary_key) if merge else [],
        "order_by": ", ".join(e.sql() for e in spec.source.order_by),
        "order_columns": [e.column for e in spec.source.order_by],
        "model_columns": [col.name for col in spec.columns],
        "source_columns": None
        if has_expression
        else [col.source_column or col.name for col in spec.columns],
    }
    return entry


def _check_source_columns(suite: ExpectationSuite, spec: TableTransformSpec) -> ExpectationSuite:
    """Point baseline raw-stage column checks at the columns the model reads."""
    by_name = {col.name: col for col in spec.columns}
    expectations: list[Expectation] = []
    for exp in suite.expectations:
        col = by_name.get(exp.column or "")
        if (
            col is not None
            and exp.source == "baseline"
            and exp.stage == QualityStage.RAW
            and exp.expectation_type == "expect_column_to_exist"
        ):
            if col.source_column:
                if not re.fullmatch(r"[\w$]+", col.source_column) or (
                    col.source_column != col.name
                    and col.source_column.casefold() == col.name.casefold()
                ):
                    continue
                exp = replace(exp, kwargs={**exp.kwargs, "column": col.source_column})
            elif col.expression:
                continue
        expectations.append(exp)
    return replace(suite, expectations=expectations)


def compile_documents(
    documents: Sequence[Mapping[str, Any] | str | Path],
    output_dir: str | Path,
    *,
    project_name: str = "umf_pipeline",
    outputs: Sequence[str] = OUTPUTS,
) -> dict[str, Any]:
    """Compile canonical UMF 0.10.0 documents into deterministic SQL, dbt, and quality files."""
    specs, plan = parse_documents(documents)
    specs_by_node = {spec.node_id: spec for spec in specs}
    ordered_ids = plan.topological_order()

    pending_files: dict[str, str] = {}
    suites_by_node: dict[str, ExpectationSuite] = {}
    quality_owners: dict[str, TableTransformSpec] = {}

    for nid in ordered_ids:
        spec = specs_by_node.get(nid)
        if spec is None:
            continue
        pending_files[f"sql/{spec.node_id}.sql"] = emit_sql_for_spec(spec, plan, specs_by_node)
        suite = generate_baseline_suite(
            spec.document,
            module_id=spec.module_id,
            context=spec.role.value,
        )
        if spec.role == NodeRole.INGESTED:
            suite = _check_source_columns(suite, spec)
        suites_by_node[spec.node_id] = suite
        for relpath, payload in (
            (f"quality/{spec.table_name}.json", suite.to_dict()),
            (f"quality/{spec.table_name}.gx.json", export_gx_suite(suite)),
        ):
            owner = quality_owners.setdefault(relpath.casefold(), spec)
            if owner is not spec:
                msg = (
                    f"documents {owner.document_id!r} and {spec.document_id!r} both write {relpath!r} "
                    "(compared without case); change one tableName"
                )
                raise ValueError(msg)
            pending_files[relpath] = json.dumps(payload, indent=2, sort_keys=True) + "\n"

    dbt_project = emit_dbt_project(specs, plan, project_name=project_name)
    for relpath, text in dbt_project.files.items():
        pending_files[f"dbt/{relpath}"] = text

    pending_files = _select_outputs(pending_files, outputs)

    if "ldp" in outputs:
        ldp_project = emit_ldp_project(
            specs,
            plan,
            suites_by_node=suites_by_node,
            pipeline_name=project_name,
        )
        for relpath, text in ldp_project.files.items():
            pending_files[f"ldp/{relpath}"] = text

    out_root = Path(output_dir)
    _check_contained(out_root, [*pending_files, "manifest.json"])

    file_records: dict[str, dict[str, Any]] = {}
    for relpath in sorted(pending_files):
        digest, size = _write_deterministic(out_root / relpath, pending_files[relpath])
        file_records[relpath] = {"sha256": digest, "bytes": size}

    manifest: dict[str, Any] = {
        "schema_version": "0.1.0",
        "project_name": project_name,
        "topological_order": ordered_ids,
        "nodes": [
            {
                "node_id": nid,
                "role": plan.nodes[nid].role.value,
                "depends_on": sorted(plan.nodes[nid].depends_on),
                "fanout": plan.fanout(nid),
                **_spec_entry(specs_by_node.get(nid)),
            }
            for nid in ordered_ids
        ],
        "files": file_records,
    }
    manifest_text = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    _write_deterministic(out_root / "manifest.json", manifest_text)
    return manifest


__all__ = ["OUTPUTS", "compile_documents"]

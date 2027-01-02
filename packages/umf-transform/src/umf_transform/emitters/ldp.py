# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Sibling Databricks Lakeflow Declarative Pipelines (LDP) emitter.

Imports strictly inward from ``umf_transform.ir``, ``umf_transform.adapter``,
``umf_transform.emitters.sql``, and ``umf_quality`` -- never imports
``umf_transform.emitters.dbt`` or any dbt package.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any

from umf_quality.baseline import generate_baseline_suite
from umf_quality.models import Expectation, ExpectationSuite, QualityStage, Severity
from umf_transform.adapter import TableTransformSpec
from umf_transform.artifact_names import artifact_stem
from umf_transform.emitters.sql import (
    render_curated_select_sql,
    render_ingested_select_sql,
)
from umf_transform.ir import LogicalPlan, NodeRole
from umf_transform.sql_identifiers import quote_spark as q
from umf_transform.sql_identifiers import quote_spark_qualified as qq
from umf_transform.sql_identifiers import spark_string_literal, split_qualified

_IDENT_RE = re.compile(r"[^A-Za-z0-9_]+")


class OnViolation(str, Enum):
    """LDP ``ON VIOLATION`` action for a dataset constraint."""

    FAIL_UPDATE = "FAIL UPDATE"
    DROP_ROW = "DROP ROW"
    WARN = "WARN"


@dataclass(frozen=True)
class LdpExpectation:
    """One LDP inline dataset constraint."""

    name: str
    predicate: str
    on_violation: OnViolation

    def render(self) -> str:
        """Render ``CONSTRAINT <name> EXPECT (<predicate>) [ON VIOLATION <action>]``."""
        clause = f"CONSTRAINT {q(self.name, limit_bytes=False)} EXPECT ({self.predicate})"
        if self.on_violation is OnViolation.WARN:
            return clause
        return f"{clause} ON VIOLATION {self.on_violation.value}"


@dataclass(frozen=True)
class LdpProjectFiles:
    """In-memory map of relative path -> deterministic file contents."""

    files: dict[str, str]


def _sanitize_ident(raw: str) -> str:
    cleaned = _IDENT_RE.sub("_", raw).strip("_")
    return cleaned or "col"


def _comment_text(text: str) -> str:
    return text.replace("\r", "\\r").replace("\n", "\\n")


def _sql_literal(value: Any) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    return spark_string_literal(str(value))


def _normalize_error_action(action: OnViolation | str) -> OnViolation:
    if isinstance(action, OnViolation):
        return action
    normalized = str(action).strip().upper().replace("_", " ")
    return OnViolation(normalized)


def _map_severity(severity: Severity | str, *, error_action: OnViolation) -> OnViolation:
    sev = severity.value if isinstance(severity, Severity) else str(severity).lower()
    if sev in {"critical", "error"}:
        return error_action
    return OnViolation.WARN


def _between_predicate(col: str, kwargs: Mapping[str, Any]) -> str | None:
    min_val = kwargs.get("min_value")
    max_val = kwargs.get("max_value")
    strict_min = bool(kwargs.get("strict_min", False))
    strict_max = bool(kwargs.get("strict_max", False))
    parts: list[str] = []
    if min_val is not None:
        op = ">" if strict_min else ">="
        parts.append(f"{col} {op} {_sql_literal(min_val)}")
    if max_val is not None:
        op = "<" if strict_max else "<="
        parts.append(f"{col} {op} {_sql_literal(max_val)}")
    if not parts:
        return None
    joined = " AND ".join(parts)
    return f"{col} IS NULL OR ({joined})"


def _build_predicate(
    etype: str,
    col: str,
    kwargs: Mapping[str, Any],
) -> tuple[str, str] | None:
    safe_col = _sanitize_ident(col)
    col = q(col)
    result: tuple[str, str] | None = None
    if etype == "expect_column_values_to_not_be_null":
        result = (f"not_null_{safe_col}", f"{col} IS NOT NULL")
    elif etype == "expect_column_values_to_be_in_set":
        values = kwargs.get("value_set") or []
        if values:
            in_list = ", ".join(_sql_literal(v) for v in values)
            result = (f"in_set_{safe_col}", f"{col} IS NULL OR {col} IN ({in_list})")
    elif etype == "expect_column_values_to_be_between":
        pred = _between_predicate(col, kwargs)
        if pred is not None:
            result = (f"between_{safe_col}", pred)
    elif etype == "expect_column_values_to_match_regex":
        regex = kwargs.get("regex")
        if isinstance(regex, str) and regex:
            pattern = spark_string_literal(regex)
            result = (f"regex_{safe_col}", f"{col} IS NULL OR {col} RLIKE {pattern}")
    return result


def expectation_to_ldp(
    expectation: Expectation,
    *,
    error_action: OnViolation | str = OnViolation.FAIL_UPDATE,
) -> LdpExpectation | None:
    """Translate a supported :class:`Expectation` into an :class:`LdpExpectation`."""
    col = expectation.kwargs.get("column")
    if not isinstance(col, str) or not col:
        return None
    built = _build_predicate(expectation.expectation_type, col, expectation.kwargs)
    if built is None:
        return None
    name, predicate = built
    action = _map_severity(expectation.severity, error_action=_normalize_error_action(error_action))
    return LdpExpectation(name=name, predicate=predicate, on_violation=action)


def derive_ldp_constraints(
    expectations: Sequence[Expectation],
    *,
    error_action: OnViolation | str = OnViolation.FAIL_UPDATE,
) -> list[LdpExpectation]:
    """Convert a sequence of expectations into uniquely named LDP constraints."""
    resolved_err = _normalize_error_action(error_action)
    out: list[LdpExpectation] = []
    seen_pairs: set[tuple[str, str]] = set()
    used_names: dict[str, int] = {}

    for exp in expectations:
        item = expectation_to_ldp(exp, error_action=resolved_err)
        if item is None:
            continue
        pair = (item.name, item.predicate)
        if pair in seen_pairs:
            continue
        seen_pairs.add(pair)
        count = used_names.get(item.name, 0) + 1
        used_names[item.name] = count
        final_name = item.name if count == 1 else f"{item.name}_{count}"
        out.append(
            LdpExpectation(
                name=final_name,
                predicate=item.predicate,
                on_violation=item.on_violation,
            )
        )
    return out


def _expectations_for_spec(
    spec: TableTransformSpec,
    suites_by_node: Mapping[str, ExpectationSuite] | None,
) -> list[Expectation]:
    suite = None
    if suites_by_node is not None:
        suite = suites_by_node.get(spec.node_id) or suites_by_node.get(spec.table_name)
    if suite is None:
        suite = generate_baseline_suite(
            spec.document,
            module_id=spec.module_id,
            context=spec.role.value,
        )
    if spec.role == NodeRole.INGESTED:
        return suite.for_stage(QualityStage.INGESTED)

    combined = suite.for_stage(QualityStage.CURATED) + suite.for_stage(QualityStage.INGESTED)
    seen: set[tuple[str, str, str]] = set()
    unique: list[Expectation] = []
    for exp in combined:
        key = (exp.expectation_type, exp.stage.value, json.dumps(exp.kwargs, sort_keys=True))
        if key not in seen:
            seen.add(key)
            unique.append(exp)
    return unique


def _render_dataset_sql(
    spec: TableTransformSpec,
    constraints: Sequence[LdpExpectation],
    by_node: Mapping[str, TableTransformSpec],
    by_table: Mapping[str, TableTransformSpec],
) -> tuple[str, str]:
    external_relations = {
        s.source.relation for s in by_node.values() if s.source is not None and s.source.external
    }
    if spec.role == NodeRole.INGESTED:
        from_rel = spec.source.relation if spec.source is not None else f"raw_{spec.table_name}"
        dataset_kind = "MATERIALIZED VIEW"
        is_external = spec.source is not None and spec.source.external
        if from_rel == f"raw_{spec.table_name}" or from_rel in by_node:
            select_sql = render_ingested_select_sql(spec, from_relation=f"LIVE.{q(from_rel)}")
        elif is_external or len(split_qualified(from_rel)) > 1:
            select_sql = render_ingested_select_sql(spec, from_relation=qq(from_rel))
        else:
            select_sql = render_ingested_select_sql(spec, from_relation=f"LIVE.{qq(from_rel)}")
    else:
        dataset_kind = (
            "STREAMING TABLE" if spec.materialization == "streaming_table" else "MATERIALIZED VIEW"
        )

        def resolve_live(dep: str) -> str:
            if dep not in by_node and dep not in by_table and dep in external_relations:
                return qq(dep)
            if dep in by_node:
                return f"LIVE.{q(dep)}"
            if dep in by_table:
                return f"LIVE.{q(by_table[dep].node_id)}"
            return f"LIVE.{qq(dep)}"

        select_sql = render_curated_select_sql(spec, relation_resolver=resolve_live)

    lines = [
        f"-- Dataset: {_comment_text(spec.node_id)}",
        f"-- Role: {spec.role.value}",
        f"CREATE OR REFRESH {dataset_kind} {q(spec.node_id)}",
    ]
    if constraints:
        lines.append("(")
        lines.append(",\n".join(f"  {c.render()}" for c in constraints))
        lines.append(")")
    lines.append("AS")
    lines.append(f"{select_sql};")
    mat_slug = "streaming_table" if dataset_kind == "STREAMING TABLE" else "materialized_view"
    return "\n".join(lines) + "\n", mat_slug


def emit_ldp_project(
    specs: Sequence[TableTransformSpec],
    plan: LogicalPlan,
    *,
    suites_by_node: Mapping[str, ExpectationSuite] | None = None,
    pipeline_name: str = "umf_pipeline",
    catalog: str = "main",
    schema: str = "default",
    error_action: OnViolation | str = OnViolation.FAIL_UPDATE,
) -> LdpProjectFiles:
    """Emit a deterministic Databricks LDP project; tables with ingestion mode merge are refused."""
    merge_tables = sorted(
        spec.table_name
        for spec in specs
        if spec.source is not None and spec.source.mode == "incremental"
    )
    if merge_tables:
        msg = (
            "Databricks pipeline output (ldp) does not support ingestion mode merge, used by "
            f"table(s) {', '.join(merge_tables)}; choose the outputs without ldp, "
            "for example sql, dbt and quality"
        )
        raise ValueError(msg)
    by_node = {spec.node_id: spec for spec in specs}
    by_table = {spec.table_name: spec for spec in specs}
    ordered_specs = [by_node[nid] for nid in plan.topological_order() if nid in by_node]

    files: dict[str, str] = {}
    dataset_entries: list[dict[str, Any]] = []
    libraries: list[dict[str, Any]] = []

    for spec in ordered_specs:
        exps = _expectations_for_spec(spec, suites_by_node)
        constraints = derive_ldp_constraints(exps, error_action=error_action)
        sql_path = f"sql/{artifact_stem(spec.node_id)}.sql"
        sql_text, mat_slug = _render_dataset_sql(spec, constraints, by_node, by_table)
        files[sql_path] = sql_text
        libraries.append({"file": {"path": sql_path}})
        dataset_entries.append({
            "node_id": spec.node_id,
            "table_name": spec.table_name,
            "role": spec.role.value,
            "materialization": mat_slug,
            "depends_on": sorted(plan.nodes[spec.node_id].depends_on),
            "constraints": [c.name for c in constraints],
        })

    manifest = {
        "pipeline_name": pipeline_name,
        "catalog": catalog,
        "schema": schema,
        "target": schema,
        "serverless": True,
        "libraries": libraries,
        "datasets": dataset_entries,
    }
    files["pipeline.json"] = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    return LdpProjectFiles(files=dict(sorted(files.items())))


__all__ = [
    "LdpExpectation",
    "LdpProjectFiles",
    "OnViolation",
    "derive_ldp_constraints",
    "emit_ldp_project",
    "expectation_to_ldp",
]

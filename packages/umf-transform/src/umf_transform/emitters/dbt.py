"""Sibling dbt emitter consuming core IR, schema_facts, and SQL projections.

Imports strictly inward from ``ir``, ``schema_facts``, ``adapter``, and
``emitters.sql`` -- core modules never import dbt or this emitter.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import yaml

from umf_transform.adapter import TableTransformSpec
from umf_transform.emitters.sql import (
    render_curated_select_sql,
    render_ingested_select_sql,
)
from umf_transform.ir import LogicalPlan, NodeRole
from umf_transform.schema_facts import (
    ColumnContract,
    ColumnTest,
    column_contracts,
    column_tests,
    primary_key_columns,
)
from umf_transform.sql_identifiers import (
    check_identifier,
    quote_spark,
    quote_spark_qualified,
    split_qualified,
)

_PLAIN_YAML = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_ .-]*")


@dataclass(frozen=True)
class DbtProjectFiles:
    """In-memory map of relative path -> deterministic file contents."""

    files: dict[str, str]


def _yaml_scalar(value: object) -> str:
    """Render a scalar preserving JSON/UMF native types for dbt YAML."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    text = str(value)
    escaped = text.replace("\\", "\\\\").replace('"', '\\"')
    escaped = escaped.replace("\n", "\\n").replace("\r", "\\r")
    return f'"{escaped}"'


def _jinja_literal(text: str) -> str:
    escaped = text.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _yaml_name(name: str) -> str:
    """Render a name as a YAML scalar that reads back as exactly *name*."""
    check_identifier(name)
    if name == name.strip() and yaml.safe_load(name) == name and _PLAIN_YAML.fullmatch(name):
        return name
    return _yaml_scalar(name)


def _render_column_tests(tests: list[ColumnTest]) -> list[str]:
    if not tests:
        return []
    lines = ["        data_tests:"]
    for test in tests:
        if test.kind == "relationship":
            lines.extend([
                "          - relationships:",
                "              arguments:",
                f"                to: ref({_jinja_literal(test.to_model)})",
                f"                field: {_yaml_scalar(quote_spark(test.to_field))}",
            ])
        elif test.kind == "accepted_values" and test.values is not None:
            rendered = "[" + ", ".join(_yaml_scalar(v) for v in test.values) + "]"
            lines.extend([
                "          - accepted_values:",
                "              arguments:",
                f"                values: {rendered}",
            ])
        elif test.kind == "unique":
            lines.append("          - unique")
    return lines


def _render_dbt_project_yml(project_name: str, profile_name: str) -> str:
    payload = {
        "name": project_name,
        "version": "0.1.0",
        "config-version": 2,
        "profile": profile_name,
        "model-paths": ["models"],
        "models": {
            project_name: {
                "+materialized": "table",
            }
        },
    }
    return yaml.safe_dump(payload, sort_keys=False)


_DBT_SAFE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _dbt_safe_name(text: str) -> str:
    """Map *text* to a name of letters, digits and underscores; other characters are hex-escaped."""
    return "".join(
        c if c.isascii() and (c.isalnum() or c == "_") else f"_x{ord(c):x}_" for c in text
    )


@dataclass(frozen=True)
class _SourceAddress:
    group: str
    table: str
    database: str | None
    schema: str | None
    identifier: str | None


def _source_address(relation: str) -> _SourceAddress:
    """Where dbt finds *relation*: a source group per database and schema, a table per identifier."""
    parts = split_qualified(relation)
    if parts == [relation]:
        return _SourceAddress("raw", relation, None, None, None)
    *namespace, identifier = parts
    schema = namespace[-1] if namespace else None
    database = namespace[-2] if len(namespace) > 1 else None
    group = "__".join(["raw", *(_dbt_safe_name(part) for part in namespace)])
    return _SourceAddress(group, _dbt_safe_name(identifier), database, schema, identifier)


def _render_sources_yml(plan: LogicalPlan) -> str:
    source_nodes = sorted(
        node.node_id for node in plan.nodes.values() if node.role == NodeRole.SOURCE
    )
    groups: dict[str, dict[str, object]] = {}
    for relation in source_nodes:
        address = _source_address(relation)
        group = groups.setdefault(address.group, {"name": address.group})
        if address.database is not None:
            group["database"] = address.database
        if address.schema is not None:
            group["schema"] = address.schema
        group_quoting = {
            key: True
            for key, value in (("database", address.database), ("schema", address.schema))
            if value is not None and not _DBT_SAFE.fullmatch(value)
        }
        if group_quoting:
            group["quoting"] = group_quoting
        table: dict[str, object] = {"name": address.table}
        if address.identifier is not None:
            table["identifier"] = address.identifier
            if not _DBT_SAFE.fullmatch(address.identifier):
                table["quoting"] = {"identifier": True}
        tables = group.setdefault("tables", [])
        assert isinstance(tables, list)
        if table not in tables:
            tables.append(table)
    if not groups:
        groups["raw"] = {"name": "raw", "tables": []}
    payload = {"version": 2, "sources": list(groups.values())}
    return yaml.safe_dump(payload, sort_keys=False)


def _render_schema_yml(
    ordered_specs: Sequence[TableTransformSpec],
    by_table: Mapping[str, TableTransformSpec],
) -> str:
    def resolve_target(logical_table: str) -> str | None:
        target = by_table.get(logical_table)
        return target.node_id if target is not None else None

    lines = ["version: 2", "models:"]
    for spec in ordered_specs:
        lines.append(f"  - name: {spec.node_id}")
        lines.append(f'    description: "UMF {spec.role.value} model for {spec.table_name}"')
        contracts: list[ColumnContract] = column_contracts(
            spec.document, module_id=spec.module_id, context=spec.role.value
        )
        tests_by_col: dict[str, list[ColumnTest]] = {}
        for test in column_tests(spec.document, resolve_target, module_id=spec.module_id):
            tests_by_col.setdefault(test.column, []).append(test)
        pk_columns = primary_key_columns(spec.document, module_id=spec.module_id)

        if not contracts:
            continue
        lines.append("    columns:")
        for contract in contracts:
            lines.append(f"      - name: {_yaml_name(contract.name)}")
            lines.append("        quote: true")
            col_tests = tests_by_col.get(contract.name, [])
            not_null = contract.not_null or contract.name in pk_columns
            if not_null or col_tests:
                test_lines = _render_column_tests(col_tests)
                if not_null and not test_lines:
                    lines.extend(["        data_tests:", "          - not_null"])
                elif not_null:
                    lines.append("        data_tests:")
                    lines.append("          - not_null")
                    lines.extend(test_lines[1:])
                else:
                    lines.extend(test_lines)
    return "\n".join(lines) + "\n"


def _render_model_sql(
    spec: TableTransformSpec,
    plan: LogicalPlan,
    by_table: Mapping[str, TableTransformSpec],
    by_node: Mapping[str, TableTransformSpec],
) -> str:
    node = plan.nodes[spec.node_id]
    mat = (
        "view"
        if spec.role == NodeRole.GOLD
        and not node.expensive
        and plan.fanout(spec.node_id) == 0
        and spec.materialization == "table"
        else spec.materialization
    )
    config_header = f"{{{{ config(materialized='{mat}') }}}}\n\n"
    if spec.role == NodeRole.INGESTED and spec.source is not None:
        address = _source_address(spec.source.relation)
        source_ref = (
            f"{{{{ source({_jinja_literal(address.group)}, {_jinja_literal(address.table)}) }}}}"
        )
        return config_header + render_ingested_select_sql(spec, from_relation=source_ref) + "\n"

    def resolve_ref(dep: str) -> str:
        if dep in by_node:
            return f"{{{{ ref({_jinja_literal(dep)}) }}}}"
        if dep in by_table:
            return f"{{{{ ref({_jinja_literal(by_table[dep].node_id)}) }}}}"
        return quote_spark_qualified(dep)

    return config_header + render_curated_select_sql(spec, relation_resolver=resolve_ref) + "\n"


def emit_dbt_project(
    specs: Sequence[TableTransformSpec],
    plan: LogicalPlan,
    *,
    project_name: str = "umf_pipeline",
    profile_name: str = "umf_default",
) -> DbtProjectFiles:
    """Emit a deterministic dbt project from validated specs and logical plan."""
    by_node = {spec.node_id: spec for spec in specs}
    by_table = {spec.table_name: spec for spec in specs}
    ordered_specs = [by_node[nid] for nid in plan.topological_order() if nid in by_node]

    files: dict[str, str] = {
        "dbt_project.yml": _render_dbt_project_yml(project_name, profile_name),
        "models/sources.yml": _render_sources_yml(plan),
        "models/schema.yml": _render_schema_yml(ordered_specs, by_table),
    }
    for spec in ordered_specs:
        files[f"models/{spec.node_id}.sql"] = _render_model_sql(spec, plan, by_table, by_node)
    return DbtProjectFiles(files=dict(sorted(files.items())))


__all__ = ["DbtProjectFiles", "emit_dbt_project"]

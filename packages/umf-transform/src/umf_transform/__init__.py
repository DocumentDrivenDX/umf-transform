"""Target-agnostic medallion pipeline IR, canonical UMF 0.10.0 adapter, emitters, and backbone."""

from umf_transform.adapter import (
    ColumnTransform,
    JoinSpec,
    SourceSpec,
    SurvivorshipRule,
    SurvivorshipSpec,
    TableTransformSpec,
    build_logical_plan,
    parse_documents,
    parse_transform_document,
)
from umf_transform.backbone import (
    BackboneRunResult,
    StageExecutionReport,
    run_committed_artifacts,
    verify_manifest_digests,
)
from umf_transform.compile import compile_documents
from umf_transform.ir import LogicalEdge, LogicalPlan, NodeRole, PlanNode
from umf_transform.legacy_tablespec import convert_legacy_tablespec
from umf_transform.sample_data import generate_sample_rows
from umf_transform.schema_facts import (
    ColumnContract,
    ColumnTest,
    ResolveTarget,
    accepted_values_tests,
    column_contracts,
    column_tests,
    relationship_tests,
)
from umf_transform.sql_runtime import (
    DuckDbEngine,
    SqlEngine,
    adapt_sql_for_duckdb,
    split_sql_statements,
)

__all__ = [
    "BackboneRunResult",
    "ColumnContract",
    "ColumnTest",
    "ColumnTransform",
    "DuckDbEngine",
    "JoinSpec",
    "LogicalEdge",
    "LogicalPlan",
    "NodeRole",
    "PlanNode",
    "ResolveTarget",
    "SourceSpec",
    "SqlEngine",
    "StageExecutionReport",
    "SurvivorshipRule",
    "SurvivorshipSpec",
    "TableTransformSpec",
    "accepted_values_tests",
    "adapt_sql_for_duckdb",
    "build_logical_plan",
    "column_contracts",
    "column_tests",
    "compile_documents",
    "convert_legacy_tablespec",
    "generate_sample_rows",
    "parse_documents",
    "parse_transform_document",
    "relationship_tests",
    "run_committed_artifacts",
    "split_sql_statements",
    "verify_manifest_digests",
]

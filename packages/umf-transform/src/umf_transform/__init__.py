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
from umf_transform.bootstrap import (
    bootstrap_from_duckdb,
    bootstrap_from_rows,
    bootstrap_from_spark_df,
)
from umf_transform.compile import compile_documents
from umf_transform.conformance import (
    ConformanceMismatch,
    ConformanceReport,
    SparkSqlEngine,
    canonicalize_rows,
    compare_engine_outputs,
    run_conformance_suite,
)
from umf_transform.excel import export_umf_to_workbook, import_workbook_to_umf
from umf_transform.ingestion import (
    DelimitedSourceSpec,
    JdbcSourceSpec,
    JsonProjection,
    JsonSourceSpec,
    ParquetSourceSpec,
    SecretReference,
    emit_source_read_plan,
    parse_ingestion_source,
)
from umf_transform.ir import LogicalEdge, LogicalPlan, NodeRole, PlanNode
from umf_transform.legacy_tablespec import (
    convert_legacy_tablespec,
    convert_legacy_tablespec_with_report,
)
from umf_transform.sample_data import generate_sample_rows
from umf_transform.schema_facts import (
    ColumnContract,
    ColumnTest,
    ResolveTarget,
    accepted_values_tests,
    column_contracts,
    column_tests,
    primary_key_columns,
    relationship_tests,
    unique_key_tests,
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
    "ConformanceMismatch",
    "ConformanceReport",
    "DelimitedSourceSpec",
    "DuckDbEngine",
    "JdbcSourceSpec",
    "JoinSpec",
    "JsonProjection",
    "JsonSourceSpec",
    "LogicalEdge",
    "LogicalPlan",
    "NodeRole",
    "ParquetSourceSpec",
    "PlanNode",
    "ResolveTarget",
    "SecretReference",
    "SourceSpec",
    "SparkSqlEngine",
    "SqlEngine",
    "StageExecutionReport",
    "SurvivorshipRule",
    "SurvivorshipSpec",
    "TableTransformSpec",
    "accepted_values_tests",
    "adapt_sql_for_duckdb",
    "bootstrap_from_duckdb",
    "bootstrap_from_rows",
    "bootstrap_from_spark_df",
    "build_logical_plan",
    "canonicalize_rows",
    "column_contracts",
    "column_tests",
    "compare_engine_outputs",
    "compile_documents",
    "convert_legacy_tablespec",
    "convert_legacy_tablespec_with_report",
    "emit_source_read_plan",
    "export_umf_to_workbook",
    "generate_sample_rows",
    "import_workbook_to_umf",
    "parse_documents",
    "parse_ingestion_source",
    "parse_transform_document",
    "relationship_tests",
    "run_committed_artifacts",
    "run_conformance_suite",
    "split_sql_statements",
    "primary_key_columns",
    "unique_key_tests",
    "verify_manifest_digests",
]

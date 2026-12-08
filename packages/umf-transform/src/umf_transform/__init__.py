"""Target-agnostic medallion pipeline IR, canonical UMF 0.10.0 adapter, and emitters."""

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
from umf_transform.compile import compile_documents
from umf_transform.ir import LogicalEdge, LogicalPlan, NodeRole, PlanNode
from umf_transform.schema_facts import (
    ColumnContract,
    ColumnTest,
    ResolveTarget,
    accepted_values_tests,
    column_contracts,
    column_tests,
    relationship_tests,
)

__all__ = [
    "ColumnContract",
    "ColumnTest",
    "ColumnTransform",
    "JoinSpec",
    "LogicalEdge",
    "LogicalPlan",
    "NodeRole",
    "PlanNode",
    "ResolveTarget",
    "SourceSpec",
    "SurvivorshipRule",
    "SurvivorshipSpec",
    "TableTransformSpec",
    "accepted_values_tests",
    "build_logical_plan",
    "column_contracts",
    "column_tests",
    "compile_documents",
    "parse_documents",
    "parse_transform_document",
    "relationship_tests",
]

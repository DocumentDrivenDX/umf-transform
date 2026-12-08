"""Core data models for declarative data quality and profiling."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class QualityStage(str, Enum):
    """Pipeline stage at which an expectation applies."""

    RAW = "raw"
    INGESTED = "ingested"
    CURATED = "curated"
    ANY = "any"


class Severity(str, Enum):
    """Severity level of an expectation outcome."""

    CRITICAL = "critical"
    ERROR = "error"
    WARNING = "warning"
    INFO = "info"


@dataclass(frozen=True)
class Expectation:
    """One declarative data quality expectation."""

    expectation_type: str
    kwargs: dict[str, Any] = field(default_factory=dict)
    stage: QualityStage = QualityStage.INGESTED
    severity: Severity = Severity.ERROR
    description: str | None = None
    source: str = "baseline"

    @property
    def column(self) -> str | None:
        """Target column name if this is a column-scoped expectation."""
        col = self.kwargs.get("column")
        return str(col) if col is not None else None

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a deterministic JSON-compatible mapping."""
        payload: dict[str, Any] = {
            "type": self.expectation_type,
            "stage": self.stage.value,
            "severity": self.severity.value,
            "source": self.source,
            "kwargs": dict(sorted(self.kwargs.items())),
        }
        if self.description is not None:
            payload["description"] = self.description
        return payload


@dataclass
class ExpectationSuite:
    """Ordered collection of expectations for one UMF record or table."""

    name: str
    document_id: str
    record_name: str
    expectations: list[Expectation] = field(default_factory=list)
    context: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def for_stage(self, stage: QualityStage | str) -> list[Expectation]:
        """Return expectations applicable to *stage* (including ``any``)."""
        target = QualityStage(stage) if not isinstance(stage, QualityStage) else stage
        if target == QualityStage.ANY:
            return list(self.expectations)
        return [exp for exp in self.expectations if exp.stage in (target, QualityStage.ANY)]

    def to_dict(self) -> dict[str, Any]:
        """Serialize suite deterministically."""
        return {
            "name": self.name,
            "document_id": self.document_id,
            "record_name": self.record_name,
            "context": self.context,
            "metadata": dict(sorted(self.metadata.items())),
            "expectations": [exp.to_dict() for exp in self.expectations],
        }


@dataclass(frozen=True)
class ExpectationResult:
    """Evaluation result for one expectation."""

    expectation: Expectation
    success: bool
    evaluated_count: int = 0
    unexpected_count: int = 0
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize result deterministically."""
        return {
            "expectation": self.expectation.to_dict(),
            "success": self.success,
            "evaluated_count": self.evaluated_count,
            "unexpected_count": self.unexpected_count,
            "details": dict(sorted(self.details.items())),
        }


@dataclass
class SuiteResult:
    """Aggregate evaluation outcome for an :class:`ExpectationSuite`."""

    suite_name: str
    stage: QualityStage
    results: list[ExpectationResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        """True when all blocking (``error`` / ``critical``) expectations succeeded."""
        return all(
            r.success or r.expectation.severity not in (Severity.ERROR, Severity.CRITICAL)
            for r in self.results
        )

    def failed_results(self) -> list[ExpectationResult]:
        """Return every expectation result whose ``success`` is False."""
        return [r for r in self.results if not r.success]

    def summary(self) -> dict[str, Any]:
        """Return concise pass/fail counts."""
        total = len(self.results)
        failed = len(self.failed_results())
        return {
            "suite_name": self.suite_name,
            "stage": self.stage.value,
            "passed": self.passed,
            "total": total,
            "succeeded": total - failed,
            "failed": failed,
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize full suite result deterministically."""
        return {
            **self.summary(),
            "results": [r.to_dict() for r in self.results],
        }


@dataclass(frozen=True)
class ColumnProfile:
    """Basic statistical profile for a single column."""

    name: str
    row_count: int
    null_count: int
    non_null_count: int
    distinct_count: int
    min_value: Any = None
    max_value: Any = None
    sample_values: tuple[Any, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize column profile deterministically."""
        return {
            "name": self.name,
            "row_count": self.row_count,
            "null_count": self.null_count,
            "non_null_count": self.non_null_count,
            "distinct_count": self.distinct_count,
            "min_value": self.min_value,
            "max_value": self.max_value,
            "sample_values": list(self.sample_values),
        }


@dataclass
class TableProfile:
    """Row-level profile across all observed columns of a table."""

    table_name: str
    row_count: int
    columns: dict[str, ColumnProfile] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize table profile deterministically."""
        return {
            "table_name": self.table_name,
            "row_count": self.row_count,
            "columns": {k: self.columns[k].to_dict() for k in sorted(self.columns)},
        }


__all__ = [
    "ColumnProfile",
    "Expectation",
    "ExpectationResult",
    "ExpectationSuite",
    "QualityStage",
    "Severity",
    "SuiteResult",
    "TableProfile",
]

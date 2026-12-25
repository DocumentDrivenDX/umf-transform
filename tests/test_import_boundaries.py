"""Layering of runtime modules and the optional Spark extra.

Core modules (ir, schema_facts) and backbone/sql_runtime are covered by
test_ir_and_facts.py and test_backbone_duckdb.py, so they are omitted here.
"""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = {
    "umf_transform": REPO_ROOT / "packages/umf-transform/src/umf_transform",
    "umf_quality": REPO_ROOT / "packages/umf-quality/src/umf_quality",
}

RUNTIME_FORBIDDEN = (
    "umf_transform.adapter",
    "umf_transform.emitters",
    "umf_transform.compile",
)

LAYERING: dict[str, tuple[str, ...]] = {
    "umf_transform.incremental": RUNTIME_FORBIDDEN,
    "umf_transform.provenance": RUNTIME_FORBIDDEN,
    "umf_transform.conformance": RUNTIME_FORBIDDEN,
    "umf_transform.ingestion": RUNTIME_FORBIDDEN,
    "umf_transform.bootstrap": RUNTIME_FORBIDDEN,
    "umf_quality.*": ("umf_transform",),
}


def _module_files(module: str) -> list[Path]:
    package, _, leaf = module.partition(".")
    if leaf == "*":
        return sorted(SRC[package].rglob("*.py"))
    return [SRC[package] / f"{leaf}.py"]


def _package_of(path: Path) -> str:
    package, root = next((p, r) for p, r in SRC.items() if r in path.parents or r == path.parent)
    parts = path.relative_to(root).with_suffix("").parts
    return ".".join((package, *parts[:-1]))


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    package = _package_of(path)
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                anchor = package.split(".")[: len(package.split(".")) - (node.level - 1)]
                base = ".".join([*anchor, base] if base else anchor)
            found.add(base)
            found.update(f"{base}.{alias.name}" for alias in node.names)
    return found


def _violates(imported: str, forbidden: str) -> bool:
    return imported == forbidden or imported.startswith(f"{forbidden}.")


@pytest.mark.parametrize("module", sorted(LAYERING))
def test_module_respects_layering(module: str) -> None:
    for path in _module_files(module):
        imported = _imported_modules(path)
        bad = sorted(i for i in imported for f in LAYERING[module] if _violates(i, f))
        assert not bad, f"{path.name} imports forbidden modules {bad}"


_NO_PYSPARK_PRELUDE = "import sys; sys.modules['pyspark'] = None\n"


def _run_isolated(body: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-I", "-c", _NO_PYSPARK_PRELUDE + body],
        capture_output=True,
        text=True,
        check=False,
    )


def test_quality_executor_runs_without_pyspark() -> None:
    result = _run_isolated(
        "import umf_quality\n"
        "from umf_quality import TabularQualityExecutor\n"
        "from umf_quality import Expectation, ExpectationSuite\n"
        "suite = ExpectationSuite(name='orders', document_id='d', record_name='orders', "
        "expectations=[Expectation('expect_column_values_to_not_be_null', "
        "{'column': 'order_id'})])\n"
        "res = TabularQualityExecutor().evaluate(suite, [{'order_id': 'ORD-1'}])\n"
        "assert res.passed\n"
    )
    assert result.returncode == 0, result.stderr


def test_transform_imports_without_pyspark() -> None:
    result = _run_isolated("import umf_transform\n")
    assert result.returncode == 0, result.stderr

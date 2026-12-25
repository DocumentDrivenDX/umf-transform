"""Layering of runtime modules and the optional Spark extra.

Every module under umf_transform is walked at test time. Only the modules in
LAYER_EXEMPT may import adapter, emitters or compile; all others are forbidden
from doing so, so new modules are covered by default. Core modules (ir,
schema_facts) additionally forbid any dbt package. Imports are collected from
the AST with relative imports resolved. importlib.import_module calls are not
checked; they are used only to load pyspark lazily.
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

LAYER_EXEMPT = frozenset({
    "umf_transform",
    "umf_transform.adapter",
    "umf_transform.compile",
    "umf_transform.cli",
    "umf_transform.excel_review",
})
LAYER_EXEMPT_PACKAGES = ("umf_transform.emitters",)
CORE_FORBIDDEN = ("umf_transform.emitters", "dbt")
CORE_MODULES = frozenset({"umf_transform.ir", "umf_transform.schema_facts"})


def _dotted(path: Path, package: str) -> str:
    parts = path.relative_to(SRC[package]).with_suffix("").parts
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join((package, *parts))


def _forbidden_for(module: str) -> tuple[str, ...]:
    if module.startswith("umf_quality"):
        return ("umf_transform",)
    if module in CORE_MODULES:
        return CORE_FORBIDDEN
    exempt = module in LAYER_EXEMPT or any(
        module == pkg or module.startswith(f"{pkg}.") for pkg in LAYER_EXEMPT_PACKAGES
    )
    return () if exempt else RUNTIME_FORBIDDEN


def _all_modules() -> list[tuple[str, Path]]:
    return [
        (_dotted(path, package), path)
        for package in SRC
        for path in sorted(SRC[package].rglob("*.py"))
    ]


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


@pytest.mark.parametrize(("module", "path"), _all_modules(), ids=lambda v: str(v))
def test_module_respects_layering(module: str, path: Path) -> None:
    imported = _imported_modules(path)
    bad = sorted(i for i in imported for f in _forbidden_for(module) if _violates(i, f))
    assert not bad, f"{module} imports forbidden modules {bad}"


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

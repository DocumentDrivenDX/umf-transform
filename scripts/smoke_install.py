# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Install built wheels into an isolated venv and run a cleanroom smoke check.

Usage:
    python scripts/smoke_install.py [--dist-dir DIST_DIR]
"""

from __future__ import annotations

import argparse
import importlib.util
import os
import shutil
import subprocess
import sys
import tempfile
import venv
from pathlib import Path

_SMOKE_PYTHON = """
from __future__ import annotations

import pathlib
import tempfile

import umf_quality
import umf_transform
from umf_quality import generate_baseline_suite
from umf_transform.backbone import verify_manifest_digests
from umf_transform.compile import compile_documents

doc = {
    "umf": "0.10.0",
    "id": "commerce.shipments",
    "vocabularies": {
        "umf.transform": {"version": "0.1.0"},
        "umf.quality": {"version": "0.1.0"},
    },
    "modules": [
        {
            "id": "shipments",
            "namespace": "commerce.shipments",
            "extensions": {
                "umf.transform": {
                    "stage": "ingested",
                    "output": {"tableName": "shipments"},
                    "source": {"kind": "delimited", "relation": "raw_shipments"},
                    "ingestion": {"mode": "overwrite"},
                }
            },
            "elements": [
                {
                    "id": "shipment_id",
                    "name": "shipment_id",
                    "kind": "field",
                    "scalarType": "string",
                    "nullability": "required",
                    "extensions": {},
                },
                {
                    "id": "carrier_code",
                    "name": "carrier_code",
                    "kind": "field",
                    "scalarType": "string",
                    "nullability": "required",
                    "allowedValues": [
                        {"string": "ground"},
                        {"string": "express"},
                    ],
                    "extensions": {},
                },
                {
                    "id": "Shipment",
                    "name": "Shipment",
                    "kind": "record",
                    "members": [
                        {"module": "shipments", "element": "shipment_id"},
                        {"module": "shipments", "element": "carrier_code"},
                    ],
                    "keys": [
                        {
                            "id": "pk_shipment",
                            "name": "pk_shipment",
                            "primary": True,
                            "fields": [{"module": "shipments", "element": "shipment_id"}],
                        }
                    ],
                    "extensions": {},
                },
            ],
        }
    ],
}

suite = generate_baseline_suite(doc, context="ingested")
assert len(suite.expectations) > 0, "expected generated baseline expectations"

with tempfile.TemporaryDirectory() as out_tmp:
    out_dir = pathlib.Path(out_tmp) / "compiled"
    compiled = compile_documents([doc], out_dir, project_name="smoke_commerce")
    verified = verify_manifest_digests(out_dir)
    assert verified["files"] == compiled["files"]
    assert "sql/ingested_shipments.sql" in verified["files"]
    assert "quality/shipments.json" in verified["files"]

print(
    f"smoke OK: umf_quality={umf_quality.__file__} umf_transform={umf_transform.__file__}"
)
"""


def _venv_executable(venv_dir: Path, name: str) -> Path:
    scripts_dir = venv_dir / ("Scripts" if os.name == "nt" else "bin")
    suffix = ".exe" if os.name == "nt" else ""
    return scripts_dir / f"{name}{suffix}"


def _build_wheels(repo_root: Path, dist_dir: Path) -> None:
    packages = (
        repo_root / "packages/umf-quality",
        repo_root / "packages/umf-transform",
    )
    has_build = importlib.util.find_spec("build") is not None
    uv_bin = shutil.which("uv")
    for pkg in packages:
        if has_build:
            cmd = [sys.executable, "-m", "build", "--wheel", "--outdir", str(dist_dir), str(pkg)]
        elif uv_bin is not None:
            cmd = [uv_bin, "build", "--wheel", "--out-dir", str(dist_dir), str(pkg)]
        else:
            msg = "neither 'build' module nor 'uv' CLI found; pass --dist-dir with built wheels"
            raise SystemExit(msg)
        subprocess.run(cmd, cwd=repo_root, check=True)


def _find_wheels(dist_dir: Path) -> tuple[Path, Path]:
    quality_wheels = sorted(dist_dir.glob("umf_quality-*.whl"))
    transform_wheels = sorted(dist_dir.glob("umf_transform-*.whl"))
    if not quality_wheels or not transform_wheels:
        msg = f"missing umf_quality/umf_transform wheels in {dist_dir}"
        raise SystemExit(msg)
    return quality_wheels[-1], transform_wheels[-1]


def _run_smoke(dist_dir: Path, work_dir: Path) -> None:
    quality_whl, transform_whl = _find_wheels(dist_dir)
    venv_dir = work_dir / "venv"
    venv.create(venv_dir, with_pip=True)

    python_bin = _venv_executable(venv_dir, "python")
    cli_bin = _venv_executable(venv_dir, "umf-transform")
    run_cwd = work_dir / "run"
    run_cwd.mkdir()

    subprocess.run(
        [
            str(python_bin),
            "-m",
            "pip",
            "install",
            "--quiet",
            "--find-links",
            str(dist_dir),
            str(quality_whl),
            str(transform_whl),
        ],
        cwd=run_cwd,
        check=True,
    )
    subprocess.run([str(cli_bin), "--help"], cwd=run_cwd, check=True)
    subprocess.run([str(python_bin), "-c", _SMOKE_PYTHON], cwd=run_cwd, check=True)


def main(argv: list[str] | None = None) -> int:
    """Build or locate wheels, install in a fresh venv, and execute smoke checks."""
    parser = argparse.ArgumentParser(
        description="Smoke-test built umf-quality and umf-transform wheels in an isolated venv.",
    )
    parser.add_argument(
        "--dist-dir",
        type=Path,
        default=None,
        help="Directory containing pre-built umf_quality and umf_transform wheels.",
    )
    args = parser.parse_args(argv)

    repo_root = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory() as tmp_name:
        work_dir = Path(tmp_name)
        if args.dist_dir is None:
            dist_dir = work_dir / "dist"
            dist_dir.mkdir()
            _build_wheels(repo_root, dist_dir)
        else:
            dist_dir = args.dist_dir.resolve()
        _run_smoke(dist_dir, work_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

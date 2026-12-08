# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Stdlib CLI entrypoint for ``umf-transform``."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml

from umf_quality.baseline import generate_baseline_suite
from umf_quality.evaluator import TabularQualityExecutor
from umf_transform.backbone import verify_manifest_digests
from umf_transform.compile import compile_documents
from umf_transform.legacy_tablespec import convert_legacy_tablespec


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="umf-transform",
        description="Compile, verify, and validate canonical UMF 0.10.0 pipeline artifacts.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    compile_cmd = sub.add_parser(
        "compile",
        help="Compile canonical UMF 0.10.0 documents into deterministic SQL, dbt, and quality files.",
    )
    compile_cmd.add_argument(
        "input_paths",
        nargs="+",
        help="One or more canonical UMF 0.10.0 YAML/JSON document paths.",
    )
    compile_cmd.add_argument(
        "--out",
        required=True,
        help="Destination directory for compiled artifacts and manifest.json.",
    )
    compile_cmd.add_argument(
        "--project-name",
        default="umf_pipeline",
        help="Project name recorded in manifest.json and dbt_project.yml.",
    )

    verify_cmd = sub.add_parser(
        "verify",
        help="Verify manifest.json SHA-256 checksums for committed artifacts.",
    )
    verify_cmd.add_argument(
        "artifact_dir",
        help="Directory containing manifest.json and compiled artifacts.",
    )

    validate_cmd = sub.add_parser(
        "validate",
        help="Evaluate a UMF document's baseline + declared quality suite against JSON rows.",
    )
    validate_cmd.add_argument("umf_doc", help="Canonical UMF 0.10.0 YAML/JSON document path.")
    validate_cmd.add_argument(
        "--data",
        required=True,
        help="JSON file containing a list of row objects (or {'rows': [...] }).",
    )
    validate_cmd.add_argument(
        "--stage",
        choices=("raw", "ingested", "curated", "any"),
        default="any",
        help="Quality stage to evaluate (default: any).",
    )

    migrate_cmd = sub.add_parser(
        "migrate-tablespec",
        help="Convert a legacy TableSpec v1.0 YAML/JSON file into canonical UMF 0.10.0.",
    )
    migrate_cmd.add_argument("input_path", help="Legacy TableSpec v1.0 YAML or JSON path.")
    migrate_cmd.add_argument(
        "--out",
        required=True,
        help="Destination path for the converted canonical UMF 0.10.0 JSON document.",
    )
    return parser


def _run_compile(args: argparse.Namespace) -> int:
    paths = [Path(p) for p in args.input_paths]
    missing = [str(p) for p in paths if not p.is_file()]
    if missing:
        print(f"error: input file(s) not found: {', '.join(missing)}", file=sys.stderr)
        return 1

    out_dir = Path(args.out)
    manifest = compile_documents(paths, out_dir, project_name=args.project_name)
    summary = {
        "status": "ok",
        "project_name": manifest["project_name"],
        "output_dir": str(out_dir),
        "node_count": len(manifest.get("nodes", [])),
        "file_count": len(manifest.get("files", {})),
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def _run_verify(args: argparse.Namespace) -> int:
    artifact_dir = Path(args.artifact_dir)
    try:
        manifest = verify_manifest_digests(artifact_dir)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    summary = {
        "status": "ok",
        "project_name": manifest.get("project_name", ""),
        "artifact_dir": str(artifact_dir),
        "verified_files": len(manifest.get("files", {})),
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def _load_json_rows(data_path: Path) -> list[dict[str, Any]]:
    payload = json.loads(data_path.read_text(encoding="utf-8"))
    if isinstance(payload, Mapping) and isinstance(payload.get("rows"), list):
        payload = payload["rows"]
    if not isinstance(payload, list) or not all(isinstance(item, Mapping) for item in payload):
        msg = f"{data_path} must contain a JSON array of row objects (or {{'rows': [...]}})"
        raise ValueError(msg)
    return [dict(item) for item in payload]


def _run_validate(args: argparse.Namespace) -> int:
    umf_path = Path(args.umf_doc)
    data_path = Path(args.data)
    if not umf_path.is_file():
        print(f"error: UMF document not found: {umf_path}", file=sys.stderr)
        return 1
    if not data_path.is_file():
        print(f"error: data file not found: {data_path}", file=sys.stderr)
        return 1

    try:
        rows = _load_json_rows(data_path)
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    context = None if args.stage == "any" else str(args.stage)
    suite = generate_baseline_suite(umf_path, context=context)
    result = TabularQualityExecutor().evaluate(suite, rows, stage=args.stage)
    print(json.dumps(result.to_dict(), indent=2, sort_keys=True))
    return 0 if result.passed else 1


def _run_migrate(args: argparse.Namespace) -> int:
    src_path = Path(args.input_path)
    if not src_path.is_file():
        print(f"error: legacy spec not found: {src_path}", file=sys.stderr)
        return 1
    raw = yaml.safe_load(src_path.read_text(encoding="utf-8"))
    if not isinstance(raw, Mapping):
        print(f"error: legacy spec must decode to a mapping: {src_path}", file=sys.stderr)
        return 1
    converted = convert_legacy_tablespec(raw)
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(converted, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"status": "ok", "output": str(out_path), "id": converted["id"]}, indent=2))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI arguments and dispatch the requested subcommand."""
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    handlers = {
        "compile": _run_compile,
        "verify": _run_verify,
        "validate": _run_validate,
        "migrate-tablespec": _run_migrate,
    }
    handler = handlers.get(args.command)
    return handler(args) if handler is not None else 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

__all__ = ["main"]

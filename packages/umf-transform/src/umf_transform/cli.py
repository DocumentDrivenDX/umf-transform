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
from umf_quality.yaml12 import safe_load_yaml12
from umf_transform.backbone import verify_manifest_digests
from umf_transform.bootstrap import bootstrap_from_rows
from umf_transform.compile import OUTPUTS, compile_documents
from umf_transform.excel import export_umf_to_workbook, import_workbook_to_umf
from umf_transform.legacy_tablespec import convert_legacy_tablespec_with_report


def _add_authoring_subparsers(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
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
    migrate_cmd.add_argument(
        "--domain-pack",
        action="append",
        default=None,
        help=(
            "Optional domain pack (JSON/YAML with a domain_types mapping) whose definitions "
            "of the table's domain types are retained with the converted document. "
            "Repeat to merge several packs; a type defined differently by two packs is an error."
        ),
    )

    boot_cmd = sub.add_parser(
        "bootstrap",
        help="Infer a canonical UMF 0.10.0 document + baseline quality suite from JSON rows.",
    )
    boot_cmd.add_argument("--table", required=True, help="Target logical table name.")
    boot_cmd.add_argument("--data", required=True, help="JSON file of sample row objects.")
    boot_cmd.add_argument("--namespace", default="default", help="Module namespace.")
    boot_cmd.add_argument("--primary-key", nargs="*", default=None, help="Optional PK columns.")
    boot_cmd.add_argument("--out", required=True, help="Output canonical UMF 0.10.0 JSON path.")

    exp_cmd = sub.add_parser(
        "export-excel",
        help="Export a canonical UMF 0.10.0 document to a reviewable .xlsx workbook.",
    )
    exp_cmd.add_argument("umf_doc", help="Canonical UMF 0.10.0 YAML or JSON path.")
    exp_cmd.add_argument("--out", required=True, help="Destination .xlsx path.")

    imp_cmd = sub.add_parser(
        "import-excel",
        help="Import a reviewed .xlsx workbook back into canonical UMF 0.10.0 JSON.",
    )
    imp_cmd.add_argument("workbook", help="Source .xlsx workbook path.")
    imp_cmd.add_argument("--out", required=True, help="Destination UMF 0.10.0 JSON path.")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="umf-transform",
        description="Compile, verify, and validate canonical UMF 0.10.0 pipeline artifacts.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    compile_cmd = sub.add_parser(
        "compile",
        help="Compile canonical UMF 0.10.0 documents into SQL, dbt, quality and Databricks LDP files.",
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
    compile_cmd.add_argument(
        "--outputs",
        nargs="+",
        choices=OUTPUTS,
        default=OUTPUTS,
        help=(
            "Outputs to write (default: all four). Tables with ingestion mode merge "
            "have no ldp output: choose the others, for example sql dbt quality. "
            "Existing files of outputs not chosen are left in --out: use a fresh directory."
        ),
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
    _add_authoring_subparsers(sub)
    return parser


def _run_compile(args: argparse.Namespace) -> int:
    paths = [Path(p) for p in args.input_paths]
    missing = [str(p) for p in paths if not p.is_file()]
    if missing:
        print(f"error: input file(s) not found: {', '.join(missing)}", file=sys.stderr)
        return 1

    out_dir = Path(args.out)
    try:
        manifest = compile_documents(
            paths, out_dir, project_name=args.project_name, outputs=args.outputs
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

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


def _load_yaml_mapping_file(path: Path, what: str) -> Any:
    """Read a JSON/YAML file, raising ``ValueError`` with a CLI-ready message."""
    try:
        return safe_load_yaml12(path.read_text(encoding="utf-8"))
    except (yaml.YAMLError, UnicodeDecodeError) as exc:
        msg = f"{what} is not valid YAML/JSON: {path}: {exc}"
        raise ValueError(msg) from exc


def _load_domain_packs(paths: Sequence[str]) -> dict[str, Any]:
    """Merge the ``domain_types`` mappings of one or more domain packs."""
    merged: dict[str, Any] = {}
    origin: dict[str, Path] = {}
    for raw_path in paths:
        pack_path = Path(raw_path)
        if not pack_path.is_file():
            msg = f"domain pack not found: {pack_path}"
            raise ValueError(msg)
        pack = _load_yaml_mapping_file(pack_path, "domain pack")
        if not isinstance(pack, Mapping) or not isinstance(pack.get("domain_types"), Mapping):
            msg = f"domain pack has no domain_types mapping: {pack_path}"
            raise ValueError(msg)
        for name, definition in pack["domain_types"].items():
            if not isinstance(name, str):
                msg = (
                    f"domain pack {pack_path} has a non-string domain type name {name!r}: "
                    "quote it so YAML does not read it as a boolean or number"
                )
                raise ValueError(msg)
            if name in merged and merged[name] != definition:
                msg = (
                    f"domain type {name!r} is defined differently by {origin[name]} and {pack_path}"
                )
                raise ValueError(msg)
            merged[name] = definition
            origin.setdefault(name, pack_path)
    return merged


def _run_migrate(args: argparse.Namespace) -> int:
    src_path = Path(args.input_path)
    if not src_path.is_file():
        print(f"error: legacy spec not found: {src_path}", file=sys.stderr)
        return 1
    try:
        raw = _load_yaml_mapping_file(src_path, "legacy spec")
        domain_types = _load_domain_packs(args.domain_pack) if args.domain_pack else None
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    if not isinstance(raw, Mapping):
        print(f"error: legacy spec must decode to a mapping: {src_path}", file=sys.stderr)
        return 1
    converted, diagnostics = convert_legacy_tablespec_with_report(raw, domain_types=domain_types)
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(converted, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    status = {
        "status": "ok",
        "output": str(out_path),
        "id": converted["id"],
        "diagnostics": diagnostics,
    }
    print(json.dumps(status, indent=2))
    return 0


def _run_bootstrap(args: argparse.Namespace) -> int:
    data_path = Path(args.data)
    if not data_path.is_file():
        print(f"error: data file not found: {data_path}", file=sys.stderr)
        return 1
    try:
        rows = _load_json_rows(data_path)
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    doc = bootstrap_from_rows(
        args.table,
        rows,
        namespace=args.namespace,
        primary_key=args.primary_key,
    )
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"status": "ok", "output": str(out_path), "id": doc["id"]}, indent=2))
    return 0


def _run_export_excel(args: argparse.Namespace) -> int:
    umf_path = Path(args.umf_doc)
    if not umf_path.is_file():
        print(f"error: UMF document not found: {umf_path}", file=sys.stderr)
        return 1
    out = export_umf_to_workbook(umf_path, args.out)
    print(json.dumps({"status": "ok", "output": str(out)}, indent=2))
    return 0


def _run_import_excel(args: argparse.Namespace) -> int:
    wb_path = Path(args.workbook)
    if not wb_path.is_file():
        print(f"error: workbook not found: {wb_path}", file=sys.stderr)
        return 1
    doc = import_workbook_to_umf(wb_path)
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"status": "ok", "output": str(out_path), "id": doc["id"]}, indent=2))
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
        "bootstrap": _run_bootstrap,
        "export-excel": _run_export_excel,
        "import-excel": _run_import_excel,
    }
    handler = handlers.get(args.command)
    return handler(args) if handler is not None else 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

__all__ = ["main"]

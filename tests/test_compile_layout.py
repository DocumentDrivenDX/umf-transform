"""Compile output layout and manifest ordering against the committed-artifact architecture."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
from test_compile_e2e import _customer_order_summary_doc, _customers_doc, _orders_doc

from umf_transform.adapter import parse_documents
from umf_transform.compile import compile_documents


@pytest.fixture
def compiled(tmp_path: Path) -> tuple[Path, dict[str, Any], list[str], list[str]]:
    docs = [_customer_order_summary_doc(), _orders_doc(), _customers_doc("overwrite")]
    out = tmp_path / "out"
    manifest = compile_documents(docs, out)
    specs, plan = parse_documents(docs)
    spec_nodes = {spec.node_id for spec in specs}
    node_ids = [nid for nid in plan.topological_order() if nid in spec_nodes]
    table_names = sorted(spec.table_name for spec in specs)
    return out, manifest, node_ids, table_names


def _expected_paths(node_ids: list[str], table_names: list[str]) -> set[str]:
    expected = {
        "dbt/dbt_project.yml",
        "dbt/models/sources.yml",
        "dbt/models/schema.yml",
        "ldp/pipeline.json",
    }
    for nid in node_ids:
        expected |= {f"sql/{nid}.sql", f"dbt/models/{nid}.sql", f"ldp/sql/{nid}.sql"}
    for table in table_names:
        expected |= {f"quality/{table}.json", f"quality/{table}.gx.json"}
    return expected


def test_disk_manifest_and_plan_agree_on_emitted_files(
    compiled: tuple[Path, dict[str, Any], list[str], list[str]],
) -> None:
    out, manifest, node_ids, table_names = compiled
    on_disk = {
        path.relative_to(out).as_posix()
        for path in out.rglob("*")
        if path.is_file() and path.name != "manifest.json"
    }
    assert len(node_ids) == 3
    assert on_disk == set(manifest["files"])
    assert on_disk == _expected_paths(node_ids, table_names)
    assert (out / "manifest.json").is_file()


def test_manifest_file_entries_are_serialized_in_sorted_order(
    compiled: tuple[Path, dict[str, Any], list[str], list[str]],
) -> None:
    out, _, _, _ = compiled
    raw = json.loads(
        (out / "manifest.json").read_text(encoding="utf-8"),
        object_pairs_hook=lambda pairs: pairs,
    )
    files = dict(raw)["files"]
    keys = [key for key, _ in files]
    assert keys == sorted(keys)
    assert len(keys) == len(set(keys))


def test_manifest_digests_and_sizes_match_file_bytes(
    compiled: tuple[Path, dict[str, Any], list[str], list[str]],
) -> None:
    out, manifest, _, _ = compiled
    for relpath, info in manifest["files"].items():
        data = (out / relpath).read_bytes()
        assert info["sha256"] == hashlib.sha256(data).hexdigest()
        assert info["bytes"] == len(data)

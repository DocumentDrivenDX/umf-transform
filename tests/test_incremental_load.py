# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Append and merge loading into an existing target: never delete, idempotent, atomic."""

from __future__ import annotations

import copy
import datetime
import json
from pathlib import Path
from typing import Any

import pytest
from test_merge_ordering import MERGE_OUTPUTS, _doc, _field, _row

from umf_transform.backbone import run_committed_artifacts
from umf_transform.compile import compile_documents
from umf_transform.sql_runtime import DuckDbEngine

duckdb = pytest.importorskip("duckdb")

LOAD = datetime.datetime(2026, 1, 2, 3, 4, 5)


def _stamp(rows: list[dict[str, Any]], checksum: str | None) -> list[dict[str, Any]]:
    return [
        {**r, "meta_source_checksum": checksum, "meta_source_offset": i, "meta_load_dt": LOAD}
        for i, r in enumerate(rows)
    ]


def _compiled(tmp_path: Path, doc: dict[str, Any]) -> Path:
    out = tmp_path / "compiled"
    compile_documents([doc], out, project_name="items_pipe", outputs=MERGE_OUTPUTS)
    return out


def _append_doc() -> dict[str, Any]:
    doc = _doc(["seen_at"])
    ext = doc["modules"][0]["extensions"]["umf.transform"]
    ext["ingestion"] = {"mode": "append"}
    return doc


def _load(out: Path, engine: DuckDbEngine, rows: list[dict[str, Any]], **kw: Any) -> Any:
    return run_committed_artifacts(out, {"raw_items": rows}, engine=engine, **kw)


def _labels(engine: DuckDbEngine) -> dict[str, str]:
    return {str(r["item_id"]): r["label"] for r in engine.fetch_rows("ingested_items")}


def test_merge_keeps_key_missing_from_later_batch(tmp_path: Path) -> None:
    out, engine = _compiled(tmp_path, _doc(["seen_at"])), DuckDbEngine()
    _load(out, engine, _stamp([_row("1", "a", "1"), _row("2", "b", "1")], "h1"))
    _load(out, engine, _stamp([_row("1", "a2", "2")], "h2"))
    assert _labels(engine) == {"1": "a2", "2": "b"}


def test_merge_ignores_late_older_row_and_replaces_with_newer(tmp_path: Path) -> None:
    out, engine = _compiled(tmp_path, _doc(["seen_at"])), DuckDbEngine()
    _load(out, engine, _stamp([_row("1", "mid", "20")], "h1"))
    _load(out, engine, _stamp([_row("1", "older", "10")], "h2"))
    assert _labels(engine) == {"1": "mid"}
    _load(out, engine, _stamp([_row("1", "newer", "30")], "h3"))
    assert _labels(engine) == {"1": "newer"}


def test_merge_equal_ordering_later_batch_wins(tmp_path: Path) -> None:
    out, engine = _compiled(tmp_path, _doc(["seen_at"])), DuckDbEngine()
    _load(out, engine, _stamp([_row("1", "first", "5")], "h1"))
    _load(out, engine, _stamp([_row("1", "second", "5")], "h2"))
    assert _labels(engine) == {"1": "second"}


def test_rerun_of_older_batch_after_newer_changes_nothing(tmp_path: Path) -> None:
    out, engine = _compiled(tmp_path, _doc(["seen_at"])), DuckDbEngine()
    h1 = _stamp([_row("1", "old", "5")], "h1")
    _load(out, engine, h1)
    _load(out, engine, _stamp([_row("1", "new", "5")], "h2"))
    _load(out, engine, h1)
    assert _labels(engine) == {"1": "new"}


def test_rerun_of_older_batch_without_order_by_changes_nothing(tmp_path: Path) -> None:
    out, engine = _compiled(tmp_path, _doc([])), DuckDbEngine()
    h1 = _stamp([_row("1", "old", "5")], "h1")
    _load(out, engine, h1)
    _load(out, engine, _stamp([_row("1", "new", "5")], "h2"))
    _load(out, engine, h1)
    assert _labels(engine) == {"1": "new"}


def test_first_load_rejects_order_by_outside_model(tmp_path: Path) -> None:
    out, engine = _compiled(tmp_path, _doc(["load_seq"])), DuckDbEngine()
    row = {**_row("1", "a", "1"), "load_seq": 1}
    with pytest.raises(ValueError, match=r"orderBy column\(s\) \['load_seq'\] must be model"):
        _load(out, engine, _stamp([row], "h1"))
    assert engine.table_columns("ingested_items") is None


def test_rerun_of_same_batch_changes_nothing(tmp_path: Path) -> None:
    out = _compiled(tmp_path, _doc(["seen_at"]))
    engine = DuckDbEngine()
    batch = _stamp([_row("1", "a", "1"), _row("2", "b", "1")], "h1")
    _load(out, engine, batch)
    first = sorted(engine.fetch_rows("ingested_items"), key=lambda r: r["item_id"])
    later = datetime.datetime(2027, 1, 1)
    for _ in range(2):
        _load(out, engine, [{**r, "meta_load_dt": later} for r in batch])
    assert sorted(engine.fetch_rows("ingested_items"), key=lambda r: r["item_id"]) == first


def test_append_adds_rows_and_skips_known_file_hash(tmp_path: Path) -> None:
    out, engine = _compiled(tmp_path, _append_doc()), DuckDbEngine()
    one = _stamp([_row("1", "a", "1")], "h1")
    _load(out, engine, one)
    _load(out, engine, _stamp([_row("2", "b", "1"), _row("3", "c", "1")], "h2"))
    _load(out, engine, one)
    _load(out, engine, one)
    rows = engine.fetch_rows("ingested_items")
    assert sorted((r["item_id"], r["meta_source_checksum"]) for r in rows) == [
        (1, "h1"),
        (2, "h2"),
        (3, "h2"),
    ]


@pytest.mark.parametrize(("mode", "doc"), [("append", _append_doc()), ("merge", _doc(["seen_at"]))])
def test_load_without_upstream_hash_is_refused(
    tmp_path: Path, mode: str, doc: dict[str, Any]
) -> None:
    out, engine = _compiled(tmp_path, doc), DuckDbEngine()
    with pytest.raises(ValueError, match=f"{mode} requires the upstream file hash"):
        _load(out, engine, [_row("1", "a", "1")])
    assert engine.table_columns("ingested_items") is None
    _load(out, engine, _stamp([_row("1", "a", "1")], "h1"))
    before = engine.fetch_rows("ingested_items")
    mixed = _stamp([_row("2", "b", "1")], "h2") + _stamp([_row("1", "c", "2")], None)
    with pytest.raises(ValueError, match=f"{mode} requires the upstream file hash"):
        _load(out, engine, mixed)
    assert engine.fetch_rows("ingested_items") == before
    if mode == "merge":
        ledger = engine.fetch_rows("ingested_items__loaded")
        assert ledger == [{"meta_source_checksum": "h1"}]


@pytest.mark.parametrize("mode", ["append", "merge"])
def test_load_from_another_model_checks_the_rows_of_that_model(tmp_path: Path, mode: str) -> None:
    upstream = _doc()
    upstream["modules"][0]["extensions"]["umf.transform"]["ingestion"] = {"mode": "snapshot"}
    chained = _doc(["seen_at"]) if mode == "merge" else _append_doc()
    chained["id"] = "commerce.chained"
    module = chained["modules"][0]
    module["elements"] = [e for e in module["elements"] if e["id"] != "rev"]
    module["elements"][-1]["members"].pop()
    ext = module["extensions"]["umf.transform"]
    ext["output"] = {"tableName": "chained"}
    ext["source"] = {"relation": "ingested_items"}
    out, engine = tmp_path / "compiled", DuckDbEngine()
    compile_documents([chained, upstream], out, outputs=MERGE_OUTPUTS)
    plain = [_row("1", "a", "1")]
    hashed = _stamp(plain, "h1")
    with pytest.raises(ValueError, match=f"{mode} requires the upstream file hash"):
        run_committed_artifacts(out, {"raw_items": plain, "raw_chained": hashed}, engine=engine)
    assert engine.table_columns("ingested_chained") is None
    unread = [{"unread": 1}]
    for _ in range(2):
        result = run_committed_artifacts(
            out, {"raw_items": hashed, "raw_chained": unread}, engine=engine
        )
        assert result.stage_reports[1].diagnostics == (
            "ingested_chained: ignored undeclared column 'rev' in the batch",
        )
    expected = [
        {k: v for k, v in r.items() if k != "rev"} for r in engine.fetch_rows("ingested_items")
    ]
    assert engine.fetch_rows("ingested_chained") == expected


def test_manifest_without_the_load_source_is_refused(tmp_path: Path) -> None:
    out, engine = _compiled(tmp_path, _doc(["seen_at"])), DuckDbEngine()
    path = out / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    for node in manifest["nodes"]:
        node.get("load", {}).pop("source_relation", None)
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="no load source_relation; recompile the documents"):
        _load(out, engine, _stamp([_row("1", "a", "1")], "h1"))


def test_gate_failure_leaves_target_intact(tmp_path: Path) -> None:
    doc = _doc(["seen_at"])
    doc["modules"][0]["elements"][1]["nullability"] = "required"
    out, engine = _compiled(tmp_path, doc), DuckDbEngine()
    _load(out, engine, _stamp([_row("1", "a", "1")], "h1"))
    before = engine.fetch_rows("ingested_items")
    with pytest.raises(ValueError, match="quality check failed"):
        _load(out, engine, _stamp([_row("2", None, "1")], "h2"))
    assert engine.fetch_rows("ingested_items") == before
    assert engine.table_columns("ingested_items__batch") is None
    assert engine.table_columns("ingested_items__next") is None
    result = _load(out, engine, _stamp([_row("2", None, "1")], "h2"), fail_on_quality_error=False)
    assert not result.success
    assert engine.fetch_rows("ingested_items") == before


def test_new_model_column_is_added_with_null_on_old_rows(tmp_path: Path) -> None:
    engine = DuckDbEngine()
    _load(_compiled(tmp_path / "a", _doc(["seen_at"])), engine, _stamp([_row("1", "a", "1")], "h1"))
    wider = copy.deepcopy(_doc(["seen_at"]))
    module = wider["modules"][0]
    module["elements"].insert(0, _field("note"))
    module["elements"][-1]["members"].append({"module": "items", "element": "note"})
    row = {**_row("2", "b", "1"), "note": "n", "extra": "ignored"}
    result = _load(_compiled(tmp_path / "b", wider), engine, _stamp([row], "h2"))
    got = {r["item_id"]: r["note"] for r in engine.fetch_rows("ingested_items")}
    assert got == {1: None, 2: "n"}
    assert result.stage_reports[0].diagnostics == (
        "ingested_items: ignored undeclared column 'extra' in the batch",
    )


def test_changed_type_and_removed_column_fail_with_migration_message(tmp_path: Path) -> None:
    engine = DuckDbEngine()
    _load(_compiled(tmp_path / "a", _doc(["seen_at"])), engine, _stamp([_row("1", "a", "1")], "h1"))
    before = engine.fetch_rows("ingested_items")
    retyped = _doc(["seen_at"])
    retyped["modules"][0]["elements"][1]["scalarType"] = "integer"
    with pytest.raises(ValueError, match=r"column type changed: label.*migrate"):
        _load(_compiled(tmp_path / "b", retyped), engine, _stamp([_row("2", "7", "1")], "h2"))
    dropped = _doc(["seen_at"])
    module = dropped["modules"][0]
    module["elements"] = [e for e in module["elements"] if e.get("name") != "rev"]
    module["elements"][-1]["members"] = [
        m for m in module["elements"][-1]["members"] if m["element"] != "rev"
    ]
    with pytest.raises(ValueError, match=r"\['rev'\] were removed from the model.*migrate"):
        _load(_compiled(tmp_path / "c", dropped), engine, _stamp([_row("2", "b", "1")], "h2"))
    assert engine.fetch_rows("ingested_items") == before


def test_unsupported_engine_is_refused_and_lists_supported(tmp_path: Path) -> None:
    class Plain:
        def register_rows(self, table_name: str, rows: Any, types: Any = None) -> None: ...
        def execute_model(self, node_id: str, sql: str) -> None: ...
        def fetch_rows(self, table_name: str) -> list[dict[str, Any]]:
            return []

    out = _compiled(tmp_path, _doc(["seen_at"]))
    with pytest.raises(NotImplementedError, match=r"Plain.*supported engines: DuckDB"):
        run_committed_artifacts(out, {"raw_items": [_row("1", "a", "1")]}, engine=Plain())

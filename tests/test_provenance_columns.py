# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Reserved provenance columns on the ingested layer and the optional transaction capability."""

from __future__ import annotations

import csv
import datetime
import hashlib
from pathlib import Path
from typing import Any

import pytest
from test_merge_ordering import MERGE_OUTPUTS, _doc, _field

from umf_transform.backbone import run_committed_artifacts
from umf_transform.compile import compile_documents
from umf_transform.provenance import read_delimited_file
from umf_transform.sql_runtime import DuckDbEngine, require_transactions


def _compile(tmp_path: Path, doc: dict[str, Any]) -> Path:
    out = tmp_path / "compiled"
    compile_documents([doc], out, project_name="items_pipe", outputs=MERGE_OUTPUTS)
    return out


def test_file_input_gets_four_provenance_columns(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    src = tmp_path / "items.csv"
    src.write_text("item_id,label,seen_at,rev\n1,a,10,1\n2,b,20,1\n", encoding="utf-8")
    load = datetime.datetime(2026, 1, 2, 3, 4, 5)
    rows = read_delimited_file(src, load_dt=load)
    out = _compile(tmp_path, _doc(["seen_at"]))
    engine = DuckDbEngine()
    result = run_committed_artifacts(out, {"raw_items": rows}, engine=engine)
    got = sorted(result.table_rows["ingested_items"], key=lambda r: r["item_id"])
    digest = hashlib.sha256(src.read_bytes()).hexdigest()
    mtime = datetime.datetime.fromtimestamp(src.stat().st_mtime, datetime.UTC).replace(tzinfo=None)
    assert [r["meta_source_checksum"] for r in got] == [digest, digest]
    assert [r["meta_source_offset"] for r in got] == [0, 1]
    assert {r["meta_snapshot_dt"] for r in got} == {mtime}
    assert {r["meta_load_dt"] for r in got} == {load}
    types = {r[0]: r[1] for r in engine._conn.execute("DESCRIBE ingested_items").fetchall()[-4:]}
    assert types == {
        "meta_source_checksum": "VARCHAR",
        "meta_source_offset": "BIGINT",
        "meta_snapshot_dt": "TIMESTAMP",
        "meta_load_dt": "TIMESTAMP",
    }


def test_read_delimited_file_round_trips_quoted_newlines_and_form_feeds(tmp_path: Path) -> None:
    src = tmp_path / "items.csv"
    expected = [
        ("1", "line1\nline2", "a\x0cb"),
        ("2", "plain", "ok"),
    ]
    with src.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["item_id", "label", "note"])
        writer.writerows(expected)
    rows = read_delimited_file(src)
    assert [(r["item_id"], r["label"], r["note"]) for r in rows] == expected
    assert [r["meta_source_offset"] for r in rows] == [0, 1]


def test_read_delimited_file_strips_utf8_bom_from_first_header(tmp_path: Path) -> None:
    src = tmp_path / "items.csv"
    src.write_bytes(b"\xef\xbb\xbfitem_id,label\n1,a\n")
    rows = read_delimited_file(src)
    assert list(rows[0])[:2] == ["item_id", "label"]
    assert rows[0]["item_id"] == "1"
    assert "\ufeffitem_id" not in rows[0]


def test_tz_aware_load_dt_becomes_naive_utc(tmp_path: Path) -> None:
    src = tmp_path / "items.csv"
    src.write_text("item_id,label\n1,a\n", encoding="utf-8")
    aware = datetime.datetime(
        2026, 1, 2, 5, 4, 5, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
    )
    rows = read_delimited_file(src, load_dt=aware)
    assert [r["meta_load_dt"] for r in rows] == [datetime.datetime(2026, 1, 2, 3, 4, 5)]
    assert all(r["meta_load_dt"].tzinfo is None for r in rows)
    assert all(r["meta_snapshot_dt"].tzinfo is None for r in rows)


def test_non_file_input_without_values_gets_null(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    rows = [{"item_id": "1", "label": "a", "seen_at": "1", "rev": "1"}]
    doc = _doc(["seen_at"])
    doc["modules"][0]["extensions"]["umf.transform"]["ingestion"] = {"mode": "overwrite"}
    result = run_committed_artifacts(_compile(tmp_path, doc), {"raw_items": rows})
    row = result.table_rows["ingested_items"][0]
    assert row["meta_source_checksum"] is None
    assert row["meta_load_dt"] is None


def test_declared_meta_column_is_rejected(tmp_path: Path) -> None:
    doc = _doc(["seen_at"])
    elements = doc["modules"][0]["elements"]
    elements.insert(0, _field("meta_load_dt", "timestamp"))
    elements[-1]["members"].append({"module": "items", "element": "meta_load_dt"})
    with pytest.raises(ValueError, match="reserved 'meta_' prefix"):
        _compile(tmp_path, doc)


def test_duckdb_transaction_commits_on_success_and_rolls_back_on_error() -> None:
    pytest.importorskip("duckdb")
    engine = DuckDbEngine()
    engine.execute_model("t", "CREATE TABLE t (n INTEGER);")
    with require_transactions(engine).transaction():
        engine.execute_model("t", "INSERT INTO t VALUES (1);")
    with pytest.raises(RuntimeError, match="boom"), engine.transaction():
        engine.execute_model("t", "INSERT INTO t VALUES (2);")
        raise RuntimeError("boom")
    assert engine.fetch_rows("t") == [{"n": 1}]


def test_engine_without_transactions_is_refused_with_supported_list() -> None:
    class Plain:
        def register_rows(self, table_name: str, rows: Any) -> None: ...
        def execute_model(self, node_id: str, sql: str) -> None: ...
        def fetch_rows(self, table_name: str) -> list[dict[str, Any]]:
            return []

    with pytest.raises(NotImplementedError, match=r"Plain.*supported engines: DuckDB"):
        require_transactions(Plain())

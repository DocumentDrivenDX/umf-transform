# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Merge ingestion: one row per key in a batch, key checks, and orderBy semantics."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from umf_transform import cli
from umf_transform.adapter import parse_documents
from umf_transform.backbone import run_committed_artifacts
from umf_transform.compile import compile_documents
from umf_transform.emitters.ldp import emit_ldp_project

MERGE_OUTPUTS = ("sql", "dbt", "quality")


def _field(name: str, scalar: str = "string") -> dict[str, Any]:
    return {
        "id": name,
        "name": name,
        "kind": "field",
        "scalarType": scalar,
        "nullability": "optional",
        "extensions": {},
    }


def _doc(
    order_by: Any = None, *, key: str | None = "item_id", extra: str | None = None
) -> dict[str, Any]:
    ingestion: dict[str, Any] = {"mode": "merge"}
    if order_by is not None:
        ingestion["orderBy"] = order_by
    names = ["item_id", "label", "seen_at", "rev"]
    extra_fields = [] if extra is None else [{**_field("extra", "integer"), "name": extra}]
    names += [f["id"] for f in extra_fields]
    record: dict[str, Any] = {
        "id": "Item",
        "name": "Item",
        "kind": "record",
        "members": [{"module": "items", "element": n} for n in names],
        "extensions": {},
    }
    if key:
        record["keys"] = [
            {
                "id": "pk_item",
                "name": "pk_item",
                "primary": True,
                "fields": [{"module": "items", "element": key}],
            }
        ]
    return {
        "umf": "0.10.0",
        "id": "commerce.items",
        "vocabularies": {"umf.transform": {"version": "0.1.0"}},
        "modules": [
            {
                "id": "items",
                "namespace": "commerce.items",
                "extensions": {
                    "umf.transform": {
                        "stage": "ingested",
                        "output": {"tableName": "items"},
                        "source": {"kind": "delimited", "relation": "raw_items"},
                        "ingestion": ingestion,
                    }
                },
                "elements": [
                    _field("item_id", "integer"),
                    _field("label"),
                    _field("seen_at", "integer"),
                    _field("rev", "integer"),
                    *extra_fields,
                    record,
                ],
            }
        ],
    }


def _row(item_id: Any, label: str, seen_at: Any, rev: Any = 1) -> dict[str, Any]:
    return {"item_id": item_id, "label": label, "seen_at": seen_at, "rev": rev}


def _run(tmp_path: Path, doc: dict[str, Any], rows: list[dict[str, Any]]) -> dict[str, str]:
    pytest.importorskip("duckdb")
    out = tmp_path / "compiled"
    compile_documents([doc], out, project_name="items_pipe", outputs=MERGE_OUTPUTS)
    batch = [{**row, "meta_source_checksum": "h1"} for row in rows]
    result = run_committed_artifacts(out, {"raw_items": batch})
    return {str(r["item_id"]): r["label"] for r in result.table_rows["ingested_items"]}


ROWS = [_row("1", "old", "10"), _row("1", "mid", "20"), _row("1", "new", "30")]


def test_default_is_desc_keeping_largest(tmp_path: Path) -> None:
    assert _run(tmp_path, _doc(["seen_at"]), ROWS) == {"1": "new"}


def test_asc_keeps_smallest_and_desc_keeps_largest(tmp_path: Path) -> None:
    asc = _doc([{"column": "seen_at", "direction": "asc"}])
    desc = _doc([{"column": "seen_at", "direction": "desc"}])
    assert _run(tmp_path / "a", asc, ROWS) == {"1": "old"}
    assert _run(tmp_path / "d", desc, ROWS) == {"1": "new"}


def test_ordering_uses_cast_values_not_text(tmp_path: Path) -> None:
    rows = [_row("1", "nine", "9"), _row("1", "ten", "10")]
    assert _run(tmp_path, _doc(["seen_at"]), rows) == {"1": "ten"}


@pytest.mark.parametrize(
    ("direction", "nulls", "expected"),
    [
        ("asc", "first", "nullrow"),
        ("asc", "last", "low"),
        ("desc", "first", "nullrow"),
        ("desc", "last", "high"),
    ],
)
def test_nulls_first_and_last(tmp_path: Path, direction: str, nulls: str, expected: str) -> None:
    rows = [_row("1", "low", "1"), _row("1", "high", "5"), _row("1", "nullrow", None)]
    doc = _doc([{"column": "seen_at", "direction": direction, "nulls": nulls}])
    assert _run(tmp_path, doc, rows) == {"1": expected}


def test_default_nulls_last_with_desc(tmp_path: Path) -> None:
    rows = [_row("1", "nullrow", None), _row("1", "high", "5")]
    assert _run(tmp_path, _doc([{"column": "seen_at"}]), rows) == {"1": "high"}


def test_multi_column_order(tmp_path: Path) -> None:
    rows = [_row("1", "a", "5", "1"), _row("1", "b", "5", "3"), _row("1", "c", "4", "9")]
    doc = _doc(["seen_at", {"column": "rev", "direction": "asc"}])
    assert _run(tmp_path, doc, rows) == {"1": "a"}
    doc = _doc(["seen_at", "rev"])
    assert _run(tmp_path / "x", doc, rows) == {"1": "b"}


def test_distinct_keys_each_keep_a_row(tmp_path: Path) -> None:
    rows = [_row("1", "a", "1"), _row("2", "b", "1"), _row("2", "c", "2")]
    assert _run(tmp_path, _doc(["seen_at"]), rows) == {"1": "a", "2": "c"}


@pytest.mark.parametrize("bad", [None, ""])
def test_null_or_empty_key_fails(tmp_path: Path, bad: Any) -> None:
    rows = [_row("1", "a", "1"), _row(bad, "b", "1")]
    with pytest.raises(Exception, match="NULL or empty primary key"):
        _run(tmp_path, _doc(["seen_at"]), rows)


def test_failed_cast_on_key_fails(tmp_path: Path) -> None:
    rows = [_row("1", "a", "1"), _row("not-a-number", "b", "1")]
    with pytest.raises(Exception, match="NULL or empty primary key"):
        _run(tmp_path, _doc(["seen_at"]), rows)


def test_failed_run_changes_nothing(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    out = tmp_path / "compiled"
    compile_documents([_doc(["seen_at"])], out, project_name="items_pipe", outputs=MERGE_OUTPUTS)
    sql = (out / "sql" / "ingested_items.sql").read_text(encoding="utf-8")
    from umf_transform.sql_runtime import adapt_sql_for_duckdb, split_sql_statements

    conn = duckdb.connect(":memory:")
    conn.execute(
        "CREATE TABLE raw_items(item_id VARCHAR, label VARCHAR, seen_at VARCHAR, rev VARCHAR,"
        " meta_source_checksum VARCHAR, meta_source_offset BIGINT,"
        " meta_snapshot_dt TIMESTAMP, meta_load_dt TIMESTAMP)"
    )
    conn.execute(
        "INSERT INTO raw_items VALUES ('1', 'a', '1', '1', NULL, NULL, NULL, NULL),"
        " (NULL, 'b', '1', '1', NULL, NULL, NULL, NULL)"
    )
    conn.execute("CREATE TABLE ingested_items AS SELECT 99 AS item_id")
    with pytest.raises(duckdb.Error, match="NULL or empty primary key"):
        for stmt in split_sql_statements(sql):
            conn.execute(adapt_sql_for_duckdb(stmt))
    assert conn.execute("SELECT item_id FROM ingested_items").fetchall() == [(99,)]


def test_undecidable_duplicate_fails(tmp_path: Path) -> None:
    rows = [_row("1", "a", "5"), _row("1", "b", "5"), _row("2", "c", "1")]
    with pytest.raises(Exception, match="not decided by orderBy"):
        _run(tmp_path, _doc(["seen_at"]), rows)


def test_duplicate_without_order_by_fails(tmp_path: Path) -> None:
    with pytest.raises(Exception, match="not decided by orderBy"):
        _run(tmp_path, _doc(), [_row("1", "a", "1"), _row("1", "b", "2")])


def test_single_row_per_key_without_order_by_passes(tmp_path: Path) -> None:
    assert _run(tmp_path, _doc(), [_row("1", "a", "1"), _row("2", "b", "1")]) == {
        "1": "a",
        "2": "b",
    }


def test_ties_below_the_winner_do_not_matter(tmp_path: Path) -> None:
    rows = [_row("1", "top", "9"), _row("1", "x", "5"), _row("1", "y", "5")]
    assert _run(tmp_path, _doc(["seen_at"]), rows) == {"1": "top"}


def test_merge_without_primary_key_is_a_compile_error(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="requires a declared primary key"):
        compile_documents([_doc(["seen_at"], key=None)], tmp_path / "c", project_name="p")


@pytest.mark.parametrize(
    "entry",
    [{"column": "seen_at", "direction": "up"}, {"column": "seen_at", "nulls": "middle"}, {}],
)
def test_bad_order_by_entry_is_rejected(tmp_path: Path, entry: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="orderBy"):
        compile_documents([_doc([entry])], tmp_path / "c", project_name="p")


ODD_ORDER_COLUMNS = [
    "seen_at DESC",
    "seen_at; DROP TABLE orders",
    "seen_at)",
    "1seen_at",
    "seen_at, order_id",
    "seen_at -- x",
    "seen`at",
]


@pytest.mark.parametrize("name", ODD_ORDER_COLUMNS)
@pytest.mark.parametrize("as_mapping", [False, True])
def test_odd_order_by_column_is_quoted_and_runs(
    tmp_path: Path, name: str, as_mapping: bool
) -> None:
    entry: Any = {"column": name} if as_mapping else name
    doc = _doc([entry], extra=name)
    quoted = "`" + name.replace("`", "``") + "`"
    text = _emitted_dbt(tmp_path / "emit", doc)
    assert f"ORDER BY {quoted} DESC NULLS LAST)" in text
    assert f"PARTITION BY `item_id`, {quoted}) AS _ties" in text
    rows = [
        {**_row("1", "low", "1"), name: "1"},
        {**_row("1", "high", "1"), name: "7"},
        {**_row("2", "only", "1"), name: "3"},
    ]
    assert _run(tmp_path / "run", doc, rows) == {"1": "high", "2": "only"}


@pytest.mark.parametrize(
    ("name", "reason"),
    [(" ", "empty"), ("seen\x00at", "contains NUL"), ("x" * 64, "64 UTF-8 bytes")],
)
def test_order_by_column_refused_only_by_the_upstream_rule(
    tmp_path: Path, name: str, reason: str
) -> None:
    with pytest.raises(ValueError, match=reason):
        compile_documents([_doc([{"column": name}])], tmp_path / "c", project_name="p")


def test_empty_string_key_fails(tmp_path: Path) -> None:
    rows = [_row("1", "a", "1"), _row("2", "", "1")]
    with pytest.raises(Exception, match="NULL or empty primary key"):
        _run(tmp_path, _doc(["seen_at"], key="label"), rows)


def test_non_empty_string_key_passes(tmp_path: Path) -> None:
    rows = [_row("1", "a", "1"), _row("2", "b", "1")]
    assert _run(tmp_path, _doc(["seen_at"], key="label"), rows) == {"1": "a", "2": "b"}


def _emitted_dbt(tmp_path: Path, doc: dict[str, Any]) -> str:
    out = tmp_path / "compiled"
    compile_documents([doc], out, project_name="items_pipe", outputs=MERGE_OUTPUTS)
    return (out / "dbt/models/ingested_items.sql").read_text()


def test_dbt_renders_ordering_and_key_checks(tmp_path: Path) -> None:
    order = [{"column": "seen_at", "direction": "asc", "nulls": "first"}, "rev"]
    text = _emitted_dbt(tmp_path, _doc(order))
    assert (
        "RANK() OVER (PARTITION BY `item_id` ORDER BY `seen_at` ASC NULLS FIRST,"
        " `rev` DESC NULLS LAST)" in text
    )
    assert "COUNT(*) OVER (PARTITION BY `item_id`, `seen_at`, `rev`) AS _ties" in text
    assert "(`item_id` IS NULL) AS _key_bad" in text
    assert "WHEN _key_bad THEN raise_error('ingested_items: NULL or empty primary key" in text
    assert "WHEN _ties > 1 THEN raise_error('ingested_items: duplicate key in one batch" in text


def test_dbt_checks_empty_string_keys_and_unordered_batches(tmp_path: Path) -> None:
    text = _emitted_dbt(tmp_path, _doc(None, key="label"))
    assert "(`label` IS NULL OR CAST(`label` AS STRING) = '') AS _key_bad" in text
    assert "1 AS _rk" in text
    assert "COUNT(*) OVER (PARTITION BY `label`) AS _ties" in text


LDP_REFUSED = r"\(ldp\) .* mode merge, .* items; choose the outputs without ldp"


def test_default_outputs_refuse_merge_tables(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    doc = tmp_path / "items.json"
    doc.write_text(json.dumps(_doc(["seen_at"])), encoding="utf-8")
    assert cli.main(["compile", str(doc), "--out", str(tmp_path / "c")]) == 1
    assert re.match(f"error: .*{LDP_REFUSED}", capsys.readouterr().err)
    assert [p for p in tmp_path.rglob("*") if p.is_file()] == [doc]


def test_ldp_emitter_refuses_merge_tables() -> None:
    with pytest.raises(ValueError, match=LDP_REFUSED):
        emit_ldp_project(*parse_documents([_doc(["seen_at"])]))


def test_cli_writes_only_the_chosen_outputs(tmp_path: Path) -> None:
    doc = tmp_path / "items.json"
    doc.write_text(json.dumps(_doc(["seen_at"])), encoding="utf-8")
    out = tmp_path / "c"
    assert cli.main(["compile", str(doc), "--out", str(out), "--outputs", "sql", "quality"]) == 0
    assert {p.name for p in out.iterdir()} == {"manifest.json", "quality", "sql"}


@pytest.mark.parametrize("outputs", [(), ("sql", "spark")])
def test_unknown_or_empty_outputs_are_refused(tmp_path: Path, outputs: tuple[str, ...]) -> None:
    with pytest.raises(ValueError, match="outputs must be one or more of sql, dbt, quality, ldp"):
        compile_documents([_doc(["seen_at"])], tmp_path / "c", outputs=outputs)


def _doc_at(order_by: Any, where: str) -> dict[str, Any]:
    doc = _doc()
    ext = doc["modules"][0]["extensions"]["umf.transform"]
    if where == "source":
        ext["source"]["orderBy"] = order_by
    else:
        ext["ingestion"]["orderBy"] = order_by
    return doc


@pytest.mark.parametrize("where", ["source", "ingestion"])
@pytest.mark.parametrize(
    ("form", "message"),
    [
        ("seen_at", "must be a list of entries"),
        ({"column": "seen_at", "direction": "asc", "nulls": "first"}, "must be a list of entries"),
        ([" seen_at "], "leading or trailing whitespace"),
        ([{"column": "  seen_at\t", "direction": "asc"}], "leading or trailing whitespace"),
        ([{"column": "seen_at", "direction": "ASC"}], "direction must be asc or desc, got 'ASC'"),
        ([{"column": "seen_at", "direction": "Asc"}], "direction must be asc or desc, got 'Asc'"),
        ([{"column": "seen_at", "nulls": "FIRST"}], "nulls must be first or last, got 'FIRST'"),
        ([{"column": "seen_at", "nulls": "Last"}], "nulls must be first or last, got 'Last'"),
    ],
    ids=[
        "bare-string",
        "single-object",
        "array-string-padded",
        "object-column-padded",
        "direction-upper-case",
        "direction-capitalised",
        "nulls-upper-case",
        "nulls-capitalised",
    ],
)
def test_order_by_forms_outside_the_contract_are_refused(
    tmp_path: Path, where: str, form: Any, message: str
) -> None:
    with pytest.raises(ValueError, match=re.escape(message)):
        compile_documents([_doc_at(form, where)], tmp_path / "c", project_name="p")

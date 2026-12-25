# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Merge ingestion: one row per key in a batch, key checks, and orderBy semantics."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from umf_transform.backbone import run_committed_artifacts
from umf_transform.compile import compile_documents


def _field(name: str, scalar: str = "string") -> dict[str, Any]:
    return {
        "id": name,
        "name": name,
        "kind": "field",
        "scalarType": scalar,
        "nullability": "optional",
        "extensions": {},
    }


def _doc(order_by: Any = None, *, key: str | None = "item_id") -> dict[str, Any]:
    ingestion: dict[str, Any] = {"mode": "merge"}
    if order_by is not None:
        ingestion["orderBy"] = order_by
    names = ["item_id", "label", "seen_at", "rev"]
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
    compile_documents([doc], out, project_name="items_pipe")
    result = run_committed_artifacts(out, {"raw_items": rows})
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
    compile_documents([_doc(["seen_at"])], out, project_name="items_pipe")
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


def test_empty_string_key_fails(tmp_path: Path) -> None:
    rows = [_row("1", "a", "1"), _row("2", "", "1")]
    with pytest.raises(Exception, match="NULL or empty primary key"):
        _run(tmp_path, _doc(["seen_at"], key="label"), rows)


def test_non_empty_string_key_passes(tmp_path: Path) -> None:
    rows = [_row("1", "a", "1"), _row("2", "b", "1")]
    assert _run(tmp_path, _doc(["seen_at"], key="label"), rows) == {"1": "a", "2": "b"}


def _emitted(tmp_path: Path, doc: dict[str, Any]) -> dict[str, str]:
    out = tmp_path / "compiled"
    compile_documents([doc], out, project_name="items_pipe")
    return {
        "dbt": (out / "dbt/models/ingested_items.sql").read_text(),
        "ldp": (out / "ldp/sql/ingested_items.sql").read_text(),
    }


@pytest.mark.parametrize("target", ["dbt", "ldp"])
def test_emitters_render_ordering_and_key_checks(tmp_path: Path, target: str) -> None:
    order = [{"column": "seen_at", "direction": "asc", "nulls": "first"}, "rev"]
    text = _emitted(tmp_path, _doc(order))[target]
    assert (
        "RANK() OVER (PARTITION BY item_id ORDER BY seen_at ASC NULLS FIRST, rev DESC NULLS LAST)"
        in text
    )
    assert "COUNT(*) OVER (PARTITION BY item_id, seen_at, rev) AS _ties" in text
    assert "(item_id IS NULL) AS _key_bad" in text
    assert "WHEN _key_bad THEN raise_error('ingested_items: NULL or empty primary key" in text
    assert "WHEN _ties > 1 THEN raise_error('ingested_items: duplicate key in one batch" in text


@pytest.mark.parametrize("target", ["dbt", "ldp"])
def test_emitters_check_empty_string_keys_and_unordered_batches(
    tmp_path: Path, target: str
) -> None:
    text = _emitted(tmp_path, _doc(None, key="label"))[target]
    assert "(label IS NULL OR CAST(label AS STRING) = '') AS _key_bad" in text
    assert "1 AS _rk" in text
    assert "COUNT(*) OVER (PARTITION BY label) AS _ties" in text


def _doc_at(order_by: Any, where: str) -> dict[str, Any]:
    doc = _doc()
    ext = doc["modules"][0]["extensions"]["umf.transform"]
    if where == "source":
        ext["source"]["orderBy"] = order_by
    else:
        ext["ingestion"]["orderBy"] = order_by
    return doc


CANONICAL_PLAIN = [{"column": "seen_at", "direction": "desc", "nulls": "last"}]
CANONICAL_ASC_FIRST = [{"column": "seen_at", "direction": "asc", "nulls": "first"}]


@pytest.mark.parametrize("where", ["source", "ingestion"])
@pytest.mark.parametrize(
    ("lenient", "canonical"),
    [
        ("seen_at", CANONICAL_PLAIN),
        ({"column": "seen_at", "direction": "asc", "nulls": "first"}, CANONICAL_ASC_FIRST),
        ("  seen_at  ", CANONICAL_PLAIN),
        ([" seen_at "], CANONICAL_PLAIN),
        ([{"column": "  seen_at\t", "direction": "asc", "nulls": "first"}], CANONICAL_ASC_FIRST),
        ([{"column": "seen_at", "direction": "ASC", "nulls": "FIRST"}], CANONICAL_ASC_FIRST),
        ([{"column": "seen_at", "direction": "Asc", "nulls": "First"}], CANONICAL_ASC_FIRST),
        (
            [{"column": "seen_at", "direction": "DESC", "nulls": "LAST"}],
            CANONICAL_PLAIN,
        ),
    ],
    ids=[
        "bare-string",
        "single-object",
        "bare-string-trimmed",
        "array-string-trimmed",
        "object-column-trimmed",
        "upper-case",
        "capitalised",
        "desc-last-upper-case",
    ],
)
def test_lenient_order_by_forms_equal_the_canonical_form(
    tmp_path: Path, where: str, lenient: Any, canonical: list[dict[str, str]]
) -> None:
    expected = _emitted(tmp_path / "canonical", _doc_at(canonical, where))
    actual = _emitted(tmp_path / "lenient", _doc_at(lenient, where))
    assert actual == expected
    assert "ORDER BY seen_at" in actual["dbt"]


@pytest.mark.parametrize("where", ["source", "ingestion"])
@pytest.mark.parametrize(
    ("lenient", "winner"),
    [
        ("seen_at", "new"),
        ({"column": "seen_at", "direction": "asc"}, "old"),
        ("  seen_at ", "new"),
        ([{"column": "seen_at", "direction": "ASC", "nulls": "Last"}], "old"),
    ],
)
def test_lenient_order_by_forms_pick_the_same_winner(
    tmp_path: Path, where: str, lenient: Any, winner: str
) -> None:
    assert _run(tmp_path, _doc_at(lenient, where), ROWS) == {"1": winner}

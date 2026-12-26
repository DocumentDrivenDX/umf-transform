# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Input columns take their type from the document, never from the values of a batch."""

from __future__ import annotations

import datetime
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from umf_transform.backbone import run_committed_artifacts
from umf_transform.compile import compile_documents
from umf_transform.conformance import SparkSqlEngine, run_conformance_suite
from umf_transform.provenance import read_delimited_file
from umf_transform.sql_runtime import DuckDbEngine

MONEY = {"scalarType": "decimal", "facets": {"precision": 21, "scale": 2}}
US_DATE = {
    "scalarType": "date",
    "extensions": {"umf.transform": {"castFormat": "MM/dd/yyyy"}},
}
LONG = Decimal("12345678901234567.89")


def _doc(kind: str = "delimited", mode: str = "snapshot", **columns: Any) -> dict[str, Any]:
    fields = {"sku": {"scalarType": "string"}, **columns}
    return {
        "umf": "0.10.0",
        "id": "commerce.prices",
        "modules": [
            {
                "id": "prices",
                "extensions": {
                    "umf.transform": {
                        "stage": "ingested",
                        "output": {"tableName": "prices"},
                        "source": {"kind": kind, "relation": "raw_prices"},
                        "ingestion": {"mode": mode},
                    }
                },
                "elements": [
                    *({"id": name, "kind": "field", **field} for name, field in fields.items()),
                    {
                        "id": "Price",
                        "kind": "record",
                        "members": [{"module": "prices", "element": name} for name in fields],
                        "keys": [
                            {
                                "id": "pk",
                                "primary": True,
                                "fields": [{"module": "prices", "element": "sku"}],
                            }
                        ],
                    },
                ],
            }
        ],
    }


def _from(source: str, scalar_type: str) -> dict[str, Any]:
    return {
        "scalarType": scalar_type,
        "extensions": {"umf.transform": {"sourceColumn": source}},
    }


def _computed(expression: str, scalar_type: str) -> dict[str, Any]:
    return {
        "scalarType": scalar_type,
        "extensions": {"umf.transform": {"expression": expression}},
    }


def _load(out: Path, rows: list[dict[str, Any]], engine: DuckDbEngine | None = None) -> list[Any]:
    result = run_committed_artifacts(out, {"raw_prices": rows}, engine=engine)
    return result.table_rows["ingested_prices"]


@pytest.mark.parametrize("kind", ["delimited", "parquet"])
def test_long_decimal_is_loaded_exactly(tmp_path: Path, kind: str) -> None:
    compile_documents([_doc(kind, price=MONEY)], tmp_path)
    rows = _load(tmp_path, [{"sku": "a", "price": LONG}])
    assert [row["price"] for row in rows] == [LONG]


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (LONG, "12345678901234567.89"),
        (Decimal("1E+3"), "1000"),
        (5, "5"),
        (True, "true"),
        (5.0, "5.0"),
        (1e20, "1e+20"),
        (datetime.date(2026, 1, 1), "2026-01-01"),
        (datetime.datetime(2026, 1, 1, 10), "2026-01-01 10:00:00"),
        (datetime.datetime(2026, 1, 1, 10, 0, 0, 500000), "2026-01-01 10:00:00.5"),
        (datetime.datetime(2026, 1, 1, 10, tzinfo=datetime.UTC), "2026-01-01 10:00:00"),
        (" 5 ", " 5 "),
    ],
)
def test_value_is_stored_the_same_alone_among_others_and_from_a_file(
    tmp_path: Path, value: Any, text: str
) -> None:
    compile_documents([_doc(label={"scalarType": "string"})], tmp_path / "out")
    file = tmp_path / "prices.csv"
    file.write_text(f"sku,label\na,{text}\n", encoding="utf-8")
    batches = [
        [{"sku": "a", "label": value}],
        [{"sku": "a", "label": value}, {"sku": "b", "label": "x"}, {"sku": "c", "label": 0.5}],
        read_delimited_file(file),
    ]
    for batch in batches:
        stored = {row["sku"]: row["label"] for row in _load(tmp_path / "out", batch)}
        assert stored["a"] == text


@pytest.mark.parametrize("from_file", [False, True])
def test_string_key_compares_the_text_of_the_value(tmp_path: Path, from_file: bool) -> None:
    compile_documents(
        [_doc(mode="merge", label={"scalarType": "string"})],
        tmp_path / "out",
        outputs=("sql", "dbt", "quality"),
    )
    engine = DuckDbEngine()
    for index, key in enumerate(["5", "5.0", "5"]):
        file = tmp_path / f"{index}.csv"
        file.write_text(f"sku,label\n{key},batch {index}\n", encoding="utf-8")
        rows = read_delimited_file(file)
        if not from_file:
            rows = [{**row, "sku": Decimal(key)} for row in rows]
        loaded = _load(tmp_path / "out", rows, engine)
    assert {row["sku"]: row["label"] for row in loaded} == {"5": "batch 2", "5.0": "batch 1"}


@pytest.mark.parametrize(
    ("kind", "expression"),
    [("delimited", "CAST(price AS DECIMAL(21, 2)) * 2"), ("parquet", "price * 2")],
)
def test_whole_numbers_then_fractions_load_into_a_decimal_column(
    tmp_path: Path, kind: str, expression: str
) -> None:
    doubled = _computed(expression, "decimal")
    compile_documents(
        [_doc(kind, "merge", price=MONEY, doubled=doubled)],
        tmp_path,
        outputs=("sql", "dbt", "quality"),
    )
    engine = DuckDbEngine()
    for index, price in enumerate([Decimal("5"), Decimal("7.25")]):
        row = {"sku": f"s{index}", "price": price, "meta_source_checksum": f"h{index}"}
        rows = _load(tmp_path, [row], engine)
    loaded = {row["sku"]: (row["price"], row["doubled"]) for row in rows}
    assert loaded == {"s0": (5, 10), "s1": (Decimal("7.25"), Decimal("14.50"))}


@pytest.mark.parametrize(
    ("scalar_type", "value"),
    [
        ("decimal", Decimal("1.005")),
        ("decimal", Decimal("1E+20")),
        ("decimal", float("nan")),
        ("integer", 1.5),
        ("integer", 2**63),
        ("float", "1e400"),
        ("boolean", 2),
        ("date", datetime.datetime(2026, 1, 1, 10)),
        ("date", "2026-01-01 10:00:00"),
        ("date", "2026-01-01T00:00:00.0000001"),
        ("timestamp", "soon"),
        ("timestamp", "2026-01-01T10:00:00.1234567"),
        ("timestamp", datetime.datetime.fromisoformat("9999-12-31T23:59:59-05:00")),
        ("binary", 5),
    ],
)
def test_typed_source_refuses_a_value_the_declared_type_cannot_hold(
    tmp_path: Path, scalar_type: str, value: Any
) -> None:
    column = {**MONEY, "scalarType": scalar_type}
    compile_documents([_doc("parquet", amount=column)], tmp_path)
    with pytest.raises(ValueError, match="column 'amount' is .* cannot hold"):
        _load(tmp_path, [{"sku": "a", "amount": value}])


@pytest.mark.parametrize(
    ("scalar_type", "value", "stored"),
    [
        ("boolean", "1", True),
        ("boolean", "No", False),
        ("date", "2026-01-01", datetime.date(2026, 1, 1)),
        ("date", "2026-01-01 00:00:00", datetime.date(2026, 1, 1)),
        (
            "timestamp",
            "2026-01-01T10:00:00.1234560",
            datetime.datetime(2026, 1, 1, 10, 0, 0, 123456),
        ),
    ],
)
def test_typed_source_accepts_text_that_spells_a_value(
    tmp_path: Path, scalar_type: str, value: str, stored: Any
) -> None:
    compile_documents([_doc("parquet", amount={"scalarType": scalar_type})], tmp_path)
    assert _load(tmp_path, [{"sku": "a", "amount": value}])[0]["amount"] == stored


def test_undeclared_column_with_mixed_values_keeps_their_python_text(tmp_path: Path) -> None:
    compile_documents([_doc("parquet", copy=_computed("extra", "string"))], tmp_path)
    rows = _load(tmp_path, [{"sku": "a", "extra": True}, {"sku": "b", "extra": "x"}])
    assert {row["sku"]: row["copy"] for row in rows} == {"a": "True", "b": "x"}


def test_input_that_no_model_reads_may_hold_decimals(tmp_path: Path) -> None:
    compile_documents([_doc(price=MONEY)], tmp_path)
    inputs = {"raw_prices": [{"sku": "a", "price": LONG}], "unused": [{"q": LONG}]}
    result = run_committed_artifacts(tmp_path, inputs)
    assert result.table_rows["ingested_prices"][0]["price"] == LONG


def test_typed_source_refuses_an_undeclared_decimal(tmp_path: Path) -> None:
    compile_documents([_doc("parquet", doubled=_computed("price * 2", "float"))], tmp_path)
    assert _load(tmp_path, [{"sku": "a", "price": 1.5}])[0]["doubled"] == 3.0
    with pytest.raises(ValueError, match="column 'price' holds Decimal .* declare the column"):
        _load(tmp_path, [{"sku": "a", "price": Decimal("1.5")}])


@pytest.mark.parametrize(
    ("source", "raw_name"),
    [("PRICE", "price"), ("list price", "list price"), ("raw.price", "raw.price")],
)
def test_typed_source_column_may_be_spelled_another_way(
    tmp_path: Path, source: str, raw_name: str
) -> None:
    price = {**MONEY, **_from(source, "decimal")}
    compile_documents([_doc("parquet", price=price)], tmp_path)
    assert _load(tmp_path, [{"sku": "a", raw_name: LONG}])[0]["price"] == LONG


@pytest.mark.parametrize(
    ("scalar_type", "value"),
    [
        ("date", datetime.date(2026, 1, 15)),
        ("timestamp", datetime.datetime(2026, 1, 15, 10, 30)),
    ],
)
def test_typed_source_column_with_a_cast_format_keeps_its_value(
    tmp_path: Path, scalar_type: str, value: Any
) -> None:
    sold = {**US_DATE, "scalarType": scalar_type}
    compile_documents([_doc("parquet", sold=sold)], tmp_path)
    assert _load(tmp_path, [{"sku": "a", "sold": value}])[0]["sold"] == value
    with pytest.raises(ValueError, match="column 'sold' is .* cannot hold '01/15/2026'"):
        _load(tmp_path, [{"sku": "a", "sold": "01/15/2026"}])


def test_raw_column_declared_with_two_types_is_refused(tmp_path: Path) -> None:
    doc = _doc("parquet", sold_on=_from("sold", "date"), sold_at=_from("sold", "timestamp"))
    compile_documents([doc], tmp_path)
    with pytest.raises(ValueError, match="'sold' is declared as both DATE and TIMESTAMP"):
        _load(tmp_path, [{"sku": "a", "sold": datetime.datetime(2026, 1, 1, 10)}])


def test_manifest_without_raw_types_is_refused(tmp_path: Path) -> None:
    compile_documents([_doc()], tmp_path)
    path = tmp_path / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    for node in manifest["nodes"]:
        node.pop("raw_types", None)
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="no raw_types; recompile the documents"):
        _load(tmp_path, [{"sku": "a"}])


@pytest.mark.apache_spark
def test_spark_loads_a_decimal_from_a_quoted_column_name(
    tmp_path: Path, spark_session: Any
) -> None:
    price = {**MONEY, **_from("list price", "decimal")}
    compile_documents([_doc("parquet", price=price)], tmp_path)
    engine = SparkSqlEngine(spark_session, use_temp_views=True)
    rows = run_committed_artifacts(
        tmp_path, {"raw_prices": [{"sku": "a", "list price": LONG}]}, engine=engine
    ).table_rows["ingested_prices"]
    assert rows[0]["price"] == LONG


@pytest.mark.apache_spark
@pytest.mark.parametrize("kind", ["delimited", "parquet"])
def test_spark_gets_the_same_input_types(tmp_path: Path, spark_session: Any, kind: str) -> None:
    doc = _doc(
        kind,
        price=MONEY,
        label={"scalarType": "string"},
        sold={"scalarType": "date"},
        shipped=US_DATE,
    )
    compile_documents([doc], tmp_path)
    day = datetime.date(2026, 1, 15)
    rows = [
        {"sku": 5, "price": LONG, "label": Decimal("5.0"), "sold": day, "shipped": day},
        {"sku": True, "price": 7, "label": 5.0, "sold": None, "shipped": None},
    ]
    report = run_conformance_suite(
        tmp_path,
        {"raw_prices": rows},
        {
            "duckdb": DuckDbEngine,
            "spark": lambda: SparkSqlEngine(spark_session, use_temp_views=True),
        },
    )
    assert report.passed, report.mismatches

# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq

"""Every emitted identifier is quoted per dialect; only names UMF refuses are refused."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from umf_transform.artifact_names import artifact_stem
from umf_transform.backbone import run_committed_artifacts
from umf_transform.compile import compile_documents
from umf_transform.conformance import SparkSqlEngine
from umf_transform.sql_identifiers import (
    check_identifier,
    quote_ansi,
    quote_spark,
    quote_spark_qualified,
    spark_string_literal,
)
from umf_transform.sql_runtime import adapt_sql_for_duckdb, split_sql_statements

PLAIN_ODD = [
    "order date",
    "Order",
    "select",
    'say"hi',
    "back\\slash",
    "back\\'quote",
    "line\nbreak",
]
ODD = ["order-id", *PLAIN_ODD, "tick`er"]


def _field(element_id: str, name: str, scalar: str = "string") -> dict[str, Any]:
    return {
        "id": element_id,
        "name": name,
        "kind": "field",
        "scalarType": scalar,
        "nullability": "optional",
    }


def _module(
    module_id: str,
    names: list[str],
    transform: dict[str, Any],
    *,
    key: str | None = None,
    scalars: dict[str, str] | None = None,
) -> dict[str, Any]:
    ids = [f"f{i}" for i in range(len(names))]
    record: dict[str, Any] = {
        "id": "Rec",
        "name": "Rec",
        "kind": "record",
        "members": [{"module": module_id, "element": i} for i in ids],
    }
    if key is not None:
        record["keys"] = [
            {
                "id": "pk",
                "name": "pk",
                "primary": True,
                "fields": [{"module": module_id, "element": ids[names.index(key)]}],
            }
        ]
    types = scalars or {}
    return {
        "umf": "0.10.0",
        "id": f"commerce.{module_id}",
        "vocabularies": {"umf.transform": {"version": "0.1.0"}},
        "modules": [
            {
                "id": module_id,
                "namespace": f"commerce.{module_id}",
                "extensions": {"umf.transform": transform},
                "elements": [
                    *(
                        _field(i, n, types.get(n, "string"))
                        for i, n in zip(ids, names, strict=True)
                    ),
                    record,
                ],
            }
        ],
    }


def _documents(mode: str = "merge") -> list[dict[str, Any]]:
    orders = _module(
        "orders",
        ODD,
        {
            "stage": "ingested",
            "output": {"tableName": "orders"},
            "source": {"kind": "delimited", "relation": "raw orders"},
            "ingestion": {"mode": mode, "orderBy": [{"column": "Order", "direction": "asc"}]},
        },
        key="order-id",
        scalars={"order-id": "integer"},
    )
    copy = _module(
        "order_copy",
        ["order-id", "select", 'say"hi'],
        {"stage": "gold", "output": {"tableName": "order copy"}, "dependencies": ["orders"]},
        scalars={"order-id": "integer"},
    )
    return [orders, copy]


def _row(order_id: str, order: str) -> dict[str, Any]:
    return {
        "order-id": order_id,
        "order date": "2026-01-02",
        "Order": order,
        "select": f"s{order_id}",
        'say"hi': f"h{order_id}",
        "back\\slash": f"b{order_id}",
        "back\\'quote": f"q{order_id}",
        "line\nbreak": f"l{order_id}",
        "tick`er": f"t{order_id}",
    }


ROWS = [_row("7", "b"), _row("7", "a"), _row("8", "c")]


@pytest.fixture
def compiled(tmp_path: Path) -> Path:
    out = tmp_path / "compiled"
    compile_documents(
        _documents(), out, project_name="odd_names", outputs=("sql", "dbt", "quality")
    )
    return out


def _text(root: Path, rel: str) -> str:
    return (root / rel).read_text(encoding="utf-8")


def test_quote_helpers_double_the_quote_character() -> None:
    assert quote_spark("tick`er") == "`tick``er`"
    assert quote_spark('say"hi') == '`say"hi`'
    assert quote_ansi('say"hi') == '"say""hi"'
    assert quote_ansi("tick`er") == '"tick`er"'


def test_spark_sql_quotes_every_identifier(compiled: Path) -> None:
    sql = _text(compiled, "sql/ingested_orders.sql")
    assert "CREATE OR REPLACE TABLE `ingested_orders` AS" in sql
    assert "TRY_CAST(`order-id` AS BIGINT) AS `order-id`" in sql
    for name in PLAIN_ODD:
        assert f"TRY_CAST(`{name}` AS STRING) AS `{name}`" in sql
    assert "TRY_CAST(`tick``er` AS STRING) AS `tick``er`" in sql
    assert "FROM `raw orders`" in sql
    assert "PARTITION BY `order-id` ORDER BY `Order` ASC NULLS LAST" in sql
    assert "(`order-id` IS NULL) AS _key_bad" in sql
    gold = _text(compiled, f"sql/{artifact_stem('gold_order copy')}.sql")
    assert "CREATE OR REPLACE TABLE `gold_order copy` AS" in gold
    assert "CAST(`select` AS STRING) AS `select`" in gold
    assert "FROM `ingested_orders` AS `orders`" in gold


def test_ldp_and_dbt_quote_every_identifier(compiled: Path, tmp_path: Path) -> None:
    ldp_root = tmp_path / "ldp_output"
    compile_documents(_documents("overwrite"), ldp_root, outputs=("ldp",))
    ldp = _text(ldp_root, "ldp/sql/ingested_orders.sql")
    assert "CREATE OR REFRESH MATERIALIZED VIEW `ingested_orders`" in ldp
    assert "CONSTRAINT `not_null_order_id` EXPECT (`order-id` IS NOT NULL)" in ldp
    assert "FROM LIVE.`raw orders`" in ldp
    assert "LIVE.`ingested_orders` AS `orders`" in _text(
        ldp_root, f"ldp/sql/{artifact_stem('gold_order copy')}.sql"
    )

    dbt = _text(compiled, "dbt/models/ingested_orders.sql")
    assert "{{ source('raw', 'raw orders') }}" in dbt
    assert 'TRY_CAST(`say"hi` AS STRING) AS `say"hi`' in dbt
    schema = yaml.safe_load(_text(compiled, "dbt/models/schema.yml"))
    [model] = [m for m in schema["models"] if m["name"] == "ingested_orders"]
    assert [c["name"] for c in model["columns"]] == ODD
    assert all(c["quote"] is True for c in model["columns"])


def test_duckdb_translation_turns_backticks_into_double_quotes() -> None:
    sql = "SELECT `say\"hi`, `tick``er`, 'it''s `x`' AS `s` -- `c`"
    assert adapt_sql_for_duckdb(sql) == (
        'SELECT "say""hi", "tick`er", \'it\'\'s `x`\' AS "s" -- `c`'
    )


def _expected_rows() -> list[dict[str, Any]]:
    return [
        {**_row("7", "a"), "order-id": 7},
        {**_row("8", "c"), "order-id": 8},
    ]


def _without_meta(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    stripped = [{k: v for k, v in r.items() if not k.startswith("meta_")} for r in rows]
    return sorted(stripped, key=lambda r: r["order-id"])


def _hashed(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{**row, "meta_source_checksum": "h1"} for row in rows]


def test_committed_artifacts_run_on_duckdb(compiled: Path) -> None:
    pytest.importorskip("duckdb")
    result = run_committed_artifacts(compiled, {"raw orders": _hashed(ROWS)})
    assert _without_meta(result.table_rows["ingested_orders"]) == _expected_rows()
    assert _without_meta(result.table_rows["gold_order copy"]) == [
        {"order-id": 7, "select": "s7", 'say"hi': "h7"},
        {"order-id": 8, "select": "s8", 'say"hi': "h8"},
    ]


@pytest.mark.apache_spark
def test_committed_artifacts_run_on_spark(compiled: Path, spark_session: Any) -> None:
    manifest = json.loads(_text(compiled, "manifest.json"))
    for node in manifest["nodes"]:
        node.pop("load", None)
    (compiled / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    engine = SparkSqlEngine(spark_session, use_temp_views=True)
    result = run_committed_artifacts(compiled, {"raw orders": ROWS}, engine=engine)
    assert _without_meta(result.table_rows["ingested_orders"]) == _expected_rows()


def test_refused_names() -> None:
    with pytest.raises(ValueError, match="is empty"):
        check_identifier("")
    with pytest.raises(ValueError, match="contains NUL"):
        quote_spark("order\x00id")
    with pytest.raises(ValueError, match="64 UTF-8 bytes"):
        quote_ansi("é" * 32)
    assert check_identifier("é" * 31 + "x") == "é" * 31 + "x"


@pytest.mark.parametrize(
    ("name", "message"),
    [("order\x00id", "contains NUL"), ("é" * 32, "64 UTF-8 bytes"), ("x" * 64, "64 UTF-8")],
)
def test_compile_refuses_names_umf_refuses(tmp_path: Path, name: str, message: str) -> None:
    orders = _module(
        "orders", ["order_id", name], {"stage": "ingested", "output": {"tableName": "orders"}}
    )
    with pytest.raises(ValueError, match=message):
        compile_documents([orders], tmp_path / "c", project_name="p")


def test_compile_accepts_a_63_byte_multibyte_name(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    name = "é" * 31 + "x"
    orders = _module(
        "orders", ["order_id", name], {"stage": "ingested", "output": {"tableName": "orders"}}
    )
    compile_documents([orders], tmp_path / "c", project_name="p")
    assert f"AS `{name}`" in _text(tmp_path / "c", "sql/ingested_orders.sql")
    result = run_committed_artifacts(tmp_path / "c", {"raw_orders": [{"order_id": "1", name: "v"}]})
    assert result.table_rows["ingested_orders"][0][name] == "v"


def test_hostile_node_id_and_key_stay_out_of_string_literals(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    key = "back\\'quote"
    doc = _module(
        "items",
        [key, "label"],
        {
            "stage": "ingested",
            "output": {"tableName": "it\\'s"},
            "source": {"kind": "delimited", "relation": "raw_items"},
            "ingestion": {"mode": "merge"},
        },
        key=key,
    )
    out = tmp_path / "c"
    compile_documents([doc], out, project_name="p", outputs=("sql", "dbt", "quality"))
    node = "ingested_it\\'s"
    sql = _text(out, f"sql/{artifact_stem(node)}.sql")
    assert "CREATE OR REPLACE TABLE `ingested_it\\'s` AS" in sql
    assert f"PARTITION BY {quote_spark(key)})" in sql
    messages = [line for line in sql.splitlines() if "raise_error(" in line]
    assert len(messages) == 2
    for line in messages:
        literal = line.split("raise_error(", 1)[1]
        assert "\\" not in literal
        assert literal.count("'") == 2
    assert "raise_error('ingested_it<U+005C><U+0027>s: NULL or empty primary key" in sql
    assert "(back<U+005C><U+0027>quote)')" in sql
    rows = [{key: "1", "label": "a"}, {key: "1", "label": "b"}]
    with pytest.raises(Exception, match="ingested_it<U\\+005C><U\\+0027>s: duplicate key"):
        run_committed_artifacts(out, {"raw_items": _hashed(rows)})


def test_hostile_logical_names_resolve_through_artifacts(tmp_path: Path) -> None:
    key = "back\\'quote"
    names = ["it\\'s", "../items", "items\\copy", "_umf_2e2e2f6974656d73"]
    nodes = ["ingested_" + names[0], *names[1:]]
    docs = [
        _module(
            f"items_{index}",
            [key, "label"],
            {
                "stage": "ingested",
                "nodeId": nodes[index],
                "output": {"tableName": name},
                "source": {"kind": "delimited", "relation": f"raw_items_{index}"},
                "ingestion": {"mode": "merge"},
            },
            key=key,
        )
        for index, name in enumerate(names)
    ]
    docs.append(
        _module(
            "copy",
            [key, "label"],
            {
                "stage": "gold",
                "output": {"tableName": "item_copy"},
                "dependencies": [names[1]],
            },
        )
    )
    root = tmp_path / "artifacts"
    manifest = compile_documents(docs, root, outputs=("sql", "dbt", "quality"))
    for doc in docs[:-1]:
        doc["modules"][0]["extensions"]["umf.transform"]["ingestion"]["mode"] = "overwrite"
    ldp_root = tmp_path / "ldp_output"
    ldp_manifest = compile_documents(docs, ldp_root, outputs=("ldp",))
    paths = set(manifest["files"])
    assert len({artifact_stem(name) for name in names}) == len(names)
    assert all((root / path).resolve().is_relative_to(root.resolve()) for path in paths)
    assert all(
        path.is_relative_to(root) or path.is_relative_to(ldp_root)
        for path in tmp_path.rglob("*")
        if path.is_file()
    )
    ldp = json.loads(_text(ldp_root, "ldp/pipeline.json"))
    schema = yaml.safe_load(_text(root, "dbt/models/schema.yml"))
    for name, node in zip(names, nodes, strict=True):
        stem = artifact_stem(node)
        quality_stem = artifact_stem(name)
        assert {
            f"sql/{stem}.sql",
            f"dbt/models/{stem}.sql",
            f"quality/{quality_stem}.json",
            f"quality/{quality_stem}.gx.json",
        } <= paths
        assert f"CREATE OR REPLACE TABLE {quote_spark(node)} AS" in _text(root, f"sql/{stem}.sql")
        assert f"ldp/sql/{stem}.sql" in ldp_manifest["files"]
        assert {"file": {"path": f"sql/{stem}.sql"}} in ldp["libraries"]
        assert any(model["name"] == stem for model in schema["models"])
    assert f"ref('{artifact_stem(nodes[1])}')" in _text(root, "dbt/models/gold_item_copy.sql")
    assert f"FROM {quote_spark(nodes[1])}" in _text(root, "sql/gold_item_copy.sql")
    inputs = {
        f"raw_items_{index}": _hashed([{key: str(index), "label": "item"}])
        for index in range(len(names))
    }
    result = run_committed_artifacts(root, inputs)
    assert result.success
    for index, node in enumerate(nodes):
        assert result.table_rows[node][0][key] == str(index)
    assert result.table_rows["gold_item_copy"] == [{key: "1", "label": "item"}]
    assert all(
        report.raw_quality.passed and report.output_quality.passed
        for report in result.stage_reports
        if report.role == "ingested"
    )


def test_spark_string_literal_escapes_backslash_then_quote() -> None:
    assert spark_string_literal("a\\'b") == "'a\\\\\\'b'"
    assert spark_string_literal("^\\d+$") == "'^\\\\d+$'"


def test_qualified_relation_quotes_each_part() -> None:
    assert quote_spark_qualified("main.raw.orders") == "`main`.`raw`.`orders`"
    assert quote_spark_qualified("main.`Odd.Name`") == "`main`.`Odd.Name`"
    assert quote_spark_qualified("raw orders") == "`raw orders`"
    assert quote_spark_qualified("a." + "é" * 31 + "x") == "`a`.`" + "é" * 31 + "x`"
    for bad, reason in (
        ("main..orders", "is empty"),
        ("`main", "unterminated"),
        ("a." + "é" * 32, "64"),
    ):
        with pytest.raises(ValueError, match=reason):
            quote_spark_qualified(bad)


def test_zero_suffixed_device_names_are_hex_encoded() -> None:
    encoded = ("com0", "lpt0")
    for name in encoded:
        stem = artifact_stem(name)
        assert stem.startswith("_umf_")
        assert bytes.fromhex(stem.removeprefix("_umf_")) == name.encode("utf-8")
        assert stem != name
    safe = ("commas", "orders", "com10")
    stems = [artifact_stem(name) for name in (*safe, *encoded)]
    assert stems[: len(safe)] == list(safe)
    assert len(set(stems)) == len(stems)


def _dotted_documents() -> list[dict[str, Any]]:
    return [
        _module(
            "orders",
            ["order-id", "select"],
            {
                "stage": "ingested",
                "output": {"tableName": "orders"},
                "source": {"kind": "delimited", "relation": "memory.raw.orders"},
            },
            scalars={"order-id": "integer"},
        )
    ]


def test_dotted_relation_is_quoted_per_part_in_every_target(tmp_path: Path) -> None:
    out = tmp_path / "c"
    compile_documents(_dotted_documents(), out, project_name="p")
    assert "FROM `memory`.`raw`.`orders`" in _text(out, "sql/ingested_orders.sql")
    assert "FROM `memory`.`raw`.`orders`" in _text(out, "ldp/sql/ingested_orders.sql")
    assert "LIVE." not in _text(out, "ldp/sql/ingested_orders.sql")
    assert "{{ source('raw', 'orders') }}" in _text(out, "dbt/models/ingested_orders.sql")


def test_dbt_sources_yml_splits_qualified_relations(tmp_path: Path) -> None:
    out = tmp_path / "c"
    compile_documents(_dotted_documents(), out, project_name="p")
    sources = yaml.safe_load(_text(out, "dbt/models/sources.yml"))
    [catalog_source] = sources["sources"]
    assert catalog_source == {
        "name": "raw",
        "database": "memory",
        "schema": "raw",
        "tables": [{"name": "orders", "identifier": "orders"}],
    }
    assert "{{ source('raw', 'orders') }}" in _text(out, "dbt/models/ingested_orders.sql")

    schema_only = _module(
        "orders",
        ["order-id", "select"],
        {
            "stage": "ingested",
            "output": {"tableName": "orders"},
            "source": {"kind": "delimited", "relation": "analytics.orders"},
        },
        scalars={"order-id": "integer"},
    )
    out2 = tmp_path / "two"
    compile_documents([schema_only], out2, project_name="p")
    sources2 = yaml.safe_load(_text(out2, "dbt/models/sources.yml"))
    [schema_source] = sources2["sources"]
    assert schema_source == {
        "name": "analytics",
        "schema": "analytics",
        "tables": [{"name": "orders", "identifier": "orders"}],
    }
    assert "database" not in schema_source
    assert "{{ source('analytics', 'orders') }}" in _text(out2, "dbt/models/ingested_orders.sql")


def test_dbt_sources_quote_and_escape_odd_relation_parts(tmp_path: Path) -> None:
    documents = [
        _module(
            f"t{i}",
            ["order-id"],
            {
                "stage": "ingested",
                "output": {"tableName": f"t{i}"},
                "source": {"kind": "delimited", "relation": relation},
            },
            scalars={"order-id": "integer"},
        )
        for i, relation in enumerate(["main.`Odd.Name`", "`Odd Db`.raw.orders"])
    ]
    out = tmp_path / "c"
    compile_documents(documents, out, project_name="p")
    sources = yaml.safe_load(_text(out, "dbt/models/sources.yml"))
    by_name = {s["name"]: s for s in sources["sources"]}
    assert by_name["main"]["tables"] == [
        {"name": "Odd_x2e_Name", "identifier": "Odd.Name", "quoting": {"identifier": True}}
    ]
    assert by_name["raw"]["database"] == "Odd Db"
    assert by_name["raw"]["quoting"] == {"database": True}
    assert "{{ source('main', 'Odd_x2e_Name') }}" in _text(out, "dbt/models/ingested_t0.sql")
    assert "{{ source('raw', 'orders') }}" in _text(out, "dbt/models/ingested_t1.sql")


def test_dotted_relation_runs_on_duckdb(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    out = tmp_path / "c"
    compile_documents(_dotted_documents(), out, project_name="p")
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA raw")
    conn.execute(
        'CREATE TABLE raw.orders ("order-id" VARCHAR, "select" VARCHAR,'
        " meta_source_checksum VARCHAR, meta_source_offset BIGINT,"
        " meta_snapshot_dt TIMESTAMP, meta_load_dt TIMESTAMP)"
    )
    conn.execute("INSERT INTO raw.orders VALUES ('7', 's', NULL, NULL, NULL, NULL)")
    for stmt in split_sql_statements(_text(out, "sql/ingested_orders.sql")):
        conn.execute(adapt_sql_for_duckdb(stmt))
    assert conn.execute('SELECT "order-id", "select" FROM ingested_orders').fetchall() == [(7, "s")]

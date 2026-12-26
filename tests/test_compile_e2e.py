"""End-to-end compilation tests using fabricated commerce UMF 0.10.0 documents."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from umf_quality import (
    Expectation,
    ExpectationSuite,
    QualityStage,
    Severity,
    TabularQualityExecutor,
)
from umf_transform.adapter import (
    ColumnTransform,
    build_logical_plan,
    parse_transform_document,
)
from umf_transform.artifact_names import artifact_stem
from umf_transform.compile import compile_documents
from umf_transform.emitters.sql import sql_type_for


def _customers_doc(mode: str = "merge") -> dict[str, object]:
    return {
        "umf": "0.10.0",
        "id": "commerce.customers",
        "vocabularies": {
            "umf.transform": {"version": "0.1.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": "customers",
                "namespace": "commerce.customers",
                "extensions": {
                    "umf.transform": {
                        "stage": "ingested",
                        "output": {"tableName": "customers"},
                        "source": {
                            "kind": "delimited",
                            "relation": "raw_customers",
                        },
                        "ingestion": {
                            "mode": mode,
                            "orderBy": ["_load_ts"],
                        },
                    }
                },
                "elements": [
                    {
                        "id": "customer_id",
                        "name": "customer_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {},
                    },
                    {
                        "id": "tier",
                        "name": "tier",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "allowedValues": [
                            {"string": "standard"},
                            {"string": "preferred"},
                            {"string": "enterprise"},
                        ],
                        "extensions": {},
                    },
                    {
                        "id": "signup_date",
                        "name": "signup_date",
                        "kind": "field",
                        "scalarType": "date",
                        "nullability": "required",
                        "extensions": {
                            "umf.transform": {
                                "castFormat": "yyyy-MM-dd",
                                "fallbackFormats": ["MM/dd/yyyy"],
                            }
                        },
                    },
                    {
                        "id": "Customer",
                        "name": "Customer",
                        "kind": "record",
                        "members": [
                            {"module": "customers", "element": "customer_id"},
                            {"module": "customers", "element": "tier"},
                            {"module": "customers", "element": "signup_date"},
                        ],
                        "keys": [
                            {
                                "id": "pk_customer",
                                "name": "pk_customer",
                                "primary": True,
                                "fields": [{"module": "customers", "element": "customer_id"}],
                            }
                        ],
                        "extensions": {},
                    },
                ],
            }
        ],
    }


def _orders_doc() -> dict[str, object]:
    return {
        "umf": "0.10.0",
        "id": "commerce.orders",
        "vocabularies": {
            "umf.transform": {"version": "0.1.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": "orders",
                "namespace": "commerce.orders",
                "extensions": {
                    "umf.transform": {
                        "stage": "ingested",
                        "output": {"tableName": "orders"},
                        "source": {
                            "kind": "delimited",
                            "relation": "raw_orders",
                        },
                        "ingestion": {"mode": "overwrite"},
                        "foreignKeys": [
                            {
                                "column": "customer_id",
                                "referencesTable": "customers",
                                "referencesColumn": "customer_id",
                            }
                        ],
                    }
                },
                "elements": [
                    {
                        "id": "order_id",
                        "name": "order_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {},
                    },
                    {
                        "id": "customer_id",
                        "name": "customer_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {},
                    },
                    {
                        "id": "total_cents",
                        "name": "total_cents",
                        "kind": "field",
                        "scalarType": "integer",
                        "nullability": "required",
                        "facets": {
                            "range": {
                                "min": {"integerToken": "0"},
                                "max": {"integerToken": "10000000"},
                                "minInclusive": True,
                                "maxInclusive": True,
                            }
                        },
                        "extensions": {},
                    },
                    {
                        "id": "shipping_region",
                        "name": "shipping_region",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "absent-allowed",
                        "extensions": {
                            "umf.quality": {
                                "contextualNullability": {"raw": True, "ingested": False}
                            }
                        },
                    },
                    {
                        "id": "Order",
                        "name": "Order",
                        "kind": "record",
                        "members": [
                            {"module": "orders", "element": "order_id"},
                            {"module": "orders", "element": "customer_id"},
                            {"module": "orders", "element": "total_cents"},
                            {"module": "orders", "element": "shipping_region"},
                        ],
                        "keys": [
                            {
                                "id": "pk_order",
                                "name": "pk_order",
                                "primary": True,
                                "fields": [{"module": "orders", "element": "order_id"}],
                            }
                        ],
                        "extensions": {},
                    },
                ],
            }
        ],
    }


def _customer_order_summary_doc() -> dict[str, object]:
    return {
        "umf": "0.10.0",
        "id": "commerce.customer_order_summary",
        "vocabularies": {
            "umf.transform": {"version": "0.1.0"},
            "umf.quality": {"version": "0.1.0"},
        },
        "modules": [
            {
                "id": "customer_order_summary",
                "namespace": "commerce.gold",
                "extensions": {
                    "umf.transform": {
                        "stage": "gold",
                        "output": {"tableName": "customer_order_summary"},
                        "dependencies": [
                            {"module": "customers"},
                            {"module": "orders"},
                        ],
                        "baseTable": "customers",
                        "baseAlias": "c",
                        "joins": [
                            {
                                "table": "orders",
                                "alias": "o",
                                "joinType": "LEFT",
                                "on": "c.customer_id = o.customer_id",
                            }
                        ],
                        "survivorship": {
                            "strategy": "coalesce",
                            "rules": [
                                {
                                    "column": "preferred_tier",
                                    "sources": ["c.tier"],
                                    "default": "'standard'",
                                }
                            ],
                        },
                        "groupBy": ["c.customer_id", "COALESCE(c.tier, 'standard')"],
                    }
                },
                "elements": [
                    {
                        "id": "customer_id",
                        "name": "customer_id",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {
                            "umf.transform": {"derivation": {"expression": "c.customer_id"}}
                        },
                    },
                    {
                        "id": "preferred_tier",
                        "name": "preferred_tier",
                        "kind": "field",
                        "scalarType": "string",
                        "nullability": "required",
                        "extensions": {},
                    },
                    {
                        "id": "order_count",
                        "name": "order_count",
                        "kind": "field",
                        "scalarType": "integer",
                        "nullability": "required",
                        "extensions": {
                            "umf.transform": {"derivation": {"expression": "COUNT(o.order_id)"}}
                        },
                    },
                    {
                        "id": "total_spend_cents",
                        "name": "total_spend_cents",
                        "kind": "field",
                        "scalarType": "integer",
                        "nullability": "required",
                        "extensions": {
                            "umf.transform": {
                                "derivation": {"expression": "COALESCE(SUM(o.total_cents), 0)"}
                            }
                        },
                    },
                    {
                        "id": "CustomerOrderSummary",
                        "name": "CustomerOrderSummary",
                        "kind": "record",
                        "members": [
                            {"module": "customer_order_summary", "element": "customer_id"},
                            {"module": "customer_order_summary", "element": "preferred_tier"},
                            {"module": "customer_order_summary", "element": "order_count"},
                            {"module": "customer_order_summary", "element": "total_spend_cents"},
                        ],
                        "keys": [
                            {
                                "id": "pk_summary",
                                "name": "pk_summary",
                                "primary": True,
                                "fields": [
                                    {"module": "customer_order_summary", "element": "customer_id"}
                                ],
                            }
                        ],
                        "extensions": {},
                    },
                ],
            }
        ],
    }


def _suite_from_json(path: Path) -> ExpectationSuite:
    payload = json.loads(path.read_text(encoding="utf-8"))
    expectations = [
        Expectation(
            expectation_type=item["type"],
            kwargs=item["kwargs"],
            stage=QualityStage(item["stage"]),
            severity=Severity(item["severity"]),
            description=item.get("description"),
            source=item.get("source", "baseline"),
        )
        for item in payload["expectations"]
    ]
    return ExpectationSuite(
        name=payload["name"],
        document_id=payload["document_id"],
        record_name=payload["record_name"],
        context=payload.get("context"),
        metadata=payload.get("metadata", {}),
        expectations=expectations,
    )


def test_compile_e2e_determinism_sql_dbt_and_quality(tmp_path: Path) -> None:
    docs = [_customer_order_summary_doc(), _orders_doc(), _customers_doc()]
    out1 = tmp_path / "run1"
    out2 = tmp_path / "run2"

    manifest1, manifest2 = (
        compile_documents(
            docs, out, project_name="commerce_pipe", outputs=("sql", "dbt", "quality")
        )
        for out in (out1, out2)
    )

    # Byte-identical manifest and emitted artifacts
    assert (out1 / "manifest.json").read_bytes() == (out2 / "manifest.json").read_bytes()
    assert manifest1 == manifest2

    for relpath, info in manifest1["files"].items():
        bytes1 = (out1 / relpath).read_bytes()
        bytes2 = (out2 / relpath).read_bytes()
        assert bytes1 == bytes2
        assert hashlib.sha256(bytes1).hexdigest() == info["sha256"]
        assert len(bytes1) == info["bytes"]

    # Check direct SQL artifacts
    cust_sql = (out1 / "sql/ingested_customers.sql").read_text(encoding="utf-8")
    expected_cast = (
        "CAST(COALESCE(TRY_TO_TIMESTAMP(`signup_date`, 'yyyy-MM-dd'), "
        "TRY_TO_TIMESTAMP(`signup_date`, 'MM/dd/yyyy')) AS DATE)"
    )
    assert expected_cast in cust_sql
    assert (
        "RANK() OVER (PARTITION BY `customer_id` ORDER BY `_load_ts` DESC NULLS LAST)" in cust_sql
    )

    gold_sql = (out1 / "sql/gold_customer_order_summary.sql").read_text(encoding="utf-8")
    assert "CAST(COALESCE(c.tier, 'standard') AS STRING) AS `preferred_tier`" in gold_sql
    assert "LEFT JOIN `ingested_orders` AS `o` ON c.customer_id = o.customer_id" in gold_sql
    assert "GROUP BY c.customer_id, COALESCE(c.tier, 'standard')" in gold_sql

    # Check dbt artifacts
    schema_yml = (out1 / "dbt/models/schema.yml").read_text(encoding="utf-8")
    assert "to: ref('ingested_customers')" in schema_yml
    assert 'values: ["standard", "preferred", "enterprise"]' in schema_yml
    # Single-column primary keys get a dbt-core ``unique`` test after ``not_null``.
    for model, pk in (
        ("ingested_customers", "customer_id"),
        ("ingested_orders", "order_id"),
        ("gold_customer_order_summary", "customer_id"),
    ):
        block = schema_yml.split(f"  - name: {model}\n", 1)[1].split("\n  - name: ", 1)[0]
        column = block.split(f"      - name: {pk}\n", 1)[1].split("\n      - name: ", 1)[0]
        assert (
            column
            == "        quote: true\n        data_tests:\n          - not_null\n          - unique"
        )

    dbt_gold_sql = (out1 / "dbt/models/gold_customer_order_summary.sql").read_text(encoding="utf-8")
    assert "{{ ref('ingested_customers') }} AS `c`" in dbt_gold_sql
    assert "LEFT JOIN {{ ref('ingested_orders') }} AS `o`" in dbt_gold_sql

    dbt_cust_sql = (out1 / "dbt/models/ingested_customers.sql").read_text(encoding="utf-8")
    assert "{{ source('raw', 'raw_customers') }}" in dbt_cust_sql

    # Evaluate compiled quality suites against fabricated rows
    orders_suite = _suite_from_json(out1 / "quality/orders.json")
    executor = TabularQualityExecutor()

    passing_orders = [
        {
            "order_id": "O-1",
            "customer_id": "C-1",
            "total_cents": 1500,
            "shipping_region": "us-east",
        }
    ]
    assert executor.evaluate(orders_suite, passing_orders, stage="ingested").passed is True

    failing_orders = [
        {
            "order_id": "O-1",
            "customer_id": "C-1",
            "total_cents": -10,
            "shipping_region": None,
        }
    ]
    failed = executor.evaluate(orders_suite, failing_orders, stage="ingested")
    assert failed.passed is False
    failed_types = {r.expectation.expectation_type for r in failed.failed_results()}
    assert {
        "expect_column_values_to_be_between",
        "expect_column_values_to_not_be_null",
    } <= failed_types


@pytest.mark.parametrize(
    ("mode", "digest"),
    [
        ("overwrite", "92f3c43b41bdad8837b60005230235774a7cd28cf4feaa5079bcca83508dca42"),
        ("append", "1d44810461d3e2f01f46c1952333094a89d5987e25d63528ec60c5d68c1631f6"),
    ],
)
def test_compile_e2e_emits_ldp_and_gx_suites(tmp_path: Path, mode: str, digest: str) -> None:
    docs = [_customer_order_summary_doc(), _orders_doc(), _customers_doc(mode)]
    out_dir = tmp_path / "artifacts"
    manifest = compile_documents(docs, out_dir, project_name="commerce_pipe")

    assert "ldp/pipeline.json" in manifest["files"]
    assert hashlib.sha256((out_dir / "manifest.json").read_bytes()).hexdigest() == digest
    ldp_orders = (out_dir / "ldp/sql/ingested_orders.sql").read_text(encoding="utf-8")
    assert "CREATE OR REFRESH" in ldp_orders
    assert "CONSTRAINT" in ldp_orders
    ldp_gold = (out_dir / "ldp/sql/gold_customer_order_summary.sql").read_text(encoding="utf-8")
    assert "LIVE.`ingested_customers`" in ldp_gold
    assert "LIVE.`ingested_orders`" in ldp_gold

    gx_orders = json.loads((out_dir / "quality/orders.gx.json").read_text(encoding="utf-8"))
    assert gx_orders["expectation_suite_name"] == "Order_quality_suite"
    assert len(gx_orders["expectations"]) > 0


def test_primary_key_gets_not_null_even_when_field_is_nullable(tmp_path: Path) -> None:
    doc = _customers_doc()
    elements = doc["modules"][0]["elements"]  # type: ignore[index]
    for elem in elements:
        if elem["id"] == "customer_id":
            elem["nullability"] = "absent-allowed"
    record = {
        "id": "Customer",
        "name": "Customer",
        "kind": "record",
        "members": [{"module": "customers", "element": e["id"]} for e in elements],
        "keys": [
            {
                "id": "pk_customer",
                "primary": True,
                "fields": [{"module": "customers", "element": "customer_id"}],
            },
            {
                "id": "uq_tier",
                "fields": [{"module": "customers", "element": "tier"}],
            },
        ],
    }
    elements.append(record)
    for elem in elements:
        if elem["id"] == "tier":
            elem["nullability"] = "absent-allowed"
    compile_documents([doc], tmp_path, project_name="commerce_pipe", outputs=("dbt",))
    schema_yml = (tmp_path / "dbt/models/schema.yml").read_text(encoding="utf-8")
    block = schema_yml.split("      - name: customer_id\n", 1)[1].split("\n      - name: ", 1)[0]
    assert (
        block
        == "        quote: true\n        data_tests:\n          - not_null\n          - unique"
    )
    # Nullable alternate key: ``unique`` alone, with a well-formed data_tests header.
    tier = schema_yml.split("      - name: tier\n", 1)[1].split("\n      - name: ", 1)[0]
    assert tier.startswith("        quote: true\n        data_tests:\n          - accepted_values:")
    assert tier.endswith("          - unique")
    assert "not_null" not in tier


@pytest.mark.parametrize("setting", ["nodeId", "tableName"])
def test_output_names_stay_inside_the_output_directory(tmp_path: Path, setting: str) -> None:
    doc: Any = _orders_doc()
    ext = doc["modules"][0]["extensions"]["umf.transform"]
    target = ext if setting == "nodeId" else ext["output"]
    target[setting] = "../../orders"
    root = tmp_path / "a" / "b"
    manifest = compile_documents([doc], root, project_name="commerce_pipe")
    assert all((root / name).resolve().is_relative_to(root.resolve()) for name in manifest["files"])
    assert set(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()) == {
        *manifest["files"],
        "manifest.json",
    }
    assert all(p.is_relative_to(root) for p in tmp_path.rglob("*") if p.is_file())
    node = next(n for n in manifest["nodes"] if n["role"] == "ingested")
    assert node["node_id" if setting == "nodeId" else "table_name"] == target[setting]


def test_output_paths_must_resolve_inside_the_output_directory(tmp_path: Path) -> None:
    out, elsewhere = tmp_path / "out", tmp_path / "elsewhere"
    out.mkdir()
    elsewhere.mkdir()
    (out / "sql").symlink_to(elsewhere)
    with pytest.raises(ValueError, match="outside the output directory"):
        compile_documents([_orders_doc()], out, project_name="commerce_pipe")
    assert list(elsewhere.iterdir()) == []
    assert [p.name for p in out.iterdir()] == ["sql"]


@pytest.mark.parametrize(
    ("precision", "scale"),
    [("10", 2), (0, 0), (39, 2), (4, 5), (True, 0), (10, "2"), (10, -1), (1, None)],
)
def test_invalid_decimal_facets_are_refused(precision: Any, scale: Any) -> None:
    col = ColumnTransform("total", "decimal", precision=precision, scale=scale)
    with pytest.raises(ValueError, match="column 'total'"):
        sql_type_for(col)


@pytest.mark.parametrize("position", [1, 2])
@pytest.mark.parametrize("facets", [{"precision": 99}, {"precision": "x"}, {"scale": 20}])
def test_invalid_decimal_facets_are_refused_where_no_cast_is_rendered(
    tmp_path: Path, position: int, facets: dict[str, Any]
) -> None:
    docs: list[Any] = [_customers_doc(), _orders_doc(), _customer_order_summary_doc()]
    column = docs[position]["modules"][0]["elements"][2]
    column.update({"scalarType": "decimal", "facets": facets})
    column["extensions"] = {"umf.transform": {"expression": "1.5"}}
    with pytest.raises(ValueError, match=f"column '{column['name']}'"):
        compile_documents(docs, tmp_path, project_name="commerce_pipe")


def test_valid_decimal_facets_render() -> None:
    assert sql_type_for(ColumnTransform("total", "decimal", precision=10, scale=2)) == (
        "DECIMAL(10, 2)"
    )
    assert sql_type_for(ColumnTransform("total", "decimal")) == "DECIMAL(18, 2)"


@pytest.mark.parametrize(
    ("setting", "first", "second"),
    [
        ("tableName", "orders", "orders"),
        ("tableName", "orders", "Orders"),
        ("nodeId", "orders_model", "orders_model"),
    ],
)
def test_shared_model_names_are_refused(
    tmp_path: Path, setting: str, first: str, second: str
) -> None:
    docs: list[Any] = [_orders_doc(), _customers_doc()]
    for doc, name in zip(docs, (first, second), strict=True):
        ext = doc["modules"][0]["extensions"]["umf.transform"]
        (ext if setting == "nodeId" else ext["output"])[setting] = name
    with pytest.raises(ValueError, match="compared without case") as refused:
        compile_documents(docs, tmp_path / "out", project_name="commerce_pipe")
    assert all(name in str(refused.value) for name in ("commerce.orders", "commerce.customers"))


@pytest.mark.parametrize(("first", "second"), [("orders", "Orders.gx"), ("orders.gx", "orders")])
def test_quality_artifact_suffixes_do_not_collide(tmp_path: Path, first: str, second: str) -> None:
    docs: list[Any] = [_orders_doc(), _customers_doc("overwrite")]
    for doc, name in zip(docs, (first, second), strict=True):
        doc["modules"][0]["extensions"]["umf.transform"]["output"]["tableName"] = name
    manifest = compile_documents(docs, tmp_path)
    paths = [
        f"quality/{artifact_stem(name)}{suffix}"
        for name in (first, second)
        for suffix in (".json", ".gx.json")
    ]
    assert len(set(paths)) == 4
    assert all(path in manifest["files"] for path in paths)


@pytest.mark.parametrize("node_id", ["customers", "Customers"])
def test_table_name_that_is_another_node_id_is_refused(tmp_path: Path, node_id: str) -> None:
    docs: list[Any] = [_orders_doc(), _customers_doc()]
    docs[0]["modules"][0]["extensions"]["umf.transform"]["nodeId"] = node_id
    for ordered in (docs, docs[::-1]):
        with pytest.raises(ValueError, match="compared without case") as refused:
            compile_documents(ordered, tmp_path / "out", project_name="commerce_pipe")
        assert all(name in str(refused.value) for name in ("commerce.orders", "commerce.customers"))


def test_repeated_spec_is_refused() -> None:
    spec = parse_transform_document(_orders_doc())
    with pytest.raises(ValueError, match="tableName of document"):
        build_logical_plan([spec, spec])


@pytest.mark.parametrize(
    ("relation", "extra"),
    [
        ("ingested_orders", []),
        ("Ingested_Orders", ["Ingested_Orders"]),
        ("Gold_Customer_Order_Summary", ["Gold_Customer_Order_Summary"]),
    ],
)
def test_gold_source_relation_is_a_model_only_under_its_exact_node_id(
    tmp_path: Path, relation: str, extra: list[str]
) -> None:
    gold: Any = _customer_order_summary_doc()
    settings = gold["modules"][0]["extensions"]["umf.transform"]
    settings["source"] = {"kind": "delimited", "relation": relation}
    docs = [_customers_doc(), _orders_doc(), gold]
    for ordered in (docs, docs[::-1]):
        manifest = compile_documents(ordered, tmp_path, outputs=("sql", "dbt", "quality"))
        nodes = {node["node_id"]: node for node in manifest["nodes"]}
        assert nodes["ingested_orders"]["role"] == "ingested"
        assert nodes["gold_customer_order_summary"]["depends_on"] == [
            *extra,
            "ingested_customers",
            "ingested_orders",
        ]


@pytest.mark.parametrize(
    ("relation", "dependencies", "joined", "base"),
    [
        ("customers", ["customers", "orders"], False, "customers"),
        ("ingested_customers", ["ingested_customers", "ingested_orders"], False, "customers"),
        ("customers", ["orders", "customers"], False, "orders"),
        ("customers", ["customers"], True, "customers"),
    ],
)
def test_gold_without_a_base_table_selects_from_its_first_dependency(
    tmp_path: Path, relation: str, dependencies: list[str], joined: bool, base: str
) -> None:
    gold: Any = _customer_order_summary_doc()
    settings = gold["modules"][0]["extensions"]["umf.transform"]
    del settings["baseTable"]
    if not joined:
        del settings["joins"]
    settings["dependencies"] = dependencies
    settings["source"] = {"kind": "table", "relation": relation}
    compile_documents([_orders_doc(), _customers_doc("overwrite"), gold], tmp_path)
    for folder, expected in (
        ("sql", f"`ingested_{base}`"),
        ("dbt/models", f"{{{{ ref('ingested_{base}') }}}}"),
        ("ldp/sql", f"LIVE.`ingested_{base}`"),
    ):
        text = (tmp_path / folder / "gold_customer_order_summary.sql").read_text(encoding="utf-8")
        assert f"\nFROM {expected} AS `c`\n" in text


@pytest.mark.parametrize(
    "derivation",
    [
        {"candidates": [{"sourceRef": {"module": "orders", "element": "order_id"}}]},
        {"candidates": []},
        {"joinVia": "customer_id"},
        {"expression": {"op": "count"}},
    ],
)
def test_uncompiled_gold_derivation_without_an_expression_is_refused(
    tmp_path: Path, derivation: dict[str, Any]
) -> None:
    doc: Any = _customer_order_summary_doc()
    column = next(e for e in doc["modules"][0]["elements"] if e["id"] == "order_count")
    column["extensions"] = {"umf.transform": {"derivation": derivation}}
    docs = [doc, _orders_doc(), _customers_doc()]
    with pytest.raises(ValueError, match="'customer_order_summary', column 'order_count'"):
        compile_documents(docs, tmp_path, project_name="commerce_pipe")

    column["extensions"]["umf.transform"]["derivation"] = {
        **derivation,
        "expression": "COUNT(o.order_id)",
    }
    compile_documents(docs, tmp_path, outputs=("sql",))
    gold_sql = (tmp_path / "sql/gold_customer_order_summary.sql").read_text(encoding="utf-8")
    assert "CAST(COUNT(o.order_id) AS BIGINT) AS `order_count`" in gold_sql


def _cust_module_doc() -> dict[str, Any]:
    text = json.dumps(_customers_doc("overwrite")).replace(
        '"module": "customers"', '"module": "cust"'
    )
    doc = json.loads(text)
    doc["modules"][0]["id"] = "cust"
    return doc


def test_dependency_by_module_id(tmp_path: Path) -> None:
    summary: Any = _customer_order_summary_doc()
    summary_ext = summary["modules"][0]["extensions"]["umf.transform"]
    summary_ext["dependencies"] = [{"module": "cust"}, {"module": "orders"}]
    copy = {
        "umf": "0.10.0",
        "id": "commerce.customer_copy",
        "modules": [
            {
                "id": "customer_copy",
                "extensions": {
                    "umf.transform": {"stage": "gold", "dependencies": [{"module": "cust"}]}
                },
                "elements": [{"id": "customer_id", "kind": "field", "scalarType": "string"}],
            }
        ],
    }
    manifest = compile_documents([summary, copy, _orders_doc(), _cust_module_doc()], tmp_path)

    depends_on = {node["node_id"]: node["depends_on"] for node in manifest["nodes"]}
    assert depends_on["gold_customer_order_summary"] == ["ingested_customers", "ingested_orders"]
    assert depends_on["gold_customer_copy"] == ["ingested_customers"]
    summary_sql = (tmp_path / "sql/gold_customer_order_summary.sql").read_text(encoding="utf-8")
    assert "-- Dependencies: customers, orders\n" in summary_sql
    for path, relation in (
        ("sql", "`ingested_customers`"),
        ("dbt/models", "{{ ref('ingested_customers') }}"),
        ("ldp/sql", "LIVE.`ingested_customers`"),
    ):
        text = (tmp_path / path / "gold_customer_copy.sql").read_text(encoding="utf-8")
        assert f"FROM {relation} AS `customers`" in text


def test_ambiguous_module_id_dependency_is_refused(tmp_path: Path) -> None:
    other = _cust_module_doc()
    other["modules"][0]["extensions"]["umf.transform"]["output"]["tableName"] = "customers_eu"
    summary: Any = _customer_order_summary_doc()
    summary_ext = summary["modules"][0]["extensions"]["umf.transform"]
    summary_ext["dependencies"] = [{"module": "cust"}]
    docs = [summary, _orders_doc(), _cust_module_doc(), other]
    with pytest.raises(ValueError, match=r"'cust'.*customers, customers_eu"):
        compile_documents(docs, tmp_path)


def test_base_table_is_not_resolved_as_module_id(tmp_path: Path) -> None:
    summary: Any = _customer_order_summary_doc()
    summary["modules"][0]["extensions"]["umf.transform"]["baseTable"] = "cust"
    with pytest.raises(ValueError, match="unknown upstream dependency 'cust'"):
        compile_documents([summary, _orders_doc(), _cust_module_doc()], tmp_path)

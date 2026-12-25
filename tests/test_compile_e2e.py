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
from umf_transform.compile import compile_documents
from umf_transform.emitters.sql import sql_type_for


def _customers_doc() -> dict[str, object]:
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
                            "mode": "merge",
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

    manifest1 = compile_documents(docs, out1, project_name="commerce_pipe")
    manifest2 = compile_documents(docs, out2, project_name="commerce_pipe")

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
        "CAST(COALESCE(TRY_TO_TIMESTAMP(signup_date, 'yyyy-MM-dd'), "
        "TRY_TO_TIMESTAMP(signup_date, 'MM/dd/yyyy')) AS DATE)"
    )
    assert expected_cast in cust_sql
    assert "RANK() OVER (PARTITION BY customer_id ORDER BY _load_ts DESC NULLS LAST)" in cust_sql

    gold_sql = (out1 / "sql/gold_customer_order_summary.sql").read_text(encoding="utf-8")
    assert "COALESCE(c.tier, 'standard') AS preferred_tier" in gold_sql
    assert "LEFT JOIN ingested_orders AS o ON c.customer_id = o.customer_id" in gold_sql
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
        assert column == "        data_tests:\n          - not_null\n          - unique"

    dbt_gold_sql = (out1 / "dbt/models/gold_customer_order_summary.sql").read_text(encoding="utf-8")
    assert "{{ ref('ingested_customers') }} AS c" in dbt_gold_sql
    assert "LEFT JOIN {{ ref('ingested_orders') }} AS o" in dbt_gold_sql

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


def test_compile_e2e_emits_ldp_and_gx_suites(tmp_path: Path) -> None:
    docs = [_customer_order_summary_doc(), _orders_doc(), _customers_doc()]
    out_dir = tmp_path / "artifacts"
    manifest = compile_documents(docs, out_dir, project_name="commerce_pipe")

    assert "ldp/pipeline.json" in manifest["files"]
    ldp_orders = (out_dir / "ldp/sql/ingested_orders.sql").read_text(encoding="utf-8")
    assert "CREATE OR REFRESH" in ldp_orders
    assert "CONSTRAINT" in ldp_orders
    ldp_gold = (out_dir / "ldp/sql/gold_customer_order_summary.sql").read_text(encoding="utf-8")
    assert "LIVE.ingested_customers" in ldp_gold
    assert "LIVE.ingested_orders" in ldp_gold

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
    compile_documents([doc], tmp_path, project_name="commerce_pipe")
    schema_yml = (tmp_path / "dbt/models/schema.yml").read_text(encoding="utf-8")
    block = schema_yml.split("      - name: customer_id\n", 1)[1].split("\n      - name: ", 1)[0]
    assert block == "        data_tests:\n          - not_null\n          - unique"
    # Nullable alternate key: ``unique`` alone, with a well-formed data_tests header.
    tier = schema_yml.split("      - name: tier\n", 1)[1].split("\n      - name: ", 1)[0]
    assert tier.startswith("        data_tests:\n          - accepted_values:")
    assert tier.endswith("          - unique")
    assert "not_null" not in tier


@pytest.mark.parametrize("setting", ["nodeId", "tableName"])
def test_output_names_stay_inside_the_output_directory(tmp_path: Path, setting: str) -> None:
    doc: Any = _orders_doc()
    ext = doc["modules"][0]["extensions"]["umf.transform"]
    target = ext if setting == "nodeId" else ext["output"]
    target[setting] = "../../orders"
    with pytest.raises(ValueError, match=rf"commerce\.orders.*{setting}.*\.\./\.\./orders"):
        compile_documents([doc], tmp_path / "a" / "b", project_name="commerce_pipe")
    assert list(tmp_path.iterdir()) == []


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
        ("tableName", "orders", "Orders.gx"),
        ("tableName", "orders.gx", "orders"),
    ],
)
def test_shared_model_names_are_refused(
    tmp_path: Path, setting: str, first: str, second: str
) -> None:
    docs: list[Any] = [_orders_doc(), _customers_doc()]
    for doc, name in zip(docs, (first, second), strict=True):
        ext = doc["modules"][0]["extensions"]["umf.transform"]
        (ext if setting == "nodeId" else ext["output"])[setting] = name
    with pytest.raises(ValueError, match=setting) as refused:
        compile_documents(docs, tmp_path / "out", project_name="commerce_pipe")
    assert all(name in str(refused.value) for name in ("commerce.orders", "commerce.customers"))


def test_repeated_spec_is_refused() -> None:
    spec = parse_transform_document(_orders_doc())
    with pytest.raises(ValueError, match="share tableName"):
        build_logical_plan([spec, spec])


def test_source_relation_named_as_a_model_is_refused(tmp_path: Path) -> None:
    docs: list[Any] = [_orders_doc(), _customers_doc()]
    docs[1]["modules"][0]["extensions"]["umf.transform"]["nodeId"] = "Raw_Orders"
    for ordered in (docs, docs[::-1]):
        with pytest.raises(ValueError, match=r"commerce\.orders.*raw_orders.*commerce\.customers"):
            compile_documents(ordered, tmp_path / "out", project_name="commerce_pipe")


def test_gold_source_relation_named_as_a_model_is_a_dependency(tmp_path: Path) -> None:
    gold: Any = _customer_order_summary_doc()
    settings = gold["modules"][0]["extensions"]["umf.transform"]
    settings["source"] = {"kind": "delimited", "relation": "Ingested_Orders"}
    docs = [_customers_doc(), _orders_doc(), gold]
    for ordered in (docs, docs[::-1]):
        manifest = compile_documents(ordered, tmp_path, project_name="commerce_pipe")
        nodes = {node["node_id"]: node for node in manifest["nodes"]}
        assert nodes["ingested_orders"]["role"] == "ingested"
        assert nodes["gold_customer_order_summary"]["depends_on"] == [
            "ingested_customers",
            "ingested_orders",
        ]


@pytest.mark.parametrize(
    ("relation", "node_id", "dbt_ref"),
    [
        ("Ingested_Orders", "ingested_orders", "ref('ingested_orders')"),
        ("orders", "ingested_orders", "ref('ingested_orders')"),
        ("landing.order_totals", None, "source('raw', 'landing.order_totals')"),
        ("customer_order_summary", None, "source('raw', 'customer_order_summary')"),
    ],
)
def test_gold_reads_its_source_relation_without_another_base(
    tmp_path: Path, relation: str, node_id: str | None, dbt_ref: str
) -> None:
    gold: Any = _customer_order_summary_doc()
    module = gold["modules"][0]
    module["extensions"]["umf.transform"] = {
        "stage": "gold",
        "output": {"tableName": "customer_order_summary"},
        "source": {"kind": "table", "relation": relation},
    }
    for element in module["elements"]:
        element["extensions"] = {}
    manifest = compile_documents([gold, _orders_doc()], tmp_path, project_name="commerce_pipe")

    target = node_id or relation
    nodes = {node["node_id"]: node for node in manifest["nodes"]}
    assert nodes["gold_customer_order_summary"]["depends_on"] == [target]
    for folder, expected in (
        ("sql", target),
        ("dbt/models", f"{{{{ {dbt_ref} }}}}"),
        ("ldp/sql", f"LIVE.{target}"),
    ):
        text = (tmp_path / folder / "gold_customer_order_summary.sql").read_text(encoding="utf-8")
        alias = relation.rsplit(".", 1)[-1]
        assert text.split("\nFROM ")[1].strip().removesuffix(";") in {
            expected,
            f"{expected} AS {alias}",
        }


@pytest.mark.parametrize(
    ("dependencies", "base"),
    [
        ([], "customers AS c"),
        (["orders", "customers"], "customers AS c"),
        (["ingested_orders"], "customers AS c"),
        (["Orders", "Ingested_Customers"], "customers AS c"),
        (["orders", "regions"], "regions AS c"),
    ],
)
def test_gold_joins_onto_its_source_relation(
    tmp_path: Path, dependencies: list[str], base: str
) -> None:
    gold: Any = _customer_order_summary_doc()
    settings = gold["modules"][0]["extensions"]["umf.transform"]
    del settings["baseTable"]
    settings["dependencies"] = dependencies
    settings["source"] = {"kind": "table", "relation": "customers"}
    regions: Any = _customers_doc()
    regions["modules"][0]["extensions"]["umf.transform"]["output"]["tableName"] = "regions"
    compile_documents([gold, _orders_doc(), _customers_doc(), regions], tmp_path)
    text = (tmp_path / "sql/gold_customer_order_summary.sql").read_text(encoding="utf-8")
    assert f"FROM ingested_{base}\nLEFT JOIN ingested_orders AS o" in text


def test_gold_source_relation_naming_itself_is_refused(tmp_path: Path) -> None:
    gold: Any = _customer_order_summary_doc()
    settings = gold["modules"][0]["extensions"]["umf.transform"]
    settings["source"] = {"kind": "table", "relation": "Gold_Customer_Order_Summary"}
    with pytest.raises(ValueError, match="no model can read itself"):
        compile_documents([gold, _orders_doc(), _customers_doc()], tmp_path / "out")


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
    compile_documents(docs, tmp_path, project_name="commerce_pipe")
    gold_sql = (tmp_path / "sql/gold_customer_order_summary.sql").read_text(encoding="utf-8")
    assert "COUNT(o.order_id) AS order_count" in gold_sql

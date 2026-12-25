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
from umf_transform.backbone import run_committed_artifacts
from umf_transform.compile import compile_documents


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


def test_compile_e2e_emits_ldp_and_gx_suites(tmp_path: Path) -> None:
    docs = [_customer_order_summary_doc(), _orders_doc(), _customers_doc()]
    out_dir = tmp_path / "artifacts"
    manifest = compile_documents(docs, out_dir, project_name="commerce_pipe")

    assert "ldp/pipeline.json" in manifest["files"]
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
    compile_documents([doc], tmp_path, project_name="commerce_pipe")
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


def _cust_module_doc() -> dict[str, Any]:
    text = json.dumps(_customers_doc()).replace('"module": "customers"', '"module": "cust"')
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


@pytest.mark.parametrize("other", [{"nodeId": "customers"}, {"output": {"tableName": "customers"}}])
def test_module_dependency_and_quality_gates_with_a_shared_name(
    tmp_path: Path, other: dict[str, Any]
) -> None:
    summary: Any = _customer_order_summary_doc()
    module = summary["modules"][0]
    ext = {"stage": "gold", "dependencies": [{"module": "cust"}], **other}
    module["extensions"]["umf.transform"] = ext
    customer_id = {"id": "customer_id", "kind": "field", "scalarType": "string"}
    module["elements"] = [
        customer_id
        | {
            "allowedValues": [{"string": "C-1"}],
            "extensions": {"umf.transform": {"expression": "customers.customer_id"}},
        }
    ]
    customers = _cust_module_doc()
    customers["modules"][0]["extensions"]["umf.transform"]["ingestion"] = {"mode": "overwrite"}
    manifest = compile_documents([customers, summary], tmp_path)

    [gold] = [node for node in manifest["nodes"] if node["role"] == "gold"]
    assert gold["depends_on"] == ["ingested_customers"]
    for path in ("sql", "dbt/models", "ldp/sql"):
        text = (tmp_path / path / f"{gold['node_id']}.sql").read_text(encoding="utf-8")
        assert "ingested_customers" in text
        assert " AS `customers`" in text

    row = {"customer_id": "C-1", "tier": "standard", "signup_date": "2026-01-15"}
    result = run_committed_artifacts(tmp_path, {"raw_customers": [row]})
    assert result.table_rows[gold["node_id"]] == [{"customer_id": "C-1"}]
    for bad, node_id in (
        ({"tier": "unlisted"}, "ingested_customers"),
        ({"customer_id": "C-2"}, gold["node_id"]),
    ):
        with pytest.raises(ValueError, match=f"quality check failed for {node_id}:.*in_set"):
            run_committed_artifacts(tmp_path, {"raw_customers": [row | bad]})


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

"""Tests for LogicalPlan IR, schema_facts derivation, and strict one-way encapsulation."""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest

from umf_transform.ir import LogicalPlan, NodeRole, PlanNode
from umf_transform.schema_facts import (
    accepted_values_tests,
    column_contracts,
    column_tests,
    primary_key_columns,
    relationship_tests,
    unique_key_tests,
)


def test_logical_plan_topological_order_and_fanout() -> None:
    plan = LogicalPlan()
    plan.add(PlanNode(node_id="raw_customers", role=NodeRole.SOURCE, external=True))
    plan.add(PlanNode(node_id="raw_orders", role=NodeRole.SOURCE, external=True))
    plan.add(
        PlanNode(
            node_id="ingested_customers",
            role=NodeRole.INGESTED,
            depends_on={"raw_customers"},
        )
    )
    plan.add(
        PlanNode(
            node_id="ingested_orders",
            role=NodeRole.INGESTED,
            depends_on={"raw_orders"},
        )
    )
    plan.add(
        PlanNode(
            node_id="gold_customer_summary",
            role=NodeRole.GOLD,
            depends_on={"ingested_customers", "ingested_orders"},
            expensive=True,
        )
    )

    order = plan.topological_order()
    assert order.index("raw_customers") < order.index("ingested_customers")
    assert order.index("ingested_customers") < order.index("gold_customer_summary")
    assert order.index("ingested_orders") < order.index("gold_customer_summary")
    assert plan.fanout("ingested_customers") == 1
    assert plan.fanout("gold_customer_summary") == 0
    assert plan.detect_cycle() is None


def test_logical_plan_detects_cycles() -> None:
    plan = LogicalPlan()
    plan.add(PlanNode(node_id="a", role=NodeRole.GOLD, depends_on={"b"}))
    plan.add(PlanNode(node_id="b", role=NodeRole.GOLD, depends_on={"a"}))

    cycle = plan.detect_cycle()
    assert cycle is not None
    assert cycle[0] == cycle[-1]
    with pytest.raises(ValueError, match="cycle detected"):
        plan.topological_order()


def test_schema_facts_relationships_and_typed_accepted_values() -> None:
    doc = {
        "umf": "0.10.0",
        "id": "commerce.orders",
        "vocabularies": {"umf.quality": {"version": "0.1.0"}},
        "modules": [
            {
                "id": "orders",
                "namespace": "commerce.orders",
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
                        "id": "priority_code",
                        "name": "priority_code",
                        "kind": "field",
                        "scalarType": "integer",
                        "nullability": "required",
                        "allowedValues": [
                            {"integerToken": "1"},
                            {"integerToken": "2"},
                            {"integerToken": "3"},
                        ],
                        "extensions": {},
                    },
                    {
                        "id": "Order",
                        "name": "Order",
                        "kind": "record",
                        "members": [
                            {"module": "orders", "element": "order_id"},
                            {"module": "orders", "element": "customer_id"},
                            {"module": "orders", "element": "priority_code"},
                        ],
                        "extensions": {},
                    },
                ],
                "relationships": [
                    {
                        "id": "rel_order_customer",
                        "name": "order_customer",
                        "source": [
                            {"module": "orders", "element": "Order", "field": "customer_id"}
                        ],
                        "target": [
                            {
                                "module": "customers",
                                "element": "customers",
                                "key": "pk_customer",
                                "field": "customer_id",
                            }
                        ],
                        "sourceMultiplicity": {"min": 0, "max": "*"},
                        "targetMultiplicity": {"min": 1, "max": 1},
                        "targetLifecycle": "external",
                        "directed": True,
                    }
                ],
            }
        ],
    }

    rels = relationship_tests(doc, lambda t: f"ingested_{t}" if t == "customers" else None)
    assert len(rels) == 1
    assert rels[0].to_model == "ingested_customers"
    assert rels[0].to_field == "customer_id"

    skipped = relationship_tests(doc, lambda _: None)
    assert skipped == []

    vals = accepted_values_tests(doc)
    assert len(vals) == 1
    assert vals[0].values == (1, 2, 3)

    all_tests = column_tests(doc, lambda t: f"ingested_{t}")
    assert [t.kind for t in all_tests] == ["relationship", "accepted_values"]

    contracts = column_contracts(doc)
    assert [c.data_type for c in contracts] == ["VARCHAR", "VARCHAR", "INTEGER"]
    assert all(c.not_null for c in contracts)


def _keyed_line_items_doc(keys: list[dict[str, Any]]) -> dict[str, object]:
    def ref(element: str) -> dict[str, str]:
        return {"module": "line_items", "element": element}

    return {
        "umf": "0.10.0",
        "id": "commerce.line_items",
        "modules": [
            {
                "id": "line_items",
                "namespace": "commerce.line_items",
                "elements": [
                    *(
                        {
                            "id": name,
                            "name": name,
                            "kind": "field",
                            "scalarType": "string",
                            "nullability": "required",
                        }
                        for name in ("line_item_id", "order_id", "line_number", "sku")
                    ),
                    {
                        "id": "LineItem",
                        "name": "LineItem",
                        "kind": "record",
                        "members": [
                            ref(name) for name in ("line_item_id", "order_id", "line_number", "sku")
                        ],
                        "keys": [
                            {**key, "fields": [ref(f) for f in key["fields"]]} for key in keys
                        ],
                    },
                ],
            }
        ],
    }


def test_unique_key_tests_cover_single_column_keys_only() -> None:
    doc = _keyed_line_items_doc([
        {"id": "pk_line_item", "primary": True, "fields": ["line_item_id"]},
        {"id": "uq_order_line", "fields": ["order_id", "line_number"]},
        {"id": "uq_sku", "fields": ["sku"]},
    ])
    tests = unique_key_tests(doc)
    assert [(t.column, t.kind) for t in tests] == [("line_item_id", "unique"), ("sku", "unique")]
    assert [(t.column, t.kind) for t in column_tests(doc, lambda _: None)] == [
        ("line_item_id", "unique"),
        ("sku", "unique"),
    ]


def test_unique_key_tests_skip_composite_primary_key() -> None:
    doc = _keyed_line_items_doc([
        {"id": "pk_order_line", "primary": True, "fields": ["order_id", "line_number"]},
    ])
    assert unique_key_tests(doc) == []


def test_partially_resolved_composite_key_yields_no_unique_test() -> None:
    doc = _keyed_line_items_doc([
        {"id": "uq_order_line", "fields": ["order_id", "line_number"]},
    ])
    keys = doc["modules"][0]["elements"][-1]["keys"]  # type: ignore[index]
    keys[0]["fields"][0] = {"module": "orders", "element": "order_id"}  # other module
    assert unique_key_tests(doc) == []
    keys[0]["fields"][0] = {"module": "line_items", "element": "no_such_field"}  # dangling
    assert unique_key_tests(doc) == []


def test_key_ref_to_other_module_is_not_resolved_locally() -> None:
    doc = _keyed_line_items_doc([{"id": "uq_sku", "fields": ["sku"]}])
    keys = doc["modules"][0]["elements"][-1]["keys"]  # type: ignore[index]
    keys[0]["fields"] = [{"module": "shipments", "element": "sku"}]
    assert unique_key_tests(doc) == []


def test_key_ref_outside_record_members_is_ignored() -> None:
    doc = _keyed_line_items_doc([{"id": "uq_sku", "fields": ["sku"]}])
    record = doc["modules"][0]["elements"][-1]  # type: ignore[index]
    record["members"] = [m for m in record["members"] if m["element"] != "sku"]
    assert unique_key_tests(doc) == []


def test_unique_key_tests_use_physical_name_when_id_differs() -> None:
    doc = _keyed_line_items_doc([{"id": "uq_sku", "fields": ["fld_sku"]}])
    for elem in doc["modules"][0]["elements"]:  # type: ignore[index]
        if elem["id"] == "sku":
            elem["id"] = "fld_sku"
    record = doc["modules"][0]["elements"][-1]  # type: ignore[index]
    record["members"] = [
        {"module": "line_items", "element": "fld_sku" if m["element"] == "sku" else m["element"]}
        for m in record["members"]
    ]
    assert [t.column for t in unique_key_tests(doc)] == ["sku"]


def test_column_tests_forward_module_id() -> None:
    doc = _keyed_line_items_doc([{"id": "uq_sku", "fields": ["sku"]}])
    second = {"id": "other", "namespace": "commerce.other", "elements": []}
    doc["modules"].append(second)  # type: ignore[attr-defined]
    assert column_tests(doc, lambda _: None, module_id="line_items")
    assert column_tests(doc, lambda _: None, module_id="other") == []


def test_primary_key_columns_cover_only_primary_keys() -> None:
    doc = _keyed_line_items_doc([
        {"id": "pk_order_line", "primary": True, "fields": ["order_id", "line_number"]},
        {"id": "uq_sku", "fields": ["sku"]},
    ])
    assert primary_key_columns(doc) == frozenset({"order_id", "line_number"})


def test_quality_baseline_skips_unique_for_partially_resolved_composite_key() -> None:
    from umf_quality.canonical import extract_baseline_expectations

    doc = _keyed_line_items_doc([
        {"id": "pk_order_line", "primary": True, "fields": ["order_id", "line_number"]},
    ])
    keys = doc["modules"][0]["elements"][-1]["keys"]  # type: ignore[index]
    keys[0]["fields"][0] = {"module": "orders", "element": "order_id"}
    kinds = [e.expectation_type for e in extract_baseline_expectations(doc)]
    assert "expect_column_values_to_be_unique" not in kinds


def test_core_modules_never_import_emitters_or_dbt() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    core_files = [
        repo_root / "packages/umf-transform/src/umf_transform/ir.py",
        repo_root / "packages/umf-transform/src/umf_transform/schema_facts.py",
    ]
    forbidden_prefixes = ("umf_transform.emitters", "dbt")

    for path in core_files:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith(forbidden_prefixes), (
                        f"{path.name} imports forbidden module {alias.name}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith(forbidden_prefixes), (
                    f"{path.name} imports from forbidden module {node.module}"
                )

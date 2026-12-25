# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0
"""Join parsing in the canonical UMF 0.10.0 adapter."""

from __future__ import annotations

from typing import Any

import pytest

from umf_transform.adapter import JoinSpec, parse_transform_document
from umf_transform.emitters.sql import render_curated_select_sql
from umf_transform.sql_identifiers import quote_spark


def _summary_doc(join: dict[Any, Any]) -> dict[str, Any]:
    return {
        "umf": "0.10.0",
        "id": "commerce.order_summary",
        "vocabularies": {"umf.transform": {"version": "0.1.0"}},
        "modules": [
            {
                "id": "order_summary",
                "namespace": "commerce.gold",
                "extensions": {
                    "umf.transform": {
                        "stage": "gold",
                        "output": {"tableName": "order_summary"},
                        "baseTable": "customers",
                        "baseAlias": "c",
                        "joins": [join],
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
                ],
            }
        ],
    }


_YAML_DOC = """\
umf: "0.10.0"
id: commerce.order_summary
vocabularies:
  umf.transform: {{version: "0.1.0"}}
modules:
  - id: order_summary
    namespace: commerce.gold
    extensions:
      umf.transform:
        stage: gold
        output: {{tableName: order_summary}}
        baseTable: customers
        baseAlias: c
        joins:
          - table: orders
            alias: o
            {on_key}: c.customer_id = o.customer_id
    elements:
      - {{id: customer_id, name: customer_id, kind: field, scalarType: string,
         nullability: required}}
"""


def test_join_with_condition_is_parsed_and_rendered() -> None:
    spec = parse_transform_document(
        _summary_doc({"table": "orders", "alias": "o", "on": " c.customer_id = o.customer_id "})
    )
    assert spec.joins[0].on == "c.customer_id = o.customer_id"
    sql = render_curated_select_sql(spec, relation_resolver=quote_spark)
    assert "LEFT JOIN `orders` AS `o` ON c.customer_id = o.customer_id" in sql


@pytest.mark.parametrize("on", [None, "", "   "])
def test_join_without_condition_is_refused(on: str | None) -> None:
    join: dict[str, Any] = {"table": "orders", "alias": "o", "joinType": "INNER"}
    if on is not None:
        join["on"] = on
    with pytest.raises(ValueError, match="no 'on' condition") as excinfo:
        parse_transform_document(_summary_doc(join))
    message = str(excinfo.value)
    assert "'commerce.order_summary'" in message
    assert "'orders'" in message
    assert "'o'" in message


def test_cross_join_may_omit_condition() -> None:
    spec = parse_transform_document(
        _summary_doc({"table": "orders", "alias": "o", "joinType": "cross"})
    )
    assert spec.joins[0].join_type == "CROSS"
    assert spec.joins[0].on == ""
    sql = render_curated_select_sql(spec, relation_resolver=quote_spark)
    assert "CROSS JOIN `orders` AS `o`" in sql
    assert " ON " not in sql


def test_bare_yaml_on_key_is_read_as_a_string_key() -> None:
    """YAML 1.2 loading keeps an unquoted ``on:`` as the string ``"on"``."""
    spec = parse_transform_document(_YAML_DOC.format(on_key="on"))
    assert spec.joins[0].on == "c.customer_id = o.customer_id"


def test_boolean_on_key_in_a_mapping_is_refused_with_quoting_hint() -> None:
    join = {"table": "orders", "alias": "o", True: "a = b"}
    with pytest.raises(ValueError, match='quote the key as "on"') as excinfo:
        parse_transform_document(_summary_doc(join))
    message = str(excinfo.value)
    assert "'commerce.order_summary'" in message
    assert "'orders'" in message
    assert "'o'" in message


def test_quoted_yaml_on_key_is_accepted() -> None:
    spec = parse_transform_document(_YAML_DOC.format(on_key='"on"'))
    assert spec.joins[0].on == "c.customer_id = o.customer_id"


def test_non_string_condition_is_refused() -> None:
    with pytest.raises(ValueError, match="non-string 'on' condition"):
        parse_transform_document(_summary_doc({"table": "orders", "alias": "o", "on": 1}))


def test_cross_join_with_condition_is_refused() -> None:
    join = {"table": "orders", "alias": "o", "joinType": "CROSS", "on": "1 = 1"}
    with pytest.raises(ValueError, match="CROSS join and must not have an 'on'"):
        parse_transform_document(_summary_doc(join))


def test_cross_join_with_bare_yaml_on_key_is_refused() -> None:
    text = _YAML_DOC.format(on_key="on").replace(
        "alias: o", "alias: o\n            joinType: CROSS"
    )
    with pytest.raises(ValueError, match="CROSS join and must not have an 'on'"):
        parse_transform_document(text)


def test_duplicate_quoted_and_bare_on_keys_are_refused() -> None:
    join = {"table": "orders", "alias": "o", "on": "a = b", True: "a = b AND c = d"}
    with pytest.raises(ValueError, match='quote the key as "on"'):
        parse_transform_document(_summary_doc(join))


def test_integer_key_is_not_mistaken_for_bare_on() -> None:
    join = {"table": "orders", "alias": "o", "on": "a = b", 1: "meta"}
    spec = parse_transform_document(_summary_doc(join))
    assert spec.joins[0].on == "a = b"


@pytest.mark.parametrize("join_type", [" cross ", "CROSS", "Left", " inner "])
def test_join_type_is_normalised(join_type: str) -> None:
    join: dict[str, Any] = {"table": "orders", "alias": "o", "joinType": join_type}
    if join_type.strip().upper() != "CROSS":
        join["on"] = "c.customer_id = o.customer_id"
    spec = parse_transform_document(_summary_doc(join))
    assert spec.joins[0].join_type == join_type.strip().upper()


@pytest.mark.parametrize("join_type", ["   ", "OUTER", "ON", True, 3, ""])
def test_unsupported_join_type_is_refused(join_type: object) -> None:
    join = {"table": "orders", "alias": "o", "joinType": join_type, "on": "a = b"}
    with pytest.raises(ValueError, match="unsupported joinType"):
        parse_transform_document(_summary_doc(join))


@pytest.mark.parametrize("joins", [{"table": "orders"}, 1, "orders"])
def test_non_list_joins_container_is_refused(joins: object) -> None:
    doc = _summary_doc({"table": "orders"})
    doc["modules"][0]["extensions"]["umf.transform"]["joins"] = joins
    with pytest.raises(ValueError, match="'joins' in model"):
        parse_transform_document(doc)


@pytest.mark.parametrize(
    "join", [{"module": "orders", "alias": "o"}, {"table": "  "}, {"table": 5}, "orders"]
)
def test_malformed_join_item_is_refused(join: object) -> None:
    doc = _summary_doc({"table": "orders"})
    doc["modules"][0]["extensions"]["umf.transform"]["joins"] = [join]
    with pytest.raises(ValueError, match=r"join #0 in model"):
        parse_transform_document(doc)


@pytest.mark.parametrize("alias", [False, True, 3, "  "])
def test_invalid_alias_is_refused(alias: object) -> None:
    join = {"table": "orders", "alias": alias, "on": "a = b"}
    with pytest.raises(ValueError, match="invalid 'alias'"):
        parse_transform_document(_summary_doc(join))


def test_join_without_alias_renders_without_as() -> None:
    spec = parse_transform_document(_summary_doc({"table": "orders", "on": "a = b"}))
    assert spec.joins[0].alias is None
    sql = render_curated_select_sql(spec, relation_resolver=quote_spark)
    assert "LEFT JOIN `orders` ON a = b" in sql


def test_no_alias_keeps_qualifiers_in_scope_after_relation_rewrite() -> None:
    doc = _summary_doc({"table": "orders", "on": "customers.customer_id = orders.customer_id"})
    doc["modules"][0]["extensions"]["umf.transform"].pop("baseAlias")
    spec = parse_transform_document(doc)
    assert spec.base_alias is None
    assert spec.joins[0].alias is None

    resolved = {"customers": "ingested_customers", "orders": "ingested_orders"}
    sql = render_curated_select_sql(spec, relation_resolver=lambda n: quote_spark(resolved[n]))
    assert "FROM `ingested_customers` AS `customers`" in sql
    assert (
        "LEFT JOIN `ingested_orders` AS `orders` ON customers.customer_id = orders.customer_id"
        in sql
    )


def test_join_spec_enforces_invariants_for_programmatic_callers() -> None:
    with pytest.raises(ValueError, match="requires an 'on' condition"):
        JoinSpec(table="orders", alias="o")
    with pytest.raises(ValueError, match="must not have an 'on'"):
        JoinSpec(table="orders", join_type="CROSS", on="a = b")
    with pytest.raises(ValueError, match="unsupported join_type"):
        JoinSpec(table="orders", join_type="OUTER", on="a = b")
    assert JoinSpec(table="orders", join_type="CROSS").on == ""

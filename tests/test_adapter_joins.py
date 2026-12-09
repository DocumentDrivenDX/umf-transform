"""Join parsing in the canonical UMF 0.10.0 adapter."""

from __future__ import annotations

from typing import Any

import pytest

from umf_transform.adapter import parse_transform_document
from umf_transform.emitters.sql import render_curated_select_sql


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
    sql = render_curated_select_sql(spec, relation_resolver=lambda name: name)
    assert "LEFT JOIN orders AS o ON c.customer_id = o.customer_id" in sql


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
    sql = render_curated_select_sql(spec, relation_resolver=lambda name: name)
    assert "CROSS JOIN orders AS o" in sql


def test_bare_yaml_on_key_is_refused_with_quoting_hint() -> None:
    with pytest.raises(ValueError, match='quote the key as "on"') as excinfo:
        parse_transform_document(_YAML_DOC.format(on_key="on"))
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

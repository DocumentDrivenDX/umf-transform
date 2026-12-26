# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Survivorship strategies and merge settings that compile does not carry out are refused."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from umf_transform import NodeRole, SurvivorshipSpec, TableTransformSpec
from umf_transform.compile import compile_documents
from umf_transform.emitters.sql import emit_curated_sql


def _doc(
    transform: dict[str, Any],
    derivation: dict[str, Any] | None = None,
    key: tuple[str, ...] = ("f1", "f2"),
) -> dict[str, Any]:
    label_ext = {"umf.transform": {"derivation": derivation}} if derivation else {}
    return {
        "umf": "0.10.0",
        "id": "commerce.items",
        "vocabularies": {"umf.transform": {"version": "0.2.0"}},
        "modules": [
            {
                "id": "items",
                "namespace": "commerce.items",
                "extensions": {"umf.transform": {"output": {"tableName": "items"}, **transform}},
                "elements": [
                    {"id": "f1", "name": "item_id", "kind": "field", "scalarType": "integer"},
                    {"id": "f2", "name": "region", "kind": "field", "scalarType": "string"},
                    {
                        "id": "f3",
                        "name": "label",
                        "kind": "field",
                        "scalarType": "string",
                        "extensions": label_ext,
                    },
                    {
                        "id": "Item",
                        "name": "Item",
                        "kind": "record",
                        "members": [{"module": "items", "element": f} for f in ("f1", "f2", "f3")],
                        "keys": [
                            {
                                "id": "pk",
                                "primary": True,
                                "fields": [{"module": "items", "element": f} for f in key],
                            }
                        ],
                    },
                ],
            }
        ],
    }


def _gold(strategy: str, **survivorship: Any) -> dict[str, Any]:
    rules = [{"column": "label", "sources": ["label", "region"]}]
    return {
        "stage": "gold",
        "survivorship": {"strategy": strategy, "rules": rules, **survivorship},
    }


def _merge(**ingestion: Any) -> dict[str, Any]:
    return {"stage": "ingested", "ingestion": {"mode": "merge", **ingestion}}


def _files(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): p.read_text() for p in root.rglob("*") if p.is_file()}


@pytest.mark.parametrize(
    ("doc", "field", "value"),
    [
        (_doc(_gold("latest")), "survivorship.strategy", "'latest'"),
        (_doc(_gold("highest_priority")), "survivorship.strategy", "'highest_priority'"),
        (
            _doc({"stage": "gold", "survivorship": "latest"}),
            "survivorship",
            "'latest'",
        ),
        (_doc(_gold("coalesce", partitionBy=[])), "survivorship.partitionBy", "[]"),
        (_doc(_gold("coalesce", partitionBy=None)), "survivorship.partitionBy", "None"),
        (_doc(_gold("coalesce", partitionBy=())), "survivorship.partitionBy", "()"),
        (_doc(_gold("coalesce", orderBy=())), "survivorship.orderBy", "()"),
        (_doc(_gold("coalesce", priorityOrder=())), "survivorship.priorityOrder", "()"),
        (
            _doc(_gold("coalesce", orderBy=[{"column": "region"}])),
            "survivorship.orderBy",
            "[{'column': 'region'}]",
        ),
        (
            _doc(_gold("coalesce", priorityOrder=["region"])),
            "survivorship.priorityOrder",
            "['region']",
        ),
        (
            _doc({**_gold("coalesce"), "stage": "ingested"}),
            "survivorship.strategy",
            "'coalesce'",
        ),
        (
            _doc(_merge(), {"expression": "label", "survivorship": {"strategy": "coalesce"}}),
            "column 'label': derivation.survivorship",
            "'coalesce'",
        ),
        (_doc(_merge(keyFields=["f1"])), "ingestion.keyFields", "['f1']"),
        (_doc(_merge(keyFields="f1"), key=("f1",)), "ingestion.keyFields", "'f1'"),
        (
            _doc(_merge(keyFields=["item_id", "region"])),
            "ingestion.keyFields",
            "['item_id', 'region']",
        ),
        (
            _doc(_merge(exclusionRules=["label = 'void'"])),
            "ingestion.exclusionRules",
            "label = 'void'",
        ),
        (_doc(_merge(postUpsertRules=[])), "ingestion.postUpsertRules", "[]"),
        (_doc({**_merge(), "stage": "gold"}), "ingestion.mode", "'merge'"),
        (
            _doc({"stage": "intermediate", "ingestion": {"mode": "overwrite"}}),
            "ingestion.mode",
            "'overwrite'",
        ),
    ],
)
def test_uncompiled_field_is_refused_without_output(
    tmp_path: Path, doc: dict[str, Any], field: str, value: str
) -> None:
    with pytest.raises(ValueError) as error:
        compile_documents([doc], tmp_path, project_name="p")

    message = str(error.value)
    assert "table 'items'" in message
    assert field in message
    assert value in message
    assert _files(tmp_path) == {}


@pytest.mark.parametrize(
    "transform",
    [
        _gold("coalesce"),
        {**_gold("coalesce"), "source": {"relation": "raw"}, "ingestion": {"mode": "overwrite"}},
    ],
)
def test_gold_without_an_uncompiled_mode_still_compiles(
    tmp_path: Path, transform: dict[str, Any]
) -> None:
    compile_documents([_doc(transform)], tmp_path, project_name="p")

    gold_sql = _files(tmp_path)["sql/gold_items.sql"]
    assert "CAST(COALESCE(label, region) AS STRING) AS `label`" in gold_sql


def test_strategy_of_a_spec_built_in_code_is_refused() -> None:
    spec = TableTransformSpec(
        table_name="items",
        node_id="gold_items",
        role=NodeRole.GOLD,
        document_id="commerce.items",
        module_id="items",
        record_name="Item",
        survivorship=SurvivorshipSpec(strategy="latest"),
    )
    with pytest.raises(ValueError, match=r"table 'items': survivorship\.strategy 'latest'"):
        emit_curated_sql(spec)


def test_key_fields_naming_the_primary_key_change_nothing(tmp_path: Path) -> None:
    key_fields = ["f2", {"module": "items", "element": "f1"}]
    outputs = ("sql", "dbt", "quality")
    compile_documents([_doc(_merge())], tmp_path / "without", outputs=outputs)
    compile_documents([_doc(_merge(keyFields=key_fields))], tmp_path / "with", outputs=outputs)

    assert _files(tmp_path / "with") == _files(tmp_path / "without")

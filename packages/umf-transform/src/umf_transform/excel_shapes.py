# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""The shapes ``umf.transform`` settings must have, after the released 0.2.0 schema.

The import counts departures from these shapes before and after the edits, so an
edit cannot introduce one while an original that already had one still imports.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Mapping
from typing import Any

from umf_transform.excel_refs import get, nodes

# A check returns what is wrong with a value, as short labels.
Check = Callable[[Any, str], list[str]]


def _must(test: Callable[[Any], bool], what: str) -> Check:
    return lambda value, label: [] if test(value) else [f"{label} must be {what}"]


STRING = _must(lambda v: isinstance(v, str) and v != "", "non-empty text")
BOOLEAN = _must(lambda v: isinstance(v, bool), "true or false")
COUNT = _must(lambda v: type(v) is int and v >= 0, "a whole number, 0 or more")


def one_of(*options: str) -> Check:
    return _must(lambda v: v in options, f"one of {', '.join(options)}")


def list_of(item: Check, *, nonempty: bool = False) -> Check:
    def check(value: Any, label: str) -> list[str]:
        if not isinstance(value, list) or (nonempty and not value):
            return [f"{label} must be a {'non-empty ' if nonempty else ''}list"]
        return [problem for entry in value for problem in item(entry, f"an item of {label}")]

    return check


def obj(
    members: Mapping[str, Check] | None = None,
    *,
    required: tuple[str, ...] = (),
    nonempty: bool = False,
    values: Check | None = None,
) -> Check:
    def check(value: Any, label: str) -> list[str]:
        if not isinstance(value, Mapping) or (nonempty and not value):
            return [f"{label} must be a {'non-empty ' if nonempty else ''}object"]
        found = [f"{label} needs {key}" for key in required if key not in value]
        for key, entry in value.items():
            member = (members or {}).get(key, values)
            if member is not None:
                found += member(entry, f"{label}.{key}")
        return found

    return check


def any_of(*checks: Check) -> Check:
    def check(value: Any, label: str) -> list[str]:
        results = [option(value, label) for option in checks]
        # Report the alternative that came closest.
        return min(results, key=len)

    return check


_CAST = any_of(
    STRING,
    obj(
        {
            **dict.fromkeys(("pattern", "dialect", "version", "locale", "timezone"), STRING),
            "failurePolicy": one_of("reject", "null", "retain"),
        },
        required=("pattern",),
    ),
)
_ELEMENT_REF = any_of(
    STRING, obj({"module": STRING, "element": STRING}, required=("module", "element"))
)
_RULE = any_of(STRING, obj(nonempty=True))
_TEXTS = list_of(STRING)

MODULE_MEMBERS: dict[str, Check] = {
    "stage": one_of("raw", "ingested", "curated", "gold"),
    "source": obj(
        {
            "kind": one_of("delimited", "parquet", "json", "jdbc"),
            **dict.fromkeys(("location", "pattern", "delimiter", "encoding", "relation"), STRING),
            "header": BOOLEAN,
            "external": BOOLEAN,
            "secretReference": any_of(
                STRING,
                obj(
                    dict.fromkeys(("provider", "scope", "key", "reference"), STRING),
                    nonempty=True,
                ),
            ),
            "projection": list_of(_RULE),
            "orderBy": _TEXTS,
        },
        required=("kind",),
    ),
    "ingestion": obj(
        {
            "mode": one_of("append", "overwrite", "merge"),
            "keyFields": list_of(_ELEMENT_REF),
            "exclusionRules": list_of(_RULE),
            "postUpsertRules": list_of(_RULE),
            "partitionBy": _TEXTS,
            "orderBy": _TEXTS,
        },
        required=("mode",),
    ),
    "dependencies": list_of(
        any_of(
            STRING,
            obj(dict.fromkeys(("module", "element", "role"), STRING), required=("module",)),
        )
    ),
    "output": obj(dict.fromkeys(("format", "tableName", "schemaName"), STRING), nonempty=True),
    **dict.fromkeys(("nodeId", "baseTable", "baseAlias", "where", "materialization"), STRING),
    "joins": list_of(
        obj(
            {
                "table": STRING,
                "alias": STRING,
                "joinType": one_of("INNER", "LEFT", "RIGHT", "FULL", "CROSS"),
                "on": STRING,
            },
            required=("table",),
        )
    ),
    "groupBy": _TEXTS,
    "columns": list_of(
        obj(
            {
                **dict.fromkeys(("name", "sourceColumn", "expression"), STRING),
                "castFormat": _CAST,
                "fallbackFormats": list_of(_CAST),
            },
            required=("name",),
        )
    ),
    "foreignKeys": list_of(
        obj(
            {
                **dict.fromkeys(("column", "referencesTable", "referencesColumn"), STRING),
                "crossPipeline": BOOLEAN,
            },
            required=("column", "referencesTable", "referencesColumn"),
        )
    ),
    "legacyTableSpec": obj(
        {
            "domainTypes": obj(values=STRING, nonempty=True),
            "domainTypeDefinitions": obj(values=obj(), nonempty=True),
        },
        nonempty=True,
    ),
    # Read by the adapter, not named by the released schema.
    "survivorship": obj({
        "strategy": STRING,
        "partitionBy": _TEXTS,
        "orderBy": _TEXTS,
        "rules": list_of(
            obj({"column": STRING, "sources": _TEXTS, "default": STRING}, required=("column",))
        ),
    }),
}

ELEMENT_MEMBERS: dict[str, Check] = {
    "castFormat": _CAST,
    "fallbackFormats": list_of(_CAST),
    "derivation": obj(
        {
            "expression": any_of(STRING, obj(nonempty=True)),
            "candidates": list_of(
                obj(
                    {"sourceRef": _ELEMENT_REF, "priority": COUNT, "condition": STRING},
                    required=("sourceRef",),
                ),
                nonempty=True,
            ),
            "joinVia": any_of(STRING, obj(nonempty=True), list_of(_RULE, nonempty=True)),
            "survivorship": obj(
                {
                    "strategy": one_of(
                        "first_non_null", "latest", "highest_priority", "coalesce", "custom"
                    ),
                    "orderBy": STRING,
                    "priorityOrder": list_of(STRING, nonempty=True),
                },
                required=("strategy",),
            ),
        },
        nonempty=True,
    ),
    "sourceColumn": STRING,
    "expression": STRING,
}


def shape_problems(doc: Mapping[str, Any]) -> Counter[str]:
    """Count the departures from the released shapes, wherever settings live."""
    found: Counter[str] = Counter()
    for _, node, scope in nodes(doc):
        ext = get(node, ("extensions", "umf.transform"))
        if isinstance(ext, Mapping):
            members = MODULE_MEMBERS if scope == "module" else ELEMENT_MEMBERS
            required = ("stage",) if "namespace" in node else ()
            found.update(obj(members, required=required)(ext, "umf.transform"))
        for item in get(node, ("extensions", "umf.quality", "expectations")) or []:
            if not any(get(item, (k,)) for k in ("expectationType", "type", "expectation_type")):
                found["an expectation needs a type"] += 1
    return found

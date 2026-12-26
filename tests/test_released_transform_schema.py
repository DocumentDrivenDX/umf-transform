# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Check emitted transform payloads against the pinned umf transform schema.

The pinned schema ships inside the package (see ``tests/schemas/README.md``
for its provenance) and is the released umf-v0.10.24 schema. Every
``umf.transform`` extension payload produced by the legacy TableSpec converter must validate against it offline.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, ValidationError
from test_excel_fidelity import every_setting_document
from test_legacy_migration_and_samples import (
    _DOMAIN_TYPES,
    _legacy_commerce_shipment,
    _legacy_gold_shipment_summary,
    _legacy_with_domain_types,
)

from umf_transform.excel_schema import SCHEMA, problems
from umf_transform.legacy_tablespec import (
    convert_legacy_tablespec,
    convert_legacy_tablespec_with_report,
)

SCHEMAS_DIR = Path(__file__).resolve().parent / "schemas"
SCHEMA_PATH = (
    SCHEMAS_DIR.parents[1] / "packages/umf-transform/src/umf_transform/transform.schema.json"
)
README_PATH = SCHEMAS_DIR / "README.md"


def _released_schema() -> dict[str, object]:
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _converted_documents() -> list[dict[str, object]]:
    domain_doc, _diagnostics = convert_legacy_tablespec_with_report(
        _legacy_with_domain_types(), domain_types=_DOMAIN_TYPES
    )
    return [
        convert_legacy_tablespec(_legacy_commerce_shipment()),
        domain_doc,
        convert_legacy_tablespec(_legacy_gold_shipment_summary()),
    ]


def _transform_payloads(doc: dict[str, object]) -> list[tuple[str, str, dict[str, object]]]:
    payloads: list[tuple[str, str, dict[str, object]]] = []
    for module in doc["modules"]:
        module_tx = module.get("extensions", {}).get("umf.transform")
        if module_tx is not None:
            payloads.append(("module", module["id"], module_tx))
        for element in module["elements"]:
            element_tx = element.get("extensions", {}).get("umf.transform")
            if element_tx is not None:
                payloads.append(("element", element["id"], element_tx))
    return payloads


def test_pinned_schema_checksum_matches_readme() -> None:
    recorded = re.search(
        r"^SHA-256:\s*([0-9a-f]{64})\s*$", README_PATH.read_text(encoding="utf-8"), re.MULTILINE
    )
    assert recorded is not None, f"no SHA-256 line in {README_PATH}"
    assert _sha256(SCHEMA_PATH) == recorded.group(1)


def test_emitted_payloads_validate_against_released_schema() -> None:
    validator = Draft202012Validator(_released_schema())
    module_count = 0
    element_count = 0
    for doc in _converted_documents():
        for scope, ident, payload in _transform_payloads(doc):
            errors = list(validator.iter_errors(payload))
            assert not errors, f"{scope} '{ident}' payload invalid: {errors[0].message}"
            if scope == "module":
                module_count += 1
            else:
                element_count += 1
    assert module_count >= 1
    assert element_count >= 1


def test_module_payload_with_cast_format_is_refused() -> None:
    validator = Draft202012Validator(_released_schema())
    doc = convert_legacy_tablespec(_legacy_commerce_shipment())
    _, _, payload = next(p for p in _transform_payloads(doc) if p[0] == "module")
    wrong_scope = copy.deepcopy(payload)
    wrong_scope["castFormat"] = "yyyy-MM-dd"
    with pytest.raises(ValidationError, match="is not valid under any of the given schemas"):
        validator.validate(wrong_scope)


def test_malformed_legacy_domain_types_are_refused() -> None:
    validator = Draft202012Validator(_released_schema())
    docs = _converted_documents()
    _, _, payload = next(p for p in _transform_payloads(docs[1]) if p[0] == "module")
    assert "legacyTableSpec" in payload

    listed = copy.deepcopy(payload)
    listed["legacyTableSpec"]["domainTypes"] = ["mass_kg"]
    with pytest.raises(ValidationError, match="is not valid under any of the given schemas"):
        validator.validate(listed)

    empty = copy.deepcopy(payload)
    empty["legacyTableSpec"]["domainTypes"] = {}
    with pytest.raises(ValidationError, match="is not valid under any of the given schemas"):
        validator.validate(empty)


def _variants(value: object) -> list[object]:
    """``value`` with one member, anywhere inside it, dropped or replaced."""
    others: list[object] = ["", "x", 0, -1, True, None, [], {}, [""], ["x"], {"x": 1}]
    found: list[object] = list(others)
    if isinstance(value, dict):
        for key, child in value.items():
            found.append({k: v for k, v in value.items() if k != key})
            found += [{**value, key: variant} for variant in _variants(child)]
        found += [{**value, key: "x"} for key in ("stage", "expression", "on", "castFormat")]
    elif isinstance(value, list):
        for index, child in enumerate(value):
            found += [[*value[:index], v, *value[index + 1 :]] for v in _variants(child)]
    return found


def test_core_check_agrees_with_jsonschema() -> None:
    scopes = {"module": "moduleTransform", "element": "elementTransform"}
    references = {
        scope: Draft202012Validator({"$ref": f"#/$defs/{scope}", "$defs": SCHEMA["$defs"]})
        for scope in scopes.values()
    }
    payloads = [
        (scopes[kind], p)
        for doc in _converted_documents()
        for kind, _, p in _transform_payloads(doc)
    ]
    every = every_setting_document()["modules"][0]["extensions"]["umf.transform"]
    payloads.append(("moduleTransform", every))
    checked = 0
    for scope, payload in payloads:
        for variant in [payload, *_variants(payload)]:
            ours = next(problems(variant, scope), None) is None
            assert ours == references[scope].is_valid(variant), variant
            checked += 1
    assert checked > 1000

# Copyright 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0
"""UMF documents are read by the umf-core reader, which follows YAML 1.2 core-schema scalars."""

from __future__ import annotations

from pathlib import Path

import pytest

from umf_quality import load_umf_document


def _value(text: str) -> object:
    return load_umf_document(f"umf: 0.10.0\nv: {text}\n")["v"]


def test_bare_on_key_stays_a_string() -> None:
    assert load_umf_document("umf: 0.10.0\non: x\n") == {"umf": "0.10.0", "on": "x"}


@pytest.mark.parametrize("word", ["yes", "no", "on", "off", "y", "n", "Yes", "NO", "Off"])
def test_yaml11_booleans_stay_strings(word: str) -> None:
    assert _value(word) == word


@pytest.mark.parametrize(
    ("text", "expected"),
    [("true", True), ("True", True), ("FALSE", False), ("false", False)],
)
def test_core_schema_booleans(text: str, expected: bool) -> None:
    assert _value(text) is expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("12", 12),
        ("-3", -3),
        ("1.5", 1.5),
        ("1e3", 1000.0),
        ("0o17", 15),
        ("0x1F", 31),
        ("1:30", "1:30"),
        ("012", 12),
        ("2024-01-01", "2024-01-01"),
        ("2026-01-15T08:30:00Z", "2026-01-15T08:30:00Z"),
        ("2026-01-15 08:30:00", "2026-01-15 08:30:00"),
        ("~", None),
        ("null", None),
        ("hello", "hello"),
    ],
)
def test_scalars_follow_core_schema(text: str, expected: object) -> None:
    assert _value(text) == expected


@pytest.mark.parametrize(
    ("text", "refusal"),
    [
        ("a: 1\na: 2\n", "Duplicate mapping key"),
        ("x: &a 1\ny: *a\n", "aliases are not allowed"),
        ("a: .inf\n", "Non-finite"),
        ("a: 12345678901234567890\n", "outside the interoperable numeric profile"),
        ("- 1\n", "must deserialize to a mapping"),
    ],
)
def test_text_outside_the_core_reader_profile_is_refused(text: str, refusal: str) -> None:
    with pytest.raises(ValueError, match=refusal):
        load_umf_document(text)


def test_json_path_is_read_as_json_and_other_paths_as_yaml(tmp_path: Path) -> None:
    as_json = tmp_path / "doc.json"
    as_json.write_text('{"umf": "0.10.0", "on": 1}', encoding="utf-8")
    as_yaml = tmp_path / "doc.yaml"
    as_yaml.write_text("umf: 0.10.0\non: off\n", encoding="utf-8")
    assert load_umf_document(as_json) == {"umf": "0.10.0", "on": 1}
    assert load_umf_document(as_yaml) == {"umf": "0.10.0", "on": "off"}
    as_json.write_text("umf: 0.10.0\n", encoding="utf-8")
    with pytest.raises(ValueError, match="JSON"):
        load_umf_document(as_json)


def test_mapping_is_copied() -> None:
    source = {"umf": "0.10.0"}
    loaded = load_umf_document(source)
    assert loaded == source
    assert loaded is not source


def test_document_with_an_unquoted_date_exports_to_excel(tmp_path: Path) -> None:
    pytest.importorskip("openpyxl")
    from umf_transform.excel import export_umf_to_workbook, import_workbook_to_umf

    source = tmp_path / "orders.yaml"
    source.write_text(
        """\
umf: 0.10.0
id: commerce.orders
modules:
  - id: orders
    namespace: commerce.orders
    elements:
      - id: ordered_on
        name: ordered_on
        kind: field
        scalarType: date
        nullability: required
        facets: {range: {min: {date: 2026-01-15}, minInclusive: true}}
        extensions: {}
""",
        encoding="utf-8",
    )
    workbook = tmp_path / "orders.xlsx"
    export_umf_to_workbook(source, workbook)
    (element,) = import_workbook_to_umf(workbook)["modules"][0]["elements"]
    assert element["facets"]["range"]["min"] == {"date": "2026-01-15"}

# Copyright 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0
"""UMF documents are loaded with YAML 1.2 scalar rules, not PyYAML's 1.1."""

from __future__ import annotations

from pathlib import Path

import pytest

from umf_quality import load_umf_document
from umf_quality.yaml12 import safe_load_yaml12


def test_bare_on_key_stays_a_string() -> None:
    assert safe_load_yaml12("on: x\n") == {"on": "x"}


@pytest.mark.parametrize("word", ["yes", "no", "on", "off", "y", "n", "Yes", "NO", "Off"])
def test_yaml11_booleans_stay_strings(word: str) -> None:
    assert safe_load_yaml12(f"v: {word}\n") == {"v": word}


@pytest.mark.parametrize(
    ("text", "expected"),
    [("true", True), ("True", True), ("FALSE", False), ("false", False)],
)
def test_core_schema_booleans(text: str, expected: bool) -> None:
    assert safe_load_yaml12(f"v: {text}\n") == {"v": expected}


def test_numbers_follow_core_schema() -> None:
    doc = safe_load_yaml12("a: 12\nb: -3\nc: 1.5\nd: 1e3\ne: 0o17\nf: 0x1F\ng: 1:30\nh: 012\n")
    assert doc == {"a": 12, "b": -3, "c": 1.5, "d": 1000.0, "e": 15, "f": 31, "g": "1:30", "h": 12}


def test_null_and_strings_unchanged() -> None:
    assert safe_load_yaml12("a: ~\nb: null\nc: hello\n") == {"a": None, "b": None, "c": "hello"}


@pytest.mark.parametrize("text", ["2026-01-15", "2026-01-15T08:30:00Z", "2026-01-15 08:30:00"])
def test_dates_stay_strings(text: str) -> None:
    assert safe_load_yaml12(f"v: {text}\n") == {"v": text}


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


def test_base_safe_loader_is_not_mutated() -> None:
    import datetime

    import yaml

    assert yaml.safe_load("on: 2026-01-15\n") == {True: datetime.date(2026, 1, 15)}


def test_load_umf_document_uses_yaml12() -> None:
    assert load_umf_document("umf: 0.10.0\non: x\n") == {"umf": "0.10.0", "on": "x"}

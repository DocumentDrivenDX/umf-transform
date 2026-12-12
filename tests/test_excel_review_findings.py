# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Edits and re-saves that once lost or misplaced settings, or were wrongly refused."""

from __future__ import annotations

import base64
import copy
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from test_excel_fidelity import (
    FIXTURES,
    _add,
    _delete,
    _element,
    _export,
    _headers,
    _module,
    _ref,
    _refused,
    _reimport,
    _simple_document,
    _tx,
    _type,
    every_setting_document,
)

from umf_transform import excel
from umf_transform.excel import import_workbook_to_umf

openpyxl = pytest.importorskip("openpyxl")
Doc = dict[str, Any]
SOFFICE = shutil.which("soffice")


def _overview(wb: Any, field: str, value: Any) -> None:
    sheet = next(name for name in wb.sheetnames if name.endswith("Overview"))
    _type(wb, sheet, field, "value", value)


def _two_joins() -> Doc:
    doc = every_setting_document()
    _tx(doc)["joins"] = [
        {"table": "customers", "joinType": "LEFT", "on": "o.c = c.c", "x_hidden": "A"},
        {"table": "other_orders", "joinType": "LEFT", "on": "o.id = x.id", "x_hidden": "B"},
    ]
    return doc


# 1. A LibreOffice save turns native booleans into formulas.


@pytest.mark.skipif(SOFFICE is None, reason="LibreOffice is not installed")
def test_libreoffice_save_changes_nothing(tmp_path: Path) -> None:
    source, saved = tmp_path / "in", tmp_path / "out"
    source.mkdir()
    documents = {f"f{n}": make() for n, make in enumerate(FIXTURES.values())}
    for name, doc in documents.items():
        excel.export_umf_to_workbook(doc, source / f"{name}.xlsx")
    subprocess.run(
        [
            str(SOFFICE),
            f"-env:UserInstallation={(tmp_path / 'profile').as_uri()}",
            "--headless",
            "--convert-to",
            "xlsx",
            "--outdir",
            str(saved),
            *(str(source / f"{name}.xlsx") for name in documents),
        ],
        check=True,
        capture_output=True,
        timeout=300,
    )
    for name, doc in documents.items():
        assert import_workbook_to_umf(saved / f"{name}.xlsx") == doc, name


# 2. An edited row without its ref is not a new row.


def test_edited_row_without_its_ref_is_refused(tmp_path: Path) -> None:
    _refused(
        tmp_path,
        _two_joins(),
        "no row_ref",
        lambda wb: _type(wb, "Joins", "customers", "on", "o.c = c.id"),
        lambda wb: _type(wb, "Joins", "customers", "row_ref", None),
    )
    _refused(
        tmp_path,
        every_setting_document(),
        "no row_ref",
        lambda wb: _type(wb, "Columns", "order_id", "description", "changed"),
        lambda wb: _type(wb, "Columns", "order_id", "row_ref", None),
    )


def test_adding_alone_or_removing_alone_still_works(tmp_path: Path) -> None:
    doc = _two_joins()
    added = _reimport(tmp_path, doc, lambda wb: _add(wb, "Joins", table="t", on="a = b"))
    assert len(_tx(added)["joins"]) == 3
    removed = _reimport(tmp_path, doc, lambda wb: _delete(wb, "Joins", "customers"))
    assert _tx(removed)["joins"] == _tx(doc)["joins"][1:]


# 3. Sorting the visible cells without row_ref.


def test_every_review_sheet_is_a_table_that_includes_its_ref(tmp_path: Path) -> None:
    wb = openpyxl.load_workbook(_export(tmp_path, _simple_document()))
    for ws in wb:
        if ws.title in {"Original", "Read me"}:
            continue
        (table,) = ws.tables.values()
        assert [c.name for c in table.tableColumns] == _headers(ws)
        assert table.ref.startswith("A1:")
        assert table.ref.split(":")[1].lstrip("ABCDEFGHIJKLMNOPQRSTUVWXYZ") >= "2"


def _swap_visible(sheet: str) -> Callable[[Any], None]:
    def swap(wb: Any) -> None:
        ws = wb[sheet]
        for column, header in enumerate(_headers(ws), start=1):
            if header != "row_ref":
                first, second = ws.cell(2, column).value, ws.cell(3, column).value
                ws.cell(2, column).value, ws.cell(3, column).value = second, first

    return swap


def _on(table: str, value: str) -> Callable[[Any], None]:
    return lambda wb: _type(wb, "Joins", table, "on", value)


_ON_SWAPPED = (_on("customers", "o.id = x.id"), _on("other_orders", "o.c = c.c"))


@pytest.mark.parametrize(
    ("sheet", "edits"),
    [
        ("Joins", (_swap_visible("Joins"),)),
        ("Columns", (_swap_visible("Columns"),)),
        ("Joins", _ON_SWAPPED),
        ("Joins", (*_ON_SWAPPED, _on("other_orders", "o.c = c.other"))),
        (
            "Joins",
            (
                *_ON_SWAPPED,
                lambda wb: _type(wb, "Joins", "customers", "table", "buyers"),
                lambda wb: _type(wb, "Joins", "other_orders", "table", "sellers"),
            ),
        ),
    ],
    ids=["all columns", "columns sheet", "one column", "sorted then edited", "then renamed"],
)
def test_reordered_cells_are_refused(
    tmp_path: Path, sheet: str, edits: tuple[Callable[[Any], None], ...]
) -> None:
    doc = _two_joins() if sheet == "Joins" else _simple_document()
    _refused(tmp_path, doc, "reordered without row_ref", *edits)


def test_a_value_copied_from_an_unchanged_row_is_an_edit(tmp_path: Path) -> None:
    result = _reimport(tmp_path, _two_joins(), _on("customers", "o.id = x.id"))
    assert _tx(result)["joins"][0]["on"] == "o.id = x.id"


# 4. The previous importer must refuse a new workbook.


def test_previous_importer_refuses_a_new_workbook(tmp_path: Path) -> None:
    wb = openpyxl.load_workbook(_export(tmp_path, every_setting_document()), data_only=True)
    with pytest.raises(ValueError, match="missing required sheet.*Overview"):
        excel._import_legacy_workbook(wb)


# 5. Renames rewrite known references only.


@pytest.mark.parametrize(
    "use",
    [
        {"x_vendor": {"element": "total"}},
        {"x_vendor": "sum of total"},
        {"x_vendor": {"total": 1}},
        {"extensions": {"umf.transform": {"stage": "raw", "where": "total > 0"}}},
        {"extensions": {"umf.transform": {"stage": "raw", "groupBy": ["total DESC"]}}},
    ],
)
@pytest.mark.parametrize("edit", ["delete", "rename"])
def test_column_used_anywhere_stays(tmp_path: Path, use: Doc, edit: str) -> None:
    doc = _simple_document()
    _module(doc).update(use)
    change = (
        (lambda wb: _delete(wb, "Columns", "total"))
        if edit == "delete"
        else (lambda wb: _type(wb, "Columns", "total", "name", "gross"))
    )
    _refused(tmp_path, doc, "still names", change)


def test_a_use_can_be_changed_in_the_same_pass(tmp_path: Path) -> None:
    doc = _simple_document()
    _module(doc)["extensions"] = {"umf.transform": {"stage": "gold", "where": "total > 0"}}
    result = _reimport(
        tmp_path,
        doc,
        lambda wb: _type(wb, "Columns", "total", "name", "gross"),
        lambda wb: _overview(wb, "where", "gross > 0"),
    )
    assert _tx(result)["where"] == "gross > 0"


# 6. Names shown as a notice, or blank, import unchanged.


@pytest.mark.parametrize("name", ["_x0041_", "\U0001f600" * 17000, "   ", "a\r\nb"])
def test_awkward_column_name_imports_unchanged(tmp_path: Path, name: str) -> None:
    doc = _simple_document()
    _element(doc, "note").update(id=name, name=name)
    _element(doc, "Orders")["members"][1] = _ref(name)
    assert _reimport(tmp_path, doc) == doc
    described = _reimport(
        tmp_path,
        doc,
        lambda wb: wb["Columns"].cell(
            3, _headers(wb["Columns"]).index("description") + 1, "changed"
        ),
    )
    assert _element(described, name)["description"] == "changed"


# 7. Exact numbers are not rounded.

_LONG = "123456789012345678.123456789012345678"


@pytest.mark.parametrize("old", [1.5, {"decimalToken": "1.5"}])
def test_long_decimal_is_kept_exactly(tmp_path: Path, old: Any) -> None:
    doc = every_setting_document()
    _element(doc, "amount")["facets"]["range"]["min"] = old
    result = _reimport(tmp_path, doc, lambda wb: _type(wb, "Columns", "amount", "range_min", _LONG))
    assert _element(result, "amount")["facets"]["range"]["min"] == {"decimalToken": _LONG}


def test_short_decimal_keeps_a_plain_number_plain(tmp_path: Path) -> None:
    doc = every_setting_document()
    _element(doc, "amount")["facets"]["range"]["min"] = 1.5
    result = _reimport(tmp_path, doc, lambda wb: _type(wb, "Columns", "amount", "range_min", "2.5"))
    assert _element(result, "amount")["facets"]["range"]["min"] == 2.5


@pytest.mark.parametrize(
    ("column", "cell", "value"),
    [
        ("amount", "range_min", 1.2345678901234568e17),
        ("amount", "range_min", 5),
        ("amount", "allowed_values", "[0.123456789012345678]"),
        ("code", "length", 1e20),
    ],
)
def test_rounded_number_is_refused(tmp_path: Path, column: str, cell: str, value: Any) -> None:
    _refused(
        tmp_path,
        every_setting_document(),
        "rounded|not text",
        lambda wb: _type(wb, "Columns", column, cell, value),
    )


# 8. A removed column with a space in its name is still a reference.


def test_removing_a_spaced_column_that_is_the_key_is_refused(tmp_path: Path) -> None:
    doc = _simple_document()
    _element(doc, "order_id").update(id="order code", name="order code")
    record = _element(doc, "Orders")
    record["members"][0] = _ref("order code")
    record["keys"] = [{"id": "pk", "primary": True, "fields": [_ref("order code")]}]
    _refused(tmp_path, doc, "still names", lambda wb: _delete(wb, "Columns", "order code"))


# 9. Clearing required data.


def test_clearing_the_primary_key_is_refused_when_another_key_would_take_over(
    tmp_path: Path,
) -> None:
    _refused(
        tmp_path,
        every_setting_document(),
        "would become the primary key",
        lambda wb: _overview(wb, "primary_key", None),
    )


@pytest.mark.parametrize(
    ("sheet", "key", "column"),
    [
        ("Keys", "uk_code", "fields"),
        ("Columns", "code", "scalar_type"),
        ("Columns", "code", "nullability"),
        ("Relationships", "customer_id", "references_table"),
        ("Survivorship", "status", "column"),
    ],
)
def test_emptying_required_data_is_refused(
    tmp_path: Path, sheet: str, key: str, column: str
) -> None:
    doc = every_setting_document()
    if sheet == "Relationships":
        del _tx(doc)["foreignKeys"]
    _refused(
        tmp_path, doc, "cannot be emptied|needs", lambda wb: _type(wb, sheet, key, column, None)
    )


# 10. Edits obey the transform schema.


@pytest.mark.parametrize(
    ("sheet", "key", "column", "value"),
    [
        ("Candidates", "contact", "source_ref", '{"module": "crm"}'),
        ("Columns", "ordered_on", "cast_format", '{"pattern": "y", "failurePolicy": "drop"}'),
        ("Columns", "contact", "join_via", "[]"),
        ("Review Overview", "source_secret_reference", "value", '{"key": 1}'),
        ("Review Overview", "legacy_table_spec", "value", '{"domainTypes": []}'),
        ("Survivorship", "status", "sources", "[1]"),
    ],
)
def test_value_the_schema_forbids_is_refused(
    tmp_path: Path, sheet: str, key: str, column: str, value: str
) -> None:
    _refused(
        tmp_path,
        every_setting_document(),
        "break the document|list of text",
        lambda wb: _type(wb, sheet, key, column, value),
    )


# 11. The checksum covers the whole envelope.


@pytest.mark.parametrize(
    ("cell", "value"),
    [("B2", base64.b64encode(b"missing").decode()), ("B2", base64.b64encode(b"shipping").decode())],
)
def test_changed_module_of_the_original_is_refused(tmp_path: Path, cell: str, value: str) -> None:
    def tamper(wb: Any) -> None:
        wb["Original"][cell] = value

    _refused(tmp_path, every_setting_document(), "was changed", tamper)


@pytest.mark.parametrize("key", ["sha256", "module_id", "review_format", "extra"])
def test_repeated_or_unknown_original_rows_are_refused(tmp_path: Path, key: str) -> None:
    _refused(
        tmp_path,
        every_setting_document(),
        "damaged",
        lambda wb: wb["Original"].append([key, "3"]),
    )


# 12. Edits in a copied sheet are not dropped quietly.


@pytest.mark.parametrize("sheet", ["Joins", "Review Overview"])
def test_copy_of_a_review_sheet_is_refused(tmp_path: Path, sheet: str) -> None:
    def copy_sheet(wb: Any) -> None:
        name = sheet if sheet in wb.sheetnames else "Overview"
        wb.copy_worksheet(wb[name]).title = "My edits"

    _refused(tmp_path, every_setting_document(), "copy of", copy_sheet)


def test_scratch_sheets_are_still_ignored(tmp_path: Path) -> None:
    doc = every_setting_document()

    def scratch(wb: Any) -> None:
        wb.create_sheet("Notes").append(["field", "value"])
        wb["Notes"].append(["todo", "ask"])

    assert _reimport(tmp_path, doc, scratch) == copy.deepcopy(doc)


@pytest.mark.parametrize("value", ["[{}]", '[{"a": 1}]', '[["code"]]'])
def test_key_fields_that_are_not_names_are_refused(tmp_path: Path, value: str) -> None:
    _refused(
        tmp_path,
        every_setting_document(),
        "column names",
        lambda wb: _type(wb, "Keys", "uk_code", "fields", value),
    )
    _refused(
        tmp_path,
        every_setting_document(),
        "column names|unknown column",
        lambda wb: _add(wb, "Keys", id="k2", fields=value),
    )


# Second review.


@pytest.mark.parametrize("edit", ["delete", "rename"])
def test_column_named_by_source_field_or_another_module_stays(tmp_path: Path, edit: str) -> None:
    doc = _simple_document()
    _module(doc)["relationships"] = [
        {
            "source": [{"element": "Orders"}],
            "target": [{"element": "Notes"}],
            "extensions": {"umf.transform": {"sourceField": "note"}},
        }
    ]
    change = (
        (lambda wb: _delete(wb, "Columns", "note"))
        if edit == "delete"
        else (lambda wb: _type(wb, "Columns", "note", "name", "remark"))
    )
    _refused(tmp_path, doc, "still names", change)
    del _module(doc)["relationships"]
    doc["modules"].append({"id": "audit", "x_refs": [_ref("note")]})
    _refused(tmp_path, doc, "still names", change)


def test_number_past_excel_precision_is_refused(tmp_path: Path) -> None:
    _refused(
        tmp_path,
        every_setting_document(),
        "as text",
        lambda wb: _type(wb, "Candidates", "contact", "priority", 1234567890123450),
    )


def test_appending_to_a_mixed_list_keeps_each_entry(tmp_path: Path) -> None:
    doc = every_setting_document()
    _element(doc, "code").update(scalarType="integer", allowedValues=[7, {"integerToken": "7"}])
    result = _reimport(
        tmp_path, doc, lambda wb: _type(wb, "Columns", "code", "allowed_values", "[7, 7, 8]")
    )
    assert _element(result, "code")["allowedValues"] == [
        7,
        {"integerToken": "7"},
        {"integerToken": "8"},
    ]


def test_another_modules_member_with_the_same_id_is_not_a_column(tmp_path: Path) -> None:
    doc = _simple_document()
    _element(doc, "Orders")["members"].append(_ref("note", "shipping"))
    assert _reimport(tmp_path, doc) == doc
    _refused(tmp_path, doc, "still names", lambda wb: _delete(wb, "Columns", "note"))
    renamed = _reimport(
        tmp_path, _simple_document(), lambda wb: _type(wb, "Columns", "note", "name", "quality")
    )
    assert renamed["modules"][0]["elements"][1]["name"] == "quality"


def test_truth_value_as_a_whole_number_is_refused(tmp_path: Path) -> None:
    _refused(
        tmp_path,
        every_setting_document(),
        "whole number",
        lambda wb: _type(wb, "Columns", "code", "length", True),
    )


# Third review.


def test_only_a_foreign_key_member_may_be_spelled_with_underscores(tmp_path: Path) -> None:
    doc = _two_joins()
    _tx(doc)["joins"][0]["join_type"] = "vendor-token"
    result = _reimport(
        tmp_path, doc, lambda wb: _type(wb, "Joins", "customers", "join_type", "INNER")
    )
    assert _tx(result)["joins"][0] == {**_tx(doc)["joins"][0], "joinType": "INNER"}


@pytest.mark.parametrize("keyed", [False, True])
def test_new_name_containing_the_old_one_is_not_a_use_of_it(tmp_path: Path, keyed: bool) -> None:
    doc = _simple_document()
    edits = [lambda wb: _type(wb, "Columns", "total", "name", "total-v2")]
    if keyed:
        edits.append(lambda wb: _overview(wb, "primary_key", "total-v2"))
    result = _reimport(tmp_path, doc, *edits)
    assert _element(result, "total-v2")["name"] == "total-v2"
    renamed = _reimport(tmp_path, doc, lambda wb: _overview(wb, "module_id", "orders-v2"))
    assert renamed["modules"][0]["id"] == "orders-v2"

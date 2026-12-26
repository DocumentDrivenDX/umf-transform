# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Column types and cell values of a raw table, shared by the SQL engines."""

from __future__ import annotations

import datetime
import decimal
import math
import re
from collections.abc import Callable, Mapping, Sequence
from functools import partial
from typing import Any

from umf_transform.provenance import PROVENANCE_COLUMNS, naive_utc


def _text(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, decimal.Decimal):
        return format(value, "f")
    if isinstance(value, datetime.datetime) and value.microsecond:
        return str(value).rstrip("0")
    return str(value)


def _decimal(value: Any, precision: int, scale: int) -> decimal.Decimal:
    number = decimal.Decimal(value if isinstance(value, int) else str(value))
    if not number.is_finite():
        raise ValueError(value)
    context = decimal.Context(
        prec=precision,
        rounding=decimal.ROUND_HALF_UP,
        traps=[decimal.InvalidOperation],
    )
    return number.quantize(decimal.Decimal((0, (1,), -scale)), context=context)


def _bigint(value: Any) -> int:
    number = decimal.Decimal(value if isinstance(value, int) else str(value))
    if not number.is_finite():
        raise ValueError(value)
    context = decimal.Context(prec=19, traps=[decimal.Inexact, decimal.InvalidOperation])
    whole = int(number.quantize(decimal.Decimal(1), context=context))
    if not -(2**63) <= whole < 2**63:
        raise OverflowError(value)
    return whole


def _double(value: Any) -> float:
    number = float(value)
    if math.isinf(number) and decimal.Decimal(str(value)).is_finite():
        raise OverflowError(value)
    return number


def _boolean(value: Any) -> bool:
    if not isinstance(value, str):
        return {0: False, 1: True}[value]
    text = value.lower()
    if text in {"true", "t", "yes", "y", "1"}:
        return True
    if text in {"false", "f", "no", "n", "0"}:
        return False
    raise ValueError(value)


def _date(value: Any) -> datetime.date:
    stamp = _timestamp(value)
    if stamp.time() != datetime.time():
        raise ValueError(value)
    return stamp.date()


def _timestamp(value: Any) -> datetime.datetime:
    if isinstance(value, datetime.datetime):
        return value
    if isinstance(value, datetime.date):
        return datetime.datetime.combine(value, datetime.time())
    return naive_utc(datetime.datetime.fromisoformat(value))


def _binary(value: Any) -> bytes:
    return value.encode() if isinstance(value, str) else bytes(memoryview(value))


_CONVERTERS: dict[str, Callable[[Any], Any]] = {
    "STRING": _text,
    "BIGINT": _bigint,
    "DOUBLE": _double,
    "BOOLEAN": _boolean,
    "DATE": _date,
    "TIMESTAMP": _timestamp,
    "BINARY": _binary,
}


def _converter(sql_type: str) -> Callable[[Any], Any]:
    sized = re.fullmatch(r"DECIMAL\((\d+), (\d+)\)", sql_type)
    if sized:
        return partial(_decimal, precision=int(sized[1]), scale=int(sized[2]))
    return _CONVERTERS[sql_type]


def _convert_column(label: str, sql_type: str, values: Sequence[Any]) -> list[Any]:
    convert = _converter(sql_type)
    cells: list[Any] = []
    for value in values:
        try:
            plain = naive_utc(value) if isinstance(value, datetime.datetime) else value
            cells.append(None if value is None else convert(plain))
        except (ArithmeticError, LookupError, TypeError, ValueError) as exc:
            msg = f"{label} is {sql_type} and cannot hold {value!r}"
            raise ValueError(msg) from exc
    return cells


def _inferred_type(label: str, values: Sequence[Any]) -> str:
    """Infer a column type from observed non-null Python values, refusing Decimals."""
    non_null = [v for v in values if v is not None]
    if any(isinstance(v, decimal.Decimal) for v in non_null):
        msg = (
            f"{label} holds Decimal values but no model column declares it; "
            "declare the column as decimal with precision and scale"
        )
        raise ValueError(msg)
    if not non_null:
        return "STRING"

    rules: tuple[tuple[Any, str], ...] = (
        (lambda v: isinstance(v, bool), "BOOLEAN"),
        (lambda v: isinstance(v, int) and not isinstance(v, bool), "BIGINT"),
        (lambda v: isinstance(v, (int, float)) and not isinstance(v, bool), "DOUBLE"),
        (lambda v: isinstance(v, datetime.datetime), "TIMESTAMP"),
        (
            lambda v: isinstance(v, datetime.date) and not isinstance(v, datetime.datetime),
            "DATE",
        ),
    )
    for pred, sql_type in rules:
        if all(pred(v) for v in non_null):
            return sql_type
    return "STRING"


_ASCII_LOWER = str.maketrans(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ",
    "abcdefghijklmnopqrstuvwxyz",
)


def fold_ascii_case(name: str) -> str:
    """Fold ASCII ``A``-``Z`` to ``a``-``z`` while preserving non-ASCII characters."""
    return name.translate(_ASCII_LOWER)


def typed_rows(
    table_name: str,
    rows: Sequence[Mapping[str, Any]],
    declared: Mapping[str, str] | None,
) -> tuple[dict[str, str], list[tuple[Any, ...]]]:
    """Return the SQL type of each column and the cells of *rows* converted to them.

    *declared* maps raw column names to SQL types, ignoring ASCII case; ``None`` makes every
    column text. Provenance columns always have their own type. A column that *declared*
    does not name takes the type of its values, which may not be Decimals.
    """
    if not rows:
        msg = f"cannot register empty row sequence for table {table_name!r}"
        raise ValueError(msg)

    known = {fold_ascii_case(name): sql_type for name, sql_type in (declared or {}).items()}
    known.update(PROVENANCE_COLUMNS)
    types: dict[str, str] = {}
    cells: list[list[Any]] = []
    for column in dict.fromkeys(str(key) for row in rows for key in row):
        label = f"raw table {table_name!r}: column {column!r}"
        values = [row.get(column) for row in rows]
        folded = fold_ascii_case(column)
        types[column] = known.get(folded, "STRING")
        if declared is not None and folded not in known:
            types[column] = _inferred_type(label, values)
            if types[column] == "STRING":
                values = [None if value is None else str(value) for value in values]
        cells.append(_convert_column(label, types[column], values))
    return types, list(zip(*cells, strict=True))


__all__ = ["fold_ascii_case", "typed_rows"]

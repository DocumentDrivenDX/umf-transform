# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""How one UMF value is written to a review cell and read back from it, and where.

A kind has ``show`` (value to cell) and ``read`` (edited cell to value). ``read``
never sees an unchanged or an empty cell: an unchanged cell leaves the original
value alone and an emptied cell removes the member.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

MAX_CELL_CHARS = 32767
MARKER_PREFIX = "[kept in workbook:"
# A numeric cell keeps 15 significant digits.
_DIGITS = 15

# What a cell cannot hold exactly: XML-illegal characters, carriage returns (read
# back as line feeds), ``_xHHHH_``, which Excel reads as a character escape, and
# ``x005F_``, which openpyxl drops when it reads.
_UNSAFE = re.compile(r"[\x00-\x08\x0b-\x1f\ud800-\udfff\ufffe\uffff]|_x[0-9A-Fa-f]{4}_|x005F_")
_DELIMITER_ESCAPES = {"\\": "\\\\", "\t": "\\t", "\n": "\\n", "\r": "\\r", " ": "\\s"}
_DELIMITER_UNESCAPES = {escaped: raw for raw, escaped in _DELIMITER_ESCAPES.items()}


@dataclass(frozen=True)
class Kind:
    """Conversion between a member value and its cell."""

    show: Callable[[Any], Any]
    read: Callable[[Any], Any]
    blank_is_value: bool = False


def safe_text(text: str) -> str:
    """Return ``text``, or a marker when a cell cannot hold it exactly."""
    # Excel counts UTF-16 units, so a character outside the basic plane counts twice.
    if len(text.encode("utf-16-le", "surrogatepass")) // 2 > MAX_CELL_CHARS:
        reason = f"too long for a cell, {len(text)} characters"
    elif _UNSAFE.search(text):
        reason = "has characters a cell cannot hold"
    elif text.startswith(MARKER_PREFIX):
        reason = "looks like this notice"
    else:
        return text
    digest = hashlib.sha256(text.encode("utf-8", "surrogatepass")).hexdigest()[:12]
    return f"{MARKER_PREFIX} {reason}; {digest}]"


def get_path(node: Any, path: tuple[str, ...]) -> Any:
    for key in path:
        if not isinstance(node, Mapping):
            return None
        node = node.get(key)
    return node


def set_path(node: dict[str, Any], path: tuple[str, ...], value: Any) -> None:
    for key in path[:-1]:
        node = node.setdefault(key, {})
        if not isinstance(node, dict):
            msg = f"cannot set {'.'.join(path)}: {key!r} is not an object in the original"
            raise ValueError(msg)
    node[path[-1]] = value


def delete_path(node: dict[str, Any], path: tuple[str, ...]) -> None:
    """Delete a member and the objects this leaves empty, keeping ``extensions``."""
    chain = [node]
    for key in path[:-1]:
        child = chain[-1].get(key)
        if not isinstance(child, dict):
            return
        chain.append(child)
    if path[-1] not in chain[-1]:
        return
    del chain[-1][path[-1]]
    for depth in range(len(path) - 1, 0, -1):
        if chain[depth] or path[depth - 1] == "extensions":
            break
        del chain[depth - 1][path[depth - 1]]


def keep_each(
    old: Sequence[tuple[Any, Any]], values: Sequence[Any], make: Callable[[Any], Any]
) -> list[Any]:
    """Entries for ``values``: each old ``(shown, entry)`` pair is used once, as it was."""
    pool = [(json.dumps(shown, sort_keys=True), entry) for shown, entry in old]
    result = []
    for value in values:
        key = json.dumps(value, sort_keys=True)
        found = next((i for i, (shown, _) in enumerate(pool) if shown == key), None)
        result.append(make(value) if found is None else pool.pop(found)[1])
    return result


def is_empty(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def number_text(value: int | float) -> str:
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def date_text(value: dt.date | dt.time) -> str:
    if isinstance(value, dt.datetime) and value.time() == dt.time():
        return value.date().isoformat()
    return value.isoformat()


def unchanged(cell: Any, shown: Any) -> bool:
    """True when the cell still says what the export wrote."""
    if shown is None or shown == "":
        return is_empty(cell)
    # Excel may turn untouched text into a number or date; accept that only when
    # the text can be recovered exactly, so "00123" turned into 123 is a change.
    return _converted_text(cell) == shown


def _converted_text(cell: Any) -> Any:
    """The text a number, truth value, or date would have been typed as."""
    if isinstance(cell, bool):
        return str(cell).lower()
    if isinstance(cell, int | float):
        return number_text(cell)
    if isinstance(cell, dt.date | dt.time):
        return date_text(cell)
    return cell


def _require_text(cell: Any) -> str:
    if isinstance(cell, str):
        return cell
    what = "true/false value" if isinstance(cell, bool) else "number or date"
    msg = (
        f"the cell holds a {what} ({cell}), not text; Excel may have converted what was typed. "
        "Format the cell as Text and type it again"
    )
    raise ValueError(msg)


def _show_scalar(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return safe_text(value) or None
    return safe_text(json.dumps(value))


def exact_float(text: str) -> float:
    """``text`` as a float, refused when the float would not say the same number."""
    value = float(text)
    if Decimal(repr(value)) != Decimal(text):
        msg = f"{text} would be rounded; write it as a quoted string"
        raise ValueError(msg)
    return value


def _refuse_constant(text: str) -> Any:
    msg = f"{text} is not a JSON number"
    raise ValueError(msg)


def _load_json(text: str) -> Any:
    try:
        return json.loads(text, parse_float=exact_float, parse_constant=_refuse_constant)
    except json.JSONDecodeError as exc:
        msg = f"invalid JSON: {exc}"
        raise ValueError(msg) from exc


TEXT = Kind(_show_scalar, _require_text)


def choice(options: Sequence[str]) -> Kind:
    def read(cell: Any) -> str:
        text = _require_text(cell).strip()
        for option in options:
            if option.lower() == text.lower():
                return option
        msg = f"invalid value {text!r}; expected one of {', '.join(options)}"
        raise ValueError(msg)

    return Kind(_show_scalar, read)


def read_bool(cell: Any) -> bool:
    if isinstance(cell, bool):
        return cell
    text = str(cell).strip().lower()
    if text in {"true", "yes", "y", "1", "1.0"}:
        return True
    if text in {"false", "no", "n", "0", "0.0"}:
        return False
    msg = f"invalid value {cell!r}; expected TRUE or FALSE"
    raise ValueError(msg)


def _show_bool(value: Any) -> str | None:
    if isinstance(value, bool):
        return "true" if value else "false"
    return _show_scalar(value)


BOOL = Kind(_show_bool, read_bool)


def _number_cell_text(cell: int | float) -> str:
    """The digits of a numeric cell, refused when Excel may have rounded them."""
    digits = Decimal(repr(cell)).normalize().as_tuple().digits
    if abs(cell) >= 10**_DIGITS or len(digits) > _DIGITS:
        msg = f"the number {cell} may have been rounded; give it as text"
        raise ValueError(msg)
    return number_text(cell)


def _read_int(cell: Any) -> int:
    number = isinstance(cell, int | float) and not isinstance(cell, bool)
    text = _number_cell_text(cell) if number else str(cell).strip()
    if not re.fullmatch(r"\d+", text):
        msg = f"invalid value {cell!r}; expected a whole number, 0 or more"
        raise ValueError(msg)
    return int(text)


INT = Kind(_show_scalar, _read_int)


def _split_list(text: str) -> list[str]:
    return [part.strip() for part in text.split(",") if part.strip()]


def _show_list(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, list):
        return _show_scalar(value)
    plain = value and all(isinstance(item, str) for item in value)
    if plain:
        joined = ", ".join(value)
        if not joined.startswith("[") and _split_list(joined) == value:
            return safe_text(joined)
    return safe_text(json.dumps(value, ensure_ascii=False))


def _read_list(cell: Any) -> list[Any]:
    text = _require_text(cell).strip()
    if not text.startswith("["):
        return _split_list(text)
    parsed = _load_json(text)
    if not isinstance(parsed, list):
        msg = "expected a JSON array"
        raise ValueError(msg)
    return parsed


LIST = Kind(_show_list, _read_list)


def _read_texts(cell: Any) -> list[str]:
    items = _read_list(cell)
    if not all(isinstance(item, str) for item in items):
        msg = "expected a list of text"
        raise ValueError(msg)
    return items


# For the lists the transform schema does not name.
TEXT_LIST = Kind(_show_list, _read_texts)


def _show_union(value: Any) -> str | None:
    if isinstance(value, dict | list):
        return safe_text(json.dumps(value, ensure_ascii=False))
    return _show_scalar(value)


def _read_union(cell: Any) -> Any:
    text = _require_text(cell)
    return _load_json(text) if text.lstrip().startswith(("{", "[")) else text


# A string, or a JSON object or array typed as JSON.
UNION = Kind(_show_union, _read_union)


def _read_object(cell: Any) -> dict[str, Any]:
    parsed = _load_json(_require_text(cell))
    if not isinstance(parsed, dict):
        msg = "expected a JSON object"
        raise ValueError(msg)
    return parsed


OBJECT = Kind(_show_union, _read_object)


def _read_flags(cell: Any) -> dict[str, bool]:
    return {key: read_bool(value) for key, value in _read_object(cell).items()}


FLAGS = Kind(_show_union, _read_flags)


def _show_delimiter(value: Any) -> str | None:
    if not isinstance(value, str):
        return _show_scalar(value)
    # Make whitespace visible; a lone quote or comma needs no escaping.
    if any(char in value for char in "\\\t\n\r "):
        value = "".join(_DELIMITER_ESCAPES.get(char, char) for char in value)
    return safe_text(value) or None


def _read_delimiter(cell: Any) -> str:
    if isinstance(cell, str) and cell and not cell.strip():
        return cell
    return re.sub(
        r"\\.",
        lambda match: _DELIMITER_UNESCAPES.get(match[0], match[0]),
        _require_text(cell),
    )


DELIMITER = Kind(_show_delimiter, _read_delimiter, blank_is_value=True)


# -- typed literals ------------------------------------------------------

_WRAPPER_OF = {
    "boolean": "boolean",
    "integer": "integerToken",
    "decimal": "decimalToken",
    "float": "floatToken",
    "date": "date",
    "time": "time",
    "timestamp": "timestamp",
    "uuid": "uuid",
}
_WRAPPERS = (*_WRAPPER_OF.values(), "string")
_PARSERS: dict[str, Callable[[str], object]] = {
    "decimalToken": float,
    "floatToken": float,
    "date": dt.date.fromisoformat,
    "time": dt.time.fromisoformat,
    "timestamp": dt.datetime.fromisoformat,
}


def plain(value: Any) -> Any:
    """The value a reviewer sees for a UMF literal."""
    if isinstance(value, Mapping) and len(value) == 1:
        key, inner = next(iter(value.items()))
        if key == "integerToken" and re.fullmatch(r"-?\d+", str(inner)):
            return int(inner)
        if key in _WRAPPERS:
            return inner
    return value


def _literal_text(cell: Any, wrapper: str) -> str:
    """The text of an edited literal; a numeric cell only where no digit can be lost."""
    if isinstance(cell, str):
        return cell.strip()
    if isinstance(cell, bool):
        return "true" if cell else "false"
    if isinstance(cell, dt.date | dt.time):
        return date_text(cell)
    if wrapper in {"integerToken", "floatToken"}:
        return _number_cell_text(cell)
    msg = (
        f"the cell holds a number ({cell}), not text, so digits may have been rounded away; "
        "format the cell as Text and type it again"
    )
    raise ValueError(msg)


def literal(cell: Any, scalar_type: str, old: Any) -> Any:
    """Encode an edited value in the shape the column uses, without rounding it."""
    wrapper = _WRAPPER_OF.get(scalar_type, "string")
    text = _literal_text(cell, wrapper)
    try:
        if wrapper == "boolean":
            value: Any = read_bool(cell)
        elif wrapper == "integerToken":
            value = str(int(text))
        else:
            _PARSERS.get(wrapper, str)(text)  # Refuse text of the wrong form; keep it as typed.
            value = text
    except ValueError as exc:
        msg = f"invalid {scalar_type} value {text!r}"
        raise ValueError(msg) from exc
    if isinstance(old, int | float) and not isinstance(old, bool):
        number = _plain_number(text, wrapper, old)
        if number is not None:
            return number
    return {wrapper: value}


def _plain_number(text: str, wrapper: str, old: int | float) -> int | float | None:
    """``text`` as the unwrapped number the original used, if one can hold it exactly."""
    if wrapper == "integerToken" or (isinstance(old, int) and re.fullmatch(r"-?\d+", text)):
        return int(text)
    try:
        return exact_float(text)
    except ValueError:
        return None

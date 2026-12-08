# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq
"""Cleanroom deterministic, constraint-aware synthetic row generator for UMF 0.10.0."""

from __future__ import annotations

import datetime as dt
import random
import re
import string
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from umf_quality.canonical import (
    decode_umf_literal,
    extract_module,
    extract_record_and_fields,
    is_field_nullable,
    load_umf_document,
)

_DEFAULT_INT_MIN = 1
_DEFAULT_INT_MAX = 10000
_DEFAULT_FLOAT_MIN = 1.0
_DEFAULT_FLOAT_MAX = 1000.0
_DEFAULT_DATE_START = dt.date(2024, 1, 1)
_DEFAULT_DATE_END = dt.date(2026, 12, 31)


@dataclass
class _FieldConstraints:
    name: str
    scalar_type: str = "string"
    not_null: bool = False
    unique: bool = False
    allowed_values: list[Any] = field(default_factory=list)
    min_value: Any = None
    max_value: Any = None
    strict_min: bool = False
    strict_max: bool = False
    min_length: int | None = None
    max_length: int | None = None
    scale: int | None = None
    regex: str | None = None


def _apply_between_kwargs(fc: _FieldConstraints, kwargs: Mapping[str, Any]) -> None:
    if "min_value" in kwargs and kwargs["min_value"] is not None:
        min_v = decode_umf_literal(kwargs["min_value"])
        if fc.min_value is None or min_v > fc.min_value:
            fc.min_value = min_v
            fc.strict_min = bool(kwargs.get("strict_min", False))
    if "max_value" in kwargs and kwargs["max_value"] is not None:
        max_v = decode_umf_literal(kwargs["max_value"])
        if fc.max_value is None or max_v < fc.max_value:
            fc.max_value = max_v
            fc.strict_max = bool(kwargs.get("strict_max", False))


def _collect_declared_expectations(
    document: Mapping[str, Any],
    module: Mapping[str, Any],
    record: Mapping[str, Any] | None,
    fields: list[dict[str, Any]],
) -> list[tuple[str, dict[str, Any]]]:
    collected: list[tuple[str, dict[str, Any]]] = []
    nodes: list[tuple[Mapping[str, Any] | None, str | None]] = [
        (document, None),
        (module, None),
        (record, None),
    ]
    for f_elem in fields:
        nodes.append((f_elem, str(f_elem.get("name") or f_elem["id"])))

    for node, default_col in nodes:
        if not isinstance(node, Mapping):
            continue
        qext = (node.get("extensions") or {}).get("umf.quality")
        if not isinstance(qext, Mapping):
            continue
        if isinstance(qext.get("pattern"), str) and qext["pattern"] and default_col:
            collected.append((
                "expect_column_values_to_match_regex",
                {"column": default_col, "regex": qext["pattern"]},
            ))
        for raw in qext.get("expectations") or []:
            if not isinstance(raw, Mapping):
                continue
            etype = raw.get("expectationType") or raw.get("type") or raw.get("expectation_type")
            if not isinstance(etype, str) or not etype:
                continue
            kwargs = dict(raw.get("kwargs") or {})
            if default_col and "column" not in kwargs:
                kwargs["column"] = default_col
            collected.append((etype, kwargs))
    return collected


def _build_constraints(
    document: Mapping[str, Any],
    module: Mapping[str, Any],
    record: Mapping[str, Any] | None,
    fields: list[dict[str, Any]],
    context: str | None,
) -> list[_FieldConstraints]:
    by_col: dict[str, _FieldConstraints] = {}
    ordered: list[_FieldConstraints] = []

    for f_elem in fields:
        name = str(f_elem.get("name") or f_elem["id"])
        facets = f_elem.get("facets") if isinstance(f_elem.get("facets"), Mapping) else {}
        length_spec = facets.get("length") if isinstance(facets.get("length"), Mapping) else {}
        allowed = [decode_umf_literal(v) for v in f_elem.get("allowedValues") or []]
        fc = _FieldConstraints(
            name=name,
            scalar_type=str(f_elem.get("scalarType") or "string").lower(),
            not_null=not is_field_nullable(f_elem, context=context),
            allowed_values=allowed,
            min_length=length_spec.get("min"),
            max_length=length_spec.get("max"),
            scale=facets.get("scale"),
        )
        rng_spec = facets.get("range")
        if isinstance(rng_spec, Mapping):
            _apply_between_kwargs(
                fc,
                {
                    "min_value": rng_spec.get("min"),
                    "max_value": rng_spec.get("max"),
                    "strict_min": not bool(rng_spec.get("minInclusive", True)),
                    "strict_max": not bool(rng_spec.get("maxInclusive", True)),
                },
            )
        by_col[name] = fc
        ordered.append(fc)

    _apply_record_keys(record, module, by_col)
    for etype, kwargs in _collect_declared_expectations(document, module, record, fields):
        col = kwargs.get("column")
        if not isinstance(col, str) or col not in by_col:
            continue
        _apply_expectation_to_field(by_col[col], etype, kwargs)
    return ordered


def _apply_record_keys(
    record: Mapping[str, Any] | None,
    module: Mapping[str, Any],
    by_col: dict[str, _FieldConstraints],
) -> None:
    if not isinstance(record, Mapping):
        return
    id_to_name = {
        str(e["id"]): str(e.get("name") or e["id"])
        for e in module.get("elements") or []
        if isinstance(e, Mapping) and e.get("id")
    }
    for key in record.get("keys") or []:
        if not isinstance(key, Mapping):
            continue
        cols = [
            id_to_name[str(ref.get("element", ""))]
            for ref in key.get("fields") or []
            if isinstance(ref, Mapping) and str(ref.get("element", "")) in id_to_name
        ]
        if len(cols) == 1 and cols[0] in by_col:
            by_col[cols[0]].unique = True
        if key.get("primary"):
            for col in cols:
                if col in by_col:
                    by_col[col].not_null = True


def _apply_expectation_to_field(
    fc: _FieldConstraints,
    etype: str,
    kwargs: Mapping[str, Any],
) -> None:
    if etype == "expect_column_values_to_not_be_null":
        fc.not_null = True
    elif etype == "expect_column_values_to_be_unique":
        fc.unique = True
    elif etype == "expect_column_values_to_be_between":
        _apply_between_kwargs(fc, kwargs)
    elif etype == "expect_column_values_to_match_regex" and isinstance(kwargs.get("regex"), str):
        fc.regex = kwargs["regex"]
    elif etype == "expect_column_values_to_be_in_set":
        values = list(kwargs.get("value_set") or [])
        if values and fc.allowed_values:
            overlap = [v for v in fc.allowed_values if v in set(values)]
            fc.allowed_values = overlap or values
        elif values:
            fc.allowed_values = values


def _expand_char_class(spec: str) -> str:
    negated = spec.startswith("^")
    body = spec[1:] if negated else spec
    chars: list[str] = []
    idx = 0
    while idx < len(body):
        if idx + 2 < len(body) and body[idx + 1] == "-":
            start_ord, end_ord = ord(body[idx]), ord(body[idx + 2])
            chars.extend(chr(code) for code in range(start_ord, end_ord + 1))
            idx += 3
        else:
            chars.append(body[idx])
            idx += 1
    if negated:
        excluded = set(chars)
        pool = [c for c in string.ascii_lowercase + string.digits + "_." if c not in excluded]
        return "".join(pool) or "a"
    return "".join(chars) or "a"


_QUANTIFIER_BOUNDS = {"?": (0, 1), "*": (0, 2), "+": (1, 3)}


def _read_quantifier(pattern: str, idx: int) -> tuple[int, int, int]:
    if idx >= len(pattern):
        return 1, 1, idx
    ch = pattern[idx]
    if ch in _QUANTIFIER_BOUNDS:
        lo, hi = _QUANTIFIER_BOUNDS[ch]
        return lo, hi, idx + 1
    if ch == "{":
        end = pattern.find("}", idx + 1)
        if end != -1:
            inner = pattern[idx + 1 : end]
            if "," not in inner:
                exact = int(inner)
                return exact, exact, end + 1
            lo_s, hi_s = inner.split(",", 1)
            lo = int(lo_s) if lo_s else 0
            hi = int(hi_s) if hi_s else max(lo + 2, 3)
            return lo, max(lo, hi), end + 1
    return 1, 1, idx


def _split_top_level_branches(pattern: str) -> list[str]:
    branches: list[str] = []
    depth = 0
    in_class = False
    start = 0
    idx = 0
    while idx < len(pattern):
        ch = pattern[idx]
        if ch == "\\" and idx + 1 < len(pattern):
            idx += 2
            continue
        if ch == "[" and not in_class:
            in_class = True
        elif ch == "]" and in_class:
            in_class = False
        elif not in_class:
            if ch == "(":
                depth += 1
            elif ch == ")" and depth > 0:
                depth -= 1
            elif ch == "|" and depth == 0:
                branches.append(pattern[start:idx])
                start = idx + 1
        idx += 1
    branches.append(pattern[start:])
    return branches


def _consume_atom(pattern: str, idx: int, rng: random.Random) -> tuple[str, int]:
    ch = pattern[idx]
    if ch == "\\":
        nxt = pattern[idx + 1] if idx + 1 < len(pattern) else "\\"
        pool = {
            "d": string.digits,
            "w": string.ascii_lowercase + string.digits + "_",
            "s": " ",
        }.get(nxt, nxt)
        return pool, idx + 2
    if ch == "[":
        end = pattern.find("]", idx + 1)
        if end != -1:
            return _expand_char_class(pattern[idx + 1 : end]), end + 1
    if ch == "(":
        end = pattern.find(")", idx + 1)
        if end != -1:
            inner = pattern[idx + 1 : end]
            if inner.startswith("?:"):
                inner = inner[2:]
            chosen = rng.choice(_split_top_level_branches(inner))
            return _synth_regex(chosen, rng), end + 1
    if ch == ".":
        return string.ascii_lowercase + string.digits, idx + 1
    return ch, idx + 1


def _synth_regex(pattern: str, rng: random.Random) -> str:
    core = pattern.removeprefix("^").removesuffix("$")
    branches = _split_top_level_branches(core)
    if len(branches) > 1:
        return _synth_regex(rng.choice(branches), rng)

    out: list[str] = []
    idx = 0
    while idx < len(core):
        is_group = core[idx] == "("
        atom, next_idx = _consume_atom(core, idx, rng)
        lo, hi, after_q = _read_quantifier(core, next_idx)
        reps = rng.randint(lo, hi)
        if is_group:
            out.append(atom * reps)
        else:
            out.extend(rng.choice(atom) for _ in range(reps))
        idx = after_q
    return "".join(out)


def _generate_string(fc: _FieldConstraints, rng: random.Random, row_idx: int) -> str:
    if fc.regex:
        candidate = _synth_regex(fc.regex, rng)
        if re.search(fc.regex, candidate) is not None:
            return candidate
    min_len = fc.min_length if fc.min_length is not None else 4
    max_len = fc.max_length if fc.max_length is not None else max(min_len, 24)
    prefix = f"{fc.name[:4]}_{row_idx}_"
    if len(prefix) > max_len:
        base = f"{row_idx:0{max_len}d}"[-max_len:]
        return base
    target_len = max(min_len, min(max_len, len(prefix) + 4))
    suffix_len = max(0, target_len - len(prefix))
    suffix = "".join(rng.choice(string.ascii_lowercase + string.digits) for _ in range(suffix_len))
    return (prefix + suffix)[:max_len]


def _generate_integer(fc: _FieldConstraints, rng: random.Random, row_idx: int) -> int:
    lo = int(fc.min_value) if fc.min_value is not None else _DEFAULT_INT_MIN
    if fc.min_value is not None and fc.strict_min:
        lo += 1
    hi = int(fc.max_value) if fc.max_value is not None else max(lo + _DEFAULT_INT_MAX, lo + 100)
    if fc.max_value is not None and fc.strict_max:
        hi -= 1
    if hi < lo:
        hi = lo
    if fc.unique and lo + row_idx <= hi:
        return lo + row_idx
    return rng.randint(lo, hi)


def _generate_float(fc: _FieldConstraints, rng: random.Random) -> float:
    lo = float(fc.min_value) if fc.min_value is not None else _DEFAULT_FLOAT_MIN
    hi = (
        float(fc.max_value) if fc.max_value is not None else max(lo + _DEFAULT_FLOAT_MAX, lo + 10.0)
    )
    if fc.strict_min:
        lo += 1e-4
    if fc.strict_max:
        hi -= 1e-4
    if hi < lo:
        hi = lo
    scale = fc.scale if fc.scale is not None else (2 if fc.scalar_type == "decimal" else 4)
    val = rng.uniform(lo, hi)
    rounded = round(val, scale)
    if rounded < lo:
        rounded = round(lo, scale)
    if rounded > hi:
        rounded = round(hi, scale)
    return rounded


def _parse_iso_date(raw: Any, fallback: dt.date) -> dt.date:
    if isinstance(raw, dt.date) and not isinstance(raw, dt.datetime):
        return raw
    if isinstance(raw, str):
        try:
            return dt.date.fromisoformat(raw[:10])
        except ValueError:
            return fallback
    return fallback


def _generate_date(fc: _FieldConstraints, rng: random.Random) -> str:
    start = _parse_iso_date(fc.min_value, _DEFAULT_DATE_START)
    end = _parse_iso_date(fc.max_value, _DEFAULT_DATE_END)
    if end < start:
        end = start
    span = (end - start).days
    return (start + dt.timedelta(days=rng.randint(0, span))).isoformat()


def _generate_timestamp(fc: _FieldConstraints, rng: random.Random) -> str:
    date_part = _generate_date(fc, rng)
    secs = rng.randint(0, 86399)
    hh, rem = divmod(secs, 3600)
    mm, ss = divmod(rem, 60)
    return f"{date_part}T{hh:02d}:{mm:02d}:{ss:02d}Z"


def _generate_time(rng: random.Random) -> str:
    return f"{rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}"


def _generate_binary(fc: _FieldConstraints, rng: random.Random) -> bytes:
    return rng.randbytes(min(fc.max_length or 16, 16))


_SCALAR_GENERATORS = {
    "integer": lambda fc, rng, row_idx: _generate_integer(fc, rng, row_idx),
    "float": lambda fc, rng, _idx: _generate_float(fc, rng),
    "decimal": lambda fc, rng, _idx: _generate_float(fc, rng),
    "boolean": lambda _fc, rng, _idx: bool(rng.randint(0, 1)),
    "date": lambda fc, rng, _idx: _generate_date(fc, rng),
    "time": lambda _fc, rng, _idx: _generate_time(rng),
    "timestamp": lambda fc, rng, _idx: _generate_timestamp(fc, rng),
    "uuid": lambda _fc, rng, _idx: str(uuid.UUID(int=rng.getrandbits(128), version=4)),
    "binary": lambda fc, rng, _idx: _generate_binary(fc, rng),
    "bits128": lambda fc, rng, _idx: _generate_binary(fc, rng),
}


def _generate_value(fc: _FieldConstraints, rng: random.Random, row_idx: int) -> Any:
    if fc.allowed_values:
        if fc.unique and row_idx < len(fc.allowed_values):
            return fc.allowed_values[row_idx]
        return rng.choice(fc.allowed_values)
    gen = _SCALAR_GENERATORS.get(fc.scalar_type)
    if gen is not None:
        return gen(fc, rng, row_idx)
    return _generate_string(fc, rng, row_idx)


def generate_sample_rows(
    document: Mapping[str, Any] | str | Path,
    *,
    count: int = 10,
    seed: int = 42,
    module_id: str | None = None,
    context: str | None = None,
) -> list[dict[str, Any]]:
    """Generate *count* deterministic, constraint-aware rows for a UMF 0.10.0 document."""
    if count < 0:
        msg = f"count must be non-negative, got {count}"
        raise ValueError(msg)

    doc = load_umf_document(document)
    module = extract_module(doc, module_id=module_id)
    record, fields = extract_record_and_fields(module)
    constraints = _build_constraints(doc, module, record, fields, context=context)

    rng = random.Random(seed)
    seen_unique: dict[str, set[Any]] = {fc.name: set() for fc in constraints if fc.unique}
    rows: list[dict[str, Any]] = []

    for row_idx in range(count):
        row: dict[str, Any] = {}
        for fc in constraints:
            val = _generate_value(fc, rng, row_idx)
            if fc.unique:
                seen = seen_unique[fc.name]
                for _ in range(128):
                    if val not in seen:
                        break
                    val = _generate_value(fc, rng, row_idx)
                seen.add(val)
            row[fc.name] = val
        rows.append(row)
    return rows


__all__ = ["generate_sample_rows"]

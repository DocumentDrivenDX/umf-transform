# SPDX-License-Identifier: MIT OR Apache-2.0
# Copyright (c) 2026 Synaptiq

"""Checking and quoting of SQL identifiers for every emitted dialect.

UMF admits any element, table or column name that is non-empty, free of NUL and
at most 63 UTF-8 bytes, so every name is written quoted and never rewritten.
Spark and Databricks quote with backticks, PostgreSQL and DuckDB with double
quotes; an embedded quote character is doubled in both.
"""

from __future__ import annotations

MAX_IDENTIFIER_BYTES = 63


def check_identifier(name: str, *, context: str = "identifier", limit_bytes: bool = True) -> str:
    """Return *name* unchanged, or raise :class:`ValueError` if UMF refuses it.

    A name is refused when it is empty, contains NUL, or (with *limit_bytes*)
    exceeds :data:`MAX_IDENTIFIER_BYTES` UTF-8 bytes.
    """
    if not isinstance(name, str) or not name:
        raise ValueError(f"{context}: identifier {name!r} is empty")
    if "\x00" in name:
        raise ValueError(f"{context}: identifier {name!r} contains NUL")
    size = len(name.encode("utf-8"))
    if limit_bytes and size > MAX_IDENTIFIER_BYTES:
        raise ValueError(
            f"{context}: identifier {name!r} is {size} UTF-8 bytes, "
            f"more than the {MAX_IDENTIFIER_BYTES} allowed"
        )
    return name


def quote_spark(name: str, *, context: str = "identifier", limit_bytes: bool = True) -> str:
    """Quote *name* for Spark SQL and Databricks: backticks, embedded backtick doubled."""
    check_identifier(name, context=context, limit_bytes=limit_bytes)
    return "`" + name.replace("`", "``") + "`"


def split_qualified(name: str, *, context: str = "relation") -> list[str]:
    """Split a possibly qualified relation name such as ``catalog.schema.table``.

    Parts are separated by dots. A part written in backticks (embedded backtick
    doubled) may itself contain dots, so ``main.`Odd.Name``` names a table
    ``Odd.Name`` in schema ``main``. Each part is checked separately.
    """
    parts: list[str] = []
    idx, length = 0, len(name)
    while True:
        if idx < length and name[idx] == "`":
            end, chars = idx + 1, []
            while end < length and not (name[end] == "`" and name[end + 1 : end + 2] != "`"):
                chars.append(name[end])
                end += 2 if name[end] == "`" else 1
            if end >= length:
                raise ValueError(f"{context}: unterminated backtick in {name!r}")
            part, idx = "".join(chars), end + 1
            if idx < length and name[idx] != ".":
                raise ValueError(f"{context}: text after a quoted part in {name!r}")
        else:
            dot = name.find(".", idx)
            dot = length if dot == -1 else dot
            part, idx = name[idx:dot], dot
        parts.append(check_identifier(part, context=f"{context} {name!r}"))
        if idx >= length:
            return parts
        idx += 1


def quote_spark_qualified(name: str, *, context: str = "relation") -> str:
    """Quote each part of a possibly qualified relation name for Spark SQL."""
    return ".".join(quote_spark(part) for part in split_qualified(name, context=context))


def spark_string_literal(text: str) -> str:
    """Render *text* as a Spark SQL string literal; Spark reads backslash as an escape."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def quote_ansi(name: str, *, context: str = "identifier", limit_bytes: bool = True) -> str:
    """Quote *name* for PostgreSQL and DuckDB: double quotes, embedded quote doubled."""
    check_identifier(name, context=context, limit_bytes=limit_bytes)
    return '"' + name.replace('"', '""') + '"'


__all__ = [
    "MAX_IDENTIFIER_BYTES",
    "check_identifier",
    "quote_ansi",
    "quote_spark",
    "quote_spark_qualified",
    "spark_string_literal",
    "split_qualified",
]

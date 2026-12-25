# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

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


def quote_ansi(name: str, *, context: str = "identifier", limit_bytes: bool = True) -> str:
    """Quote *name* for PostgreSQL and DuckDB: double quotes, embedded quote doubled."""
    check_identifier(name, context=context, limit_bytes=limit_bytes)
    return '"' + name.replace('"', '""') + '"'


__all__ = ["MAX_IDENTIFIER_BYTES", "check_identifier", "quote_ansi", "quote_spark"]

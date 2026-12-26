# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Pure-Python SQL runtime helpers, DuckDB dialect adapter, and engine protocol.

This module intentionally never imports ``umf_transform.adapter``,
``umf_transform.emitters``, or ``umf_transform.compile``, and lazy-imports
``duckdb`` only when :class:`DuckDbEngine` is instantiated.
"""

from __future__ import annotations

import datetime
import decimal
import re
from collections.abc import Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from typing import Any, Protocol, runtime_checkable

from umf_transform.sql_identifiers import quote_ansi

_DATE_FORMAT_TOKENS: dict[str, str] = {
    "yyyy": "%Y",
    "yy": "%y",
    "MMMM": "%B",
    "MMM": "%b",
    "MM": "%m",
    "dd": "%d",
    "HH": "%H",
    "mm": "%M",
    "ss": "%S",
    "SSSSSS": "%f",
    "SSS": "%f",
}

_DATE_FORMAT_RE = re.compile("|".join(_DATE_FORMAT_TOKENS))

# Spark/Java zone pattern letters mapped onto DuckDB ``strptime`` tokens. A ``None``
# value marks a letter that has no faithful ``%z`` translation (zone names and
# second-precision offsets without a colon), which must raise instead of parsing
# to NULL silently. Alternation order is longest-first so each letter wins.
_ZONE_FORMAT_TOKENS: dict[str, str | None] = {
    "XXXXX": None,
    "XXXX": "%z",
    "XXX": "%z",
    "XX": "%z",
    "X": "%z",
    "zzzzz": None,
    "zzzz": None,
    "zzz": None,
    "zz": None,
    "z": None,
    "ZZZZZ": None,
    "ZZZZ": None,
    "ZZZ": "%z",
    "ZZ": "%z",
    "Z": "%z",
    "xxxxx": None,
    "xxxx": "%z",
    "xxx": "%z",
    "xx": "%z",
    "x": "%z",
}

_ZONE_FORMAT_RE = re.compile("|".join(_ZONE_FORMAT_TOKENS))
_ZONE_LETTERS_MESSAGE = (
    "supported zone pattern letters: X, XX, XXX, XXXX, x, xx, xxx, xxxx, Z, ZZ, ZZZ"
)
_RAISE_ERROR_RE = re.compile(r"\braise_error\s*\(", re.IGNORECASE)
_CREATE_VIEW_RE = re.compile(r'CREATE OR REPLACE VIEW "((?:[^"]|"")+)"(?= AS )')
_TEMPORAL_FN_RE = re.compile(r"\b(TRY_TO_DATE|TRY_TO_TIMESTAMP)\s*\(", re.IGNORECASE)


def _scan_quoted(text: str, start: int, quote: str) -> int:
    """Return index immediately after a SQL quoted literal or identifier."""
    idx = start + 1
    length = len(text)
    while idx < length:
        if text[idx] == quote:
            if idx + 1 < length and text[idx + 1] == quote:
                idx += 2
                continue
            return idx + 1
        idx += 1
    return length


def _scan_line_comment(text: str, start: int) -> int:
    """Return index immediately after a ``--`` line comment (including newline if present)."""
    newline = text.find("\n", start + 2)
    return len(text) if newline == -1 else newline + 1


def _scan_block_comment(text: str, start: int) -> int:
    """Return index immediately after a ``/* ... */`` block comment."""
    end = text.find("*/", start + 2)
    return len(text) if end == -1 else end + 2


def _consume_non_code(sql: str, idx: int) -> tuple[int, bool]:
    """Consume whitespace, comment, or quoted token starting at *idx*.

    Returns ``(next_idx, is_code)`` where ``is_code`` is False for whitespace and
    comments, and True for quoted tokens. Returns ``(idx, True)`` for ordinary
    unquoted code characters.
    """
    ch = sql[idx]
    if ch.isspace():
        return idx + 1, False
    if ch == "-" and idx + 1 < len(sql) and sql[idx + 1] == "-":
        return _scan_line_comment(sql, idx), False
    if ch == "/" and idx + 1 < len(sql) and sql[idx + 1] == "*":
        return _scan_block_comment(sql, idx), False
    if ch in {"'", '"', "`"}:
        return _scan_quoted(sql, idx, ch), True
    return idx, True


def split_sql_statements(sql: str) -> list[str]:
    """Split *sql* into non-empty statements while respecting quotes and comments."""
    statements: list[str] = []
    start = 0
    idx = 0
    has_code = False
    length = len(sql)

    while idx < length:
        next_idx, is_code = _consume_non_code(sql, idx)
        if next_idx != idx:
            has_code = has_code or is_code
            idx = next_idx
            continue
        if sql[idx] == ";":
            if has_code:
                stmt = sql[start:idx].strip()
                if stmt:
                    statements.append(stmt)
            idx += 1
            start = idx
            has_code = False
            continue
        has_code = True
        idx += 1

    if has_code:
        tail = sql[start:].strip()
        if tail:
            statements.append(tail)
    return statements


def _replace_zone_token(match: re.Match[str]) -> str:
    """Replace a zone pattern letter, refusing letters with no ``%z`` translation."""
    replacement = _ZONE_FORMAT_TOKENS[match.group(0)]
    if replacement is None:
        msg = (
            f"untranslatable zone pattern letter {match.group(0)!r} in datetime format; "
            f"{_ZONE_LETTERS_MESSAGE}"
        )
        raise ValueError(msg)
    return replacement


def _split_spark_format(fmt: str) -> list[tuple[bool, str]]:
    """Split a Spark pattern into ``(is_quoted_literal, text)`` chunks.

    A quoted span ends at the next single quote unless it is doubled, in which
    case it contributes one literal quote character and scanning continues. An
    empty span therefore stands for the escaped quote character ``''``.
    """
    parts: list[tuple[bool, str]] = []
    idx = 0
    length = len(fmt)

    while idx < length:
        if fmt[idx] != "'":
            end = fmt.find("'", idx)
            end = length if end == -1 else end
            parts.append((False, fmt[idx:end]))
            idx = end
            continue

        cursor = idx + 1
        closed = False
        while cursor < length:
            if fmt[cursor] != "'":
                cursor += 1
                continue
            if cursor + 1 < length and fmt[cursor + 1] == "'":
                cursor += 2
                continue
            cursor += 1
            closed = True
            break
        if not closed:
            msg = (
                f"unterminated quoted literal {fmt[idx + 1 :]!r} in datetime format; "
                "every opening quote needs a closing quote"
            )
            raise ValueError(msg)
        span = fmt[idx + 1 : cursor - 1].replace("''", "'")
        parts.append((True, span or "'"))
        idx = cursor

    return parts


def _spark_format_to_strptime(fmt: str) -> tuple[str, bool]:
    """Convert Spark/Java DateTimeFormatter pattern tokens into DuckDB ``strptime`` tokens.

    Text between single quotes is literal in Java patterns, so those spans are
    copied verbatim (with ``%`` doubled for the DuckDB format reader) and never
    translated or refused. Returns the DuckDB format together with whether any
    unquoted zone letter appears outside them.
    """
    pieces: list[str] = []
    has_zone = False

    for is_quoted, text in _split_spark_format(fmt):
        if is_quoted:
            pieces.append(text.replace("%", "%%"))
            continue
        converted = _DATE_FORMAT_RE.sub(lambda m: _DATE_FORMAT_TOKENS[m.group(0)], text)
        has_zone = has_zone or _ZONE_FORMAT_RE.search(converted) is not None
        pieces.append(_ZONE_FORMAT_RE.sub(_replace_zone_token, converted))

    return "".join(pieces), has_zone


def _split_call_args(sql: str, open_paren_idx: int) -> tuple[list[str], int]:
    """Parse balanced function call arguments starting after ``(`` at *open_paren_idx*."""
    args: list[str] = []
    arg_start = open_paren_idx + 1
    idx = arg_start
    depth = 1
    length = len(sql)

    while idx < length and depth > 0:
        ch = sql[idx]
        if ch in {"'", '"', "`"}:
            idx = _scan_quoted(sql, idx, ch)
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                args.append(sql[arg_start:idx].strip())
                return args, idx + 1
        elif ch == "," and depth == 1:
            args.append(sql[arg_start:idx].strip())
            arg_start = idx + 1
        idx += 1

    msg = "unbalanced parentheses in SQL function call"
    raise ValueError(msg)


def _adapt_temporal_call(fn_name: str, args: list[str]) -> str:
    """Translate ``TRY_TO_DATE`` / ``TRY_TO_TIMESTAMP`` into DuckDB SQL."""
    is_date = fn_name.upper() == "TRY_TO_DATE"
    expr = adapt_sql_for_duckdb(args[0]) if args else ""
    if len(args) == 1:
        target_type = "DATE" if is_date else "TIMESTAMP"
        return f"TRY_CAST({expr} AS {target_type})"

    raw_fmt = args[1].strip()
    if len(raw_fmt) >= 2 and raw_fmt[0] == "'" and raw_fmt[-1] == "'":
        inner = raw_fmt[1:-1].replace("''", "'")
        converted, has_zone = _spark_format_to_strptime(inner)
        literal_text = converted.replace("'", "''")
        fmt_sql = f"'{literal_text}'"
        if not has_zone:
            parsed = f"TRY_STRPTIME(CAST({expr} AS VARCHAR), {fmt_sql})"
            return f"CAST({parsed} AS DATE)" if is_date else parsed
        # Zone-aware parse: normalize a trailing 'Z' offset (DuckDB %z rejects it),
        # and render the parsed TIMESTAMP WITH TIME ZONE as a plain UTC timestamp so
        # the result is independent of the DuckDB session time zone.
        value_expr = f"regexp_replace(CAST({expr} AS VARCHAR), 'Z$', '+00:00')"
        parsed = f"TRY_STRPTIME({value_expr}, {fmt_sql})"
        if is_date:
            return f"CAST(timezone('UTC', {parsed}) AS DATE)"
        return f"timezone('UTC', {parsed})"

    fmt_sql = adapt_sql_for_duckdb(raw_fmt)

    parsed = f"TRY_STRPTIME(CAST({expr} AS VARCHAR), {fmt_sql})"
    return f"CAST({parsed} AS DATE)" if is_date else parsed


def _backtick_to_double_quote(token: str) -> str:
    """Rewrite a closed Spark backtick identifier as a DuckDB double-quoted one."""
    if len(token) < 2 or token[-1] != "`" or token.count("`") % 2 != 0:
        return token
    name = token[1:-1].replace("``", "`")
    return '"' + name.replace('"', '""') + '"'


def _map_raise_error(chunk: str) -> str:
    """Replace Spark ``raise_error`` with DuckDB ``error`` in an unquoted/uncommented span."""
    return _RAISE_ERROR_RE.sub("error(", chunk)


def adapt_sql_for_duckdb(sql: str) -> str:
    """Normalize emitted Spark SQL into DuckDB-compatible SQL.

    Rewrites outside quotes and comments only, and turns backtick-quoted
    identifiers into double-quoted ones.
    """
    out: list[str] = []
    plain_start = 0
    idx = 0
    length = len(sql)

    while idx < length:
        ch = sql[idx]
        if ch in {"'", '"', "`"} or (idx + 1 < length and sql[idx : idx + 2] in {"--", "/*"}):
            if idx > plain_start:
                out.append(_map_raise_error(sql[plain_start:idx]))
            end_idx = (
                _scan_quoted(sql, idx, ch)
                if ch in {"'", '"', "`"}
                else (
                    _scan_line_comment(sql, idx)
                    if sql[idx] == "-"
                    else _scan_block_comment(sql, idx)
                )
            )
            token = sql[idx:end_idx]
            out.append(_backtick_to_double_quote(token) if ch == "`" else token)
            idx = end_idx
            plain_start = idx
            continue

        match = _TEMPORAL_FN_RE.match(sql, idx)
        if match is not None and (idx == 0 or not (sql[idx - 1].isalnum() or sql[idx - 1] == "_")):
            if idx > plain_start:
                out.append(_map_raise_error(sql[plain_start:idx]))
            open_paren_idx = match.end() - 1
            args, after_call = _split_call_args(sql, open_paren_idx)
            out.append(_adapt_temporal_call(match.group(1), args))
            idx = after_call
            plain_start = idx
            continue

        idx += 1

    if plain_start < length:
        out.append(_map_raise_error(sql[plain_start:]))
    return "".join(out)


@runtime_checkable
class SqlEngine(Protocol):
    """Backend-agnostic SQL execution engine contract."""

    def register_rows(
        self,
        table_name: str,
        rows: Sequence[Mapping[str, Any]],
    ) -> None:
        """Register tabular *rows* as a queryable relation named *table_name*."""
        ...

    def execute_model(self, node_id: str, sql: str) -> None:
        """Execute committed model *sql* to materialize *node_id*."""
        ...

    def fetch_rows(self, table_name: str) -> list[dict[str, Any]]:
        """Fetch materialized rows from *table_name* as column dicts."""
        ...


@runtime_checkable
class TransactionalEngine(SqlEngine, Protocol):
    """Optional capability: run a block atomically (commit on success, roll back on error)."""

    def transaction(self) -> AbstractContextManager[None]:
        """Begin a transaction; commit on normal exit, roll back if the block raises."""
        ...

    def table_columns(self, table_name: str) -> dict[str, str] | None:
        """Return ordered column name to type for *table_name*, or ``None`` if it is absent."""
        ...


TRANSACTIONAL_ENGINES = ("DuckDB",)


def require_transactions(engine: SqlEngine) -> TransactionalEngine:
    """Return *engine* if it supports transactions, else raise naming the supported engines."""
    if not isinstance(engine, TransactionalEngine):
        msg = (
            f"{type(engine).__name__} does not support transactions; "
            f"supported engines: {', '.join(TRANSACTIONAL_ENGINES)}"
        )
        raise NotImplementedError(msg)
    return engine


def _quote_ident(identifier: str) -> str:
    return quote_ansi(identifier, limit_bytes=False)


def _infer_duckdb_type(values: Sequence[Any]) -> str:
    """Infer a DuckDB column type from observed non-null Python values."""
    non_null = [v for v in values if v is not None]
    if not non_null:
        return "VARCHAR"

    rules: tuple[tuple[Any, str], ...] = (
        (lambda v: isinstance(v, bool), "BOOLEAN"),
        (lambda v: isinstance(v, int) and not isinstance(v, bool), "BIGINT"),
        (lambda v: isinstance(v, (int, float)) and not isinstance(v, bool), "DOUBLE"),
        (lambda v: isinstance(v, decimal.Decimal), "DOUBLE"),
        (lambda v: isinstance(v, datetime.datetime), "TIMESTAMP"),
        (
            lambda v: isinstance(v, datetime.date) and not isinstance(v, datetime.datetime),
            "DATE",
        ),
    )
    for pred, sql_type in rules:
        if all(pred(v) for v in non_null):
            return sql_type
    return "VARCHAR"


def _coerce_cell(value: Any, col_type: str) -> Any:
    """Coerce a Python value to match the inferred DuckDB column type."""
    if value is None:
        return None
    if col_type == "VARCHAR" and not isinstance(value, str):
        return str(value)
    if col_type == "DOUBLE" and isinstance(value, decimal.Decimal):
        return float(value)
    return value


class DuckDbEngine:
    """In-process DuckDB implementation of :class:`SqlEngine`.

    Imports ``duckdb`` lazily inside ``__init__`` so importing
    :mod:`umf_transform` never requires ``duckdb`` to be installed.
    """

    def __init__(self, database: str = ":memory:") -> None:
        import duckdb

        self._conn = duckdb.connect(database)
        self._registered: set[int] = set()

    def _table_oids(self, table_name: str) -> set[int]:
        """Catalog id of the current table *table_name*; a replaced table gets a new one.

        DuckDB ignores only ASCII case in names, as ``bytes.lower`` does.
        """
        found = self._conn.execute(
            "SELECT table_oid, table_name FROM duckdb_tables() WHERE schema_name = current_schema()"
        ).fetchall()
        wanted = table_name.encode().lower()
        return {oid for oid, name in found if name.encode().lower() == wanted}

    def register_rows(
        self,
        table_name: str,
        rows: Sequence[Mapping[str, Any]],
    ) -> None:
        """Create/replace *table_name* in DuckDB and populate it from *rows*."""
        if not rows:
            msg = f"cannot register empty row sequence for table {table_name!r}"
            raise ValueError(msg)

        columns: list[str] = []
        seen: set[str] = set()
        for row in rows:
            for key in row:
                col_name = str(key)
                if col_name not in seen:
                    seen.add(col_name)
                    columns.append(col_name)

        col_types = {col: _infer_duckdb_type([row.get(col) for row in rows]) for col in columns}
        col_defs = ", ".join(f"{_quote_ident(col)} {col_types[col]}" for col in columns)
        quoted_table = _quote_ident(table_name)
        self._conn.execute(f"CREATE OR REPLACE TABLE {quoted_table} ({col_defs})")
        self._registered |= self._table_oids(table_name)

        col_list = ", ".join(_quote_ident(col) for col in columns)
        placeholders = ", ".join("?" for _ in columns)
        tuples = [
            tuple(_coerce_cell(row.get(col), col_types[col]) for col in columns) for row in rows
        ]
        self._conn.executemany(
            f"INSERT INTO {quoted_table} ({col_list}) VALUES ({placeholders})",
            tuples,
        )

    def execute_model(self, node_id: str, sql: str) -> None:
        """Split, DuckDB-adapt, and execute committed *sql* for *node_id*.

        A view that takes the name of a registered table is created as a table, because DuckDB
        cannot replace a table with a view. A table that a model created is not replaced.
        """
        del node_id
        for raw_stmt in split_sql_statements(sql):
            stmt = adapt_sql_for_duckdb(raw_stmt)
            view = _CREATE_VIEW_RE.match(stmt)
            name = view[1].replace('""', '"') if view else ""
            if self._registered.isdisjoint(self._table_oids(name)):
                self._conn.execute(stmt)
            else:
                self._conn.execute(stmt.replace("VIEW", "TABLE", 1))
                self._registered |= self._table_oids(name)

    def fetch_rows(self, table_name: str) -> list[dict[str, Any]]:
        """Query all rows from *table_name* as dicts."""
        cursor = self._conn.execute(f"SELECT * FROM {_quote_ident(table_name)}")
        columns = [desc[0] for desc in (cursor.description or ())]
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

    def table_columns(self, table_name: str) -> dict[str, str] | None:
        """Column names and types of *table_name* in table order, or ``None`` if absent."""
        found = self._conn.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_name = ? ORDER BY ordinal_position",
            [table_name],
        ).fetchall()
        return {str(name): str(kind) for name, kind in found} or None

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Begin a transaction; commit on success, roll back on error."""
        self._conn.execute("BEGIN TRANSACTION")
        try:
            yield
        except BaseException:
            self._conn.execute("ROLLBACK")
            raise
        self._conn.execute("COMMIT")

    def close(self) -> None:
        """Close the underlying DuckDB connection."""
        self._conn.close()


__all__ = [
    "DuckDbEngine",
    "SqlEngine",
    "TransactionalEngine",
    "adapt_sql_for_duckdb",
    "require_transactions",
    "split_sql_statements",
]

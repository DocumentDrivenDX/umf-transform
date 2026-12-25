# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Execute emitted temporal casts against the real engine parsers."""

from __future__ import annotations

import datetime
import os
from typing import Any

import duckdb
import pytest

from umf_transform.adapter import ColumnTransform
from umf_transform.emitters.sql import cast_column_sql
from umf_transform.sql_identifiers import spark_string_literal
from umf_transform.sql_runtime import adapt_sql_for_duckdb

_DATE = ColumnTransform("raw_value", "date", cast_format="yyyy-MM-dd")
_DATE_WITH_FALLBACK = ColumnTransform(
    "raw_value", "date", cast_format="yyyy-MM-dd", fallback_formats=("MM/dd/yyyy",)
)
_TIMESTAMP = ColumnTransform("raw_value", "timestamp", cast_format="yyyy-MM-dd HH:mm:ss")
_QUOTED_TIMESTAMP = ColumnTransform("raw_value", "timestamp", cast_format="yyyy-MM-dd'T'HH:mm:ss")
_LITERAL_Z_TIMESTAMP = ColumnTransform(
    "raw_value", "timestamp", cast_format="yyyy-MM-dd'T'HH:mm:ss'Z'"
)
_ZONED_TIMESTAMP = ColumnTransform("raw_value", "timestamp", cast_format="yyyy-MM-dd'T'HH:mm:ssXXX")
_BACKSLASH_TIMESTAMP = ColumnTransform(
    "raw_value",
    "timestamp",
    cast_format=r"yyyy'\'MM",
    fallback_formats=(r"yyyy'\\'dd",),
)


@pytest.mark.apache_spark
@pytest.mark.parametrize(
    ("column", "values_sql", "expected"),
    [
        pytest.param(
            _DATE_WITH_FALLBACK,
            "(1, '2026-02-30'), (2, NULL), (3, '02/20/2026'), (4, '2026-02-20')",
            [None, None, "2026-02-20", "2026-02-20"],
            id="invalid-null-fallback",
        ),
        pytest.param(
            _TIMESTAMP,
            "(1, '2026-02-20 01:30:00')",
            ["2026-02-20 01:30:00"],
            id="formatted-timestamp",
        ),
        pytest.param(
            _DATE,
            "(1, '2026-1-5'), (2, ' 2026-01-15'), (3, '0000-01-01')",
            [None, None, "0000-01-01"],
            id="spark-date-parser",
        ),
        pytest.param(
            _ZONED_TIMESTAMP,
            "(1, '2026-02-20T01:30:00+02:00')",
            ["2026-02-19 23:30:00"],
            id="zoned-timestamp",
        ),
        pytest.param(
            _BACKSLASH_TIMESTAMP,
            "(1, '2026\\\\01')",
            ["2026-01-01 00:00:00"],
            id="backslash-in-pattern",
        ),
    ],
)
def test_formatted_temporal_cast_on_spark(
    spark_session: Any, column: ColumnTransform, values_sql: str, expected: list[str | None]
) -> None:
    cast = cast_column_sql(column)
    sql = (
        f"SELECT CAST({cast} AS STRING) FROM (VALUES {values_sql}) AS inputs(pos, raw_value) "
        "ORDER BY pos"
    )
    if column == _ZONED_TIMESTAMP and os.environ.get("UMF_TEST_SPARK") != "apache":
        config = "spark.sql.session.timeZone"
        original = spark_session.conf.get(config)
        spark_session.conf.set(config, "UTC")
        try:
            rows = spark_session.sql(sql).collect()
        finally:
            spark_session.conf.set(config, original)
        assert [row[0] for row in rows] == expected
        return

    rows = spark_session.sql(sql).collect()
    assert [row[0] for row in rows] == expected


@pytest.mark.apache_spark
def test_formatted_date_across_apia_skipped_day(spark_session: Any) -> None:
    apache = os.environ.get("UMF_TEST_SPARK") == "apache"
    # Sail TO_DATE preserves this skipped civil day. Apache normalizes it
    # through the session timezone, as the emitted expression does on both.
    date_function = "TRY_TO_DATE" if apache else "TO_DATE"
    native_date = "2011-12-31" if apache else "2011-12-30"

    config = "spark.sql.session.timeZone"
    original = spark_session.conf.get(config)
    spark_session.conf.set(config, "Pacific/Apia")
    try:
        cast = cast_column_sql(_DATE)
        rows = spark_session.sql(
            f"SELECT CAST({cast} AS STRING), "
            f"CAST({date_function}(raw_value, 'yyyy-MM-dd') AS STRING) "
            "FROM (VALUES ('2011-12-30')) AS inputs(raw_value)"
        ).collect()
        assert tuple(rows[0]) == ("2011-12-31", native_date)
    finally:
        spark_session.conf.set(config, original)


@pytest.mark.parametrize("session_tz", ["UTC", "America/New_York"], ids=["utc", "new-york"])
def test_duckdb_formatted_cast_differences(session_tz: str) -> None:
    date_cast = cast_column_sql(_DATE)
    zoned_cast = cast_column_sql(_ZONED_TIMESTAMP)
    with duckdb.connect(config={"threads": 2, "TimeZone": session_tz}) as conn:
        dates = conn.execute(
            adapt_sql_for_duckdb(
                f"SELECT CAST({date_cast} AS STRING) FROM "
                "(VALUES (1, '2026-1-5'), (2, ' 2026-01-15'), (3, '0000-01-01')) "
                "AS inputs(pos, raw_value) ORDER BY pos"
            )
        ).fetchall()
        zoned = conn.execute(
            adapt_sql_for_duckdb(
                f"SELECT {zoned_cast} FROM (VALUES ('2026-02-20T01:30:00+02:00')) "
                "AS inputs(raw_value)"
            )
        ).fetchone()

    # Apache rejects loose width and leading whitespace, and retains year 0000.
    assert dates == [("2026-01-05",), ("2026-01-15",), ("0001-01-01 (BC)",)]
    assert zoned == (datetime.datetime(2026, 2, 19, 23, 30),)
    assert zoned[0].tzinfo is None


def test_duckdb_zoned_offset_variants() -> None:
    zoned_cast = cast_column_sql(_ZONED_TIMESTAMP)
    with duckdb.connect(config={"threads": 2, "TimeZone": "America/New_York"}) as conn:
        rows = conn.execute(
            adapt_sql_for_duckdb(
                f"SELECT {zoned_cast} FROM (VALUES "
                "('2026-02-20T01:30:00Z'), ('2026-02-20T01:30:00-05:30')) "
                "AS inputs(raw_value)"
            )
        ).fetchall()
    assert rows == [
        (datetime.datetime(2026, 2, 20, 1, 30),),
        (datetime.datetime(2026, 2, 20, 7, 0),),
    ]


def test_duckdb_zoned_mismatch_is_null_without_error() -> None:
    zoned_cast = cast_column_sql(_ZONED_TIMESTAMP)
    with duckdb.connect(config={"threads": 2}) as conn:
        rows = conn.execute(
            adapt_sql_for_duckdb(
                f"SELECT {zoned_cast} FROM (VALUES "
                "('not-a-timestamp'), ('2026-02-20 01:30:00')) "
                "AS inputs(raw_value)"
            )
        ).fetchall()
    assert rows == [(None,), (None,)]


def test_duckdb_zone_free_formats_keep_legacy_sql() -> None:
    assert adapt_sql_for_duckdb(cast_column_sql(_TIMESTAMP)) == (
        "TRY_STRPTIME(CAST(\"raw_value\" AS VARCHAR), '%Y-%m-%d %H:%M:%S')"
    )
    assert adapt_sql_for_duckdb(cast_column_sql(_DATE)) == (
        "CAST(TRY_STRPTIME(CAST(\"raw_value\" AS VARCHAR), '%Y-%m-%d') AS DATE)"
    )


@pytest.mark.parametrize(
    "fmt",
    [
        "yyyy-MM-dd ZZZZZ",
        "yyyy-MM-dd ZZZZ",
        "yyyy-MM-dd z",
        "yyyy-MM-dd'T'HH:mm:ssXXXXX",
        "yyyy-MM-dd xxxxx",
    ],
)
def test_duckdb_untranslatable_zone_letters_refuse(fmt: str) -> None:
    with pytest.raises(ValueError, match="supported zone pattern letters"):
        adapt_sql_for_duckdb(f"TRY_TO_TIMESTAMP(raw_value, '{fmt}')")


def _cast_with_format(fmt: str) -> str:
    """Adapt the DuckDB SQL the emitter produces for Spark pattern *fmt*."""
    return adapt_sql_for_duckdb(f"TRY_TO_TIMESTAMP(raw_value, {spark_string_literal(fmt)})")


def test_duckdb_quoted_literal_is_plain_text() -> None:
    sql = adapt_sql_for_duckdb(cast_column_sql(_QUOTED_TIMESTAMP))
    assert sql == "TRY_STRPTIME(CAST(\"raw_value\" AS VARCHAR), '%Y-%m-%dT%H:%M:%S')"
    with duckdb.connect(config={"threads": 2}) as conn:
        rows = conn.execute(
            f"SELECT {sql} FROM (VALUES ('2026-02-20T01:30:00')) AS inputs(raw_value)"
        ).fetchall()
    assert rows == [(datetime.datetime(2026, 2, 20, 1, 30),)]


def test_duckdb_quoted_zone_letter_is_not_a_zone() -> None:
    sql = adapt_sql_for_duckdb(cast_column_sql(_LITERAL_Z_TIMESTAMP))
    assert sql == "TRY_STRPTIME(CAST(\"raw_value\" AS VARCHAR), '%Y-%m-%dT%H:%M:%SZ')"
    with duckdb.connect(config={"threads": 2, "TimeZone": "America/New_York"}) as conn:
        rows = conn.execute(
            f"SELECT {sql} FROM (VALUES "
            "('2026-02-20T01:30:00Z'), ('2026-02-20T01:30:00+02:00')) AS inputs(raw_value)"
        ).fetchall()
    assert rows == [(datetime.datetime(2026, 2, 20, 1, 30),), (None,)]


@pytest.mark.parametrize("word", ["xyz", "ZZZ", "xxx", "zmm", "yxz"])
def test_duckdb_quoted_zone_words_are_copied_verbatim(word: str) -> None:
    assert _cast_with_format(f"yyyy'{word}'MM") == (
        f"TRY_STRPTIME(CAST(raw_value AS VARCHAR), '%Y{word}%m')"
    )


def test_duckdb_doubled_quote_in_quoted_text_is_one_quote() -> None:
    sql = _cast_with_format("yyyy'x''y'MM")
    assert sql == "TRY_STRPTIME(CAST(raw_value AS VARCHAR), '%Yx''y%m')"
    with duckdb.connect(config={"threads": 2}) as conn:
        rows = conn.execute(
            f"SELECT {sql} FROM (VALUES ('2026x''y02')) AS inputs(raw_value)"
        ).fetchall()
    assert rows == [(datetime.datetime(2026, 2, 1),)]


def test_duckdb_doubled_quote_outside_quoted_text_is_one_quote() -> None:
    sql = _cast_with_format("yyyy''MM")
    assert sql == "TRY_STRPTIME(CAST(raw_value AS VARCHAR), '%Y''%m')"
    with duckdb.connect(config={"threads": 2}) as conn:
        rows = conn.execute(
            f"SELECT {sql} FROM (VALUES ('2026''02')) AS inputs(raw_value)"
        ).fetchall()
    assert rows == [(datetime.datetime(2026, 2, 1),)]


def test_duckdb_percent_in_quoted_text_is_doubled() -> None:
    # A quoted ``%`` is literal text and reaches DuckDB doubled, where strptime
    # reads it back as one percent character between the surrounding tokens.
    sql = _cast_with_format("yyyy'%'MM")
    assert sql == "TRY_STRPTIME(CAST(raw_value AS VARCHAR), '%Y%%%m')"
    with duckdb.connect(config={"threads": 2}) as conn:
        rows = conn.execute(
            f"SELECT {sql} FROM (VALUES ('2026%02')) AS inputs(raw_value)"
        ).fetchall()
    assert rows == [(datetime.datetime(2026, 2, 1),)]


def test_cast_format_with_backslash_is_spark_escaped() -> None:
    column = ColumnTransform("raw_value", "timestamp", cast_format=r"yyyy'\'MM")

    assert cast_column_sql(column) == r"TRY_TO_TIMESTAMP(`raw_value`, 'yyyy\'\\\'MM')"


def test_duckdb_backslash_in_pattern_parses_the_literal_separator() -> None:
    column = ColumnTransform("raw_value", "timestamp", cast_format=r"yyyy'\'MM")
    adapted = adapt_sql_for_duckdb(cast_column_sql(column))

    assert adapted == r"""TRY_STRPTIME(CAST("raw_value" AS VARCHAR), '%Y\%m')"""
    with duckdb.connect(config={"threads": 2}) as conn:
        rows = conn.execute(
            rf"SELECT {adapted} FROM (VALUES ('2026\01')) AS inputs(raw_value)"
        ).fetchall()

    assert rows == [(datetime.datetime(2026, 1, 1),)]


@pytest.mark.parametrize(
    "fmt",
    [
        "yyyy-MM-dd'T'HH:mm:ss'",
        "yyyy'MM",
        "yyyy-'HH:mm",
        "yyyy'",
    ],
)
def test_duckdb_missing_closing_quote_refuses(fmt: str) -> None:
    with pytest.raises(ValueError, match="unterminated quoted literal"):
        _cast_with_format(fmt)


_BACKSLASH_DATE = ColumnTransform("raw_value", "date", cast_format="yyyy\\MM\\dd")
_QUOTED_BACKSLASH_TIMESTAMP = ColumnTransform(
    "raw_value", "timestamp", cast_format="yyyy'\\'MM'\\'dd HH:mm"
)
_QUOTE_AND_BACKSLASH = ColumnTransform("raw_value", "timestamp", cast_format="yyyy''MM'\\\\'dd")
_BREAKOUT_DATE = ColumnTransform(
    "raw_value",
    "date",
    cast_format="yyyy\\",
    fallback_formats=("MM'), (1, 'x", "yyyy-MM-dd"),
)


def test_format_literals_are_spark_escaped() -> None:
    assert cast_column_sql(_BACKSLASH_DATE) == (
        "CAST(TRY_TO_TIMESTAMP(`raw_value`, 'yyyy\\\\MM\\\\dd') AS DATE)"
    )
    assert cast_column_sql(_QUOTED_BACKSLASH_TIMESTAMP) == (
        "TRY_TO_TIMESTAMP(`raw_value`, 'yyyy\\'\\\\\\'MM\\'\\\\\\'dd HH:mm')"
    )


@pytest.mark.parametrize(
    ("column", "value", "expected"),
    [
        pytest.param(
            _BACKSLASH_DATE, "2026\\02\\20", datetime.date(2026, 2, 20), id="unquoted-backslash"
        ),
        pytest.param(
            _QUOTED_BACKSLASH_TIMESTAMP,
            "2026\\02\\20 01:30",
            datetime.datetime(2026, 2, 20, 1, 30),
            id="quoted-backslash",
        ),
        pytest.param(
            _QUOTE_AND_BACKSLASH,
            "2026'02\\\\20",
            datetime.datetime(2026, 2, 20),
            id="quote-and-double-backslash",
        ),
    ],
)
def test_duckdb_backslash_in_format_is_literal(
    column: ColumnTransform, value: str, expected: object
) -> None:
    sql = adapt_sql_for_duckdb(cast_column_sql(column))
    with duckdb.connect(config={"threads": 2}) as conn:
        rows = conn.execute(f"SELECT {sql} FROM (SELECT ? AS raw_value)", [value]).fetchall()
    assert rows == [(expected,)]


def test_duckdb_format_cannot_break_out_of_its_literal() -> None:
    sql = adapt_sql_for_duckdb(cast_column_sql(_BREAKOUT_DATE))
    with duckdb.connect(config={"threads": 2}) as conn:
        rows = conn.execute(
            f"SELECT {sql} FROM (VALUES ('2026-02-20')) AS inputs(raw_value)"
        ).fetchall()
    assert rows == [(datetime.date(2026, 2, 20),)]


@pytest.mark.apache_spark
def test_backslash_in_format_matches_duckdb_on_spark(spark_session: Any) -> None:
    cast = cast_column_sql(_BACKSLASH_DATE)
    rows = spark_session.sql(
        f"SELECT CAST({cast} AS STRING) FROM (SELECT 'x' AS raw_value UNION ALL "
        "SELECT '2026\\\\02\\\\20') ORDER BY 1 NULLS FIRST"
    ).collect()
    assert [row[0] for row in rows] == [None, "2026-02-20"]
    with duckdb.connect(config={"threads": 2}) as conn:
        duck = conn.execute(
            adapt_sql_for_duckdb(
                f"SELECT CAST({cast} AS STRING) FROM (VALUES ('x'), ('2026\\02\\20')) "
                "AS inputs(raw_value) ORDER BY 1 NULLS FIRST"
            )
        ).fetchall()
    assert [row[0] for row in duck] == [None, "2026-02-20"]

# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Execute emitted temporal casts against the real engine parsers."""

from __future__ import annotations

import os
from typing import Any

import duckdb
import pytest

from umf_transform.adapter import ColumnTransform
from umf_transform.emitters.sql import cast_column_sql
from umf_transform.sql_runtime import adapt_sql_for_duckdb

_DATE = ColumnTransform("raw_value", "date", cast_format="yyyy-MM-dd")
_DATE_WITH_FALLBACK = ColumnTransform(
    "raw_value", "date", cast_format="yyyy-MM-dd", fallback_formats=("MM/dd/yyyy",)
)
_TIMESTAMP = ColumnTransform("raw_value", "timestamp", cast_format="yyyy-MM-dd HH:mm:ss")
_ZONED_TIMESTAMP = ColumnTransform("raw_value", "timestamp", cast_format="yyyy-MM-dd'T'HH:mm:ssXXX")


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
        from pyspark.errors import PySparkException

        # Sail rejects quoted pattern literals. Apache honors both the literal
        # and the offset in the same emitted SQL.
        with pytest.raises(PySparkException, match="unsupported pattern letter 'T'"):
            spark_session.sql(sql).collect()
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


def test_duckdb_formatted_cast_differences() -> None:
    date_cast = cast_column_sql(_DATE)
    zoned_cast = cast_column_sql(_ZONED_TIMESTAMP)
    with duckdb.connect(config={"threads": 2}) as conn:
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
    # The DuckDB format adapter drops valid zoned inputs as NULL today.
    assert zoned == (None,)

# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Shared Spark session for SQL, bootstrap, and quality integration tests."""

import os
import sys
from collections.abc import Iterator
from typing import Any

import pytest


@pytest.fixture(scope="session")
def spark_session(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Any]:
    if os.environ.get("UMF_TEST_SPARK") == "apache":
        from pyspark.sql import SparkSession

        with pytest.MonkeyPatch.context() as env:
            env.setenv("PYSPARK_PYTHON", sys.executable)
            env.setenv("SPARK_LOCAL_IP", "127.0.0.1")
            spark = (
                SparkSession.builder
                .master("local[2]")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("spark-warehouse")))
                .config("spark.ui.enabled", "false")
                .getOrCreate()
            )
            try:
                yield spark
            finally:
                spark.stop()
        return

    from pysail.spark import SparkConnectServer
    from pyspark.sql.connect.session import SparkSession

    with pytest.MonkeyPatch.context() as env:
        env.setenv("TOKIO_WORKER_THREADS", "2")
        env.setenv("RAYON_NUM_THREADS", "2")
        server = SparkConnectServer(ip="127.0.0.1", port=0)
        server.start()
        try:
            spark = SparkSession.builder.remote(
                f"sc://127.0.0.1:{server.listening_address[1]}"
            ).getOrCreate()
            try:
                yield spark
            finally:
                spark.stop()
        finally:
            server.stop()

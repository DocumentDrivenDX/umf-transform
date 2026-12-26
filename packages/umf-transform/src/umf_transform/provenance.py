# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Reserved provenance columns and the file reader that populates them."""

from __future__ import annotations

import csv
import datetime
import hashlib
import io
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

PROVENANCE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("meta_source_checksum", "STRING"),
    ("meta_source_offset", "BIGINT"),
    ("meta_snapshot_dt", "TIMESTAMP"),
    ("meta_load_dt", "TIMESTAMP"),
)

RESERVED_PREFIX = "meta_"


def reject_reserved_columns(table_name: str, names: Iterable[str]) -> None:
    """Raise when a model declares a column in the reserved ``meta_`` namespace."""
    bad = sorted(n for n in names if n.startswith(RESERVED_PREFIX))
    if bad:
        msg = (
            f"{table_name}: columns {bad} use the reserved {RESERVED_PREFIX!r} prefix; "
            "provenance columns are added by the emitter and must not be declared"
        )
        raise ValueError(msg)


def with_provenance(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Return copies of *rows* with any absent provenance column set to NULL."""
    return [{**{name: None for name, _ in PROVENANCE_COLUMNS}, **row} for row in rows]


def naive_utc(stamp: datetime.datetime) -> datetime.datetime:
    """Return *stamp* without a time zone, converted to UTC if it has one."""
    if stamp.tzinfo is not None:
        return stamp.astimezone(datetime.UTC).replace(tzinfo=None)
    return stamp


def read_delimited_file(
    path: Path | str,
    *,
    load_dt: datetime.datetime | None = None,
    delimiter: str = ",",
) -> list[dict[str, Any]]:
    """Read a delimited file with a header row, stamping each row with provenance values.

    The checksum is the SHA-256 of the file bytes, the offset is the zero-based
    data row position, the snapshot time is the file modification time, and
    *load_dt* (default: now, UTC) is shared by every row of the call. Both
    timestamps are naive UTC; a timezone-aware *load_dt* is converted to UTC.
    """
    file_path = Path(path)
    data = file_path.read_bytes()
    stamp = (
        naive_utc(load_dt)
        if load_dt is not None
        else naive_utc(datetime.datetime.now(datetime.UTC))
    )
    snapshot = naive_utc(datetime.datetime.fromtimestamp(file_path.stat().st_mtime, datetime.UTC))
    checksum = hashlib.sha256(data).hexdigest()
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""), delimiter=delimiter)
    return [
        {
            **row,
            "meta_source_checksum": checksum,
            "meta_source_offset": offset,
            "meta_snapshot_dt": snapshot,
            "meta_load_dt": stamp,
        }
        for offset, row in enumerate(reader)
    ]

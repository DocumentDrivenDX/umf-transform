# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Append and merge loading of a batch into an existing ingested target, atomically.

Batch identity is the upstream file hash (``meta_source_checksum``). Append skips hashes
already in the target; merge keeps a ledger table of every hash it has loaded, because a
loaded batch whose rows all lost to later ones leaves no trace in the target.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from umf_quality.models import SuiteResult
from umf_transform.provenance import PROVENANCE_COLUMNS
from umf_transform.sql_identifiers import quote_spark
from umf_transform.sql_runtime import SqlEngine, TransactionalEngine, require_transactions

CHECKSUM = "meta_source_checksum"
_CHECKSUM = quote_spark(CHECKSUM)


def _q(name: str) -> str:
    return quote_spark(name, limit_bytes=False)


@dataclass(frozen=True)
class LoadPlan:
    """What the committed manifest says about loading one ingested node."""

    mode: str
    keys: tuple[str, ...]
    order_by: str
    order_columns: tuple[str, ...]
    model_columns: tuple[str, ...]
    source_columns: tuple[str, ...] | None

    @classmethod
    def from_manifest(cls, raw: Mapping[str, Any]) -> LoadPlan:
        """Rebuild a plan from the ``load`` entry of a manifest node."""
        source = raw.get("source_columns")
        return cls(
            mode=str(raw["mode"]),
            keys=tuple(raw.get("keys") or ()),
            order_by=str(raw.get("order_by") or ""),
            order_columns=tuple(raw.get("order_columns") or ()),
            model_columns=tuple(raw.get("model_columns") or ()),
            source_columns=None if source is None else tuple(source),
        )


@dataclass(frozen=True)
class LoadOutcome:
    """Result rows and diagnostics of one incremental load."""

    rows: list[dict[str, Any]]
    diagnostics: tuple[str, ...]
    gate: SuiteResult | None = None


class GateRefusedError(Exception):
    """Raised inside the transaction to roll back when the quality gate rejects the result."""


def _migration_error(node_id: str, detail: str) -> ValueError:
    return ValueError(
        f"{node_id}: {detail}; the target keeps its existing schema, so migrate the table "
        "(add, rename or retype the column in the target) before loading again"
    )


def _check_schema(
    node_id: str, target: Mapping[str, str], batch: Mapping[str, str]
) -> list[tuple[str, str]]:
    removed = [c for c in target if c not in batch]
    if removed:
        raise _migration_error(node_id, f"column(s) {removed} were removed from the model")
    changed = [f"{c} ({target[c]} -> {batch[c]})" for c in target if target[c] != batch[c]]
    if changed:
        raise _migration_error(node_id, f"column type changed: {', '.join(changed)}")
    return [(c, t) for c, t in batch.items() if c not in target]


def undeclared_columns(
    engine: TransactionalEngine, plan: LoadPlan, raw_table: str
) -> tuple[str, ...]:
    """Names in the registered raw table that no model column reads."""
    if plan.source_columns is None:
        return ()
    known = {*plan.source_columns, *(name for name, _ in PROVENANCE_COLUMNS)}
    return tuple(c for c in engine.table_columns(raw_table) or () if c not in known)


def _select_all(cols: Sequence[str], relation: str, where: str = "", lead: str = "") -> str:
    return f"SELECT {lead}{', '.join(cols)} FROM {_q(relation)}{where}"


def _merge_sql(
    node_id: str, plan: LoadPlan, cols: Sequence[str], existing: Sequence[str], nxt: str, batch: str
) -> str:
    ledger = _q(f"{node_id}__loaded")
    fresh = _select_all(
        cols,
        batch,
        f" WHERE {_CHECKSUM} IS NULL OR {_CHECKSUM} NOT IN (SELECT {_CHECKSUM} FROM {ledger})",
        lead="0 AS _src, ",
    )
    order = ", ".join(p for p in (plan.order_by, "_src") if p)
    part = ", ".join(_q(key) for key in plan.keys)
    union = f"{_select_all(existing, node_id, lead='1 AS _src, ')} UNION ALL {fresh}"
    return (
        f"CREATE TABLE {_q(nxt)} AS SELECT {', '.join(cols)} FROM ("
        f"SELECT {', '.join(cols)}, ROW_NUMBER() OVER (PARTITION BY {part} ORDER BY {order}) "
        f"AS _rn FROM ({union})) WHERE _rn = 1"
    )


def _append_sql(
    node_id: str, cols: Sequence[str], existing: Sequence[str], nxt: str, batch: str
) -> str:
    seen = f"SELECT {_CHECKSUM} FROM {_q(node_id)} WHERE {_CHECKSUM} IS NOT NULL"
    new = _select_all(cols, batch, f" WHERE {_CHECKSUM} NOT IN ({seen})")
    return f"CREATE TABLE {_q(nxt)} AS {_select_all(existing, node_id)} UNION ALL {new}"


def _validate_plan(node_id: str, plan: LoadPlan) -> None:
    if plan.mode == "merge":
        outside = [c for c in plan.order_columns if c not in plan.model_columns]
        if outside:
            raise ValueError(
                f"{node_id}: merging into an existing target compares stored rows, so orderBy "
                f"column(s) {outside} must be model columns"
            )


def _precheck(node_id: str, plan: LoadPlan, batch_sql: str, raw_rows: Sequence[Any]) -> None:
    _validate_plan(node_id, plan)
    if plan.mode == "append" and any(not row.get(CHECKSUM) for row in raw_rows):
        raise ValueError(
            f"{node_id}: append requires the upstream file hash ({CHECKSUM}) on every row so "
            "a re-run can be recognised; read the input with read_delimited_file"
        )
    if f"CREATE OR REPLACE TABLE {_q(node_id)} AS" not in batch_sql:
        raise ValueError(f"{node_id}: committed SQL does not define the table")


def _build_result(
    engine: TransactionalEngine, node_id: str, plan: LoadPlan, batch_sql: str
) -> list[dict[str, Any]]:
    batch, nxt = f"{node_id}__batch", f"{node_id}__next"
    marker = f"CREATE OR REPLACE TABLE {_q(node_id)} AS"
    engine.execute_model(node_id, batch_sql.replace(marker, f"CREATE TABLE {_q(batch)} AS"))
    batch_cols = engine.table_columns(batch) or {}
    target_cols = engine.table_columns(node_id)
    cols = [_q(c) for c in batch_cols]
    if target_cols is None:
        build = f"CREATE TABLE {_q(nxt)} AS {_select_all(cols, batch)}"
    else:
        added = dict(_check_schema(node_id, target_cols, batch_cols))
        existing = [
            f"CAST(NULL AS {added[c]}) AS {_q(c)}" if c in added else _q(c) for c in batch_cols
        ]
        build = (
            _merge_sql(node_id, plan, cols, existing, nxt, batch)
            if plan.mode == "merge"
            else _append_sql(node_id, cols, existing, nxt, batch)
        )
    if plan.mode == "merge":
        engine.execute_model(
            node_id, f"CREATE TABLE IF NOT EXISTS {_q(f'{node_id}__loaded')} ({_CHECKSUM} VARCHAR)"
        )
    engine.execute_model(node_id, build)
    return engine.fetch_rows(nxt)


def load_batch(
    *,
    engine: SqlEngine,
    node_id: str,
    plan: LoadPlan,
    batch_sql: str,
    raw_rows: Sequence[Mapping[str, Any]],
    raw_table: str,
    evaluate: Callable[[Sequence[Mapping[str, Any]]], SuiteResult | None],
    alias_sql: str | None = None,
) -> LoadOutcome:
    """Apply one batch to ``node_id`` in a single transaction, or change nothing.

    ``batch_sql`` is the committed ``CREATE OR REPLACE TABLE <node_id> AS ...`` script and
    ``raw_table`` the registered relation holding the incoming rows. ``evaluate`` runs the
    quality gate on the would-be result rows; it may raise to refuse.
    """
    tx_engine = require_transactions(engine)
    _precheck(node_id, plan, batch_sql, raw_rows)
    notes = tuple(
        f"{node_id}: ignored undeclared column {name!r} in the batch"
        for name in undeclared_columns(tx_engine, plan, raw_table)
    )
    ledger, batch, nxt = (_q(f"{node_id}__{part}") for part in ("loaded", "batch", "next"))
    gate: SuiteResult | None = None
    try:
        with tx_engine.transaction():
            rows = _build_result(tx_engine, node_id, plan, batch_sql)
            gate = evaluate(rows)
            if gate is not None and not gate.passed:
                raise GateRefusedError
            if plan.mode == "merge":
                tx_engine.execute_model(
                    node_id,
                    f"INSERT INTO {ledger} SELECT DISTINCT {_CHECKSUM} "
                    f"FROM {batch} WHERE {_CHECKSUM} IS NOT NULL AND {_CHECKSUM} "
                    f"NOT IN (SELECT {_CHECKSUM} FROM {ledger})",
                )
            tx_engine.execute_model(node_id, f"DROP TABLE IF EXISTS {_q(node_id)}")
            tx_engine.execute_model(node_id, f"ALTER TABLE {nxt} RENAME TO {_q(node_id)}")
            tx_engine.execute_model(node_id, f"DROP TABLE {batch}")
            if alias_sql:
                tx_engine.execute_model(node_id, alias_sql)
    except GateRefusedError:
        current = tx_engine.fetch_rows(node_id) if tx_engine.table_columns(node_id) else []
        return LoadOutcome(current, notes, gate)
    return LoadOutcome(rows, notes, gate)

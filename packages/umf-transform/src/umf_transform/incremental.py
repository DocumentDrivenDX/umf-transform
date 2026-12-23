# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Append and merge loading of a batch into an existing ingested target, atomically.

Batch identity comes from the provenance columns: the upstream file hash
(``meta_source_checksum``) and the source position (``meta_source_offset``).
Rows are never deleted.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from umf_transform.provenance import PROVENANCE_COLUMNS
from umf_transform.sql_runtime import SqlEngine, TransactionalEngine, require_transactions

CHECKSUM = "meta_source_checksum"
OFFSET = "meta_source_offset"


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
    passed: bool
    gate: Any = None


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


def undeclared_columns(plan: LoadPlan, raw_rows: Sequence[Mapping[str, Any]]) -> tuple[str, ...]:
    """Names present in the incoming rows that no model column reads."""
    if plan.source_columns is None:
        return ()
    known = {*plan.source_columns, *(name for name, _ in PROVENANCE_COLUMNS)}
    seen: dict[str, None] = {}
    for row in raw_rows:
        for key in row:
            if str(key) not in known:
                seen[str(key)] = None
    return tuple(seen)


def _select_all(cols: Sequence[str], relation: str, where: str = "", lead: str = "") -> str:
    return f"SELECT {lead}{', '.join(cols)} FROM {relation}{where}"


def _merge_sql(node_id: str, plan: LoadPlan, cols: Sequence[str], nxt: str, batch: str) -> str:
    keys = " AND ".join(f"s.{k} = b.{k}" for k in plan.keys)
    same_batch = f"s.{CHECKSUM} = b.{CHECKSUM} AND s.{OFFSET} = b.{OFFSET}"
    fresh = _select_all(
        [f"b.{c}" for c in cols],
        f"{batch} AS b",
        f" WHERE NOT EXISTS (SELECT 1 FROM {node_id} AS s WHERE {keys} AND {same_batch})",
        lead="0 AS _src, ",
    )
    order = ", ".join(p for p in (plan.order_by, "_src") if p)
    part = ", ".join(plan.keys)
    union = f"{_select_all(cols, node_id, lead='1 AS _src, ')} UNION ALL {fresh}"
    return (
        f"CREATE TABLE {nxt} AS SELECT {', '.join(cols)} FROM ("
        f"SELECT {', '.join(cols)}, ROW_NUMBER() OVER (PARTITION BY {part} ORDER BY {order}) "
        f"AS _rn FROM ({union})) WHERE _rn = 1"
    )


def _append_sql(node_id: str, cols: Sequence[str], nxt: str, batch: str) -> str:
    seen = f"SELECT {CHECKSUM} FROM {node_id} WHERE {CHECKSUM} IS NOT NULL"
    new = _select_all(cols, batch, f" WHERE {CHECKSUM} NOT IN ({seen})")
    return f"CREATE TABLE {nxt} AS {_select_all(cols, node_id)} UNION ALL {new}"


def _validate_plan(node_id: str, plan: LoadPlan) -> None:
    if plan.mode == "merge":
        outside = [c for c in plan.order_columns if c not in plan.model_columns]
        if outside:
            raise ValueError(
                f"{node_id}: merging into an existing target compares stored rows, so orderBy "
                f"column(s) {outside} must be model columns"
            )


def _precheck(node_id: str, plan: LoadPlan, batch_sql: str, raw_rows: Sequence[Any]) -> None:
    if plan.mode == "append" and any(not row.get(CHECKSUM) for row in raw_rows):
        raise ValueError(
            f"{node_id}: append requires the upstream file hash ({CHECKSUM}) on every row so "
            "a re-run can be recognised; read the input with read_delimited_file"
        )
    if batch_sql.count(f"CREATE OR REPLACE TABLE {node_id} AS") != 1:
        raise ValueError(f"{node_id}: committed SQL is not a single table definition")


def _build_result(
    engine: TransactionalEngine, node_id: str, plan: LoadPlan, batch_sql: str
) -> tuple[list[str], list[dict[str, Any]]]:
    batch, nxt = f"{node_id}__batch", f"{node_id}__next"
    marker = f"CREATE OR REPLACE TABLE {node_id} AS"
    engine.execute_model(node_id, batch_sql.replace(marker, f"CREATE TABLE {batch} AS"))
    batch_cols = engine.table_columns(batch) or {}
    target_cols = engine.table_columns(node_id)
    cols = list(batch_cols)
    if target_cols is None:
        build = f"CREATE TABLE {nxt} AS {_select_all(cols, batch)}"
        engine.execute_model(node_id, f"CREATE TABLE {node_id} AS SELECT * FROM {batch} LIMIT 0")
    else:
        _validate_plan(node_id, plan)
        for name, sql_type in _check_schema(node_id, target_cols, batch_cols):
            engine.execute_model(node_id, f"ALTER TABLE {node_id} ADD COLUMN {name} {sql_type}")
        build = (
            _merge_sql(node_id, plan, cols, nxt, batch)
            if plan.mode == "merge"
            else _append_sql(node_id, cols, nxt, batch)
        )
    engine.execute_model(node_id, build)
    return cols, engine.fetch_rows(nxt)


def load_batch(
    *,
    engine: SqlEngine,
    node_id: str,
    plan: LoadPlan,
    batch_sql: str,
    raw_rows: Sequence[Mapping[str, Any]],
    evaluate: Callable[[Sequence[Mapping[str, Any]]], Any],
    passes: Callable[[Any], bool],
    alias_sql: str | None = None,
) -> LoadOutcome:
    """Apply one batch to ``node_id`` in a single transaction, or change nothing.

    ``batch_sql`` is the committed ``CREATE OR REPLACE TABLE <node_id> AS ...`` script.
    ``evaluate`` runs the quality gate on the would-be result rows; it may raise to refuse.
    """
    tx_engine = require_transactions(engine)
    _precheck(node_id, plan, batch_sql, raw_rows)
    notes = tuple(
        f"{node_id}: ignored undeclared column {name!r} in the batch"
        for name in undeclared_columns(plan, raw_rows)
    )
    gate: Any = None
    try:
        with tx_engine.transaction():
            cols, rows = _build_result(tx_engine, node_id, plan, batch_sql)
            gate = evaluate(rows)
            if not passes(gate):
                raise GateRefusedError
            tx_engine.execute_model(node_id, f"DELETE FROM {node_id}")
            tx_engine.execute_model(
                node_id,
                f"INSERT INTO {node_id} ({', '.join(cols)}) "
                f"{_select_all(cols, f'{node_id}__next')}",
            )
            for temp in (f"{node_id}__next", f"{node_id}__batch"):
                tx_engine.execute_model(node_id, f"DROP TABLE {temp}")
            if alias_sql:
                tx_engine.execute_model(node_id, alias_sql)
    except GateRefusedError:
        return LoadOutcome(_current(engine, node_id), notes, False, gate)
    return LoadOutcome(rows, notes, True, gate)


def _current(engine: SqlEngine, node_id: str) -> list[dict[str, Any]]:
    try:
        return engine.fetch_rows(node_id)
    except Exception:
        return []

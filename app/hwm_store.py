"""Durable high-water-mark (HWM) store for disaster-recovery re-issuing.

This SQLite file lives on its OWN data volume (``center-hwm`` in compose),
independent of the center's main database volume (``center-data``). When the
center is restored from an old backup, the main DB rolls back but this volume
keeps the history of every upper bound the center has ever authorized.

The ledger is append-only: each row records the upper bound (``end_no``) of
one fresh segment authorization. A fresh segment may only be handed out
*after* its bound has been durably committed here. Writes use
``synchronous=FULL`` (stronger than the services' normal NORMAL setting), so a
committed row is on disk before the center tells a station anything.

A trusted high water mark is simply ``MAX(end_no)`` over the ledger. An empty
ledger means "no trusted bound": in disaster mode the center then keeps the
allocation gate closed.
"""
from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timezone


class HwmPersistError(RuntimeError):
    """Raised when an upper bound cannot be made durable."""


def _utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def hwm_connect(db_path: str) -> sqlite3.Connection:
    """Open the HWM database with maximum durability settings."""
    parent = os.path.dirname(os.path.abspath(db_path))
    os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    # FULL: commit does not return until the WAL has been checkpointed/fsynced.
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def init_hwm_db(db_path: str) -> None:
    conn = hwm_connect(db_path)
    try:
        conn.executescript(
            """
            -- Append-only history of authorized number upper bounds.
            -- Rows are never updated or deleted; MAX(end_no) is the trusted HWM.
            CREATE TABLE IF NOT EXISTS hwm_ledger (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT,            -- NULL for backfill/skip-guard rows
                grant_id   TEXT,
                station_id TEXT,
                end_no     INTEGER NOT NULL,
                kind       TEXT NOT NULL
                           CHECK (kind IN ('grant','backfill','skip_guard')),
                created_at TEXT NOT NULL
            );

            -- Disaster-mode allocation gate state, persisted so a center
            -- process restart still shows the operator's last decision.
            CREATE TABLE IF NOT EXISTS dr_state (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """
        )
        conn.execute(
            "INSERT OR IGNORE INTO dr_state(key, value) VALUES ('gate', 'closed')"
        )
    finally:
        conn.close()


def trusted_high_water(db_path: str) -> int | None:
    """Return the trusted upper bound, or None when the ledger is empty."""
    conn = hwm_connect(db_path)
    try:
        row = conn.execute(
            "SELECT MAX(end_no) AS m FROM hwm_ledger"
        ).fetchone()
        if row is None or row["m"] is None:
            return None
        return int(row["m"])
    finally:
        conn.close()


def record_bound(
    db_path: str,
    *,
    end_no: int,
    kind: str,
    request_id: str | None = None,
    grant_id: str | None = None,
    station_id: str | None = None,
) -> None:
    """Append one upper-bound row and fsync it before returning.

    Raises HwmPersistError on any storage failure; the caller must treat the
    affected number range as NOT durably covered.
    """
    conn = hwm_connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO hwm_ledger(request_id, grant_id, station_id, end_no, "
            "kind, created_at) VALUES (?,?,?,?,?,?)",
            (request_id, grant_id, station_id, int(end_no), kind, _utcnow()),
        )
        conn.commit()
    except sqlite3.Error as exc:
        conn.rollback()
        raise HwmPersistError(str(exc)) from exc
    finally:
        conn.close()


def ledger_rows(db_path: str, limit: int = 50) -> list[sqlite3.Row]:
    conn = hwm_connect(db_path)
    try:
        return conn.execute(
            "SELECT * FROM hwm_ledger ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
    finally:
        conn.close()


def gate_is_open(db_path: str) -> bool:
    conn = hwm_connect(db_path)
    try:
        row = conn.execute(
            "SELECT value FROM dr_state WHERE key='gate'"
        ).fetchone()
        return bool(row and row["value"] == "open")
    finally:
        conn.close()


def set_gate(db_path: str, open_gate: bool, operator: str) -> None:
    """Persist the allocation-gate decision plus an audit trail."""
    conn = hwm_connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO dr_state(key, value) VALUES ('gate', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            ("open" if open_gate else "closed",),
        )
        stamp_key = "opened_at" if open_gate else "closed_at"
        conn.execute(
            "INSERT INTO dr_state(key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (stamp_key, _utcnow()),
        )
        conn.execute(
            "INSERT INTO dr_state(key, value) VALUES ('operator', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (operator,),
        )
        conn.commit()
    finally:
        conn.close()


def dr_snapshot(db_path: str) -> dict:
    conn = hwm_connect(db_path)
    try:
        rows = conn.execute("SELECT key, value FROM dr_state").fetchall()
        state = {r["key"]: r["value"] for r in rows}
        return state
    finally:
        conn.close()

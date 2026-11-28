"""Issuing center service.

The center owns the global serial sequence. It hands out *segments*
(contiguous number ranges) to work stations and receives returned tail
segments. It never issues individual serial numbers itself.

Database: a single SQLite file private to this process.

Disaster recovery
-----------------
Every authorized upper bound is additionally persisted to an independent
HWM (high-water-mark) SQLite database on its own data volume (``hwm_store``).
A fresh segment is only handed out *after* its upper bound is durable there.
When the center is rebuilt from an old backup, ``DR_MODE=1`` makes it start
with the allocation gate closed; the operator opens it from the dashboard
only after the trusted HWM proves coverage. In DR mode only brand-new
segments above the pre-restore HWM are granted: the recycled pool stays
frozen and late returns of old tails are quarantined.
"""
from __future__ import annotations

import os
import sqlite3

from flask import Flask, redirect, render_template, request, url_for

from common import connect, env, json_error, json_ok, new_id, utcnow
from hwm_store import (
    HwmPersistError,
    dr_snapshot,
    gate_is_open,
    init_hwm_db,
    ledger_rows,
    record_bound,
    set_gate,
    trusted_high_water,
)

SEGMENT_SIZE = int(os.environ.get("SEGMENT_SIZE", "10"))
DB_PATH = env("CENTER_DB", "/data/center.db")
# Independent volume: survives a center-database rollback.
HWM_DB = env("HWM_DB", "/data/hwm/hwm.db")
DR_MODE = os.environ.get("DR_MODE", "0") == "1"
# How many segments may be skipped per single allocation request when the
# durable-bound write keeps failing.
MAX_HWM_HOPS = int(os.environ.get("MAX_HWM_HOPS", "3"))

app = Flask(__name__)


# --------------------------------------------------------------------------
# Schema
# --------------------------------------------------------------------------
def init_db() -> None:
    conn = connect(DB_PATH)
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            -- Idempotency ledger for segment-grant requests.
            CREATE TABLE IF NOT EXISTS alloc_requests (
                request_id TEXT PRIMARY KEY,
                station_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                grant_id   TEXT NOT NULL,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                source     TEXT NOT NULL CHECK (source IN ('fresh','recycled')),
                replayed   INTEGER NOT NULL DEFAULT 0
            );

            -- Every segment ever handed to a station.
            CREATE TABLE IF NOT EXISTS allocations (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                grant_id   TEXT NOT NULL UNIQUE,
                station_id TEXT NOT NULL,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                source     TEXT NOT NULL CHECK (source IN ('fresh','recycled')),
                status     TEXT NOT NULL
                           CHECK (status IN ('issued','returned','reallocated')),
                issued_at  TEXT NOT NULL,
                returned_at TEXT
            );

            -- Returned tail segments. Only rows in status 'available' may be
            -- handed out again, and at most once. A second return moves the
            -- segment to 'quarantined', so it can never re-enter the pool.
            CREATE TABLE IF NOT EXISTS recycled_pool (
                id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                grant_id           TEXT NOT NULL,
                origin_station_id  TEXT NOT NULL,
                start_no           INTEGER NOT NULL,
                end_no             INTEGER NOT NULL,
                status             TEXT NOT NULL
                                   CHECK (status IN ('available','allocated','quarantined')),
                returned_at        TEXT NOT NULL,
                allocated_at       TEXT,
                allocated_station  TEXT
            );

            -- Idempotency ledger for return requests (receipts may be lost).
            CREATE TABLE IF NOT EXISTS return_requests (
                request_id TEXT PRIMARY KEY,
                station_id TEXT NOT NULL,
                grant_id   TEXT NOT NULL,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                result     TEXT NOT NULL
            );

            -- Serial numbers that stations report as actually issued.
            CREATE TABLE IF NOT EXISTS issued_numbers (
                serial_no  INTEGER PRIMARY KEY,
                station_id TEXT NOT NULL,
                grant_id   TEXT NOT NULL,
                issued_at  TEXT NOT NULL
            );

            -- Ranges that could never be authorized because their upper bound
            -- could not be made durable on the independent HWM volume. They
            -- are permanently retired ("skipped") so no serial is ever used
            -- without a persisted bound covering it.
            CREATE TABLE IF NOT EXISTS skipped_segments (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                request_id TEXT,
                reason     TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            -- Simulation switches persisted across restarts.
            CREATE TABLE IF NOT EXISTS sim_flags (
                key   TEXT PRIMARY KEY,
                value INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('next_fresh_start', '1')"
        )
        conn.execute(
            "INSERT OR IGNORE INTO sim_flags(key, value) VALUES ('lose_return_receipt', 0)"
        )
        # Fault injection: make the durable HWM write fail on purpose.
        conn.execute(
            "INSERT OR IGNORE INTO sim_flags(key, value) VALUES ('hwm_write_fail', 0)"
        )
    finally:
        conn.close()


def get_flag(conn: sqlite3.Connection, key: str) -> bool:
    row = conn.execute("SELECT value FROM sim_flags WHERE key=?", (key,)).fetchone()
    return bool(row and row["value"])


# --------------------------------------------------------------------------
# Disaster-recovery state and durable high water mark
# --------------------------------------------------------------------------
def trusted_hwm() -> int | None:
    """Trusted upper bound from the independent HWM volume (None = unknown)."""
    try:
        return trusted_high_water(HWM_DB)
    except (sqlite3.Error, OSError):
        # Unreadable/unwritable HWM volume: treat as "no trusted bound",
        # never guess from the main database.
        return None


def gate_state() -> tuple[bool, str | None]:
    """(allocation allowed?, machine reason). In normal mode always allow."""
    if not DR_MODE:
        return True, None
    try:
        open_gate = gate_is_open(HWM_DB)
    except (sqlite3.Error, OSError):
        return False, "dr_hwm_untrusted"
    if not open_gate:
        return False, "dr_gate_closed"
    if trusted_hwm() is None:
        # Operator opened the gate, but the independent volume has no
        # trustworthy history: keep refusing until one exists.
        return False, "dr_hwm_untrusted"
    return True, None


def backfill_hwm_from_history() -> int | None:
    """Healthy old-library upgrade: fold historical grants into the HWM.

    If the durable ledger is empty but the main DB already has allocations,
    seed the bound with the largest end_no ever granted. A non-empty ledger
    is never lowered.
    """
    existing = trusted_hwm()
    conn = connect(DB_PATH)
    try:
        row = conn.execute(
            "SELECT MAX(end_no) AS m FROM allocations"
        ).fetchone()
        history_max = row["m"]
    finally:
        conn.close()
    if history_max is None:
        return existing
    if existing is None or history_max > existing:
        record_bound(
            HWM_DB,
            end_no=history_max,
            kind="backfill",
            station_id=None,
        )
        return history_max
    return existing


def _retire_segment(conn: sqlite3.Connection, start_no: int, end_no: int,
                    request_id: str | None, reason: str) -> None:
    """Permanently skip a range whose bound could not be made durable."""
    conn.execute(
        "INSERT INTO skipped_segments(start_no, end_no, request_id, reason, "
        "created_at) VALUES (?,?,?,?,?)",
        (start_no, end_no, request_id, reason, utcnow()),
    )
    conn.execute(
        "UPDATE meta SET value=? WHERE key='next_fresh_start'",
        (str(end_no + 1),),
    )


def startup_dr() -> dict:
    """Initialize HWM volume, backfill history, reset DR gate on boot.

    A broken HWM volume must not prevent the center from starting: the
    dashboard then shows the read error, idempotent replays still work, and
    new allocations fail closed (skip/503 in normal mode, gate stop in DR).
    """
    backfilled = None
    try:
        init_hwm_db(HWM_DB)
        backfilled = backfill_hwm_from_history()
        # Every disaster-mode boot starts with the gate CLOSED; the operator
        # must explicitly re-open it from the dashboard after verifying HWM.
        if DR_MODE:
            set_gate(HWM_DB, False, operator="startup")
    except (sqlite3.Error, HwmPersistError, OSError) as exc:
        print(f"[startup_dr] HWM volume unavailable, failing closed: {exc}",
              flush=True)
    return {"backfilled": backfilled}


# --------------------------------------------------------------------------
# Internal API used by work stations
# --------------------------------------------------------------------------
@app.post("/api/internal/segments")
def allocate_segment():
    payload = request.get_json(silent=True) or {}
    request_id = payload.get("request_id")
    station_id = payload.get("station_id")
    if not request_id or not station_id:
        return json_error("request_id and station_id are required")

    conn = connect(DB_PATH)
    try:
        # Idempotent replay: a retried pull gets the *same* grant back.
        # Checked before the DR gate so a grant handed out before a rollback
        # can still be replayed to the station that already holds it.
        replay = conn.execute(
            "SELECT * FROM alloc_requests WHERE request_id=?", (request_id,)
        ).fetchone()
        if replay:
            conn.execute(
                "UPDATE alloc_requests SET replayed=1 WHERE request_id=?",
                (request_id,),
            )
            return json_ok(
                {
                    "grant_id": replay["grant_id"],
                    "start_no": replay["start_no"],
                    "end_no": replay["end_no"],
                    "replayed": True,
                }
            )

        # DR gate: closed/untrusted means no new authorization at all. The
        # station keeps serving from its local stock.
        allowed, reason = gate_state()
        if not allowed:
            if reason == "dr_hwm_untrusted":
                msg = ("灾备模式：独立上界卷没有可信上界，领段通道保持关闭；"
                       "工位只能使用本地余号")
            else:
                msg = ("灾备模式：领段通道尚未由值班员开放；"
                       "工位只能使用本地余号")
            return json_error(msg, 503, reason)

        # Each attempt runs in its own transaction so a skipped range is
        # durably committed even when the whole request ultimately fails.
        for _ in range(MAX_HWM_HOPS + 1):
            conn.execute("BEGIN IMMEDIATE")
            grant_id = new_id("grant")
            now = utcnow()
            source = "fresh"

            # In DR mode the recycled pool is frozen: restored-backup ranges
            # may overlap numbers stations still hold, so only fresh ranges
            # above the trusted HWM can ever be granted.
            recycled = None
            if not DR_MODE:
                recycled = conn.execute(
                    "SELECT * FROM recycled_pool WHERE status='available' "
                    "ORDER BY id LIMIT 1"
                ).fetchone()

            if recycled:
                # A recycled grant re-numbers a range whose bound was made
                # durable by the ORIGINAL grant; the HWM must not move again.
                start_no, end_no = recycled["start_no"], recycled["end_no"]
                source = "recycled"
                conn.execute(
                    "UPDATE recycled_pool SET status='allocated', allocated_at=?, "
                    "allocated_station=? WHERE id=? AND status='available'",
                    (now, station_id, recycled["id"]),
                )
            else:
                row = conn.execute(
                    "SELECT value FROM meta WHERE key='next_fresh_start'"
                ).fetchone()
                start_no = int(row["value"])
                hwm = trusted_hwm()
                if hwm is not None and start_no <= hwm:
                    # Never authorize anything at or below a durable bound.
                    start_no = hwm + 1
                end_no = start_no + SEGMENT_SIZE - 1

                # THE ORDERING GUARANTEE: persist the upper bound on the
                # independent volume BEFORE the grant exists anywhere else.
                bound_durable = False
                if not get_flag(conn, "hwm_write_fail"):
                    try:
                        record_bound(
                            HWM_DB,
                            end_no=end_no,
                            kind="grant",
                            request_id=request_id,
                            grant_id=grant_id,
                            station_id=station_id,
                        )
                        bound_durable = True
                    except (HwmPersistError, sqlite3.Error, OSError):
                        bound_durable = False

                if not bound_durable:
                    # This range is not covered by any persisted bound: skip
                    # it permanently rather than authorizing it, then retry
                    # with the next range. The skip itself is committed.
                    _retire_segment(conn, start_no, end_no, request_id,
                                    "hwm_persist_failed")
                    conn.commit()
                    continue

                conn.execute(
                    "UPDATE meta SET value=? WHERE key='next_fresh_start'",
                    (str(end_no + 1),),
                )

            conn.execute(
                "INSERT INTO alloc_requests(request_id, station_id, created_at, "
                "grant_id, start_no, end_no, source) VALUES (?,?,?,?,?,?,?)",
                (request_id, station_id, now, grant_id, start_no, end_no, source),
            )
            conn.execute(
                "INSERT INTO allocations(grant_id, station_id, start_no, end_no, "
                "source, status, issued_at) VALUES (?,?,?,?,?,'issued',?)",
                (grant_id, station_id, start_no, end_no, source, now),
            )
            conn.commit()
            return json_ok(
                {
                    "grant_id": grant_id,
                    "start_no": start_no,
                    "end_no": end_no,
                    "source": source,
                    "replayed": False,
                }
            )

        return json_error(
            "durable upper-bound write failed repeatedly; the uncovered "
            "segments were skipped (jump), retry the pull later",
            503,
            "hwm_unavailable",
        )
    except Exception as exc:  # pragma: no cover - defensive rollback
        conn.rollback()
        return json_error(f"allocation failed: {exc}", 500)
    finally:
        conn.close()


@app.post("/api/internal/returns")
def return_segment():
    payload = request.get_json(silent=True) or {}
    request_id = payload.get("request_id")
    station_id = payload.get("station_id")
    grant_id = payload.get("grant_id")
    start_no = payload.get("start_no")
    end_no = payload.get("end_no")
    if not all([request_id, station_id, grant_id, isinstance(start_no, int),
                isinstance(end_no, int)]):
        return json_error("request_id, station_id, grant_id, start_no, end_no required")

    conn = connect(DB_PATH)
    try:
        # Idempotent replay: the retried return receives the original result.
        prior = conn.execute(
            "SELECT result FROM return_requests WHERE request_id=?", (request_id,)
        ).fetchone()
        if prior:
            result = dict(
                ok=True,
                replayed=True,
                grant_id=grant_id,
                start_no=start_no,
                end_no=end_no,
                disposition=prior["result"],
            )
            return _maybe_lose_receipt(conn, result)

        allocation = conn.execute(
            "SELECT * FROM allocations WHERE grant_id=? AND station_id=?",
            (grant_id, station_id),
        ).fetchone()
        if allocation is None:
            # DR mode: a grant the restored backup does not know is an
            # old-world segment (typically handed out AFTER the backup). The
            # station must not keep retrying forever; accept and quarantine
            # the tail when the trusted HWM proves it belongs to the old world.
            hwm = trusted_hwm()
            if DR_MODE and hwm is not None and 0 <= start_no <= end_no <= hwm:
                conn.execute("BEGIN IMMEDIATE")
                now = utcnow()
                conn.execute(
                    "INSERT INTO recycled_pool(grant_id, origin_station_id, "
                    "start_no, end_no, status, returned_at) "
                    "VALUES (?,?,?,?,'quarantined',?)",
                    (grant_id, station_id, start_no, end_no, now),
                )
                conn.execute(
                    "INSERT INTO return_requests(request_id, station_id, grant_id, "
                    "start_no, end_no, created_at, result) VALUES (?,?,?,?,?,?,?)",
                    (request_id, station_id, grant_id, start_no, end_no,
                     now, "dr_quarantined_unknown_grant"),
                )
                conn.commit()
                return _maybe_lose_receipt(
                    conn,
                    dict(ok=True, replayed=False, grant_id=grant_id,
                         start_no=start_no, end_no=end_no,
                         disposition="dr_quarantined"),
                )
            return json_error("grant not found for this station", 404)
        if allocation["status"] != "issued":
            # Already returned once. The tail must not enter the pool again.
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "INSERT INTO return_requests(request_id, station_id, grant_id, "
                "start_no, end_no, created_at, result) VALUES (?,?,?,?,?,?,?)",
                (request_id, station_id, grant_id, start_no, end_no,
                 utcnow(), "rejected_double_return"),
            )
            conn.execute(
                "UPDATE recycled_pool SET status='quarantined' "
                "WHERE grant_id=? AND status='allocated'",
                (grant_id,),
            )
            conn.commit()
            return _maybe_lose_receipt(
                conn,
                dict(ok=True, replayed=False, grant_id=grant_id,
                     start_no=start_no, end_no=end_no,
                     disposition="rejected_double_return"),
            )

        # The returned tail is the unused suffix of the station's grant.
        if not (allocation["start_no"] <= start_no <= end_no
                <= allocation["end_no"]):
            return json_error("returned tail is not a suffix of the grant")

        # Guard: numbers already issued can never be taken back.
        used = conn.execute(
            "SELECT COUNT(*) AS c FROM issued_numbers "
            "WHERE station_id=? AND serial_no BETWEEN ? AND ?",
            (station_id, start_no, end_no),
        ).fetchone()["c"]
        if used:
            return json_error(
                f"refused: {used} issued number(s) inside returned tail", 409
            )

        conn.execute("BEGIN IMMEDIATE")
        now = utcnow()
        conn.execute(
            "UPDATE allocations SET status='returned', returned_at=? WHERE grant_id=?",
            (now, grant_id),
        )

        # DR mode: a tail at or below the pre-restore HWM belongs to the old
        # world. It may collide with segments stations still hold after the
        # rollback, so it is quarantined and can never be handed out again.
        hwm = trusted_hwm()
        dr_quarantine = DR_MODE and hwm is not None and end_no <= hwm
        if dr_quarantine:
            conn.execute(
                "INSERT INTO recycled_pool(grant_id, origin_station_id, start_no, "
                "end_no, status, returned_at) VALUES (?,?,?,?,'quarantined',?)",
                (grant_id, station_id, start_no, end_no, now),
            )
            disposition = "dr_quarantined"
        else:
            conn.execute(
                "INSERT INTO recycled_pool(grant_id, origin_station_id, start_no, "
                "end_no, status, returned_at) VALUES (?,?,?,?,'available',?)",
                (grant_id, station_id, start_no, end_no, now),
            )
            disposition = "recycled_available"
        conn.execute(
            "INSERT INTO return_requests(request_id, station_id, grant_id, "
            "start_no, end_no, created_at, result) VALUES (?,?,?,?,?,?,?)",
            (request_id, station_id, grant_id, start_no, end_no, now,
             disposition),
        )
        conn.commit()
        return _maybe_lose_receipt(
            conn,
            dict(ok=True, replayed=False, grant_id=grant_id, start_no=start_no,
                 end_no=end_no, disposition=disposition),
        )
    except Exception as exc:  # pragma: no cover
        conn.rollback()
        return json_error(f"return failed: {exc}", 500)
    finally:
        conn.close()


def _maybe_lose_receipt(conn: sqlite3.Connection, result: dict):
    """Fault injection: pretend the response to the station was lost."""
    if get_flag(conn, "lose_return_receipt"):
        response = json_error("simulated lost receipt (center committed the return)",
                              502)
        return response
    return json_ok(result)


@app.post("/api/internal/issued")
def report_issued():
    payload = request.get_json(silent=True) or {}
    station_id = payload.get("station_id")
    numbers = payload.get("numbers") or []
    if not station_id or not isinstance(numbers, list):
        return json_error("station_id and numbers[] required")
    conn = connect(DB_PATH)
    try:
        conn.execute("BEGIN IMMEDIATE")
        accepted, duplicates = 0, 0
        for item in numbers:
            try:
                serial_no = int(item["serial_no"])
                grant_id = item["grant_id"]
                issued_at = item["issued_at"]
            except (KeyError, TypeError, ValueError):
                conn.rollback()
                return json_error("each number needs serial_no, grant_id, issued_at")
            try:
                conn.execute(
                    "INSERT INTO issued_numbers(serial_no, station_id, grant_id, "
                    "issued_at) VALUES (?,?,?,?)",
                    (serial_no, station_id, grant_id, issued_at),
                )
                accepted += 1
            except sqlite3.IntegrityError:
                # Same serial reported twice (or a real global collision): keep
                # the first owner and surface the conflict.
                duplicates += 1
        conn.commit()
        return json_ok({"accepted": accepted, "duplicates": duplicates})
    finally:
        conn.close()


@app.get("/api/internal/station-overview/<station_id>")
def station_overview(station_id: str):
    """Used by the center dashboard to proxy a station's local view."""
    import requests
    base = os.environ.get(f"STATION_{station_id.upper()}_URL")
    if not base:
        return json_error(f"no URL configured for station {station_id}", 502)
    try:
        resp = requests.get(f"{base}/api/overview", timeout=3)
    except requests.RequestException as exc:
        return json_error(f"station unreachable: {exc}", 503)
    if resp.status_code != 200:
        return json_error(f"station returned HTTP {resp.status_code}", 503)
    return json_ok({"station": resp.json()})


# --------------------------------------------------------------------------
# Dashboard UI
# --------------------------------------------------------------------------
@app.get("/")
def dashboard():
    conn = connect(DB_PATH)
    try:
        next_start = conn.execute(
            "SELECT value FROM meta WHERE key='next_fresh_start'"
        ).fetchone()["value"]
        allocations = conn.execute(
            "SELECT * FROM allocations ORDER BY id"
        ).fetchall()
        pool = conn.execute(
            "SELECT * FROM recycled_pool ORDER BY id"
        ).fetchall()
        returns = conn.execute(
            "SELECT * FROM return_requests ORDER BY created_at DESC, rowid DESC "
            "LIMIT 20"
        ).fetchall()
        issued = conn.execute(
            "SELECT * FROM issued_numbers ORDER BY serial_no"
        ).fetchall()
        skipped = conn.execute(
            "SELECT * FROM skipped_segments ORDER BY id"
        ).fetchall()
        lose_receipt = get_flag(conn, "lose_return_receipt")
        hwm_write_fail = get_flag(conn, "hwm_write_fail")
    finally:
        conn.close()

    # Independent-volume DR state. A volume that cannot be read shows as
    # untrusted rather than crashing the dashboard.
    hwm = trusted_hwm()
    hwm_error = None
    try:
        dr_state = dr_snapshot(HWM_DB)
        hwm_ledger = ledger_rows(HWM_DB, limit=20)
    except (sqlite3.Error, OSError) as exc:
        dr_state, hwm_ledger = {}, []
        hwm_error = str(exc)
    gate_open_flag = dr_state.get("gate") == "open"
    gate_allowed, gate_reason = gate_state()

    # Proxy station views; offline stations simply show as unreachable.
    import requests
    station_views = {}
    for sid in ("A", "B"):
        base = os.environ.get(f"STATION_{sid}_URL")
        if not base:
            continue
        try:
            r = requests.get(f"{base}/api/overview", timeout=2)
            station_views[sid] = r.json() if r.status_code == 200 else None
        except requests.RequestException:
            station_views[sid] = None

    return render_template(
        "center.html",
        next_start=next_start,
        segment_size=SEGMENT_SIZE,
        allocations=allocations,
        pool=pool,
        returns=returns,
        issued=issued,
        skipped=skipped,
        lose_receipt=lose_receipt,
        hwm_write_fail=hwm_write_fail,
        station_views=station_views,
        dr_mode=DR_MODE,
        hwm=hwm,
        hwm_error=hwm_error,
        gate_open=gate_open_flag,
        gate_allowed=gate_allowed,
        gate_reason=gate_reason,
        dr_state=dr_state,
        hwm_ledger=hwm_ledger,
        notice=request.args.get("notice", ""),
    )


@app.post("/sim/lose-return-receipt/<int:on>")
def sim_lose_receipt(on: int):
    conn = connect(DB_PATH)
    try:
        conn.execute(
            "UPDATE sim_flags SET value=? WHERE key='lose_return_receipt'",
            (1 if on else 0,),
        )
    finally:
        conn.close()
    return redirect(url_for("dashboard"))


@app.post("/sim/hwm-write-fail/<int:on>")
def sim_hwm_write_fail(on: int):
    """Fault injection: durable upper-bound writes start failing."""
    conn = connect(DB_PATH)
    try:
        conn.execute(
            "UPDATE sim_flags SET value=? WHERE key='hwm_write_fail'",
            (1 if on else 0,),
        )
    finally:
        conn.close()
    return redirect(url_for("dashboard"))


# --------------------------------------------------------------------------
# Disaster-recovery gate
# --------------------------------------------------------------------------
@app.post("/dr/open-gate")
def dr_open_gate():
    if not DR_MODE:
        return redirect(url_for("dashboard",
                                notice="当前不是灾备模式，无需开放领段"))
    hwm = trusted_hwm()
    if hwm is None:
        # No trusted bound on the independent volume: the gate stays closed.
        return redirect(url_for(
            "dashboard",
            notice="开放被拒绝：独立上界卷没有可信上界，领段继续停领",
        ))
    try:
        set_gate(HWM_DB, True, operator=request.form.get("operator", "值班员"))
    except (sqlite3.Error, OSError) as exc:
        return redirect(url_for(
            "dashboard",
            notice=f"开放失败：上界卷不可写（{exc}），领段继续停领",
        ))
    return redirect(url_for(
        "dashboard",
        notice=f"灾备领段已开放：仅授权高于回档前上界 {hwm} 的全新号段",
    ))


@app.post("/dr/close-gate")
def dr_close_gate():
    if DR_MODE:
        try:
            set_gate(HWM_DB, False,
                     operator=request.form.get("operator", "值班员"))
        except (sqlite3.Error, OSError) as exc:
            return redirect(url_for(
                "dashboard",
                notice=f"关闭操作未落盘：上界卷不可写（{exc}）",
            ))
    return redirect(url_for("dashboard", notice="灾备领段已关闭：工位只能用本地余号"))


@app.get("/api/dr/status")
def dr_status():
    allowed, reason = gate_state()
    open_flag: bool | None = None
    if DR_MODE:
        try:
            open_flag = gate_is_open(HWM_DB)
        except (sqlite3.Error, OSError):
            open_flag = None
    return json_ok({
        "dr_mode": DR_MODE,
        "gate_open": open_flag,
        "allocation_allowed": allowed,
        "reason": reason,
        "trusted_hwm": trusted_hwm(),
    })


@app.get("/healthz")
def healthz():
    return json_ok({"service": "center"})


init_db()
startup_dr()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))

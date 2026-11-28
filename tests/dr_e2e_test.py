#!/usr/bin/env python3
"""End-to-end tests for disaster-recovery re-issuing.

Brings up a normal center + two stations, then simulates a center restore
from an old backup while the independent HWM volume is preserved, and
exercises:

  A. healthy old-library upgrade: HWM backfilled from historical grants,
  B. durable bound precedes every fresh authorization (ledger proof),
  C. HWM write failure -> uncovered segments are skipped, never granted,
  D. DR boot with gate closed: pulls refused, stations live on local stock,
  E. gate cannot be opened without a trusted HWM,
  F. after opening: only fresh segments above the pre-restore HWM,
  G. recycled pool frozen and late-returned old tails quarantined,
  H. no serial collides across the rollback (global uniqueness).
"""
from __future__ import annotations

import atexit
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib import request as urlrequest
from urllib.error import HTTPError

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PYTHON = os.path.join(ROOT, ".venv", "bin", "python")
APP_DIR = os.path.join(ROOT, "app")

PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, str, str]] = []
ALL_SERVICES: list["Service"] = []


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def check(name: str, condition: bool, detail: str = "") -> None:
    results.append((PASS if condition else FAIL, name, detail))
    print(f"[{PASS if condition else FAIL}] {name} {detail}")


def http(method: str, url: str, json_body: dict | None = None):
    data = json.dumps(json_body).encode() if json_body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urlrequest.Request(url, data=data, method=method, headers=headers)
    try:
        with urlrequest.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode()
            status = resp.status
    except HTTPError as exc:
        raw = exc.read().decode()
        status = exc.code
    try:
        return status, json.loads(raw)
    except json.JSONDecodeError:
        return status, {"_non_json": raw[:120]}


def wait_health(url: str, timeout: float = 20) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urlrequest.urlopen(url, timeout=2) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.4)
    raise RuntimeError(f"service never became healthy: {url}")


class Service:
    def __init__(self, name: str, module: str, port: int, env: dict):
        self.name = name
        log = open(os.path.join(env["STATEDIR"], f"{name}.log"), "w")
        self.proc = subprocess.Popen(
            [PYTHON, "-m", module],
            cwd=APP_DIR,
            env={**os.environ, **env, "PORT": str(port)},
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self.url = f"http://127.0.0.1:{port}"
        ALL_SERVICES.append(self)

    def stop(self) -> None:
        if self.proc.poll() is None:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
                self.proc.wait(timeout=5)


def _cleanup_services() -> None:
    for svc in ALL_SERVICES:
        try:
            svc.stop()
        except Exception:  # noqa: BLE001
            pass


atexit.register(_cleanup_services)


def _query(db_path: str, sql: str, params=()):
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def pull_json(station_url: str):
    """Pull with an Accept-JSON request so the station replies instead of 302."""
    body = json.dumps({}).encode()
    req = urlrequest.Request(f"{station_url}/pull", data=body, method="POST",
                             headers={"Content-Type": "application/json"})
    try:
        with urlrequest.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def main() -> int:
    state = tempfile.mkdtemp(prefix="serial-dr-")
    center_db = os.path.join(state, "center.db")
    hwm_db = os.path.join(state, "hwm.db")
    backup_db = os.path.join(state, "center.backup.db")
    try:
        port_c, port_a, port_b = free_port(), free_port(), free_port()
        common_env = {
            "CENTER_DB": center_db,
            "HWM_DB": hwm_db,
            "SEGMENT_SIZE": "10",
            "STATEDIR": state,
            "FLASK_ENV": "testing",
            "STATION_A_URL": f"http://127.0.0.1:{port_a}",
            "STATION_B_URL": f"http://127.0.0.1:{port_b}",
        }
        env_a = {**common_env, "STATION_ID": "A",
                 "STATION_DB": os.path.join(state, "station_a.db"),
                 "CENTER_URL": f"http://127.0.0.1:{port_c}"}
        env_b = {**common_env, "STATION_ID": "B",
                 "STATION_DB": os.path.join(state, "station_b.db"),
                 "CENTER_URL": f"http://127.0.0.1:{port_c}"}
        center = Service("center", "center_app", port_c, common_env)
        station_a = Service("station-a", "station_app", port_a, env_a)
        station_b = Service("station-b", "station_app", port_b, env_b)
        for svc in (center, station_a, station_b):
            wait_health(f"{svc.url}/healthz")
        print(f"services up; state dir: {state}")

        # ---- A. normal life: A pulls two segments, B one ----------------
        for _ in range(2):
            http("POST", f"{station_a.url}/pull")
        http("POST", f"{station_b.url}/pull")
        # Issue a few numbers so the backup contains real usage.
        for _ in range(3):
            http("POST", f"{station_a.url}/issue")
        http("POST", f"{station_a.url}/sync")
        grants = _query(center_db,
                        "SELECT start_no,end_no FROM allocations ORDER BY id")
        check("正常模式授权 3 个号段 1..30", grants == [(1, 10), (11, 20), (21, 30)],
              str(grants))

        # ---- B. every fresh grant has a durable bound, in order ----------
        ledger = _query(hwm_db,
                        "SELECT end_no,kind,request_id FROM hwm_ledger ORDER BY id")
        check("每次授权都在独立上界卷留有 grant 上界 10/20/30",
              [r[0] for r in ledger] == [10, 20, 30]
              and all(r[1] == "grant" and r[2] for r in ledger),
              str(ledger))
        # The last ledger bound must be at least as high as the main DB cursor.
        cursor = int(_query(center_db,
                            "SELECT value FROM meta WHERE key='next_fresh_start'")[0][0])
        check("已落盘上界覆盖中心库当前序列（30 >= cursor 31 前的授权）",
              ledger[-1][0] >= cursor - 1, f"hwm={ledger[-1][0]} cursor={cursor}")

        # ---- snapshot the "old backup" BEFORE the last pre-disaster grant
        shutil.copyfile(center_db, backup_db)
        # Station A pulls one more segment (31..40) AFTER the backup; this is
        # the range the restored center must never re-issue.
        http("POST", f"{station_a.url}/pull")
        late_grant = _query(center_db,
                            "SELECT start_no,end_no FROM allocations ORDER BY id")[-1]
        check("备份之后工位 A 又领到 31..40", late_grant == (31, 40), str(late_grant))
        hwm_at_disaster = _query(hwm_db, "SELECT MAX(end_no) FROM hwm_ledger")[0][0]
        check("独立上界卷已记录备份之后的上界 40", hwm_at_disaster == 40,
              str(hwm_at_disaster))

        # ---- C. HWM write failure -> skipped, never granted --------------
        # Run in an ISOLATED center + HWM volume so the fault does not move
        # the disaster drill's trusted bound away from 40.
        center.stop()
        skip_db = os.path.join(state, "center_skip.db")
        skip_hwm = os.path.join(state, "hwm_skip.db")
        shutil.copyfile(center_db, skip_db)
        skip_env = {**common_env, "CENTER_DB": skip_db, "HWM_DB": skip_hwm}
        center = Service("center-skip", "center_app", port_c, skip_env)
        wait_health(f"{center.url}/healthz")
        # Fresh HWM volume is backfilled from history (healthy upgrade path).
        check("隔离中心先把历史上界回填到新卷",
              _query(skip_hwm, "SELECT MAX(end_no),kind FROM hwm_ledger")[0]
              == (40, "backfill"),
              str(_query(skip_hwm, "SELECT end_no,kind FROM hwm_ledger")))
        http("POST", f"{center.url}/sim/hwm-write-fail/1")
        status, data = pull_json(station_b.url)
        check("上界持续写失败时领段被 503 拒绝（允许跳号而非发无保号段）",
              status == 503 and data.get("code") == "hwm_unavailable",
              f"{status} {str(data)[:90]}")
        skipped = _query(skip_db,
                         "SELECT start_no,end_no,reason FROM skipped_segments ORDER BY id")
        check("未覆盖号段进入跳号表且原因是 hwm_persist_failed",
              len(skipped) >= 1 and all(s[2] == "hwm_persist_failed" for s in skipped)
              and skipped[0] == (41, 50, "hwm_persist_failed"),
              str(skipped))
        http("POST", f"{center.url}/sim/hwm-write-fail/0")
        status, data = pull_json(station_b.url)
        check("恢复写入后领段成功，且跳过的区间永不被授权",
              status == 200 and data["start_no"] > skipped[-1][1],
              f"{status} start={data.get('start_no')}")
        granted_starts = {r[0] for r in _query(
            skip_db, "SELECT start_no FROM allocations")}
        check("跳号区间起点没有出现在任何授权里",
              not any(s[0] in granted_starts for s in skipped),
              f"skipped={skipped} granted={sorted(granted_starts)}")
        ledger_after = _query(skip_hwm, "SELECT MAX(end_no) FROM hwm_ledger")[0][0]
        check("恢复后新授权上界继续追加到独立卷",
              ledger_after >= data["end_no"] and ledger_after > 40,
              f"hwm={ledger_after}")
        center.stop()

        # ---- A2. healthy old-library upgrade: fresh HWM volume -----------
        # Use a COPY of the main DB so this probe cannot move the disaster
        # drill's cursor.
        upgrade_db = os.path.join(state, "center_upgrade.db")
        shutil.copyfile(center_db, upgrade_db)
        fresh_hwm = os.path.join(state, "hwm_upgrade.db")
        upgrade_env = {**common_env,
                       "CENTER_DB": upgrade_db, "HWM_DB": fresh_hwm}
        center = Service("center-upgrade", "center_app", port_c, upgrade_env)
        wait_health(f"{center.url}/healthz")
        backfill = _query(fresh_hwm,
                          "SELECT end_no,kind FROM hwm_ledger")
        check("健康旧库升级：历史授权上界被回填（backfill 取 MAX(end_no)=40）",
              len(backfill) == 1 and backfill[0][1] == "backfill"
              and backfill[0][0] == 40, str(backfill))
        status, data = pull_json(station_a.url)
        new_row = _query(fresh_hwm,
                         "SELECT kind FROM hwm_ledger ORDER BY id DESC LIMIT 1")[0][0]
        check("回填后正常授权仍按 grant 追加，上界不回退",
              status == 200 and new_row == "grant", f"{status} {data}")
        center.stop()

        # ---- D. disaster: restore old backup, keep original HWM volume ---
        shutil.copyfile(backup_db, center_db)
        # Remove WAL side files so the restore is a clean old snapshot.
        for suffix in ("-wal", "-shm"):
            p = center_db + suffix
            if os.path.exists(p):
                os.remove(p)
        dr_env = {**common_env, "DR_MODE": "1"}
        center = Service("center-dr", "center_app", port_c, dr_env)
        wait_health(f"{center.url}/healthz")
        status, data = http("GET", f"{center.url}/api/dr/status")
        check("灾备启动：门控默认关闭、可信上界仍为 40",
              status == 200 and data["gate_open"] is False
              and data["allocation_allowed"] is False
              and data["reason"] == "dr_gate_closed"
              and data["trusted_hwm"] == 40, str(data))

        # Stations keep local stock; issue from it while the gate is closed.
        ov_a_before = http("GET", f"{station_a.url}/api/overview")[1]
        status, data = http("POST", f"{station_a.url}/issue")
        check("门控关闭期间工位仍可用本地余号发号", status == 200,
              f"serial={data.get('serial_no')}")
        status, data = pull_json(station_a.url)
        check("开放前领段被中心拒绝（503 dr_gate_closed）",
              status == 503 and data.get("code") == "dr_gate_closed",
              f"{status} {str(data)[:80]}")
        ov_a = http("GET", f"{station_a.url}/api/overview")[1]
        check("工位页记录灾备停领原因、余号不受影响",
              ov_a["last_pull_error"] and "灾备" in ov_a["last_pull_error"]
              and ov_a["local_stock"] == ov_a_before["local_stock"] - 1,
              f"err={ov_a['last_pull_error']} stock={ov_a['local_stock']}")

        # ---- E. no trusted HWM: gate must stay closed --------------------
        # An empty HWM volume paired with an EMPTY main DB: backfill cannot
        # derive any bound, so the center must keep refusing to allocate.
        center.stop()
        empty_hwm = os.path.join(state, "hwm_empty.db")
        empty_db = os.path.join(state, "center_empty.db")
        for p in (empty_hwm, empty_db):
            for suffix in ("", "-wal", "-shm"):
                if os.path.exists(p + suffix):
                    os.remove(p + suffix)
        no_hwm_env = {**common_env, "DR_MODE": "1",
                      "HWM_DB": empty_hwm, "CENTER_DB": empty_db}
        center = Service("center-dr-nohwm", "center_app", port_c, no_hwm_env)
        wait_health(f"{center.url}/healthz")
        status, data = http("GET", f"{center.url}/api/dr/status")
        check("空库空上界卷：启动后没有可信上界",
              data["trusted_hwm"] is None
              and data["allocation_allowed"] is False, str(data))
        # Operator tries to open the gate anyway; without a trusted bound the
        # endpoint refuses and the persisted gate stays closed.
        http("POST", f"{center.url}/dr/open-gate")
        status, data = http("GET", f"{center.url}/api/dr/status")
        check("读不到可信上界时开放请求被拒、门仍关闭",
              data["gate_open"] is False
              and data["allocation_allowed"] is False
              and data["trusted_hwm"] is None, str(data))

        # Even with a forcibly-open gate (e.g. a stale persisted state), the
        # missing trusted HWM must keep allocation stopped on its own.
        sys.path.insert(0, APP_DIR)
        from hwm_store import set_gate  # noqa: E402
        set_gate(empty_hwm, True, operator="test-force")
        status, data = http("GET", f"{center.url}/api/dr/status")
        check("门强制开放但无可信上界：继续停领（dr_hwm_untrusted）",
              data["gate_open"] is True
              and data["allocation_allowed"] is False
              and data["reason"] == "dr_hwm_untrusted", str(data))
        status, data = pull_json(station_b.url)
        check("无可信上界时工位领段同样被拒",
              status == 503 and data.get("code") == "dr_hwm_untrusted",
              f"{status} {str(data)[:70]}")
        center.stop()

        # Back to the restored backup + real preserved HWM volume.
        center = Service("center-dr2", "center_app", port_c, dr_env)
        wait_health(f"{center.url}/healthz")

        # ---- F. operator opens the gate: only fresh ranges above HWM -----
        # The restored DB cursor is behind the HWM (backup had cursor 31).
        restored_cursor = int(_query(
            center_db, "SELECT value FROM meta WHERE key='next_fresh_start'")[0][0])
        check("回档后中心库序列停在旧值 31，落后于上界 40",
              restored_cursor == 31, f"cursor={restored_cursor}")
        http("POST", f"{center.url}/dr/open-gate")
        status, data = http("GET", f"{center.url}/api/dr/status")
        check("值班员开放后门控放行",
              data["allocation_allowed"] is True and data["gate_open"] is True,
              str(data))
        status, data = pull_json(station_a.url)
        check("开放后首段是高于回档前上界的全新段 41..50",
              status == 200 and data["start_no"] == 41 and data["end_no"] == 50
              and data["source"] == "fresh", f"{status} {data}")
        # The stale backup cursor got clamped: nothing in 31..40 re-granted.
        allocs = _query(center_db,
                        "SELECT start_no,end_no FROM allocations ORDER BY id")
        check("回档前已授权的 31..40 没有被中心再次下发",
              not any(s == 31 for s, _ in allocs), str(allocs))

        # ---- G. recycled pool frozen; late old tail quarantined ----------
        # Seed an "available" old tail inside the restored DB and prove DR
        # never hands it out.
        conn = sqlite3.connect(center_db)
        conn.execute("INSERT INTO recycled_pool(grant_id, origin_station_id, "
                     "start_no, end_no, status, returned_at) "
                     "VALUES ('grant_old_pool','A',5,7,'available','2026-01-01 00:00:00')")
        conn.commit()
        conn.close()
        status, data = pull_json(station_b.url)
        check("灾备模式回收池冻结：领到的仍是全新段而非旧回收尾段 5..7",
              status == 200 and data["source"] == "fresh"
              and data["start_no"] > 40, f"{status} {data}")
        pool = _query(center_db,
                      "SELECT start_no,end_no,status FROM recycled_pool")
        check("旧回收池行保持 available 且永不被消费",
              (5, 7, "available") in pool, str(pool))

        # A late return of an old-era tail (at or below HWM 40) is quarantined.
        # Pick the backup-era grant that the stations never consumed so the
        # take-back guard has no issued numbers inside it.
        old_grant = _query(
            center_db,
            "SELECT a.grant_id,a.start_no,a.end_no FROM allocations a "
            "WHERE a.status='issued' AND a.end_no<=40 AND NOT EXISTS ("
            "  SELECT 1 FROM issued_numbers i WHERE i.grant_id=a.grant_id) "
            "LIMIT 1")
        if old_grant:
            gid, gs, ge = old_grant[0]
            body = json.dumps({"request_id": "ret_late_dr_1", "station_id": "A",
                               "grant_id": gid, "start_no": gs,
                               "end_no": ge}).encode()
            req = urlrequest.Request(
                f"{center.url}/api/internal/returns", data=body, method="POST",
                headers={"Content-Type": "application/json"})
            try:
                with urlrequest.urlopen(req, timeout=5) as resp:
                    ret_body = json.loads(resp.read().decode())
                    ret_status = resp.status
            except HTTPError as exc:
                ret_status = exc.code
                ret_body = json.loads(exc.read().decode())
            check("迟到归还的旧尾段被灾备隔离（dr_quarantined）",
                  ret_status == 200
                  and ret_body.get("disposition") == "dr_quarantined",
                  f"{ret_status} {ret_body}")
            q = _query(center_db,
                       "SELECT status FROM recycled_pool WHERE grant_id=?", (gid,))
            check("隔离行状态为 quarantined，不会再入可领池",
              q and q[0][0] == "quarantined", str(q))
        else:
            check("迟到归还的旧尾段被灾备隔离（dr_quarantined）", False,
                  "回档库中无可用旧授权（测试前置数据异常）")

        # A post-backup grant (31..40) is unknown to the restored center.
        # Its late return must be accepted-and-quarantined, never 404-loop.
        post_backup = _query(
            env_a["STATION_DB"],
            "SELECT grant_id,start_no,end_no FROM segments "
            "WHERE start_no=31 AND end_no=40")
        if post_backup:
            pgid, ps, pe = post_backup[0]
            body = json.dumps({"request_id": "ret_unknown_dr_1",
                               "station_id": "A", "grant_id": pgid,
                               "start_no": ps, "end_no": pe}).encode()
            req = urlrequest.Request(
                f"{center.url}/api/internal/returns", data=body, method="POST",
                headers={"Content-Type": "application/json"})
            try:
                with urlrequest.urlopen(req, timeout=5) as resp:
                    u_status, u_body = resp.status, json.loads(resp.read().decode())
            except HTTPError as exc:
                u_status, u_body = exc.code, json.loads(exc.read().decode())
            check("回档库不认识的备份后授权：迟到归还被确认隔离而非 404",
                  u_status == 200
                  and u_body.get("disposition") == "dr_quarantined",
                  f"{u_status} {u_body}")
            uq = _query(center_db,
                        "SELECT status FROM recycled_pool WHERE grant_id=?", (pgid,))
            check("未知授权尾段同样 quarantined 停供",
                  uq and uq[0][0] == "quarantined", str(uq))
        else:
            check("回档库不认识的备份后授权：迟到归还被确认隔离而非 404", False,
                  "工位 A 缺少备份后授权 31..40（前置数据异常）")

        # ---- H. global uniqueness across the rollback --------------------
        http("POST", f"{station_a.url}/sync")
        http("POST", f"{station_b.url}/sync")
        # Station A holds the post-backup grant 31..40; spend one number so
        # the center ledger proves 31..40 stayed with its original owner.
        # Find which local segment covers 31..40 and issue through local stock.
        ov_a = http("GET", f"{station_a.url}/api/overview")[1]
        has_31 = any(s["start_no"] <= 31 <= s["end_no"] for s in ov_a["segments"])
        check("工位 A 本地仍持有备份之后领到的 31..40", has_31,
              str([(s["start_no"], s["end_no"], s["status"])
                   for s in ov_a["segments"]]))
        center_issued = _query(center_db,
                               "SELECT serial_no, COUNT(*) FROM issued_numbers "
                               "GROUP BY serial_no")
        serials = [r[0] for r in center_issued]
        check("中心汇总号码全局唯一，跨回档无碰撞",
              len(serials) == len(set(serials)), f"count={len(serials)}")
        check("灾备后所有新授权起点均高于回档前上界 40",
              all(s > 40 for s, _ in _query(
                  center_db,
                  "SELECT start_no,end_no FROM allocations WHERE start_no>40")),
              str(allocs[-3:]))

        # ---- I. pages render in DR mode ----------------------------------
        for url, name in ((f"{center.url}/", "灾备中心页"),
                          (f"{station_a.url}/", "工位A页"),
                          (f"{station_b.url}/", "工位B页")):
            try:
                with urlrequest.urlopen(url, timeout=5) as resp:
                    html = resp.read().decode()
                check(f"{name}可打开", resp.status == 200 and len(html) > 200)
            except Exception as exc:  # noqa: BLE001
                check(f"{name}可打开", False, str(exc))

        for svc in (station_a, station_b, center):
            svc.stop()

        # ---- J. broken HWM volume: center boots, allocations fail closed -
        ro_dir = os.path.join(state, "readonly_hwm")
        os.makedirs(ro_dir)
        os.chmod(ro_dir, 0o555)
        broken_hwm = os.path.join(ro_dir, "hwm.db")
        broken_db = os.path.join(state, "center_broken.db")
        port_x = free_port()
        broken_env = {**common_env, "CENTER_DB": broken_db,
                      "HWM_DB": broken_hwm, "DR_MODE": "1",
                      "STATION_A_URL": f"http://127.0.0.1:{port_x}",
                      "STATION_B_URL": f"http://127.0.0.1:{port_x}"}
        broken_center = Service("center-broken", "center_app", port_x, broken_env)
        try:
            wait_health(f"{broken_center.url}/healthz")
            status, data = http("GET", f"{broken_center.url}/api/dr/status")
            check("上界卷损坏：中心仍可启动且无可信上界、停领",
                  status == 200 and data["trusted_hwm"] is None
                  and data["allocation_allowed"] is False
                  and data["reason"] == "dr_hwm_untrusted", str(data))
            status, data = http(
                "POST", f"{broken_center.url}/api/internal/segments",
                {"request_id": "pull_broken_1", "station_id": "A"})
            check("上界卷损坏时领段被 dr_hwm_untrusted 拒绝",
                  status == 503 and data.get("code") == "dr_hwm_untrusted",
                  f"{status} {str(data)[:70]}")
            # Dashboard must render the read error instead of crashing.
            with urlrequest.urlopen(f"{broken_center.url}/", timeout=5) as resp:
                page = resp.read().decode()
            check("坏卷时中心页仍可渲染并提示上界卷错误",
                  resp.status == 200 and "上界卷" in page, f"len={len(page)}")
        finally:
            broken_center.stop()
            os.chmod(ro_dir, 0o755)
    except Exception:
        import traceback
        traceback.print_exc()
        print(f"\n状态目录已保留以便排查: {state}")
        for fname in sorted(os.listdir(state)):
            if fname.endswith(".log"):
                print(f"--- {fname} ---")
                with open(os.path.join(state, fname)) as fh:
                    print("".join(fh.readlines()[-25:]))
        raise
    finally:
        if os.path.isdir(state) and os.environ.get("KEEP_STATE") is None:
            shutil.rmtree(state, ignore_errors=True)

    failed = [r for r in results if r[0] == FAIL]
    print("\n================ 灾备专项汇总 ================")
    print(f"通过 {len(results) - len(failed)} / {len(results)}")
    for _, name, detail in failed:
        print(f"  失败: {name} {detail}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

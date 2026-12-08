#!/usr/bin/env python3
"""最小复现探针：备库 REPEATABLE READ 快照读首批 -> 主库 DELETE+VACUUM ->
等回放追平 -> 备库第二批读被恢复冲突取消 -> 另开新快照可继续读。

用于在没有 Docker 的沙箱里先确认冲突时序与 SQLSTATE，再跑完整 demo_e2e。
用法：/home/node/apivenv/bin/python scripts/local/probe_conflict.py
"""
from __future__ import annotations

import sys
import time

import psycopg

PRIMARY_DSN = "postgresql://app@127.0.0.1:55432/deployment"
REPLICA_DSN = "postgresql://app@127.0.0.1:55433/deployment"


def wait_replay(target_lsn: str, timeout: float = 30) -> None:
    rc = psycopg.connect(REPLICA_DSN, connect_timeout=5)
    try:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with rc.cursor() as cur:
                cur.execute(
                    "SELECT pg_wal_lsn_diff(%s::pg_lsn, pg_last_wal_replay_lsn())",
                    (target_lsn,),
                )
                diff = cur.fetchone()[0]
            if int(diff) <= 0:
                print(f"[probe] replica replayed to {target_lsn} (diff={diff})")
                return
            time.sleep(0.2)
        raise RuntimeError("replay did not catch up")
    finally:
        rc.close()


def main() -> int:
    # 1) 主库准备 1000 行
    pc = psycopg.connect(PRIMARY_DSN, connect_timeout=5)
    with pc.cursor() as cur:
        cur.execute("TRUNCATE deployment_logs RESTART IDENTITY")
        cur.execute(
            "INSERT INTO deployment_logs (id, service, level, message, created_at) "
            "SELECT g, 'svc', 'INFO', 'probe #'||g, now() FROM generate_series(1,1000) g"
        )
        cur.execute("SELECT setval(pg_get_serial_sequence('deployment_logs','id'), 1000)")
    pc.commit()
    pc.close()
    wait_replay_and_quiet()

    # 2) 备库开快照，读首批 300
    rc = psycopg.connect(REPLICA_DSN, connect_timeout=5, autocommit=True)
    with rc.cursor() as cur:
        cur.execute("START TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("SELECT pg_current_snapshot()::text")
        snap1 = cur.fetchone()[0]
        cur.execute("SELECT id FROM deployment_logs ORDER BY id LIMIT 300")
        first = [r[0] for r in cur.fetchall()]
    print(f"[probe] snapshot1={snap1} first batch ids {first[0]}..{first[-1]} n={len(first)}")
    assert first == list(range(1, 301)), first[:5]

    # 3) 主库删除 <=500 并 VACUUM
    pc = psycopg.connect(PRIMARY_DSN, connect_timeout=5, autocommit=True)
    with pc.cursor() as cur:
        cur.execute("DELETE FROM deployment_logs WHERE id <= 500")
        deleted = cur.rowcount
        cur.execute("VACUUM (ANALYZE) deployment_logs")
        cur.execute("SELECT pg_current_wal_lsn()::text")
        lsn = cur.fetchone()[0]
    pc.close()
    print(f"[probe] primary deleted={deleted}, vacuum done, lsn={lsn}")
    wait_replay(lsn)
    time.sleep(1.0)  # 给冲突信号处理一点余量（刻意比正式脚本更保守）

    # 4) 回到原快照事务读第二批（id > 300）——预期被恢复冲突取消
    conflict = None
    try:
        with rc.cursor() as cur:
            cur.execute("SELECT id FROM deployment_logs WHERE id > 300 ORDER BY id LIMIT 300")
            second = [r[0] for r in cur.fetchall()]
        print(f"[probe] SECOND BATCH UNEXPECTEDLY SUCCEEDED n={len(second)} head={second[:3]}")
    except Exception as exc:  # noqa: BLE001
        conflict = exc
        print(f"[probe] second batch raised {type(exc).__module__}.{type(exc).__name__}")
        print(f"[probe]   sqlstate={getattr(exc, 'sqlstate', None)}")
        print(f"[probe]   message={str(exc).strip()}")
    rc.close()

    if conflict is None or "conflict with recovery" not in str(conflict).lower():
        print("[probe] FAIL: 未观察到恢复冲突取消")
        return 1

    # 5) 另开新快照重试：应读到 501..1000 共 500 行
    rc2 = psycopg.connect(REPLICA_DSN, connect_timeout=5)
    try:
        with rc2.cursor() as cur:
            cur.execute("SELECT count(*), min(id), max(id) FROM deployment_logs")
            cnt, mn, mx = cur.fetchone()
        print(f"[probe] new snapshot sees count={cnt} min={mn} max={mx}")
        assert int(cnt) == 500 and int(mn) == 501 and int(mx) == 1000
    finally:
        rc2.close()
    print("[probe] PASS: 冲突取消可复现，新快照重试读到清理后的完整结果")
    return 0


def wait_replay_and_quiet() -> None:
    pc = psycopg.connect(PRIMARY_DSN)
    with pc.cursor() as cur:
        cur.execute("SELECT pg_current_wal_lsn()::text")
        lsn = cur.fetchone()[0]
    pc.close()
    wait_replay(lsn)


if __name__ == "__main__":
    sys.exit(main())

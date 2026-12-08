"""演示辅助端点：在主库造样例日志、更正样例、删除旧行并 VACUUM，
以及查看一主一备复制拓扑与回放追平情况。

这些端点让 /docs 上的演示步骤可重复、可被自动化脚本驱动；
生产环境不应暴露此类无鉴权的写操作（见 docs/DELIVERY.md 待补项）。
"""
from __future__ import annotations

import time

import psycopg
from fastapi import APIRouter, HTTPException

from . import config
from .db import connect
from .recovery import build_slot_info, parse_size_mb
from .schemas import DemoCleanupRequest, DemoCorrectRequest, DemoSeedRequest

router = APIRouter(prefix="/api/demo", tags=["demo 演示控制"])

REPLAY_WAIT_TIMEOUT_S = 30.0


def _replica_replay_diff(target_lsn: str) -> tuple[bool, str | None, int | None, str | None]:
    """用一条短生命周期 autocommit 连接读取回放状态。

    刻意不持有跨轮询的事务/快照：清理 VACUUM 的恢复冲突只会取消“持有冲突快照”
    的导出读连接（演示主角），不会把轮询连接也连带终止。
    """
    conn = connect(config.REPLICA_DSN, autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn()::text")
            in_recovery, replay_lsn = cur.fetchone()
            cur.execute(
                "SELECT pg_wal_lsn_diff(%s::pg_lsn, pg_last_wal_replay_lsn())",
                (target_lsn,),
            )
            diff = cur.fetchone()[0]
        return bool(in_recovery), replay_lsn, int(diff), None
    except psycopg.Error as exc:
        return False, None, None, f"{type(exc).__name__}: {exc}"
    finally:
        conn.close()


def _wait_replay_caught_up(target_lsn: str | None = None, timeout: float = REPLAY_WAIT_TIMEOUT_S) -> dict:
    """等备库回放 LSN 追平主库当前 LSN，确保清理 WAL（含恢复冲突判定）已在备库应用。"""
    if target_lsn is None:
        pconn = connect(config.PRIMARY_DSN, autocommit=True)
        try:
            with pconn.cursor() as cur:
                cur.execute("SELECT pg_current_wal_lsn()::text")
                target_lsn = cur.fetchone()[0]
        finally:
            pconn.close()

    deadline = time.monotonic() + timeout
    last_error = None
    replay_lsn: str | None = None
    while time.monotonic() < deadline:
        in_recovery, replay_lsn, diff, err = _replica_replay_diff(target_lsn)
        if err is None and in_recovery and diff is not None and diff <= 0:
            return {
                "caught_up": True,
                "primary_lsn": target_lsn,
                "replica_replay_lsn": replay_lsn,
                "wal_diff_bytes": diff,
            }
        last_error = err or f"in_recovery={in_recovery} diff={diff}"
        time.sleep(0.25)
    return {
        "caught_up": False,
        "primary_lsn": target_lsn,
        "replica_replay_lsn": replay_lsn,
        "last_error": last_error,
    }


@router.post("/seed", summary="在主库重建样例部署日志（并等备库回放）")
def seed_demo(req: DemoSeedRequest) -> dict:
    if req.old_rows > req.rows:
        raise HTTPException(status_code=400, detail="old_rows 不能大于 rows")

    conn = connect(config.PRIMARY_DSN)
    try:
        with conn.cursor() as cur:
            if req.reset:
                cur.execute("TRUNCATE deployment_logs RESTART IDENTITY")
            # 显式写入 id = g，保证“前 old_rows 条即旧行”的演示断言确定；
            # 旧行 created_at 落在 30 天前（超过 14 天保留期），其余为最近几分钟。
            cur.execute(
                """
                INSERT INTO deployment_logs (id, service, level, message, created_at)
                SELECT g,
                       'deploy-' || (1 + mod(g, 6)),
                       CASE mod(g, 7)
                           WHEN 0 THEN 'ERROR'
                           WHEN 1 THEN 'WARN'
                           ELSE 'INFO'
                       END,
                       '部署日志样例 #' || g
                           || ' 服务节点 node-' || (1 + mod(g, 3))
                           || ' 发布步骤 step-' || (1 + mod(g, 13))
                           || CASE WHEN mod(g, 53) = 0
                                   THEN '；特殊字符: 逗号, 双引号" 换行? no'
                                   ELSE '' END,
                       CASE WHEN g <= %s
                            THEN now() - interval '30 days' - make_interval(secs => g)
                            ELSE now() - make_interval(secs => mod(g, 180))
                       END
                FROM generate_series(1, %s) AS g
                """,
                (req.old_rows, req.rows),
            )
            cur.execute(
                "SELECT setval(pg_get_serial_sequence('deployment_logs', 'id'), "
                "(SELECT COALESCE(max(id), 1) FROM deployment_logs))"
            )
            cur.execute("SELECT count(*) FROM deployment_logs")
            total = cur.fetchone()[0]
        conn.commit()
    finally:
        conn.close()

    replay = _wait_replay_caught_up()
    return {
        "ok": True,
        "rows": req.rows,
        "old_rows": req.old_rows,
        "total_on_primary": int(total),
        "replay": replay,
    }


@router.post("/correct", summary="更正一条样例日志（主库 UPDATE）")
def correct_log(req: DemoCorrectRequest) -> dict:
    conn = connect(config.PRIMARY_DSN)
    try:
        with conn.cursor() as cur:
            target_id = req.id
            if target_id is None:
                cur.execute(
                    "SELECT id FROM deployment_logs "
                    "WHERE created_at >= now() - interval '14 days' ORDER BY id LIMIT 1"
                )
                row = cur.fetchone()
                if row is None:
                    raise HTTPException(status_code=404, detail="没有可更正的近期样例日志，请先调用 /api/demo/seed")
                target_id = int(row[0])

            cur.execute("SELECT message FROM deployment_logs WHERE id = %s", (target_id,))
            row = cur.fetchone()
            if row is None:
                raise HTTPException(status_code=404, detail=f"日志 id={target_id} 不存在")
            old_message = row[0]

            if req.message is not None:
                new_message = req.message
            else:
                stamp = time.strftime("%Y-%m-%d %H:%M:%S")
                new_message = f"【值班员更正 {stamp}】{old_message}"

            cur.execute("UPDATE deployment_logs SET message = %s WHERE id = %s", (new_message, target_id))
            updated = cur.rowcount
        conn.commit()
    finally:
        conn.close()

    replay = _wait_replay_caught_up()
    return {
        "ok": True,
        "id": target_id,
        "updated": updated,
        "old_message": old_message,
        "new_message": new_message,
        "replay": replay,
    }


@router.post("/cleanup", summary="主库删除超期旧行并执行 VACUUM（触发备库恢复冲突）")
def cleanup_old_rows(req: DemoCleanupRequest) -> dict:
    # VACUUM 不能在事务块内执行 -> 该连接开 autocommit
    conn = connect(config.PRIMARY_DSN, autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM deployment_logs "
                "WHERE created_at < now() - (%s * interval '1 day')",
                (req.retention_days,),
            )
            deleted = cur.rowcount

            vacuum_done = False
            if req.vacuum:
                cur.execute("VACUUM (ANALYZE) deployment_logs")
                vacuum_done = True

            cur.execute("SELECT pg_current_wal_lsn()::text")
            primary_lsn = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM deployment_logs")
            remaining = cur.fetchone()[0]
    finally:
        conn.close()

    # 关键：等清理产生的 WAL 在备库回放完毕（冲突取消也在这期间发生/挂起）
    replay = _wait_replay_caught_up(target_lsn=primary_lsn)
    return {
        "ok": True,
        "deleted": int(deleted),
        "vacuum": vacuum_done,
        "remaining_on_primary": int(remaining),
        "retention_days": req.retention_days,
        "primary_lsn": primary_lsn,
        "replay": replay,
    }


@router.get("/state", summary="查看主库样例数据分布")
def demo_state() -> dict:
    conn = connect(config.PRIMARY_DSN)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*), min(id), max(id) FROM deployment_logs")
            total, min_id, max_id = cur.fetchone()
            cur.execute(
                "SELECT count(*) FROM deployment_logs WHERE created_at < now() - interval '14 days'"
            )
            old = cur.fetchone()[0]
            cur.execute(
                "SELECT id, message FROM deployment_logs WHERE message LIKE 'CORRECTED_MARKER%' "
                "ORDER BY id LIMIT 5"
            )
            corrected = [{"id": r[0], "message": r[1]} for r in cur.fetchall()]
        conn.commit()
    finally:
        conn.close()
    return {
        "total": int(total),
        "min_id": min_id,
        "max_id": max_id,
        "old_rows_14d": int(old),
        "corrected_markers": corrected,
    }


@router.get("/topology", summary="查看一主一备复制拓扑、复制槽保留状态与回放延迟（备库离线仍返回主库槽状态）")
def topology() -> dict:
    result: dict = {
        "primary": None,
        "replica": None,
        "replica_error": None,
        "replication": [],
        "replica_receiver": None,
        "replication_slots": [],
        "slot_verdict": None,
    }

    # 主库是拓扑与复制槽状态的权威来源：即使备库容器停机/重建，这一段也必须成功返回。
    pconn = connect(config.PRIMARY_DSN)
    try:
        with pconn.cursor() as cur:
            cur.execute("SELECT pg_is_in_recovery(), pg_current_wal_lsn()::text, version()")
            in_rec, lsn, version = cur.fetchone()
            cur.execute(
                "SELECT current_setting('max_slot_wal_keep_size'), "
                "current_setting('wal_keep_size')"
            )
            cap_raw, keep_raw = cur.fetchone()
            result["primary"] = {
                "dsn_host": config.PRIMARY_DSN.rsplit("@", 1)[-1],
                "is_in_recovery": bool(in_rec),
                "current_wal_lsn": lsn,
                "version": version.split(",")[0],
                "max_slot_wal_keep_size_raw": str(cap_raw),
                "max_slot_wal_keep_size_mb": parse_size_mb(cap_raw),
                "wal_keep_size_raw": str(keep_raw),
                "wal_keep_size_mb": parse_size_mb(keep_raw),
            }
            cur.execute(
                """
                SELECT application_name, client_addr::text, state, sync_state,
                       sent_lsn::text, write_lsn::text, flush_lsn::text, replay_lsn::text
                FROM pg_stat_replication ORDER BY application_name
                """
            )
            cols = [d.name for d in cur.description]
            result["replication"] = [dict(zip(cols, row)) for row in cur.fetchall()]

            # SELECT * 兼容 PG16（无 invalidated 列）与 PG17+；槽失效在 PG16 看 wal_status='lost'
            cur.execute("SELECT * FROM pg_replication_slots ORDER BY slot_name")
            slot_cols = [d.name for d in cur.description]
            slot_rows = [dict(zip(slot_cols, row)) for row in cur.fetchall()]
        pconn.commit()
    finally:
        pconn.close()

    cap_mb = result["primary"]["max_slot_wal_keep_size_mb"]
    primary_lsn = result["primary"]["current_wal_lsn"]
    slot_summaries: list[dict] = []
    for row in slot_rows:
        info = build_slot_info(row, primary_lsn, cap_mb)
        slot_summaries.append(
            {
                "slot_name": info["slot_name"],
                "active": info["active"],
                "active_pid": info["active_pid"],
                "restart_lsn": info["restart_lsn"],
                "wal_status": info["wal_status"],
                "safe_wal_size": info["safe_wal_size"],
                "invalidated": info["invalidated"],
                "restart_lsn_behind_bytes": info["restart_lsn_behind_bytes"],
                "cap_bytes": info["cap_bytes"],
                "verdict": info["verdict"],
                "verdict_reason": info["verdict_reason"],
            }
        )
    result["replication_slots"] = slot_summaries
    target = next((s for s in slot_summaries if s["slot_name"] == config.REPLICATION_SLOT_NAME), None)
    if target is not None:
        result["slot_verdict"] = {
            "slot_name": config.REPLICATION_SLOT_NAME,
            "verdict": target["verdict"],
            "verdict_reason": target["verdict_reason"],
            "wal_status": target["wal_status"],
            "invalidated": target["invalidated"],
            "restart_lsn": target["restart_lsn"],
            "restart_lsn_behind_bytes": target["restart_lsn_behind_bytes"],
            "cap_bytes": target["cap_bytes"],
        }
    else:
        result["slot_verdict"] = {
            "slot_name": config.REPLICATION_SLOT_NAME,
            "verdict": "rebuild_required",
            "verdict_reason": f"主库不存在槽 {config.REPLICATION_SLOT_NAME!r}，需重建备库并重建槽",
        }

    # 备库段独立容错：离线/重建中时返回 replica=null + replica_error，HTTP 仍为 200，
    # /docs 拓扑界面照常展示上面的主库槽状态（需求明确要求）。
    try:
        rconn = connect(config.REPLICA_DSN)
        try:
            with rconn.cursor() as cur:
                cur.execute(
                    "SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn()::text, "
                    "pg_last_xact_replay_timestamp()"
                )
                in_rec, replay_lsn, replay_ts = cur.fetchone()
                result["replica"] = {
                    "dsn_host": config.REPLICA_DSN.rsplit("@", 1)[-1],
                    "is_in_recovery": bool(in_rec),
                    "last_replay_lsn": replay_lsn,
                    "last_xact_replay_timestamp": replay_ts.isoformat() if replay_ts else None,
                }
                try:
                    cur.execute(
                        "SELECT status, sender_host, sender_port, conninfo FROM pg_stat_wal_receiver"
                    )
                    row = cur.fetchone()
                    if row:
                        result["replica_receiver"] = {
                            "status": row[0],
                            "sender_host": row[1],
                            "sender_port": row[2],
                        }
                except psycopg.Error:
                    pass
            rconn.commit()
        finally:
            rconn.close()
    except Exception as exc:  # 备库离线不是拓扑接口的错误：主库侧信息才是本接口的必答部分
        result["replica"] = None
        result["replica_error"] = f"{type(exc).__name__}: {exc}"[:1000]

    return result

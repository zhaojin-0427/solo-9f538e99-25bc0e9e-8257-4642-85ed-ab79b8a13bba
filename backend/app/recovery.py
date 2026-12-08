"""复制槽 WAL 保留上限（max_slot_wal_keep_size）与备库重建恢复轮次。

两条安全语义（对应本次需求）：

1. **槽状态裁决三态**：直接查主库 ``pg_replication_slots``（不依赖备库）。
   - ``resume_existing_volume``：槽仍有效（PG16 下 ``wal_status`` 为
     reserved/extended/unreserved；PG17+ 还看 ``invalidated``），短停后备库
     复用原 PGDATA 卷、凭原槽续传追赶；
   - ``rebuild_required``：槽已因超过 ``max_slot_wal_keep_size`` 在检查点被
     失效（PG16 表现为 ``wal_status='lost'``），或槽行不存在 → 值班员可用
     ``scripts/recovery/rebuild-replica.sh`` 重建备库；
   - ``unknown``：主库/槽状态**查不到**（连接失败/查询出错）→ 明确提示
     “待核实”，恢复脚本此时绝不触碰备库原卷。

2. **恢复轮次就绪水位**：每轮恢复创建时在主库记录
   ``pg_current_wal_lsn()`` 作为 ``primary_start_lsn``；只有备库
   ``pg_last_wal_replay_lsn()`` 追平该 LSN（且仍在 recovery）后，轮次才置
   ``ready``。重建期间写入的部署日志其 LSN 都不小于该水位，因此 ready 之后
   内容核对才有意义。

所有数据库访问都是短生命周期 autocommit 连接，轮询连接自身不持有快照。
"""
from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path

from fastapi import HTTPException

from . import config
from .db import connect
from .schemas import RecoveryRound, RecoveryRoundCreate, ReplicationSlotInfo


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def lsn_to_int(lsn: str) -> int:
    """把 PostgreSQL LSN 文本 ``%X/%X`` 转成 64 位字节位置（与 pg_wal_lsn_diff 同口径）。"""
    high, low = lsn.split("/", 1)
    return (int(high, 16) << 32) | int(low, 16)


def parse_size_mb(raw: str | int | None) -> int | None:
    """解析 pg_settings/current_setting 的大小值为 MB 整数。

    兼容 ``16``、``16MB``、``256 MB``、``-1``（不限，返回 -1）；无法解析返回 None。
    """
    if raw is None:
        return None
    if isinstance(raw, int):
        return raw
    text = str(raw).strip()
    if not text:
        return None
    multiplier = 1
    upper = text.upper().replace(" ", "")
    for suffix, mult in (("GB", 1024), ("MB", 1), ("KB", 1 / 1024)):
        if upper.endswith(suffix):
            num = upper[: -len(suffix)]
            multiplier = mult
            break
    else:
        num = upper
    try:
        value = float(num) * multiplier
    except ValueError:
        return None
    return int(value)


def classify_slot_state(
    wal_status: str | None,
    invalidated: str | None = None,
) -> tuple[str, str, str]:
    """纯函数：根据槽状态列给出 (verdict, reason, operator_action)。"""
    if invalidated and str(invalidated).strip():
        return (
            "rebuild_required",
            f"槽已被 PostgreSQL 失效（invalidated={invalidated}）：离线期间保留的 WAL 超过 "
            "max_slot_wal_keep_size，检查点已回收所需 WAL",
            "确认 WAL 已回收、槽失效后，在宿主机执行 scripts/recovery/rebuild-replica.sh "
            "重建备库（会幂等重建同名槽 + 新基础备份；命令中途被强停后重跑同一命令即可）",
        )
    if wal_status == "lost":
        return (
            "rebuild_required",
            "wal_status=lost：该复制槽需要的 WAL 已被回收，槽在检查点被失效，"
            "原备库数据卷无法再凭原槽续传",
            "确认 WAL 已回收、原槽失效后，执行 scripts/recovery/rebuild-replica.sh 重建备库；"
            "重建窗口内主库继续写入的部署日志会在新备库回放后可查",
        )
    if wal_status in ("reserved", "extended", "unreserved"):
        return (
            "resume_existing_volume",
            f"wal_status={wal_status}：槽仍然有效，其 restart_lsn 所需 WAL 尚在（或可继续保留），"
            "短停后启动原备库卷即可凭原槽流式续传追赶",
            "启动备库（复用现有 PGDATA 原卷，不要清空），轮询回放 LSN 追平本轮恢复起始 LSN",
        )
    if wal_status is None:
        return (
            "resume_existing_volume",
            "槽行存在且未报告 wal_status/lost 或 invalidated，按槽仍可续传处理",
            "启动备库原卷并等待回放追平；若备库报 WAL 已移除再走重建命令",
        )
    return (
        "unknown",
        f"遇到未识别的 wal_status={wal_status!r}，无法自动裁决",
        "待核实：人工核对主库 pg_replication_slots 与 pg_wal 后再决定续传或重建，期间保留原卷",
    )


def build_slot_info(
    row: dict,
    primary_lsn: str | None,
    cap_mb: int | None,
) -> dict:
    """把 pg_replication_slots 一行 + 主库当前 LSN + 上限 GUC 组装成槽信息 dict。"""
    wal_status = row.get("wal_status")
    invalidated = row.get("invalidated")
    verdict, reason, action = classify_slot_state(wal_status, invalidated)

    restart_lsn = row.get("restart_lsn")
    restart_text = str(restart_lsn) if restart_lsn is not None else None

    behind: int | None = None
    if restart_text and primary_lsn:
        try:
            behind = max(0, lsn_to_int(str(primary_lsn)) - lsn_to_int(restart_text))
        except (ValueError, AttributeError):
            behind = None

    cap_bytes: int | None = None
    if cap_mb is not None and cap_mb >= 0:
        cap_bytes = cap_mb * 1024 * 1024

    return {
        "slot_name": row.get("slot_name"),
        "slot_type": row.get("slot_type"),
        "active": bool(row.get("active")),
        "active_pid": row.get("active_pid"),
        "restart_lsn": restart_text,
        "confirmed_flush_lsn": (
            str(row["confirmed_flush_lsn"]) if row.get("confirmed_flush_lsn") is not None else None
        ),
        "wal_status": wal_status,
        "safe_wal_size": row.get("safe_wal_size"),
        "invalidated": str(invalidated) if invalidated is not None else None,
        "restart_lsn_behind_bytes": behind,
        "cap_bytes": cap_bytes,
        "verdict": verdict,
        "verdict_reason": reason,
        "operator_action": action,
    }


def fetch_slot_status(slot_name: str | None = None) -> dict:
    """独立查询主库槽状态与备库回放状态；任何一侧失败都不抛出，落到对应 error 字段。"""
    slot_name = slot_name or config.REPLICATION_SLOT_NAME
    result: dict = {
        "checked_at": _now_iso(),
        "slot_name": slot_name,
        "verdict": "unknown",
        "verdict_reason": "尚未查询主库",
        "operator_action": "待核实：主库槽状态未确认前保留备库原卷",
        "primary": None,
        "slot": None,
        "replica": None,
        "primary_error": None,
        "replica_error": None,
    }

    # ---- 主库：拓扑与槽状态的权威来源（备库离线时这一侧仍然可查）----
    try:
        pconn = connect(config.PRIMARY_DSN, autocommit=True)
        try:
            with pconn.cursor() as cur:
                cur.execute("SELECT pg_is_in_recovery(), pg_current_wal_lsn()::text")
                in_rec, current_lsn = cur.fetchone()
                cur.execute(
                    "SELECT current_setting('max_slot_wal_keep_size'), "
                    "current_setting('wal_keep_size')"
                )
                cap_raw, keep_raw = cur.fetchone()
                # SELECT * 以兼容 PG16（无 invalidated 列）与 PG17+（有 invalidated 列）
                cur.execute("SELECT * FROM pg_replication_slots ORDER BY slot_name")
                cols = [d.name for d in cur.description]
                slot_rows = [dict(zip(cols, row)) for row in cur.fetchall()]
        finally:
            pconn.close()

        cap_mb = parse_size_mb(cap_raw)
        keep_mb = parse_size_mb(keep_raw)
        result["primary"] = {
            "dsn_host": config.PRIMARY_DSN.rsplit("@", 1)[-1],
            "is_in_recovery": bool(in_rec),
            "current_wal_lsn": current_lsn,
            "max_slot_wal_keep_size_raw": str(cap_raw),
            "max_slot_wal_keep_size_mb": cap_mb,
            "wal_keep_size_raw": str(keep_raw),
            "wal_keep_size_mb": keep_mb,
            "replication_slots": [
                {
                    "slot_name": r.get("slot_name"),
                    "active": bool(r.get("active")),
                    "wal_status": r.get("wal_status"),
                    "invalidated": (str(r["invalidated"]) if r.get("invalidated") is not None else None),
                    "restart_lsn": (str(r["restart_lsn"]) if r.get("restart_lsn") is not None else None),
                }
                for r in slot_rows
            ],
        }

        target = next((r for r in slot_rows if r.get("slot_name") == slot_name), None)
        if target is None:
            result["verdict"] = "rebuild_required"
            result["verdict_reason"] = (
                f"主库查询成功，但 pg_replication_slots 中不存在槽 {slot_name!r}；"
                "没有可用的原槽，需要重建备库并重建槽"
            )
            result["operator_action"] = (
                "执行 scripts/recovery/rebuild-replica.sh：它会幂等创建同名物理槽、"
                "清空并重建备库数据卷（重跑同一命令可从任意中断点恢复）"
            )
        else:
            info = build_slot_info(target, current_lsn, cap_mb)
            result["slot"] = ReplicationSlotInfo(**info).model_dump(mode="json")
            result["verdict"] = info["verdict"]
            result["verdict_reason"] = info["verdict_reason"]
            result["operator_action"] = info["operator_action"]
    except Exception as exc:  # 主库不可查 -> unknown，绝不能让上层误以为槽已失效而去清卷
        result["primary_error"] = f"{type(exc).__name__}: {exc}"[:1000]
        result["verdict"] = "unknown"
        result["verdict_reason"] = (
            f"无法查询主库复制槽状态（{result['primary_error']}）；"
            "按安全策略判定为“待核实”"
        )
        result["operator_action"] = (
            "待核实：先恢复主库连通性/凭据并重新查询 /api/recovery/slot；"
            "槽状态确认前不要运行重建、不要删除或清空备库原数据卷"
        )

    # ---- 备库：回放状态（离线/不可达时仅记录 error，不影响主库槽状态输出）----
    try:
        rconn = connect(config.REPLICA_DSN, autocommit=True)
        try:
            with rconn.cursor() as cur:
                cur.execute(
                    "SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn()::text"
                )
                in_rec, replay_lsn = cur.fetchone()
        finally:
            rconn.close()
        result["replica"] = {
            "dsn_host": config.REPLICA_DSN.rsplit("@", 1)[-1],
            "is_in_recovery": bool(in_rec),
            "last_replay_lsn": replay_lsn,
        }
    except Exception as exc:
        result["replica_error"] = f"{type(exc).__name__}: {exc}"[:1000]

    return result


class RecoveryRoundManager:
    """恢复轮次的持久化与就绪判定（状态文件原子写，与 ExportManager 同风格）。"""

    def __init__(self) -> None:
        self.path: Path = config.RECOVERY_STATE_FILE
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.rounds: dict[str, RecoveryRound] = {}
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            backup = self.path.with_suffix(".json.corrupt")
            try:
                self.path.replace(backup)
            except OSError:
                pass
            return
        for item in data.get("rounds", []):
            try:
                rnd = RecoveryRound.model_validate(item)
                self.rounds[rnd.id] = rnd
            except Exception:
                continue

    def _persist_locked(self) -> None:
        payload = {"version": 1, "rounds": [r.model_dump(mode="json") for r in self.rounds.values()]}
        tmp = self.path.with_name(f".recovery-rounds.{uuid.uuid4().hex}.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.path)

    def create_round(self, req: RecoveryRoundCreate) -> RecoveryRound:
        live = fetch_slot_status()
        if live["primary"] is None:
            raise HTTPException(
                status_code=503,
                detail=(
                    "主库不可查询，无法记录本轮恢复的起始 LSN；"
                    f"primary_error={live['primary_error']}"
                ),
            )
        rnd = RecoveryRound(
            id=uuid.uuid4().hex[:12],
            reason=req.reason,
            note=req.note,
            created_at=_now_iso(),
            primary_start_lsn=live["primary"]["current_wal_lsn"],
            slot_name=config.REPLICATION_SLOT_NAME,
            slot_verdict=live["verdict"] if live["verdict"] != "unknown" else None,
        )
        with self._lock:
            self.rounds[rnd.id] = rnd
            self._persist_locked()
        return self.refresh_round(rnd.id)

    def get_round(self, round_id: str) -> RecoveryRound | None:
        with self._lock:
            rnd = self.rounds.get(round_id)
        if rnd is None:
            return None
        return self.refresh_round(round_id)

    def list_rounds(self) -> list[RecoveryRound]:
        with self._lock:
            ids = list(self.rounds.keys())
        return [self.refresh_round(rid) for rid in ids]

    def refresh_round(self, round_id: str) -> RecoveryRound:
        with self._lock:
            rnd = self.rounds.get(round_id)
            if rnd is None:
                raise KeyError(round_id)
            live = fetch_slot_status()

            if live["primary"] is not None:
                rnd.primary_current_lsn = live["primary"]["current_wal_lsn"]
            slot = live.get("slot")
            if slot is not None:
                rnd.slot_verdict = slot["verdict"]

            if live["primary"] is None:
                rnd.status = "unknown"
                rnd.replica_error = live["primary_error"]
            elif live["replica"] is None:
                rnd.status = "replica_offline"
                rnd.replica_error = live["replica_error"]
                rnd.replay_caught_up = False
                rnd.replay_diff_bytes = None
            else:
                rep = live["replica"]
                rnd.replica_replay_lsn = rep.get("last_replay_lsn")
                rnd.replica_error = None
                replay_lsn = rep.get("last_replay_lsn")
                if replay_lsn:
                    diff = lsn_to_int(rnd.primary_start_lsn) - lsn_to_int(replay_lsn)
                    rnd.replay_diff_bytes = diff
                    # 必须同时满足：备库仍处于 recovery（物理备库常态）且回放水位 >= 起始 LSN
                    caught_up = bool(rep.get("is_in_recovery")) and diff <= 0
                    rnd.replay_caught_up = caught_up
                    if caught_up:
                        if rnd.status != "ready":
                            rnd.status = "ready"
                            rnd.ready_at = _now_iso()
                    else:
                        rnd.status = "in_progress"
                else:
                    rnd.status = "in_progress"
            self._persist_locked()
            return rnd.model_copy(deep=True)


# 进程级单例
recovery_manager = RecoveryRoundManager()

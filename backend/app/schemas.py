"""Pydantic 请求 / 响应模型（同时作为作业持久化记录）。"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field


class ExportRequest(BaseModel):
    name: str = Field(default="deployment-logs-export", max_length=120, description="导出任务名（用于下载文件名）")
    batch_size: int = Field(default=500, ge=1, le=10_000, description="每批 FETCH 的行数")
    deadline_seconds: float = Field(
        default=120.0, ge=1.0, le=3600.0,
        description="调用方给定的总时限（秒），跨所有快照尝试累计；到期未完成即失败",
    )
    source: Literal["replica", "primary"] = Field(
        default="replica", description="首选读取源；默认备库。显式 primary 表示直接读主库",
    )
    allow_primary_fallback: bool = Field(
        default=False,
        description="备库失败后是否允许转主库另开快照重试；false 时绝不接触主库读",
    )
    pause_after_first_batch: bool = Field(
        default=False,
        description="演示开关：首批读完后挂起（保持备库快照事务），等待 POST /exports/{id}/resume",
    )


class AttemptInfo(BaseModel):
    number: int
    source: Literal["replica", "primary"]
    role: Literal["initial", "replica-retry", "primary-fallback", "primary-initial"]
    status: Literal["running", "succeeded", "failed"] = "running"
    started_at: str | None = None
    finished_at: str | None = None
    snapshot: str | None = Field(default=None, description="该次尝试的 PostgreSQL 快照 ID（pg_current_snapshot）")
    batches: int = 0
    rows: int = 0
    conflict: bool = False
    error_code: str | None = None
    error_sqlstate: str | None = None
    error_message: str | None = None


class ExportMetrics(BaseModel):
    snapshot_attempts: int = 0
    retries: int = Field(default=0, description="因失败而另开快照的次数（不含首次尝试）")
    batch_reads_issued: int = Field(default=0, description="实际向 PostgreSQL 发出的分批读语句数（含被取消的那批）")
    batch_reads_succeeded: int = 0
    conflict_cancellations: int = Field(default=0, description="命中的备库恢复冲突取消次数")
    rows_exported: int = 0
    bytes_written: int = 0
    sources_attempted: list[str] = Field(default_factory=list)


class ExportRecord(BaseModel):
    id: str
    name: str
    status: Literal["queued", "running", "paused", "completed", "failed"] = "queued"
    table: str = "deployment_logs"
    batch_size: int
    deadline_seconds: float
    deadline_wall_ts: float
    source: Literal["replica", "primary"]
    allow_primary_fallback: bool
    pause_after_first_batch: bool
    created_at: str
    started_at: str | None = None
    finished_at: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    csv_rows: int | None = None
    csv_bytes: int | None = None
    download_url: str | None = None
    metrics: ExportMetrics = Field(default_factory=ExportMetrics)
    attempts: list[AttemptInfo] = Field(default_factory=list)


class ExportList(BaseModel):
    count: int
    items: list[ExportRecord]


class DemoSeedRequest(BaseModel):
    rows: int = Field(default=1200, ge=1, le=100_000, description="样例日志总行数")
    old_rows: int = Field(default=500, ge=0, le=100_000, description="其中早于保留期（14 天）的旧行数，供清理删除")
    reset: bool = Field(default=True, description="是否先 TRUNCATE ... RESTART IDENTITY")


class DemoCorrectRequest(BaseModel):
    id: int | None = Field(default=None, description="要更正的日志 id；缺省取第一条保留期内的行")
    message: str | None = Field(default=None, max_length=2000, description="更正后的消息；缺省自动加更正前缀")


class DemoCleanupRequest(BaseModel):
    retention_days: float = Field(default=14.0, ge=0.1, le=3650.0)
    vacuum: bool = Field(default=True, description="删除后是否在主库执行 VACUUM（产生备库恢复冲突所需的清理 WAL）")


class ActionResult(BaseModel):
    ok: bool = True
    detail: dict = Field(default_factory=dict)


# ---------- 复制槽 WAL 保留上限 / 备库重建恢复轮次 ----------

SlotVerdict = Literal[
    "resume_existing_volume",   # 槽仍有效、所需 WAL 仍在：原卷启动备库即可续传
    "rebuild_required",         # 槽已失效（wal_status=lost / invalidated=wal_removed）或槽缺失：需重建备库
    "unknown",                  # 主库/槽状态查不到：值班员待核实，禁止销毁原卷
]


class ReplicationSlotInfo(BaseModel):
    """主库 pg_replication_slots 中目标槽的状态（PG16 无 invalidated 列，
    失效信号为 wal_status='lost'；PG17+ 的 invalidated 列若存在也一并读取）。"""

    slot_name: str
    slot_type: str | None = None
    active: bool = False
    active_pid: int | None = None
    restart_lsn: str | None = None
    confirmed_flush_lsn: str | None = None
    wal_status: str | None = Field(default=None, description="reserved / extended / unreserved / lost")
    safe_wal_size: int | None = None
    invalidated: str | None = Field(default=None, description="PG17+：wal_removed 等；PG16 恒为 None")
    restart_lsn_behind_bytes: int | None = Field(default=None, description="主库当前 LSN 距槽 restart_lsn 的字节数")
    cap_bytes: int | None = Field(default=None, description="max_slot_wal_keep_size 换算的字节上限（-1 为不限）")
    verdict: SlotVerdict
    verdict_reason: str = ""
    operator_action: str = ""


class SlotStatusResponse(BaseModel):
    """GET /api/recovery/slot：备库离线时也返回 200，主库槽状态始终可查；
    主库都查不到时 verdict=unknown，明确提示“待核实”。"""

    checked_at: str
    slot_name: str
    verdict: SlotVerdict
    verdict_reason: str = ""
    operator_action: str = ""
    primary: dict | None = None
    slot: ReplicationSlotInfo | None = None
    replica: dict | None = None
    primary_error: str | None = None
    replica_error: str | None = None


class RecoveryRoundCreate(BaseModel):
    reason: Literal["short_stop_resume", "slot_wal_exceeded_rebuild", "manual"] = Field(
        default="manual", description="本轮恢复的起因：短停续传 / 超限槽失效后重建 / 人工发起"
    )
    note: str | None = Field(default=None, max_length=1000)


class RecoveryRound(BaseModel):
    """一轮恢复：创建时记录主库 LSN 作为就绪水位；备库回放 LSN 追平该 LSN 后才 ready。"""

    id: str
    reason: str
    note: str | None = None
    created_at: str
    primary_start_lsn: str = Field(description="本轮恢复开始时在主库记录的 pg_current_wal_lsn()")
    slot_name: str
    status: Literal["in_progress", "ready", "replica_offline", "unknown"] = "in_progress"
    primary_current_lsn: str | None = None
    replica_replay_lsn: str | None = None
    replay_diff_bytes: int | None = Field(default=None, description="pg_wal_lsn_diff(start_lsn, replay_lsn)，<=0 即追平")
    replay_caught_up: bool = False
    slot_verdict: SlotVerdict | None = None
    replica_error: str | None = None
    ready_at: str | None = None

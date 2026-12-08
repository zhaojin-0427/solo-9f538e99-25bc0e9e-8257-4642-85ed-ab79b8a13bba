"""导出作业管理器与 worker。

核心不变量（对应需求）：
1. 每份 CSV 的每一次“快照尝试”都在一条独立连接上开启
   `REPEATABLE READ READ ONLY` 事务，整份文件的所有批次都读自同一个快照；
2. 数据先写入隐藏临时文件 `.<job_id>.csv.tmp`，全部批次读完、flush+fsync 后
   才 `os.replace` 成 ` <job_id>.csv` 并把作业置为 completed —— 下载端点只认 completed；
3. 备库恢复冲突 / 读失败后，在调用方给定的总时限内“另开快照”重试；
   备库的第二次尝试仍是备库；只有 `allow_primary_fallback=true` 才会把后续尝试切到主库；
4. 总时限是跨所有尝试的墙钟预算，到点未完成一律 failed(deadline_exceeded)；
5. 每个作业独立落盘，某个作业失败不影响此前已完成的 CSV 下载。
"""
from __future__ import annotations

import csv
import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from . import config
from .db import connect, is_recovery_conflict
from .schemas import AttemptInfo, ExportRecord, ExportRequest


class DeadlineExceeded(Exception):
    """总时限到期（或演示暂停等待耗尽预算）。"""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _csv_value(value: object) -> object:
    if value is None:
        return ""
    if isinstance(value, datetime):
        # 统一成可读的 ISO 风格（带时区偏移），CSV 中仍是确定性文本
        return value.isoformat(sep=" ", timespec="microseconds")
    return value


class ExportManager:
    def __init__(self) -> None:
        self.dir: Path = config.EXPORT_DIR
        self.dir.mkdir(parents=True, exist_ok=True)
        self.jobs_path = self.dir / "jobs.json"
        self._lock = threading.RLock()
        self.jobs: dict[str, ExportRecord] = {}
        self._pause_events: dict[str, threading.Event] = {}
        self._done_events: dict[str, threading.Event] = {}
        self._load()
        self._recover_interrupted()

    # ---------- 持久化 ----------

    def _load(self) -> None:
        if not self.jobs_path.exists():
            return
        try:
            data = json.loads(self.jobs_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            # 损坏的作业索引不应阻止 API 启动；保留原文件供排查
            backup = self.jobs_path.with_suffix(".json.corrupt")
            try:
                os.replace(self.jobs_path, backup)
            except OSError:
                pass
            return
        for item in data.get("jobs", []):
            try:
                rec = ExportRecord.model_validate(item)
                self.jobs[rec.id] = rec
            except Exception:
                continue

    def _persist_locked(self) -> None:
        payload = {"version": 1, "jobs": [r.model_dump(mode="json") for r in self.jobs.values()]}
        tmp = self.jobs_path.with_name(f".jobs.{uuid.uuid4().hex}.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.jobs_path)

    def persist(self) -> None:
        with self._lock:
            self._persist_locked()

    def _recover_interrupted(self) -> None:
        """进程重启后，把仍在运行/暂停的作业标记失败；已完成的成品继续可下载。"""
        changed = False
        with self._lock:
            for rec in self.jobs.values():
                if rec.status in {"queued", "running", "paused"}:
                    rec.status = "failed"
                    rec.error_code = "interrupted_by_process_restart"
                    rec.error_message = "API 进程在导出完成前重启，该作业中断；请重新发起导出。"
                    rec.finished_at = _now_iso()
                    changed = True
                try:
                    (self.dir / f".{rec.id}.csv.tmp").unlink(missing_ok=True)
                except OSError:
                    pass
            if changed:
                self._persist_locked()

    # ---------- 对外操作 ----------

    def create(self, req: ExportRequest) -> ExportRecord:
        job_id = uuid.uuid4().hex[:12]
        now = time.time()
        rec = ExportRecord(
            id=job_id,
            name=req.name.strip() or "deployment-logs-export",
            status="queued",
            table=config.EXPORT_TABLE,
            batch_size=req.batch_size,
            deadline_seconds=req.deadline_seconds,
            deadline_wall_ts=now + req.deadline_seconds,
            source=req.source,
            allow_primary_fallback=req.allow_primary_fallback,
            pause_after_first_batch=req.pause_after_first_batch,
            created_at=_now_iso(),
        )
        with self._lock:
            self.jobs[job_id] = rec
            self._pause_events[job_id] = threading.Event()
            self._done_events[job_id] = threading.Event()
            self._persist_locked()
        thread = threading.Thread(target=self._run_safely, args=(job_id,), name=f"export-{job_id}", daemon=True)
        thread.start()
        return self.snapshot(job_id)  # type: ignore[return-value]

    def snapshot(self, job_id: str) -> ExportRecord | None:
        with self._lock:
            rec = self.jobs.get(job_id)
            return rec.model_copy(deep=True) if rec else None

    def list(self) -> list[ExportRecord]:
        with self._lock:
            return [r.model_copy(deep=True) for r in sorted(self.jobs.values(), key=lambda r: r.created_at, reverse=True)]

    def resume(self, job_id: str) -> ExportRecord | None:
        with self._lock:
            rec = self.jobs.get(job_id)
            if rec is None:
                return None
            event = self._pause_events.get(job_id)
        if event is not None:
            event.set()
        return self.snapshot(job_id)

    def wait_terminal(self, job_id: str, timeout: float) -> bool:
        event = self._done_events.get(job_id)
        if event is None:
            return True
        return event.wait(timeout=timeout)

    def final_csv_path(self, job_id: str) -> Path:
        return self.dir / f"{job_id}.csv"

    # ---------- worker ----------

    def _set_status(self, job_id: str, status: ExportRecord.status) -> None:  # type: ignore[valid-type]
        with self._lock:
            rec = self.jobs[job_id]
            rec.status = status
            if status == "running" and rec.started_at is None:
                rec.started_at = _now_iso()
            self._persist_locked()

    def _fail(self, job_id: str, code: str, message: str) -> None:
        with self._lock:
            rec = self.jobs[job_id]
            rec.status = "failed"
            rec.error_code = code
            rec.error_message = message
            rec.finished_at = _now_iso()
            self._persist_locked()
        try:
            (self.dir / f".{job_id}.csv.tmp").unlink(missing_ok=True)
        except OSError:
            pass

    def _run_safely(self, job_id: str) -> None:
        try:
            self._run(job_id)
        except Exception as exc:  # 兜底：任何未预期异常都要让作业进入 failed，而不是线程静默死掉
            self._fail(job_id, "worker_error", f"{type(exc).__name__}: {exc}")
        finally:
            done = self._done_events.get(job_id)
            if done is not None:
                done.set()

    @staticmethod
    def _plan(rec: ExportRecord) -> list[tuple[str, str]]:
        """返回尝试序列：(数据源, 该次尝试角色)。序列仅在前一次失败时才会继续。"""
        if rec.source == "primary":
            return [("primary", "primary-initial")]
        plan: list[tuple[str, str]] = [
            ("replica", "initial"),
            ("replica", "replica-retry"),  # 冲突/失败后“另开快照”的备库重试
        ]
        if rec.allow_primary_fallback:
            plan.append(("primary", "primary-fallback"))  # 必须显式授权才会出现
        return plan

    def _run(self, job_id: str) -> None:
        rec = self.jobs[job_id]  # 线程内持有同一对象引用；字段更新均在锁内/配合持久化
        self._set_status(job_id, "running")
        tmp_path = self.dir / f".{job_id}.csv.tmp"

        try:
            self._run_plan(rec, tmp_path)
        except DeadlineExceeded as exc:
            # 总时限是调用方给定的硬预算：到期一律 failed(deadline_exceeded)，
            # 而不是被 worker 兜底记成 worker_error。
            self._fail(job_id, "deadline_exceeded", str(exc))

    def _run_plan(self, rec: ExportRecord, tmp_path: Path) -> None:
        job_id = rec.id
        for source, role in self._plan(rec):
            if time.time() >= rec.deadline_wall_ts:
                raise DeadlineExceeded(
                    f"调用方给定总时限 {rec.deadline_seconds:g}s 已到，仍未完成导出（已尝试 "
                    f"{rec.metrics.snapshot_attempts} 个快照）"
                )

            with self._lock:
                attempt = AttemptInfo(number=rec.metrics.snapshot_attempts + 1, source=source, role=role)  # type: ignore[arg-type]
                attempt.started_at = _now_iso()
                rec.attempts.append(attempt)
                rec.metrics.snapshot_attempts += 1
                if source not in rec.metrics.sources_attempted:
                    rec.metrics.sources_attempted.append(source)
                if role != "initial" and role != "primary-initial":
                    rec.metrics.retries += 1
                self._persist_locked()

            try:
                rows_total, bytes_total, snapshot, batches = self._run_attempt(
                    rec=rec,
                    attempt=attempt,
                    source=source,
                    role=role,
                    tmp_path=tmp_path,
                )
            except DeadlineExceeded as exc:
                self._mark_attempt_failed(attempt, code="deadline_exceeded", message=str(exc), conflict=False)
                raise
            except Exception as exc:  # 本次快照尝试失败 -> 记录并按计划决定下一次
                conflict = is_recovery_conflict(exc)
                self._mark_attempt_failed(
                    attempt,
                    code="recovery_conflict" if conflict else type(exc).__name__,
                    message=f"{type(exc).__name__}: {exc}",
                    conflict=conflict,
                    sqlstate=getattr(exc, "sqlstate", None),
                )
                if conflict:
                    with self._lock:
                        rec.metrics.conflict_cancellations += 1
                        self._persist_locked()
                continue

            # 本次快照完整读完且文件已写完
            self._mark_attempt_succeeded(attempt, rows=rows_total, batches=batches, snapshot=snapshot)
            with self._lock:
                rec.metrics.rows_exported = rows_total
                rec.metrics.bytes_written = bytes_total
                rec.csv_rows = rows_total
                rec.csv_bytes = bytes_total
                final_path = self.final_csv_path(job_id)
                os.replace(tmp_path, final_path)  # 原子发布：此刻下载才看得到完整 CSV
                try:  # 目录 fsync，尽量保证 rename 落盘
                    fd = os.open(self.dir, os.O_RDONLY)
                    try:
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                except OSError:
                    pass
                rec.status = "completed"
                rec.finished_at = _now_iso()
                rec.download_url = f"/api/exports/{job_id}/download"
                self._persist_locked()
            return

        # 计划内所有快照尝试都失败
        last = rec.attempts[-1] if rec.attempts else None
        last_msg = last.error_message if last else "未知错误"
        if rec.source == "replica" and not rec.allow_primary_fallback:
            code = "replica_failed_primary_not_allowed"
            message = (
                f"备库快照重试仍失败：{last_msg}；调用方未授予转主库许可"
                f"（allow_primary_fallback=false），按策略不接触主库读，导出中止。"
            )
        else:
            code = "all_snapshot_attempts_failed"
            message = f"计划内的快照尝试均失败，最后一次（{last.source}/{last.role}）：{last_msg}"
        self._fail(job_id, code, message)

    def _mark_attempt_failed(
        self,
        attempt: AttemptInfo,
        *,
        code: str,
        message: str,
        conflict: bool,
        sqlstate: str | None = None,
    ) -> None:
        with self._lock:
            attempt.status = "failed"
            attempt.finished_at = _now_iso()
            attempt.error_code = code
            attempt.error_message = message[:2000]
            attempt.error_sqlstate = sqlstate
            attempt.conflict = conflict
            self._persist_locked()

    def _mark_attempt_succeeded(
        self, attempt: AttemptInfo, *, rows: int, batches: int, snapshot: str | None
    ) -> None:
        with self._lock:
            attempt.status = "succeeded"
            attempt.finished_at = _now_iso()
            attempt.rows = rows
            attempt.batches = batches
            attempt.snapshot = snapshot
            self._persist_locked()

    def _run_attempt(
        self,
        *,
        rec: ExportRecord,
        attempt: AttemptInfo,
        source: str,
        role: str,
        tmp_path: Path,
    ) -> tuple[int, int, str | None, int]:
        """在单个快照内用 keyset 分批读完全表并写临时 CSV。返回 (行数, 字节数, 快照id, 批次数)。"""
        dsn = config.REPLICA_DSN if source == "replica" else config.PRIMARY_DSN
        # autocommit=True：显式 START TRANSACTION，保证整个读取过程只有一个快照
        conn = connect(dsn, autocommit=True)
        batch_size = rec.batch_size
        rows_total = 0
        batch_count = 0
        pause_fired = False
        snapshot_id: str | None = None

        try:
            with conn.cursor() as cur:
                cur.execute("START TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                cur.execute("SELECT pg_current_snapshot()::text")
                snapshot_id = cur.fetchone()[0]
                attempt.snapshot = snapshot_id
            self.persist()

            # 每次尝试都从空临时文件重写：最终 CSV 只可能来自成功的那一个快照，
            # 绝不会把上一次失败尝试的首批残片拼进来。
            with open(tmp_path, "w", encoding="utf-8", newline="") as f:
                writer = csv.writer(f, lineterminator="\n")
                writer.writerow(config.CSV_HEADER)
                columns_sql = ", ".join(config.EXPORT_COLUMNS)
                last_id: int | None = None

                while True:
                    if time.time() >= rec.deadline_wall_ts:
                        raise DeadlineExceeded(
                            f"总时限 {rec.deadline_seconds:g}s 在批次读取前到期"
                        )

                    # 实际读库计数：每发出一条分批 SELECT 计一次（含随后被取消的那批）
                    with self._lock:
                        rec.metrics.batch_reads_issued += 1
                    if last_id is None:
                        sql = (
                            f"SELECT {columns_sql} FROM {config.EXPORT_TABLE} "
                            f"ORDER BY id LIMIT {int(batch_size)}"
                        )
                        params: tuple | None = None
                    else:
                        sql = (
                            f"SELECT {columns_sql} FROM {config.EXPORT_TABLE} "
                            f"WHERE id > %s ORDER BY id LIMIT {int(batch_size)}"
                        )
                        params = (last_id,)

                    with conn.cursor() as cur:
                        cur.execute(sql, params)
                        rows = cur.fetchall()

                    with self._lock:
                        rec.metrics.batch_reads_succeeded += 1
                    attempt.batches += 1

                    if not rows:
                        break

                    for row in rows:
                        writer.writerow([_csv_value(v) for v in row])
                    f.flush()  # 每批落一次用户态缓冲；最终再 fsync

                    batch_count += 1
                    rows_total += len(rows)
                    last_id = int(rows[-1][0])
                    with self._lock:
                        rec.metrics.rows_exported = rows_total
                        attempt.rows = rows_total
                        self._persist_locked()

                    # 演示闸门：仅首次尝试的首批读完后挂起，保持快照事务与连接不关闭。
                    if (
                        rec.pause_after_first_batch
                        and role == "initial"
                        and not pause_fired
                        and batch_count == 1
                    ):
                        pause_fired = True
                        self._set_status(rec.id, "paused")
                        event = self._pause_events.get(rec.id)
                        remaining = rec.deadline_wall_ts - time.time()
                        if remaining <= 0:
                            raise DeadlineExceeded("首批读完时总时限已到")
                        assert event is not None
                        if not event.wait(timeout=remaining):
                            raise DeadlineExceeded(
                                f"首批读完后等待 /resume 超过总时限 {rec.deadline_seconds:g}s"
                            )
                        self._set_status(rec.id, "running")

                    if len(rows) < batch_size:
                        break

                f.flush()
                os.fsync(f.fileno())

            # 完整读完，结束只读快照事务
            try:
                with conn.cursor() as cur:
                    cur.execute("COMMIT")
            except psycopg.Error:
                pass

            bytes_total = tmp_path.stat().st_size
            return rows_total, bytes_total, snapshot_id, batch_count
        finally:
            conn.close()


# 进程级单例
manager = ExportManager()

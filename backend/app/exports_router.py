"""CSV 导出 API：发起、轮询、暂停/继续、下载、列表。"""
from __future__ import annotations

import re
from pathlib import Path

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import FileResponse

from .exporter import manager
from .schemas import ExportList, ExportRecord, ExportRequest

router = APIRouter(prefix="/api/exports", tags=["exports CSV 导出"])

_SAFE_NAME = re.compile(r"[^A-Za-z0-9._-]+")


def _download_filename(rec: ExportRecord) -> str:
    safe = _SAFE_NAME.sub("_", rec.name).strip("_")[:60] or "deployment-logs"
    return f"{safe}-{rec.id[:8]}.csv"


@router.post(
    "",
    response_model=ExportRecord,
    status_code=201,
    summary="发起一次 CSV 导出（默认从备库、单个快照、异步执行）",
)
def create_export(
    req: ExportRequest,
    wait: bool = Query(
        default=False,
        description="true 时同步等待作业终态（最长 deadline_seconds+15s），便于在 /docs 直接拿到结果；"
        "演示暂停场景建议用默认 false 后轮询，或配合 /resume 使用",
    ),
) -> ExportRecord:
    rec = manager.create(req)
    if wait:
        manager.wait_terminal(rec.id, timeout=req.deadline_seconds + 15.0)
        fresh = manager.snapshot(rec.id)
        assert fresh is not None
        return fresh
    return rec


@router.get("", response_model=ExportList, summary="列出全部导出作业（含历史成品）")
def list_exports() -> ExportList:
    items = manager.list()
    return ExportList(count=len(items), items=items)


@router.get("/{job_id}", response_model=ExportRecord, summary="查询导出状态与读库/冲突/重试指标")
def get_export(job_id: str) -> ExportRecord:
    rec = manager.snapshot(job_id)
    if rec is None:
        raise HTTPException(status_code=404, detail=f"导出作业 {job_id} 不存在")
    return rec


@router.post("/{job_id}/resume", response_model=ExportRecord, summary="放行首批后的演示暂停，继续后续批次读取")
def resume_export(job_id: str) -> ExportRecord:
    rec = manager.resume(job_id)
    if rec is None:
        raise HTTPException(status_code=404, detail=f"导出作业 {job_id} 不存在")
    if rec.status not in {"paused", "running"}:
        raise HTTPException(
            status_code=409,
            detail=f"作业当前状态为 {rec.status}，无需/无法 resume（仅 paused 可放行）",
        )
    return rec


@router.get("/{job_id}/download", summary="下载完整 CSV（仅 completed 且文件已原子发布后开放）")
def download_export(job_id: str) -> FileResponse:
    rec = manager.snapshot(job_id)
    if rec is None:
        raise HTTPException(status_code=404, detail=f"导出作业 {job_id} 不存在")
    if rec.status != "completed":
        # 未写完 / 失败 / 超时：不开放下载；失败作业的临时文件已清理
        raise HTTPException(
            status_code=409,
            detail={
                "message": f"作业尚未完成（status={rec.status}），CSV 未发布",
                "error_code": rec.error_code,
                "error_message": rec.error_message,
            },
        )
    path: Path = manager.final_csv_path(job_id)
    if not path.exists():
        raise HTTPException(status_code=500, detail="作业标记完成但 CSV 文件缺失")
    return FileResponse(
        path,
        media_type="text/csv; charset=utf-8",
        filename=_download_filename(rec),
        headers={"X-Export-Job-Id": job_id, "X-Export-Snapshot": (rec.attempts[-1].snapshot or "") if rec.attempts else ""},
    )

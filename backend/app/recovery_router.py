"""恢复相关 API：主库槽状态裁决 + 恢复轮次就绪水位（供 /docs 与演练脚本使用）。

注意：真正的“重建备库”是宿主机/Compose 侧的运维命令
``scripts/recovery/rebuild-replica.sh``（需要 docker compose / pg_ctl 与数据卷
访问权限，API 容器内不具备）；本路由负责把槽状态与“回放是否追平本轮起始 LSN”
如实暴露给 /docs 和值班员。
"""
from __future__ import annotations

from fastapi import APIRouter, HTTPException

from .recovery import fetch_slot_status, recovery_manager
from .schemas import RecoveryRound, RecoveryRoundCreate, SlotStatusResponse

router = APIRouter(prefix="/api/recovery", tags=["recovery 槽上限与备库重建"])


@router.get(
    "/slot",
    response_model=SlotStatusResponse,
    summary="查询主库复制槽状态与裁决（备库离线时仍可查；查不到主库返回 unknown 待核实）",
)
def get_slot_status() -> SlotStatusResponse:
    # fetch_slot_status 内部已把连接/查询异常收敛为 verdict=unknown，这里恒返回 200，
    # 让 /docs 拓扑与值班界面在任何一侧离线时都能拿到结构化状态。
    return SlotStatusResponse(**fetch_slot_status())


@router.post(
    "/rounds",
    response_model=RecoveryRound,
    status_code=201,
    summary="开启一轮恢复：记录主库当前 LSN 作为就绪水位",
)
def create_recovery_round(req: RecoveryRoundCreate) -> RecoveryRound:
    return recovery_manager.create_round(req)


@router.get(
    "/rounds",
    response_model=list[RecoveryRound],
    summary="列出全部恢复轮次（含实时就绪判定）",
)
def list_recovery_rounds() -> list[RecoveryRound]:
    return recovery_manager.list_rounds()


@router.get(
    "/rounds/{round_id}",
    response_model=RecoveryRound,
    summary="查询某轮恢复：备库回放追平起始 LSN 后 status=ready",
)
def get_recovery_round(round_id: str) -> RecoveryRound:
    rnd = recovery_manager.get_round(round_id)
    if rnd is None:
        raise HTTPException(status_code=404, detail=f"恢复轮次 {round_id} 不存在")
    return rnd

"""FastAPI 入口：/docs 为 Swagger UI，演示从这里发起导出。"""
from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import RedirectResponse

from . import config
from .demo import router as demo_router
from .db import connect
from .exports_router import router as exports_router
from .recovery_router import router as recovery_router

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("dle-api")


def ensure_schema() -> None:
    """应用启动时在主库幂等建表（compose 的主库初始化脚本也会建，这里双保险）。"""
    last_error: Exception | None = None
    for attempt in range(30):
        try:
            conn = connect(config.PRIMARY_DSN)
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS deployment_logs (
                            id         BIGSERIAL PRIMARY KEY,
                            service    VARCHAR(64)  NOT NULL,
                            level      VARCHAR(16)  NOT NULL,
                            message    TEXT         NOT NULL,
                            created_at TIMESTAMPTZ  NOT NULL DEFAULT now()
                        )
                        """
                    )
                    cur.execute(
                        "CREATE INDEX IF NOT EXISTS idx_deployment_logs_created_at "
                        "ON deployment_logs (created_at)"
                    )
                conn.commit()
            finally:
                conn.close()
            logger.info("schema ready on primary: deployment_logs")
            return
        except Exception as exc:  # 主库可能还在初始化
            last_error = exc
            logger.warning("ensure_schema attempt %s failed: %s", attempt + 1, exc)
            time.sleep(2)
    logger.error("ensure_schema gave up: %s", last_error)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await asyncio.to_thread(ensure_schema)
    yield


app = FastAPI(
    title="部署日志导出 · 主备复制冲突重试 · 复制槽 WAL 上限与备库重建演练",
    version="1.1.0",
    description=(
        "值班员从 PostgreSQL 备库导出部署日志 CSV，并运维一主一备物理复制栈。\n\n"
        "**A. 复制冲突重试（原有剧本）**：\n"
        "1. `POST /api/demo/seed` 造 1200 条样例（含 500 条超期旧行）；\n"
        "2. `POST /api/exports`，勾选 `pause_after_first_batch=true`，"
        "`deadline_seconds` 给足（如 180），`allow_primary_fallback=false`；\n"
        "3. 轮询 `GET /api/exports/{id}` 到 `paused`；\n"
        "4. 依次调用 `POST /api/demo/correct` 与 `POST /api/demo/cleanup`；\n"
        "5. `POST /api/exports/{id}/resume` 放行，冲突后自动另开备库快照重试；\n"
        "6. `GET /api/exports/{id}/download` 下载单快照完整 CSV。\n\n"
        "**B. 离线复制槽 WAL 上限与备库重建（本轮新增）**：\n"
        "- 主库 `max_slot_wal_keep_size` 可由环境变量 `MAX_SLOT_WAL_KEEP_SIZE_MB` 配置，"
        "超上限后**检查点**把离线槽置为失效（PG16：`pg_replication_slots.wal_status='lost'`）"
        "并回收 WAL；\n"
        "- `GET /api/demo/topology` 在**备库离线时仍返回 200**，主库 `replication_slots` "
        "含槽状态与裁决；`GET /api/recovery/slot` 给出三态裁决："
        "`resume_existing_volume`（短停原卷续传）/ `rebuild_required`（槽失效，跑重建命令）/ "
        "`unknown`（查不到 → 待核实，保留原卷）；\n"
        "- `POST /api/recovery/rounds` 记录本轮恢复起始主库 LSN；轮询 "
        "`GET /api/recovery/rounds/{id}`，备库回放追平该 LSN 后才 `status=ready`；\n"
        "- 宿主机恢复命令 `scripts/recovery/rebuild-replica.sh`（Docker Compose / 原生 PG 均可）"
        "执行确认→重建，中途被强停后**重跑同一命令**即可恢复；\n"
        "- 一键演练：`scripts/drill/slot-wal-drill.sh`（Compose）或 "
        "`RUNTIME=local scripts/drill/slot-wal-drill.sh`（无 Docker 沙箱）。\n\n"
        "超时演示：把 `deadline_seconds` 设为 5 并在 paused 后不 resume，作业到期 failed，"
        "此前完成的 CSV 仍可下载。"
    ),
    lifespan=lifespan,
)

app.include_router(exports_router)
app.include_router(demo_router)
app.include_router(recovery_router)


@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/health", tags=["meta"], summary="健康检查")
def health() -> dict:
    return {"status": "ok", "service": "dle-export-api", "version": "1.1.0"}

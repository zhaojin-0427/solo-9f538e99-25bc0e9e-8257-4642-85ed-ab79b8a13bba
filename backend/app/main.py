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
    title="部署日志 CSV 导出 · 主备复制冲突重试演示",
    version="1.0.0",
    description=(
        "值班员从 PostgreSQL 备库导出部署日志 CSV。主库清理旧行 + VACUUM 时，"
        "备库中跨越清理点的快照读会被恢复冲突取消（SQLSTATE 40001 / "
        "`canceling statement due to conflict with recovery`）。\n\n"
        "**演示流程（/docs）**：\n"
        "1. `POST /api/demo/seed` 造 1200 条样例（含 500 条超期旧行）；\n"
        "2. `POST /api/exports`，勾选 `pause_after_first_batch=true`，"
        "`deadline_seconds` 给足（如 180），`allow_primary_fallback=false`；\n"
        "3. 轮询 `GET /api/exports/{id}` 到 `paused`（首批 300 行已写入临时文件，快照事务仍开着）；\n"
        "4. 依次调用 `POST /api/demo/correct`（更正样例）与 `POST /api/demo/cleanup`"
        "（主库删除 14 天前旧行并 VACUUM，端点会等备库回放追平）；\n"
        "5. 调用 `POST /api/exports/{id}/resume` 放行；第二批读即被复制冲突取消，"
        "worker 在总时限内另开备库快照重试并完整导出；\n"
        "6. `GET /api/exports/{id}/download` 下载；状态里的 `metrics` 报告"
        "读库批次数、冲突次数、重试次数与各次快照。\n\n"
        "超时演示：把 `deadline_seconds` 设为 5 并在 paused 后不 resume，作业到期 failed，"
        "此前完成的 CSV 仍可下载。"
    ),
    lifespan=lifespan,
)

app.include_router(exports_router)
app.include_router(demo_router)


@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/health", tags=["meta"], summary="健康检查")
def health() -> dict:
    return {"status": "ok", "service": "dle-export-api", "version": "1.0.0"}

"""运行配置：全部可由环境变量覆盖，Docker Compose 与本地裸机实测共用同一份代码。"""
from __future__ import annotations

import os
from pathlib import Path


def _str(name: str, default: str) -> str:
    return os.getenv(name, default)


def _float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


# 主库（可写，演示“更正样例日志 / 清理旧行 / VACUUM”以及经授权后的主库兜底）
PRIMARY_DSN: str = _str(
    "PG_PRIMARY_DSN",
    "postgresql://app:app-pass@127.0.0.1:54321/deployment",
)
# 备库（物理流复制，CSV 导出的默认读取源）
REPLICA_DSN: str = _str(
    "PG_REPLICA_DSN",
    "postgresql://app:app-pass@127.0.0.1:54322/deployment",
)

EXPORT_DIR: Path = Path(_str("EXPORT_DIR", "/data/exports"))

# 物理复制槽名（与 docker/postgres/01-primary-init.sh、备库 primary_slot_name 一致）
REPLICATION_SLOT_NAME: str = _str("REPLICATION_SLOT_NAME", "replica_slot")
# 恢复轮次记录（与导出作业同一持久化卷，API 重启后仍可查）
RECOVERY_STATE_FILE: Path = Path(
    _str("RECOVERY_STATE_FILE", str(EXPORT_DIR / "recovery-rounds.json"))
)

DEFAULT_DEADLINE_SECONDS: float = _float("DEFAULT_DEADLINE_SECONDS", 120.0)
DEFAULT_BATCH_SIZE: int = _int("DEFAULT_BATCH_SIZE", 500)

CONNECT_TIMEOUT_SECONDS: int = _int("PG_CONNECT_TIMEOUT", 5)
# 单条批读语句的服务端超时（毫秒），避免一条 FETCH 无限挂住；总时限由应用层统一控制
STATEMENT_TIMEOUT_MS: int = _int("PG_STATEMENT_TIMEOUT_MS", 30_000)

# 仅允许导出这一张演示表及其固定列，杜绝把请求参数拼成任意 SQL
EXPORT_TABLE = "deployment_logs"
EXPORT_COLUMNS: list[str] = ["id", "service", "level", "message", "created_at"]
CSV_HEADER: list[str] = EXPORT_COLUMNS

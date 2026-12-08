"""PostgreSQL 连接与错误分类辅助。"""
from __future__ import annotations

import psycopg

from . import config


def connect(dsn: str, *, autocommit: bool = False) -> psycopg.Connection:
    """每次快照尝试都新开一条连接（一个快照对应一条连接 / 一个只读事务）。"""
    conn = psycopg.connect(
        dsn,
        connect_timeout=config.CONNECT_TIMEOUT_SECONDS,
        application_name="dle-export-api",
        autocommit=autocommit,
    )
    # 每条批读语句的兜底超时；批很小，正常远低于此值
    with conn.cursor() as cur:
        cur.execute(f"SET statement_timeout = {int(config.STATEMENT_TIMEOUT_MS)}")
    return conn


def error_sqlstate(exc: BaseException) -> str | None:
    return getattr(exc, "sqlstate", None)


def is_recovery_conflict(exc: BaseException) -> bool:
    """备库恢复冲突：主库 VACUUM 清理了备库快照仍需要的行版本。

    典型报错：
      ERROR: canceling statement due to conflict with recovery
      SQLSTATE: 40001 (serialization_failure)
    不同 PG 小版本 / 信号路径下 SQLSTATE 可能一致，消息文本最稳，两者任一命中即认定。
    """
    text = str(exc).lower()
    if "conflict with recovery" in text:
        return True
    return error_sqlstate(exc) == "40001" and "recovery" in text


def is_connection_failure(exc: BaseException) -> bool:
    if is_recovery_conflict(exc):
        return False
    if isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
        return True
    return error_sqlstate(exc) in {
        "08000",  # connection_exception
        "08003",  # connection_does_not_exist
        "08006",  # connection_failure
        "08001",  # sqlclient_unable_to_establish_sqlconnection
        "57P01",  # admin_shutdown
        "57P03",  # cannot_connect_now
    }

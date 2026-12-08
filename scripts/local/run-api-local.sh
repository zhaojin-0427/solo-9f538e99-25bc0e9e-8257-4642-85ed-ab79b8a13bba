#!/usr/bin/env bash
# 在无 Docker 的沙箱里用 venv 直接启动 FastAPI（DSN 指向 scripts/local 拉起的原生主备）。
# 正式交付用 docker compose up -d --build；本脚本仅用于本机实测。
set -euo pipefail

VENV="${VENV:-$HOME/apivenv}"
export PG_PRIMARY_DSN="postgresql://app@127.0.0.1:55432/deployment"
export PG_REPLICA_DSN="postgresql://app@127.0.0.1:55433/deployment"
export EXPORT_DIR="${EXPORT_DIR:-$HOME/pgdemo/exports}"
export DEFAULT_DEADLINE_SECONDS="${DEFAULT_DEADLINE_SECONDS:-120}"
export DEFAULT_BATCH_SIZE="${DEFAULT_BATCH_SIZE:-500}"
export PG_CONNECT_TIMEOUT="${PG_CONNECT_TIMEOUT:-5}"
export PG_STATEMENT_TIMEOUT_MS="${PG_STATEMENT_TIMEOUT_MS:-30000}"

mkdir -p "$EXPORT_DIR"
cd /workspace/backend
exec "$VENV/bin/uvicorn" app.main:app --host 127.0.0.1 --port "${API_PORT:-8000}"

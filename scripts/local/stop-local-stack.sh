#!/usr/bin/env bash
# 停止本地原生主备栈（先备后主）。
set -euo pipefail
PG_BIN="${PG_BIN:-$HOME/pgenv/bin}"
PG_HOME="${PG_HOME:-$HOME/pgdemo}"
"$PG_BIN/pg_ctl" -D "$PG_HOME/replica" stop -m fast -w -t 30 2>/dev/null || true
"$PG_BIN/pg_ctl" -D "$PG_HOME/primary" stop -m fast -w -t 30 2>/dev/null || true
echo "local stack stopped"

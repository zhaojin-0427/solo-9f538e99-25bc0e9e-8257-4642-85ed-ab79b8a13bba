#!/usr/bin/env bash
# 停止演练专用原生主备栈（先备后主）。
set -euo pipefail
PG_BIN="${PG_BIN:-$HOME/pgenv/bin}"
PG_DRILL_HOME="${PG_DRILL_HOME:-$HOME/pgdrill}"
"$PG_BIN/pg_ctl" -D "$PG_DRILL_HOME/replica" stop -m fast -w -t 30 2>/dev/null || true
"$PG_BIN/pg_ctl" -D "$PG_DRILL_HOME/primary" stop -m fast -w -t 30 2>/dev/null || true
echo "drill local stack stopped"

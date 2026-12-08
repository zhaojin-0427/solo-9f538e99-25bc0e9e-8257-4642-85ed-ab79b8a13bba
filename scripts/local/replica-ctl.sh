#!/usr/bin/env bash
# 供 e2e 脚本在“本地原生 PG”运行时下停止/启动备库，验证“未授权不得转主库 / 授权后可转主库”。
# 用法：replica-ctl.sh stop|start
set -euo pipefail

ACTION="${1:?usage: replica-ctl.sh stop|start}"
PG_BIN="${PG_BIN:-$HOME/pgenv/bin}"
REPLICA_DATA="${REPLICA_DATA:-$HOME/pgdemo/replica}"
REPLICA_PORT="${REPLICA_PORT:-55433}"
RUN_DIR="${RUN_DIR:-$HOME/pgdemo/run}"
PG_HOME="${PG_HOME:-$HOME/pgdemo}"

case "$ACTION" in
  stop)
    "$PG_BIN/pg_ctl" -D "$REPLICA_DATA" stop -m fast -w -t 30
    echo "replica stopped"
    ;;
  start)
    "$PG_BIN/pg_ctl" -D "$REPLICA_DATA" -l "$PG_HOME/replica.log" -w -t 60 start \
      -o "-p $REPLICA_PORT -c listen_addresses=127.0.0.1 -c unix_socket_directories=$RUN_DIR \
           -c hot_standby=on -c hot_standby_feedback=off -c max_standby_streaming_delay=2s"
    for i in $(seq 1 30); do
      "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$REPLICA_PORT" -U app >/dev/null 2>&1 && break
      sleep 1
    done
    echo "replica started"
    ;;
  *)
    echo "unknown action: $ACTION" >&2
    exit 2
    ;;
esac

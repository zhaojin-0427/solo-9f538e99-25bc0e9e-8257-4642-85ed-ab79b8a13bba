#!/usr/bin/env bash
# 无 Docker 沙箱中的演练专用原生主备栈：PostgreSQL 16 二进制 + 与 docker-compose.yml
# 完全相同的复制/槽/冲突 GUC，唯一区别是把槽 WAL 上限调到演练小值（默认 16MB），
# 以便在几十秒内复现“超限 -> 检查点失效槽 -> 回收 WAL -> 中断重建”。
#
# 端口/目录可用环境变量覆盖：
#   PG_BIN=$HOME/pgenv/bin  PG_DRILL_HOME=$HOME/pgdrill
#   PRIMARY_PORT=55442 REPLICA_PORT=55443
#   MAX_SLOT_WAL_KEEP_SIZE_MB=16 WAL_KEEP_SIZE_MB=16
set -euo pipefail

PG_BIN="${PG_BIN:-$HOME/pgenv/bin}"
PG_DRILL_HOME="${PG_DRILL_HOME:-$HOME/pgdrill}"
RUN_DIR="${RUN_DIR:-$PG_DRILL_HOME/run}"
PRIMARY_PORT="${PRIMARY_PORT:-55442}"
REPLICA_PORT="${REPLICA_PORT:-55443}"
PRIMARY_DATA="$PG_DRILL_HOME/primary"
REPLICA_DATA="$PG_DRILL_HOME/replica"
SLOT_NAME="${REPLICATION_SLOT_NAME:-replica_slot}"
MAX_SLOT_WAL_KEEP_SIZE_MB="${MAX_SLOT_WAL_KEEP_SIZE_MB:-16}"
WAL_KEEP_SIZE_MB="${WAL_KEEP_SIZE_MB:-16}"
# 演练把检查点节奏调快：否则 PG16 非 immediate 检查点（含 pg_basebackup 触发的）
# 会按 checkpoint_completion_target * checkpoint_timeout 节流到约 270s，
# 与 16MB 的小上限叠加会让重建窗口的新槽出现 unreserved 瞬态。
CHECKPOINT_TIMEOUT="${CHECKPOINT_TIMEOUT:-30s}"
CHECKPOINT_COMPLETION_TARGET="${CHECKPOINT_COMPLETION_TARGET:-0.1}"

mkdir -p "$RUN_DIR" "$PG_DRILL_HOME"

echo "==> [1/5] 初始化演练主库数据目录（如需要）"
if [ ! -s "$PRIMARY_DATA/PG_VERSION" ]; then
  mkdir -p "$PRIMARY_DATA"
  "$PG_BIN/initdb" -D "$PRIMARY_DATA" -U app -A trust --encoding=UTF8 \
    --set=unix_socket_directories="$RUN_DIR" >"$PG_DRILL_HOME/initdb-primary.log" 2>&1
fi

echo "==> [2/5] 启动主库 :$PRIMARY_PORT（max_slot_wal_keep_size=${MAX_SLOT_WAL_KEEP_SIZE_MB}MB）"
if ! "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app -d deployment >/dev/null 2>&1; then
  "$PG_BIN/pg_ctl" -D "$PRIMARY_DATA" -l "$PG_DRILL_HOME/primary.log" -w -t 60 start \
    -o "-p $PRIMARY_PORT \
        -c listen_addresses=127.0.0.1 \
        -c unix_socket_directories=$RUN_DIR \
        -c wal_level=replica \
        -c max_wal_senders=10 \
        -c max_replication_slots=10 \
        -c max_slot_wal_keep_size=$MAX_SLOT_WAL_KEEP_SIZE_MB \
        -c wal_keep_size=$WAL_KEEP_SIZE_MB \
        -c checkpoint_timeout=$CHECKPOINT_TIMEOUT \
        -c checkpoint_completion_target=$CHECKPOINT_COMPLETION_TARGET \
        -c hot_standby=on \
        -c hot_standby_feedback=off \
        -c max_standby_streaming_delay=2s \
        -c log_min_messages=warning"
fi
for _ in $(seq 1 30); do
  "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app -d deployment >/dev/null 2>&1 && break
  sleep 1
done

echo "==> [3/5] 建库 / 复制账号 / 复制槽 / 样例表"
"$PG_BIN/psql" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app -d postgres -v ON_ERROR_STOP=1 <<'SQL'
SELECT 'CREATE DATABASE deployment' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname='deployment')\gexec
SQL
"$PG_BIN/psql" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app -d deployment -v ON_ERROR_STOP=1 <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='replicator') THEN
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'repl-pass';
  END IF;
END \$\$;
SELECT pg_create_physical_replication_slot('$SLOT_NAME', true)
WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='$SLOT_NAME');
CREATE TABLE IF NOT EXISTS deployment_logs (
    id         BIGSERIAL PRIMARY KEY,
    service    VARCHAR(64)  NOT NULL,
    level      VARCHAR(16)  NOT NULL,
    message    TEXT         NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_deployment_logs_created_at ON deployment_logs (created_at);
SQL

echo "==> [4/5] pg_basebackup 初始化演练备库（如需要）"
if [ ! -s "$REPLICA_DATA/PG_VERSION" ]; then
  mkdir -p "$REPLICA_DATA"
  chmod 700 "$REPLICA_DATA"
  PGPASSWORD=repl-pass "$PG_BIN/pg_basebackup" -h 127.0.0.1 -p "$PRIMARY_PORT" \
    -U replicator -D "$REPLICA_DATA" -Fp -Xs -P -R
  chmod 700 "$REPLICA_DATA"
  cat >> "$REPLICA_DATA/postgresql.auto.conf" <<EOF
primary_conninfo = 'host=127.0.0.1 port=$PRIMARY_PORT user=replicator password=repl-pass application_name=dle-replica'
primary_slot_name = '$SLOT_NAME'
EOF
fi

echo "==> [5/5] 启动演练备库 :$REPLICA_PORT"
if ! "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$REPLICA_PORT" -U app -d deployment >/dev/null 2>&1; then
  "$PG_BIN/pg_ctl" -D "$REPLICA_DATA" -l "$PG_DRILL_HOME/replica.log" -w -t 60 start \
    -o "-p $REPLICA_PORT \
        -c listen_addresses=127.0.0.1 \
        -c unix_socket_directories=$RUN_DIR \
        -c hot_standby=on \
        -c hot_standby_feedback=off \
        -c max_standby_streaming_delay=2s"
fi
for _ in $(seq 1 30); do
  "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$REPLICA_PORT" -U app -d deployment >/dev/null 2>&1 && break
  sleep 1
done

echo "==> 拓扑："
"$PG_BIN/psql" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app -d deployment -c \
  "SELECT application_name, state, sync_state FROM pg_stat_replication;"
"$PG_BIN/psql" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app -d deployment -c \
  "SELECT slot_name, active, wal_status, restart_lsn::text FROM pg_replication_slots;"
echo "演练栈就绪：primary 127.0.0.1:$PRIMARY_PORT / replica 127.0.0.1:$REPLICA_PORT（cap=${MAX_SLOT_WAL_KEEP_SIZE_MB}MB）"

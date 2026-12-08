#!/usr/bin/env bash
# 沙箱/无 Docker 环境下的实测备用路径：用免 root 的 PostgreSQL 16 二进制
# （micromamba/conda-forge 安装到 $HOME/pgenv）拉起一主一备物理复制，
# GUC 与 docker-compose.yml 中完全一致。交付的正式启动方式仍是 Docker Compose。
set -euo pipefail

PG_BIN="${PG_BIN:-$HOME/pgenv/bin}"
PG_HOME="${PG_HOME:-$HOME/pgdemo}"
RUN_DIR="${RUN_DIR:-$PG_HOME/run}"
PRIMARY_PORT="${PRIMARY_PORT:-55432}"
REPLICA_PORT="${REPLICA_PORT:-55433}"
PRIMARY_DATA="$PG_HOME/primary"
REPLICA_DATA="$PG_HOME/replica"

mkdir -p "$RUN_DIR"

echo "==> [1/5] 初始化主库数据目录（如需要）"
if [ ! -s "$PRIMARY_DATA/PG_VERSION" ]; then
  mkdir -p "$PRIMARY_DATA"
  "$PG_BIN/initdb" -D "$PRIMARY_DATA" -U app -A trust --encoding=UTF8 \
    --set=unix_socket_directories="$RUN_DIR" >/tmp/dle-initdb-primary.log 2>&1
fi

echo "==> [2/5] 启动主库 :$PRIMARY_PORT（复制/冲突相关 GUC 与 compose 对齐）"
if ! "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app >/dev/null 2>&1; then
  "$PG_BIN/pg_ctl" -D "$PRIMARY_DATA" -l "$PG_HOME/primary.log" -w -t 60 start \
    -o "-p $PRIMARY_PORT \
        -c listen_addresses=127.0.0.1 \
        -c unix_socket_directories=$RUN_DIR \
        -c wal_level=replica \
        -c max_wal_senders=10 \
        -c max_replication_slots=10 \
        -c wal_keep_size=256MB \
        -c hot_standby=on \
        -c hot_standby_feedback=off \
        -c max_standby_streaming_delay=2s"
fi
for i in $(seq 1 30); do
  "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app >/dev/null 2>&1 && break
  sleep 1
done

echo "==> [3/5] 建库 / 复制账号 / 复制槽 / 样例表"
"$PG_BIN/psql" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app -d postgres -v ON_ERROR_STOP=1 <<'SQL'
SELECT 'CREATE DATABASE deployment' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname='deployment')\gexec
SQL
"$PG_BIN/psql" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app -d deployment -v ON_ERROR_STOP=1 <<'SQL'
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='replicator') THEN
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'repl-pass';
  END IF;
END $$;
SELECT pg_create_physical_replication_slot('replica_slot', true)
WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='replica_slot');
CREATE TABLE IF NOT EXISTS deployment_logs (
    id BIGSERIAL PRIMARY KEY,
    service VARCHAR(64) NOT NULL,
    level VARCHAR(16) NOT NULL,
    message TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_deployment_logs_created_at ON deployment_logs(created_at);
SQL

echo "==> [4/5] pg_basebackup 初始化备库（如需要）"
if [ ! -s "$REPLICA_DATA/PG_VERSION" ]; then
  mkdir -p "$REPLICA_DATA"
  chmod 700 "$REPLICA_DATA"
  "$PG_BIN/pg_basebackup" -h 127.0.0.1 -p "$PRIMARY_PORT" -U replicator \
    -D "$REPLICA_DATA" -Fp -Xs -P -R
  chmod 700 "$REPLICA_DATA"
  cat >> "$REPLICA_DATA/postgresql.auto.conf" <<EOF
primary_conninfo = 'host=127.0.0.1 port=$PRIMARY_PORT user=replicator application_name=dle-replica'
primary_slot_name = 'replica_slot'
EOF
fi

echo "==> [5/5] 启动备库 :$REPLICA_PORT（hot standby）"
if ! "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$REPLICA_PORT" -U app >/dev/null 2>&1; then
  "$PG_BIN/pg_ctl" -D "$REPLICA_DATA" -l "$PG_HOME/replica.log" -w -t 60 start \
    -o "-p $REPLICA_PORT \
        -c listen_addresses=127.0.0.1 \
        -c unix_socket_directories=$RUN_DIR \
        -c hot_standby=on \
        -c hot_standby_feedback=off \
        -c max_standby_streaming_delay=2s"
fi
for i in $(seq 1 30); do
  "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$REPLICA_PORT" -U app >/dev/null 2>&1 && break
  sleep 1
done

echo "==> 拓扑："
"$PG_BIN/psql" -h 127.0.0.1 -p "$PRIMARY_PORT" -U app -d deployment -c \
  "SELECT application_name, state, sync_state FROM pg_stat_replication;"
"$PG_BIN/psql" -h 127.0.0.1 -p "$REPLICA_PORT" -U app -d deployment -c \
  "SELECT pg_is_in_recovery() AS replica_in_recovery;"
echo "本地主备栈就绪：primary 127.0.0.1:$PRIMARY_PORT / replica 127.0.0.1:$REPLICA_PORT"

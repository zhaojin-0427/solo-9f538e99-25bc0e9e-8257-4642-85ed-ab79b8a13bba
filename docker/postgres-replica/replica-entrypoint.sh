#!/usr/bin/env bash
# 备库容器入口：空数据目录 -> pg_basebackup 物理克隆主库 -> 启动 PostgreSQL(hot standby)。
set -euo pipefail

PGDATA="${PGDATA:-/var/lib/postgresql/data}"
PRIMARY_HOST="${PRIMARY_HOST:?PRIMARY_HOST is required}"
PRIMARY_PORT="${PRIMARY_PORT:-5432}"
REPLICATOR_USER="${REPLICATOR_USER:-replicator}"
REPLICATOR_PASSWORD="${REPLICATOR_PASSWORD:-}"
SLOT_NAME="${REPLICATION_SLOT:-replica_slot}"

mkdir -p "$PGDATA"
chown -R postgres:postgres "$PGDATA" 2>/dev/null || true

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "[replica] PGDATA empty -> pg_basebackup from ${PRIMARY_HOST}:${PRIMARY_PORT}"
  find "$PGDATA" -mindepth 1 -maxdepth 1 -exec rm -rf {} +

  # -R 会生成 standby.signal 并往 postgresql.auto.conf 写 primary_conninfo；
  # 这里显式写全（含密码与复制槽），保证重启容器后仍自动连主库。
  # 官方 postgres 镜像默认以 root 启动入口再 gosu 到 postgres；
  # 若镜像/运行时已指定 postgres 用户，则直接执行。
  if [ "$(id -u)" = "0" ]; then
    gosu postgres env PGPASSWORD="$REPLICATOR_PASSWORD" \
      pg_basebackup \
        -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" \
        -U "$REPLICATOR_USER" \
        -D "$PGDATA" \
        -Fp -Xs -P -R
    chown -R postgres:postgres "$PGDATA"
  else
    PGPASSWORD="$REPLICATOR_PASSWORD" \
      pg_basebackup \
        -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" \
        -U "$REPLICATOR_USER" \
        -D "$PGDATA" \
        -Fp -Xs -P -R
  fi

  cat >> "$PGDATA/postgresql.auto.conf" <<EOF
# dle-replica recovery settings
primary_conninfo = 'host=${PRIMARY_HOST} port=${PRIMARY_PORT} user=${REPLICATOR_USER} password=${REPLICATOR_PASSWORD} application_name=dle-replica'
primary_slot_name = '${SLOT_NAME}'
EOF
  chown postgres:postgres "$PGDATA/postgresql.auto.conf" 2>/dev/null || true
  echo "[replica] base backup complete"
else
  echo "[replica] PGDATA already initialized -> starting existing standby"
fi

# 交给官方 postgres 镜像入口（处理权限、信号、postgres 启动），透传 compose 的 command 参数。
exec /usr/local/bin/docker-entrypoint.sh "$@"

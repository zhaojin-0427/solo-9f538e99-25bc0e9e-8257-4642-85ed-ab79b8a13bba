#!/usr/bin/env bash
# 复制槽恢复演练的运行时适配层。
#
# 同一份恢复/演练逻辑支持两种运行时：
#   RUNTIME=compose（默认，交付路径）：通过 `docker compose` + 容器内 psql 操作
#       dle-primary / dle-replica，数据在命名卷 pg-primary-data / pg-replica-data；
#   RUNTIME=local（无 Docker 沙箱实测路径）：用免 root 的 PostgreSQL 16 二进制
#       （$PG_BIN，默认 ~/pgenv/bin）操作 $PG_DRILL_HOME 下的原生主备。
#
# 所有函数只做“执行 + 输出”，裁决/编排由调用脚本完成；psql 失败时返回非零，
# 由调用方决定是“待核实保留原卷”还是重试。

# 仓库根目录（scripts/recovery/ 的上两级）
DLE_REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

RUNTIME="${RUNTIME:-compose}"
SLOT_NAME="${SLOT_NAME:-replica_slot}"

# ---- Compose 运行时参数（可被环境覆盖）----
PRIMARY_SERVICE="${PRIMARY_SERVICE:-postgres-primary}"
REPLICA_SERVICE="${REPLICA_SERVICE:-postgres-replica}"
PRIMARY_CONTAINER="${PRIMARY_CONTAINER:-dle-primary}"
REPLICA_CONTAINER="${REPLICA_CONTAINER:-dle-replica}"
COMPOSE_PG_USER="${POSTGRES_USER:-app}"
COMPOSE_PG_DB="${POSTGRES_DB:-deployment}"
PRIMARY_PGDATA_IN_CONTAINER="${PRIMARY_PGDATA_IN_CONTAINER:-/var/lib/postgresql/data}"
REPLICA_PGDATA_IN_CONTAINER="${REPLICA_PGDATA_IN_CONTAINER:-/var/lib/postgresql/data}"

# ---- 原生 PG 运行时参数（默认指向演练专用栈 ~/pgdrill，端口 55442/55443）----
PG_BIN="${PG_BIN:-$HOME/pgenv/bin}"
PG_DRILL_HOME="${PG_DRILL_HOME:-$HOME/pgdrill}"
PRIMARY_HOST="${PRIMARY_HOST:-127.0.0.1}"
PRIMARY_PORT="${PRIMARY_PORT:-55442}"
REPLICA_PORT="${REPLICA_PORT:-55443}"
PRIMARY_USER="${PRIMARY_USER:-app}"
PRIMARY_DB="${PRIMARY_DB:-deployment}"
REPLICATOR_USER="${REPLICATOR_USER:-replicator}"
REPLICATOR_PASSWORD="${REPLICATOR_PASSWORD:-repl-pass}"
PRIMARY_DATA="${PRIMARY_DATA:-$PG_DRILL_HOME/primary}"
REPLICA_DATA="${REPLICA_DATA:-$PG_DRILL_HOME/replica}"
RUN_DIR="${RUN_DIR:-$PG_DRILL_HOME/run}"
REPLICA_APP_NAME="${REPLICA_APP_NAME:-dle-replica}"

dle_log() { printf '[dle-recovery] %s\n' "$*" >&2; }
dle_die() { printf '[dle-recovery][FATAL] %s\n' "$*" >&2; exit 2; }

dle_validate_slot_name() {
  case "$1" in
    *[!A-Za-z0-9_]* | "") dle_die "非法复制槽名: $1（只允许字母数字下划线）" ;;
  esac
}

# compose 包装：固定 -f 仓库内 compose 文件，保证从任意 CWD 调用都命中同一项目
dle_compose() {
  docker compose -f "$DLE_REPO_ROOT/docker-compose.yml" \
    --project-directory "$DLE_REPO_ROOT" "$@"
}

# ---------- psql 执行 ----------

# 主库标量查询：rt_psql_primary_scalar "SELECT ..."
rt_psql_primary_scalar() {
  local sql="$1"
  if [ "$RUNTIME" = "local" ]; then
    PGPASSWORD="${PRIMARY_PASSWORD:-}" "$PG_BIN/psql" \
      -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" -U "$PRIMARY_USER" -d "$PRIMARY_DB" \
      -v ON_ERROR_STOP=1 -tAc "$sql"
  else
    dle_compose exec -T "$PRIMARY_SERVICE" \
      psql -v ON_ERROR_STOP=1 -U "$COMPOSE_PG_USER" -d "$COMPOSE_PG_DB" -tAc "$sql"
  fi
}

# 主库多行查询（| 分隔）：rt_psql_primary_row "SELECT a,b ..."
rt_psql_primary_row() {
  local sql="$1"
  if [ "$RUNTIME" = "local" ]; then
    PGPASSWORD="${PRIMARY_PASSWORD:-}" "$PG_BIN/psql" \
      -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" -U "$PRIMARY_USER" -d "$PRIMARY_DB" \
      -v ON_ERROR_STOP=1 -tAF'|' -c "$sql"
  else
    dle_compose exec -T "$PRIMARY_SERVICE" \
      psql -v ON_ERROR_STOP=1 -U "$COMPOSE_PG_USER" -d "$COMPOSE_PG_DB" -tAF'|' -c "$sql"
  fi
}

# 备库标量查询
rt_psql_replica_scalar() {
  local sql="$1"
  if [ "$RUNTIME" = "local" ]; then
    PGPASSWORD="${REPLICA_PASSWORD:-}" "$PG_BIN/psql" \
      -h "$PRIMARY_HOST" -p "$REPLICA_PORT" -U "$PRIMARY_USER" -d "$PRIMARY_DB" \
      -v ON_ERROR_STOP=1 -tAc "$sql"
  else
    dle_compose exec -T "$REPLICA_SERVICE" \
      psql -v ON_ERROR_STOP=1 -U "$COMPOSE_PG_USER" -d "$COMPOSE_PG_DB" -tAc "$sql"
  fi
}

rt_psql_replica_row() {
  local sql="$1"
  if [ "$RUNTIME" = "local" ]; then
    PGPASSWORD="${REPLICA_PASSWORD:-}" "$PG_BIN/psql" \
      -h "$PRIMARY_HOST" -p "$REPLICA_PORT" -U "$PRIMARY_USER" -d "$PRIMARY_DB" \
      -v ON_ERROR_STOP=1 -tAF'|' -c "$sql"
  else
    dle_compose exec -T "$REPLICA_SERVICE" \
      psql -v ON_ERROR_STOP=1 -U "$COMPOSE_PG_USER" -d "$COMPOSE_PG_DB" -tAF'|' -c "$sql"
  fi
}

rt_primary_current_lsn() { rt_psql_primary_scalar "SELECT pg_current_wal_lsn()::text"; }

# 目标槽一行：active|restart_lsn|wal_status|cap_mb|primary_lsn；槽不存在时输出空串
# 注意：boolean 列不要 ::text（text 转换输出 true/false），裸布尔在 psql 文本模式为 t/f
rt_slot_row() {
  local slot="$1"
  dle_validate_slot_name "$slot"
  rt_psql_primary_row "
    SELECT active,
           coalesce(restart_lsn::text, ''),
           coalesce(wal_status, ''),
           coalesce(current_setting('max_slot_wal_keep_size'), ''),
           pg_current_wal_lsn()::text
    FROM pg_replication_slots WHERE slot_name = '$slot';"
}

# 纯 bash 裁决：输入 wal_status（PG16 信号），输出 verdict
rt_classify_wal_status() {
  local wal_status="$1"
  case "$wal_status" in
    lost) echo "rebuild_required" ;;
    reserved | extended | unreserved) echo "resume_existing_volume" ;;
    "") echo "resume_existing_volume" ;;   # 槽行存在但无 wal_status（极旧/特殊构建）
    *) echo "unknown" ;;
  esac
}

# ---------- 备库进程 / 卷控制 ----------

rt_replica_is_ready() {
  if [ "$RUNTIME" = "local" ]; then
    "$PG_BIN/pg_isready" -h "$PRIMARY_HOST" -p "$REPLICA_PORT" -U "$PRIMARY_USER" -d "$PRIMARY_DB" >/dev/null 2>&1
  else
    dle_compose exec -T "$REPLICA_SERVICE" \
      pg_isready -U "$COMPOSE_PG_USER" -d "$COMPOSE_PG_DB" >/dev/null 2>&1
  fi
}

rt_replica_stop() {
  dle_log "停止备库（$RUNTIME）"
  if [ "$RUNTIME" = "local" ]; then
    "$PG_BIN/pg_ctl" -D "$REPLICA_DATA" stop -m fast -w -t 60 >/dev/null 2>&1 || true
  else
    dle_compose stop "$REPLICA_SERVICE" >/dev/null
  fi
}

rt_replica_start_existing() {
  # 已在运行（例如命令重跑）则直接返回成功，避免 pg_ctl 对同一 PGDATA 重复启动报错
  if rt_replica_is_ready; then
    dle_log "备库已在运行且可连，复用现有 PGDATA 原卷"
    return 0
  fi
  dle_log "启动备库并复用现有 PGDATA 原卷（$RUNTIME）"
  if [ "$RUNTIME" = "local" ]; then
    mkdir -p "$RUN_DIR"
    "$PG_BIN/pg_ctl" -D "$REPLICA_DATA" -l "$PG_DRILL_HOME/replica.log" -w -t 90 start \
      -o "-p $REPLICA_PORT -c listen_addresses=127.0.0.1 -c unix_socket_directories=$RUN_DIR \
           -c hot_standby=on -c hot_standby_feedback=off -c max_standby_streaming_delay=2s"
  else
    # 容器入口发现 PGDATA/PG_VERSION 已存在 -> 直接启动既有备库，不做 basebackup
    dle_compose start "$REPLICA_SERVICE" >/dev/null
  fi
}

# 强杀重建 workload（模拟“重建中途被强停”）：compose 杀容器；local 杀 pg_basebackup
rt_rebuild_force_kill() {
  dle_log "强杀重建进程/容器（$RUNTIME）"
  if [ "$RUNTIME" = "local" ]; then
    pkill -9 -f "pg_basebackup.*$REPLICA_DATA" 2>/dev/null || true
    sleep 1
    pkill -9 -f "pg_basebackup" 2>/dev/null || true
  else
    docker kill "$REPLICA_CONTAINER" >/dev/null 2>&1 || true
  fi
}

# 重建进行中是否能观测到 pg_basebackup（用于选择强杀时机）
rt_rebuild_in_progress() {
  if [ "$RUNTIME" = "local" ]; then
    pgrep -f "pg_basebackup.*$REPLICA_DATA" >/dev/null 2>&1
  else
    docker top "$REPLICA_CONTAINER" 2>/dev/null | grep -q "pg_basebackup"
  fi
}

rt_replica_pgdata_path() {
  if [ "$RUNTIME" = "local" ]; then echo "$REPLICA_DATA"; else echo "$REPLICA_PGDATA_IN_CONTAINER"; fi
}

rt_replica_touch_sentinel() {
  local path
  path="$(rt_replica_pgdata_path)/.dle-volume-sentinel"
  if [ "$RUNTIME" = "local" ]; then
    touch "$path"
  else
    dle_compose exec -T "$REPLICA_SERVICE" touch "$path"
  fi
}

rt_replica_sentinel_exists() {
  local path
  path="$(rt_replica_pgdata_path)/.dle-volume-sentinel"
  if [ "$RUNTIME" = "local" ]; then
    [ -f "$path" ]
  else
    dle_compose exec -T "$REPLICA_SERVICE" test -f "$path" >/dev/null 2>&1
  fi
}

# 清空备库 PGDATA（仅在已确认 rebuild_required 或存在未完成重建标记时调用）
rt_replica_wipe_pgdata() {
  dle_log "清空备库 PGDATA 以做全新基础备份（$RUNTIME）"
  if [ "$RUNTIME" = "local" ]; then
    find "$REPLICA_DATA" -mindepth 1 -delete 2>/dev/null || {
      rm -rf "$REPLICA_DATA"/* "$REPLICA_DATA"/.[!.]* 2>/dev/null || true
    }
  else
    # 一次性 helper 容器复用同一个命名卷；覆盖镜像 ENTRYPOINT 为 bash 执行删除
    dle_compose run --rm --no-deps --entrypoint bash "$REPLICA_SERVICE" \
      -c "find '$REPLICA_PGDATA_IN_CONTAINER' -mindepth 1 -delete"
  fi
}

# 幂等重建同名物理槽：若存在且非 active 则删除后以 immediately_reserve 重建；
# active（仍有在流备库）时拒绝删除，避免误拆正在用的槽。
rt_ensure_fresh_slot() {
  local slot="$1"
  dle_validate_slot_name "$slot"
  dle_log "幂等确保复制槽 $slot 为全新有效槽"
  rt_psql_primary_scalar "
    DO \$\$
    BEGIN
      IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$slot' AND active) THEN
        RAISE EXCEPTION 'slot % is active; refusing to drop', '$slot';
      END IF;
      IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$slot') THEN
        PERFORM pg_drop_replication_slot('$slot');
      END IF;
      PERFORM pg_create_physical_replication_slot('$slot', true);
    END \$\$;" >/dev/null
}

# 全新基础备份并启动备库（重建路径）
rt_rebuild_basebackup_and_start() {
  local slot="$1"
  dle_validate_slot_name "$slot"
  if [ "$RUNTIME" = "local" ]; then
    mkdir -p "$REPLICA_DATA" "$RUN_DIR"
    chmod 700 "$REPLICA_DATA"
    dle_log "pg_basebackup -> $REPLICA_DATA"
    PGPASSWORD="$REPLICATOR_PASSWORD" "$PG_BIN/pg_basebackup" \
      -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" -U "$REPLICATOR_USER" \
      -D "$REPLICA_DATA" -Fp -Xs -P -R
    chmod 700 "$REPLICA_DATA"
    cat >> "$REPLICA_DATA/postgresql.auto.conf" <<EOF
# dle-recovery rebuild settings
primary_conninfo = 'host=${PRIMARY_HOST} port=${PRIMARY_PORT} user=${REPLICATOR_USER} password=${REPLICATOR_PASSWORD} application_name=${REPLICA_APP_NAME}'
primary_slot_name = '${slot}'
EOF
    dle_log "启动重建后的备库 :$REPLICA_PORT"
    "$PG_BIN/pg_ctl" -D "$REPLICA_DATA" -l "$PG_DRILL_HOME/replica.log" -w -t 90 start \
      -o "-p $REPLICA_PORT -c listen_addresses=127.0.0.1 -c unix_socket_directories=$RUN_DIR \
           -c hot_standby=on -c hot_standby_feedback=off -c max_standby_streaming_delay=2s"
  else
    # 交付路径：备库镜像入口发现 PGDATA 为空 -> 自动 pg_basebackup -R 并写槽配置 -> 启动
    dle_log "docker compose up -d $REPLICA_SERVICE（容器入口执行 pg_basebackup）"
    dle_compose up -d "$REPLICA_SERVICE"
  fi
}

# 等待备库就绪（可连）
rt_wait_replica_ready() {
  local timeout="${1:-120}"
  local deadline=$((SECONDS + timeout))
  while [ "$SECONDS" -lt "$deadline" ]; do
    if rt_replica_is_ready; then return 0; fi
    sleep 1
  done
  return 1
}

# 等待备库回放 LSN 追平起始 LSN：成功返回 0。输出最终 diff 到 stdout。
rt_wait_replay_gate() {
  local start_lsn="$1" timeout="${2:-180}"
  local deadline=$((SECONDS + timeout)) row inrec replay diff
  while [ "$SECONDS" -lt "$deadline" ]; do
    row="$(rt_psql_replica_row \
      "SELECT pg_is_in_recovery(), coalesce(pg_last_wal_replay_lsn()::text,''),
              pg_wal_lsn_diff('$start_lsn'::pg_lsn, pg_last_wal_replay_lsn())::text;")" || {
      sleep 1; continue;
    }
    IFS='|' read -r inrec replay diff <<<"$row"
    if { [ "$inrec" = "t" ] || [ "$inrec" = "true" ]; } && [ -n "$diff" ] && [ "$diff" -le 0 ] 2>/dev/null; then
      printf '%s\n' "$row"
      return 0
    fi
    sleep 1
  done
  printf '%s\n' "$row（超时未追平）" >&2
  return 1
}

# 等待主库看到备库 application_name 为 streaming 且目标槽 active
rt_wait_slot_streaming() {
  local slot="$1" timeout="${2:-120}"
  local deadline=$((SECONDS + timeout)) state active
  while [ "$SECONDS" -lt "$deadline" ]; do
    state="$(rt_psql_primary_scalar \
      "SELECT state FROM pg_stat_replication WHERE application_name='$REPLICA_APP_NAME' LIMIT 1;" 2>/dev/null || true)"
    active="$(rt_psql_primary_scalar \
      "SELECT active FROM pg_replication_slots WHERE slot_name='$slot';" 2>/dev/null || true)"
    if [ "$state" = "streaming" ] && [ "$active" = "t" ]; then
      return 0
    fi
    sleep 1
  done
  dle_log "等待 streaming 超时：state=${state:-<none>} slot_active=${active:-<none>}"
  return 1
}

# 主库 pg_wal 中的段文件名（排序）
rt_primary_wal_segments() {
  if [ "$RUNTIME" = "local" ]; then
    ls -1 "$PRIMARY_DATA/pg_wal" 2>/dev/null | grep -E '^[0-9A-F]{24}$' | sort
  else
    dle_compose exec -T "$PRIMARY_SERVICE" bash -c \
      "ls -1 '$PRIMARY_PGDATA_IN_CONTAINER/pg_wal' | grep -E '^[0-9A-F]{24}\$' | sort"
  fi
}

# 轮询一个条件命令直到成功或超时：rt_wait_for 30 cmd args...
rt_wait_for() {
  local timeout="$1"; shift
  local deadline=$((SECONDS + timeout))
  while [ "$SECONDS" -lt "$deadline" ]; do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  return 1
}

#!/usr/bin/env bash
# 值班员恢复命令：确认复制槽状态 -> 短停可续传则用原卷追赶；
# 确认 WAL 已回收且原槽失效（或槽缺失）后，重建备库。
#
# 设计保证（对应需求）：
#   * 查不到主库/槽状态 -> 打印“待核实”并以 42 退出，【绝不】停止/清空备库原卷；
#   * 仅在裁决 rebuild_required（wal_status=lost / PG17 invalidated / 槽缺失）、
#     显式 --force、或检测到上次重建未完成标记时才执行破坏性重建；
#   * 重建步骤（停备 -> 幂等重建槽 -> 清空 PGDATA -> pg_basebackup -> 启动 ->
#     回放 LSN 闸门 -> 确认 streaming）每一步都可安全重复；
#   * 重建中途被强停（SIGKILL 命令或备库/备份进程）后，重跑【同一命令】：
#     状态标记停留在未完成阶段，本次会重新清空并完整重做，直到 REBUILD_READY；
#   * 只有备库回放 LSN 追平“本轮恢复开始时记录的主库 LSN”后才报告 READY。
#
# 用法：
#   scripts/recovery/rebuild-replica.sh [--runtime compose|local] [--slot NAME]
#                                       [--state-dir DIR] [--force]
#
# 退出码：0 恢复就绪（原卷续传或重建完成）；42 状态待核实（保留原卷）；1 重建失败/超时；2 参数错误
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib-runtime.sh
source "$SCRIPT_DIR/lib-runtime.sh"

FORCE=0
STATE_DIR="${STATE_DIR:-$DLE_REPO_ROOT/.recovery-state}"

while [ $# -gt 0 ]; do
  case "$1" in
    --runtime) RUNTIME="$2"; shift 2 ;;
    --slot) SLOT_NAME="$2"; shift 2 ;;
    --state-dir) STATE_DIR="$2"; shift 2 ;;
    --force) FORCE=1; shift ;;
    -h|--help) sed -n '2,22p' "$0"; exit 0 ;;
    *) dle_die "未知参数: $1" ;;
  esac
done
export RUNTIME SLOT_NAME STATE_DIR

dle_validate_slot_name "$SLOT_NAME"
mkdir -p "$STATE_DIR"
MARKER="$STATE_DIR/rebuild-${SLOT_NAME}.marker"

marker_read() { [ -f "$MARKER" ] && grep -E "^$1=" "$MARKER" | tail -1 | cut -d= -f2- || true; }
marker_write() {
  local phase="$1" start_lsn="${2:-}" extra="${3:-}"
  local attempts
  attempts="$(marker_read attempts)"; attempts=$(( ${attempts:-0} + 0 ))
  {
    echo "phase=$phase"
    echo "slot=$SLOT_NAME"
    echo "runtime=$RUNTIME"
    echo "attempts=$attempts"
    echo "round_start_lsn=$start_lsn"
    echo "updated_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    [ -n "$extra" ] && echo "$extra"
  } > "$MARKER.tmp"
  mv "$MARKER.tmp" "$MARKER"
}

PREV_PHASE="$(marker_read phase)"
INTERRUPTED_RERUN=0
if [ -n "$PREV_PHASE" ] && [ "$PREV_PHASE" != "done" ]; then
  INTERRUPTED_RERUN=1
  dle_log "检测到上次重建未完成标记（phase=$PREV_PHASE）-> 本次为重跑，将安全重做重建"
fi

# ---------- 0. 槽状态预检（只读；查不到 -> 待核实 + 保留原卷）----------
dle_log "查询主库复制槽 '$SLOT_NAME' 状态（runtime=$RUNTIME）"
if ! row="$(rt_slot_row "$SLOT_NAME" 2>"$STATE_DIR/slot-query.err")"; then
  err="$(tail -3 "$STATE_DIR/slot-query.err" | tr '\n' ' ')"
  echo "【待核实】无法查询主库复制槽状态：${err:-连接失败}" >&2
  echo "  按安全策略保留备库原卷，不执行任何重建/清空操作。" >&2
  echo "  请确认主库与网络后重跑本命令；若上次重建中断，标记保留在 $MARKER。" >&2
  exit 42
fi

SLOT_EXISTS=1
if [ -z "$row" ]; then
  SLOT_EXISTS=0
  verdict="rebuild_required"
  wal_status="<missing>"
  active="?"; restart=""; cap="?"; primary_lsn="?"
  dle_log "槽行不存在 -> 裁决 rebuild_required"
else
  IFS='|' read -r active restart wal_status cap primary_lsn <<<"$row"
  verdict="$(rt_classify_wal_status "$wal_status")"
  dle_log "槽状态 active=$active restart_lsn=${restart:-<null>} wal_status=${wal_status:-<null>} cap_raw=${cap:-?} verdict=$verdict"
fi

# ---------- 1. 无需重建：原槽有效 -> 原卷启动 + LSN 闸门追赶 ----------
if [ "$FORCE" -ne 1 ] && [ "$INTERRUPTED_RERUN" -eq 0 ] && [ "$verdict" = "resume_existing_volume" ]; then
  START_LSN="$(rt_primary_current_lsn)"
  dle_log "原槽仍有效：使用现有 PGDATA 原卷启动备库，恢复轮次起始 LSN=$START_LSN"
  rt_replica_start_existing
  rt_wait_replica_ready 120 || dle_die "备库启动后 120s 内未就绪（见备库日志）"
  gate_row="$(rt_wait_replay_gate "$START_LSN" 240)" || dle_die "备库回放未追平起始 LSN=$START_LSN"
  rt_wait_slot_streaming "$SLOT_NAME" 120 || dle_die "备库未在主库呈现 streaming / 槽未 active"
  replay_lsn="$(rt_psql_replica_scalar "SELECT pg_last_wal_replay_lsn()::text")"
  cat <<EOF
[RECOVERY_RESUME_READY] 短停续传完成（原卷复用，未重建）
  slot              : $SLOT_NAME (wal_status=${wal_status:-<null>}, active=$active)
  round_start_lsn   : $START_LSN
  replica_replay_lsn: $replay_lsn
  gate              : $gate_row
EOF
  exit 0
fi

if [ "$verdict" = "unknown" ] && [ "$FORCE" -ne 1 ] && [ "$INTERRUPTED_RERUN" -eq 0 ]; then
  echo "【待核实】槽状态为未识别/不可裁决（wal_status=${wal_status:-<null>}）。" >&2
  echo "  保留备库原卷；请人工核对 pg_replication_slots 后重跑，或确认后加 --force。" >&2
  exit 42
fi

# ---------- 2. 重建路径（确认失效 / 槽缺失 / 强制 / 中断重跑）----------
if [ "$SLOT_EXISTS" -eq 0 ]; then
  dle_log "重建原因：原槽缺失"
elif [ "$verdict" = "rebuild_required" ]; then
  dle_log "重建原因：原槽已失效（wal_status=${wal_status}，cap=${cap:-?}MB，检查点已回收 WAL）"
elif [ "$FORCE" -eq 1 ]; then
  dle_log "重建原因：显式 --force"
else
  dle_log "重建原因：检测到中断的重建标记，重跑同一命令继续恢复"
fi

START_LSN="$(rt_primary_current_lsn)"
marker_write "rebuild_started" "$START_LSN" "note=recovery-command-invocation"
dle_log "本轮恢复起始主库 LSN=$START_LSN（就绪闸门水位）"

# 2.1 停备库（已停/被强杀均幂等）
marker_write "replica_stopped" "$START_LSN"
rt_replica_stop

# 2.2 幂等重建同名槽（失效槽可直接 drop；active 槽会拒绝，防止误拆在线备库）
marker_write "slot_refreshed" "$START_LSN"
rt_ensure_fresh_slot "$SLOT_NAME"

# 2.3 清空旧 PGDATA（中断残留的半成品备份也在此被清除）
marker_write "pgdata_wiped" "$START_LSN"
rt_replica_wipe_pgdata

# 2.4 全新基础备份 + 启动（最耗时、最可能被强停的一步）
marker_write "basebackup" "$START_LSN"
rt_rebuild_basebackup_and_start "$SLOT_NAME"

# 2.5 等待备库可连
marker_write "replica_starting" "$START_LSN"
rt_wait_replica_ready 120 || {
  marker_write "failed_replica_not_ready" "$START_LSN"
  dle_die "重建后备库 120s 内未就绪；可重跑同一命令恢复（标记已保留）"
}

# 2.6 就绪闸门：回放必须追平本轮起始 LSN
marker_write "replay_gate" "$START_LSN"
if ! gate_row="$(rt_wait_replay_gate "$START_LSN" 240)"; then
  marker_write "failed_replay_gate" "$START_LSN"
  dle_die "备库回放未追平本轮起始 LSN=$START_LSN；可重跑同一命令恢复"
fi

# 2.7 确认复制链路与槽
if ! rt_wait_slot_streaming "$SLOT_NAME" 120; then
  marker_write "failed_streaming" "$START_LSN"
  dle_die "备库未恢复 streaming / 槽未 active；可重跑同一命令恢复"
fi

replay_lsn="$(rt_psql_replica_scalar "SELECT pg_last_wal_replay_lsn()::text")"
primary_now="$(rt_primary_current_lsn)"
marker_write "done" "$START_LSN" "replica_replay_lsn=$replay_lsn
primary_current_lsn=$primary_now"

cat <<EOF
[REBUILD_READY] 备库重建完成并达到本轮恢复水位
  runtime           : $RUNTIME
  slot              : $SLOT_NAME（已重建为全新有效槽）
  round_start_lsn   : $START_LSN
  replica_replay_lsn: $replay_lsn
  primary_current   : $primary_now
  gate(row)         : $gate_row
  marker            : $MARKER (phase=done)
  重建窗口内主库写入的部署日志可在备库查询核对。
EOF
exit 0

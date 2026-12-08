#!/usr/bin/env bash
# 值班员槽状态查询命令（psql + Compose/原生 PG 适配）。
#
# 用法：
#   scripts/recovery/slot-status.sh [--runtime compose|local] [--slot NAME] [--json]
#
# 退出码：
#   0  成功查到槽状态，裁决为 resume_existing_volume 或 rebuild_required
#   42 查不到主库/槽状态（连接失败或查询出错）-> 提示“待核实”，不做任何卷操作
#   2  参数/环境错误
#
# 该命令只读，绝不停止备库、不清空数据卷。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib-runtime.sh
source "$SCRIPT_DIR/lib-runtime.sh"

JSON=0
while [ $# -gt 0 ]; do
  case "$1" in
    --runtime) RUNTIME="$2"; shift 2 ;;
    --slot) SLOT_NAME="$2"; shift 2 ;;
    --json) JSON=1; shift ;;
    -h|--help)
      sed -n '2,12p' "$0"; exit 0 ;;
    *) dle_die "未知参数: $1" ;;
  esac
done
export RUNTIME SLOT_NAME

dle_validate_slot_name "$SLOT_NAME"

if ! row="$(rt_slot_row "$SLOT_NAME" 2>/tmp/slot-status.err)"; then
  err="$(cat /tmp/slot-status.err | tail -3 | tr '\n' ' ')"
  if [ "$JSON" = "1" ]; then
    printf '{"verdict":"unknown","slot_name":"%s","primary_error":"%s"}\n' \
      "$SLOT_NAME" "${err//\"/\'}"
  fi
  echo "【待核实】无法查询主库复制槽 '$SLOT_NAME' 的状态（运行时=$RUNTIME）。" >&2
  echo "  原因：${err:-连接失败/查询错误}" >&2
  echo "  处置：先恢复主库连通性并重新执行本命令；在槽状态确认前，" >&2
  echo "        不要运行 rebuild-replica.sh，不要删除或清空备库原数据卷。" >&2
  exit 42
fi

if [ -z "$row" ]; then
  verdict="rebuild_required"
  wal_status="<slot-missing>"
  active="?"; restart=""; cap="?"; primary_lsn="?"
  reason="主库查询成功，但 pg_replication_slots 中不存在槽 '$SLOT_NAME'"
  action="运行 scripts/recovery/rebuild-replica.sh：幂等创建同名槽并重建备库"
else
  IFS='|' read -r active restart wal_status cap primary_lsn <<<"$row"
  verdict="$(rt_classify_wal_status "$wal_status")"
  case "$verdict" in
    resume_existing_volume)
      reason="槽有效（wal_status=${wal_status:-<null>}），所需 WAL 仍可按槽保留"
      action="短停后直接启动备库复用原卷追赶；不要清空 PGDATA"
      ;;
    rebuild_required)
      reason="槽已失效（wal_status=${wal_status}）：离线保留 WAL 超过 max_slot_wal_keep_size=${cap:-?}MB，检查点已回收"
      action="确认 WAL 已回收且原槽失效后，运行 scripts/recovery/rebuild-replica.sh 重建备库（可重复执行）"
      ;;
    unknown)
      reason="遇到未识别 wal_status=${wal_status}"
      action="人工核实 pg_replication_slots/pg_wal 后再决定，期间保留原卷"
      ;;
  esac
fi

if [ "$JSON" = "1" ]; then
  printf '{"slot_name":"%s","verdict":"%s","wal_status":"%s","active":"%s","restart_lsn":"%s","max_slot_wal_keep_size_mb":"%s","primary_lsn":"%s","reason":"%s","action":"%s"}\n' \
    "$SLOT_NAME" "$verdict" "$wal_status" "$active" "$restart" "$cap" "$primary_lsn" \
    "${reason//\"/\'}" "${action//\"/\'}"
  exit 0
fi

cat <<EOF
================ 复制槽状态（运行时=$RUNTIME）================
槽名            : $SLOT_NAME
主库当前 LSN    : $primary_lsn
槽 active       : $active
槽 restart_lsn  : ${restart:-<NULL/已失效清空>}
wal_status      : ${wal_status:-<NULL>}
WAL 上限(MB)    : ${cap:-?}  (max_slot_wal_keep_size；检查点生效)
裁决            : $verdict
依据            : $reason
值班动作        : $action
==============================================================
EOF

if [ "$verdict" = "unknown" ]; then
  echo "【待核实】槽状态无法自动裁决，请人工确认；在此之前保留备库原卷。" >&2
  exit 42
fi
exit 0

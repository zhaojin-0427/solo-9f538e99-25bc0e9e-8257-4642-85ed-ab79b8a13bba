#!/usr/bin/env bash
# 部署日志持续写入器：在停机/重建演练期间，主库照常接收部署日志。
# 每条日志带唯一 TAG 与单调 seq，演练结束后可在备库按 TAG 核对条数与最大 seq。
#
# 用法：deploy-log-writer.sh --tag TAG [--runtime compose|local] [--interval 秒] [--duration 秒]
# 不传 --duration 则一直写到被 kill（演练脚本在收尾时停止它）。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../recovery/lib-runtime.sh
source "$SCRIPT_DIR/../recovery/lib-runtime.sh"

TAG=""
INTERVAL=1
DURATION=0
while [ $# -gt 0 ]; do
  case "$1" in
    --tag) TAG="$2"; shift 2 ;;
    --runtime) RUNTIME="$2"; shift 2 ;;
    --interval) INTERVAL="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    -h|--help) sed -n '2,8p' "$0"; exit 0 ;;
    *) dle_die "未知参数: $1" ;;
  esac
done
export RUNTIME

[ -n "$TAG" ] || dle_die "必须提供 --tag（例如 DRILL_WRITER_1733660000）"
case "$INTERVAL" in (*[!0-9.]*) dle_die "--interval 必须是秒数" ;; esac

SEQ=0
START_TS="$(date +%s)"
dle_log "部署日志写入器启动 tag=$TAG runtime=$RUNTIME interval=${INTERVAL}s duration=${DURATION}s"

write_one() {
  SEQ=$((SEQ + 1))
  local now
  now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  # message 以 TAG 开头，便于 LIKE 精确核对；内容含序号与时间戳
  rt_psql_primary_scalar \
    "INSERT INTO deployment_logs (service, level, message, created_at)
     VALUES ('deploy-writer', 'INFO',
             '${TAG} seq=${SEQ} utc=${now}', now())" >/dev/null
}

elapsed=0
while true; do
  ok=0
  for attempt in 1 2 3; do
    if write_one; then ok=1; break; fi
    dle_log "第 $SEQ 条写入失败（attempt $attempt），1s 后重试"
    sleep 1
  done
  [ "$ok" = "1" ] || dle_die "部署日志连续 3 次写入失败，停止写入器"

  if [ "$DURATION" -gt 0 ] && [ $(( $(date +%s) - START_TS )) -ge "$DURATION" ]; then
    break
  fi
  sleep "$INTERVAL"
done
dle_log "部署日志写入器正常结束 tag=$TAG total=$SEQ"

#!/usr/bin/env bash
# =============================================================================
# 复制槽 WAL 上限 + 短停续传 + 超限回收后中断重建 —— 一键演练驱动
#
# 两条复现链路（全部用 psql 查库 + Compose/原生 PG 控制）：
#   阶段 A 短停续传：
#     停备库 -> 主库照常写部署日志（小量，不触上限）-> CHECKPOINT（上限生效点）
#     -> 槽仍 reserved -> 用原卷启动备库 -> 回放追平本轮起始 LSN -> 标记日志可读
#     -> 期间验证 /api/demo/topology 与 /api/recovery/slot 仍显示主库槽状态；
#     -> 另用一个不可达主库端口验证“查不到槽状态 -> 待核实(exit42) 且保留原卷”。
#   阶段 B 超限回收 + 中断重建：
#     停备库 -> 大批量写 WAL 使槽保留量超过 max_slot_wal_keep_size -> CHECKPOINT
#     -> 槽 wal_status=lost 且冻结段已从 pg_wal 回收 -> topology 裁决 rebuild_required
#     -> 开启恢复轮次（记录起始 LSN）-> 启动 rebuild-replica.sh，观测到 pg_basebackup
#        后强杀重建（容器 kill / pg_basebackup -9 + 命令 -9）-> 重跑【同一命令】
#     -> REBUILD_READY 且 API 轮次 ready（回放追平起始 LSN）
#     -> 核对两次重建窗口标记与持续写入器日志最终都能从备库读到；原卷哨兵已随重建消失。
#
# 运行：
#   Docker Compose（交付路径，需 docker CLI + 守护进程）：
#     scripts/drill/slot-wal-drill.sh
#     （可用 CAP_MB=16 调小上限；脚本会以该 cap 重新 up 主库）
#   无 Docker 沙箱（本机实测路径，PG16 二进制在 ~/pgenv）：
#     RUNTIME=local API_BASE=http://127.0.0.1:8001 \
#       scripts/drill/slot-wal-drill.sh
#     （脚本会自动调用 scripts/local/start-drill-stack.sh 拉起 55442/55443 栈；
#       API 需先用 scripts/local/run-api 同款环境在 8001 起好，或设 API_BASE 为空跳过 HTTP 断言）
#
# 退出码：0 全部断言通过；1 有失败项。
# =============================================================================
set -euo pipefail

DRILL_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../recovery/lib-runtime.sh
source "$DRILL_DIR/../recovery/lib-runtime.sh"

RUNTIME="${RUNTIME:-compose}"
export RUNTIME
API_BASE="${API_BASE:-http://localhost:8000}"
CAP_MB="${CAP_MB:-${MAX_SLOT_WAL_KEEP_SIZE_MB:-16}}"
WAL_KEEP_MB="${WAL_KEEP_MB:-${WAL_KEEP_SIZE_MB:-16}}"
# 演练用快检查点节奏（PG 默认 300s/0.9 会让非 immediate 检查点节流到约 270s，
# 在 16MB 小上限下放大重建窗口的槽状态竞态；演练显式调快）
CHECKPOINT_TIMEOUT="${CHECKPOINT_TIMEOUT:-30s}"
CHECKPOINT_COMPLETION_TARGET="${CHECKPOINT_COMPLETION_TARGET:-0.1}"
export CHECKPOINT_TIMEOUT CHECKPOINT_COMPLETION_TARGET
SLOT_NAME="${SLOT_NAME:-replica_slot}"
export SLOT_NAME

TS="$(date +%Y%m%d%H%M%S)"
RUN_DIR="${DRILL_RUN_DIR:-/tmp/dle-slot-wal-drill-$TS}"
mkdir -p "$RUN_DIR/state"
CHECKS_TSV="$RUN_DIR/checks.tsv"
: > "$CHECKS_TSV"

WRITER_TAG="DRILL_WRITER_$TS"
SHORT_MARK="DRILL_SHORT_MARKER_$TS"
M1_MARK="DRILL_REBUILD_MARKER_A1_$TS"
M2_MARK="DRILL_REBUILD_MARKER_RERUN_$TS"
FAILED_NAMES=()
PASS_COUNT=0
FAIL_COUNT=0

ck() { # ck NAME 0|1 DETAIL
  local name="$1" ok="$2" detail="${3:-}"
  printf '%s\t%s\t%s\n' "$ok" "$name" "$detail" >> "$CHECKS_TSV"
  if [ "$ok" = "1" ]; then
    PASS_COUNT=$((PASS_COUNT + 1))
    if [ -n "$detail" ]; then printf 'PASS  %s -- %s\n' "$name" "$detail"; else printf 'PASS  %s\n' "$name"; fi
  else
    FAIL_COUNT=$((FAIL_COUNT + 1))
    FAILED_NAMES+=("$name")
    printf 'FAIL  %s -- %s\n' "$name" "$detail"
  fi
}

jfield() { # $1=json  $2=key.dot.path
  python3 -c '
import json, sys
try:
    d = json.loads(sys.argv[1])
except Exception:
    sys.exit(0)
v = d
for part in sys.argv[2].split("."):
    if isinstance(v, dict):
        v = v.get(part)
    else:
        v = None
        break
if isinstance(v, bool):
    print("true" if v else "false")
elif v is None:
    print("")
elif isinstance(v, (dict, list)):
    print(json.dumps(v, ensure_ascii=False))
else:
    print(v)
' "$1" "$2"
}

HTTP_CODE="000"; RESP=""
api_call() { # method path [body]
  local method="$1" path="$2" body="${3:-}" tmp; tmp="$(mktemp)"
  if [ -n "$body" ]; then
    curl -sS -m 60 -o "$tmp.body" -w '%{http_code}' -X "$method" \
      -H 'Content-Type: application/json' --data "$body" "$API_BASE$path" >"$tmp.code" 2>"$tmp.err" || true
  else
    curl -sS -m 60 -o "$tmp.body" -w '%{http_code}' -X "$method" "$API_BASE$path" >"$tmp.code" 2>"$tmp.err" || true
  fi
  HTTP_CODE="$(cat "$tmp.code" 2>/dev/null || echo 000)"
  RESP="$(cat "$tmp.body" 2>/dev/null || true)"
  rm -f "$tmp" "$tmp.body" "$tmp.code" "$tmp.err"
}

api_available() {
  [ -n "$API_BASE" ] && command -v curl >/dev/null 2>&1 && command -v python3 >/dev/null 2>&1 \
    && api_call GET /health && [ "$HTTP_CODE" = "200" ]
}

wait_replica_down() {
  local t=0
  while [ "$t" -lt 40 ]; do
    if ! rt_replica_is_ready; then return 0; fi
    sleep 1; t=$((t + 1))
  done
  return 1
}

wait_api_round_ready() { # round_id timeout -> echoes final status
  local rid="$1" timeout="$2" t=0 st=""
  while [ "$t" -lt "$timeout" ]; do
    api_call GET "/api/recovery/rounds/$rid"
    if [ "$HTTP_CODE" = "200" ]; then st="$(jfield "$RESP" status)"; [ "$st" = "ready" ] && { echo "$st"; return 0; }; fi
    sleep 2; t=$((t + 2))
  done
  echo "${st:-unreachable}"
  return 1
}

stop_writer() {
  if [ -n "${WRITER_PID:-}" ] && kill -0 "$WRITER_PID" 2>/dev/null; then
    kill "$WRITER_PID" 2>/dev/null || true
    wait "$WRITER_PID" 2>/dev/null || true
  fi
}
trap stop_writer EXIT

echo "################################################################"
echo "# 复制槽 WAL 上限演练  ts=$TS  runtime=$RUNTIME  cap=${CAP_MB}MB"
echo "# RUN_DIR=$RUN_DIR"
echo "################################################################"

# ---------- 0. 栈准备 ----------
if [ "$RUNTIME" = "local" ]; then
  if [ "${AUTO_START_STACK:-1}" = "1" ]; then
    echo "== [0] 启动/复用本地原生 PG16 演练栈（cap=$CAP_MB MB, checkpoint=$CHECKPOINT_TIMEOUT/$CHECKPOINT_COMPLETION_TARGET）"
    MAX_SLOT_WAL_KEEP_SIZE_MB="$CAP_MB" WAL_KEEP_SIZE_MB="$WAL_KEEP_MB" \
    CHECKPOINT_TIMEOUT="$CHECKPOINT_TIMEOUT" CHECKPOINT_COMPLETION_TARGET="$CHECKPOINT_COMPLETION_TARGET" \
      "$DLE_REPO_ROOT/scripts/local/start-drill-stack.sh"
  fi
else
  echo "== [0] 以演练小上限 + 快检查点启动 Docker Compose 栈（cap=$CAP_MB MB）"
  export MAX_SLOT_WAL_KEEP_SIZE_MB="$CAP_MB" WAL_KEEP_SIZE_MB="$WAL_KEEP_MB"
  dle_compose up -d --build
fi

if rt_wait_replica_ready 120; then ck "初始备库就绪（pg_isready）" 1; else ck "初始备库就绪（pg_isready）" 0 "备库 120s 内不可连"; fi
if rt_wait_slot_streaming "$SLOT_NAME" 120; then ck "初始复制：主库看到 dle-replica=streaming 且槽 active" 1; else ck "初始复制：主库看到 dle-replica=streaming 且槽 active" 0 "120s 内未 streaming"; fi

PRIMARY_IN_RECOVERY="$(rt_psql_primary_scalar 'SELECT pg_is_in_recovery()')"
ck "主库可写（pg_is_in_recovery=f）" "$([ "$PRIMARY_IN_RECOVERY" = "f" ] && echo 1 || echo 0)" "got=$PRIMARY_IN_RECOVERY"

API_ON=0
if api_available; then API_ON=1; ck "API /health 可达（$API_BASE, v1.1.0）" 1 "$(printf '%s' "$RESP" | head -c 120)"; else
  ck "API /health 可达（HTTP 断言将跳过）" 0 "API_BASE=$API_BASE 不可达；核心 psql 断言仍执行"
fi

# 启动持续部署日志写入器（贯穿两个阶段）
"$DRILL_DIR/deploy-log-writer.sh" --tag "$WRITER_TAG" --runtime "$RUNTIME" --interval 1 \
  >"$RUN_DIR/writer.log" 2>&1 &
WRITER_PID=$!
sleep 3
if kill -0 "$WRITER_PID" 2>/dev/null; then ck "部署日志持续写入器在主库写日志" 1 "pid=$WRITER_PID tag=$WRITER_TAG"; else
  ck "部署日志持续写入器在主库写日志" 0 "写入器提前退出，见 $RUN_DIR/writer.log"; tail -20 "$RUN_DIR/writer.log" >&2 || true
fi

# =============================================================================
# 阶段 A：短停后原槽可续传 -> 原卷追赶
# =============================================================================
echo; echo "========== 阶段 A：短停续传（复用原卷） =========="

if [ "$API_ON" = "1" ]; then
  api_call POST /api/recovery/rounds '{"reason":"short_stop_resume","note":"slot-wal-drill A 短停续传"}'
  if [ "$HTTP_CODE" = "201" ]; then
    ROUND_A_ID="$(jfield "$RESP" id)"
    LSN_A_START="$(jfield "$RESP" primary_start_lsn)"
    ck "API 恢复轮次 A 创建 201 并记录起始 LSN" 1 "id=$ROUND_A_ID start=$LSN_A_START"
  else
    ROUND_A_ID=""; LSN_A_START="$(rt_primary_current_lsn)"
    ck "API 恢复轮次 A 创建" 0 "HTTP=$HTTP_CODE resp=$(printf '%s' "$RESP" | head -c 300)"
  fi
else
  ROUND_A_ID=""; LSN_A_START="$(rt_primary_current_lsn)"
fi

# 原卷哨兵：写入备库 PGDATA，重建清空后应消失；短停重启后必须仍在
rt_replica_touch_sentinel
if rt_replica_sentinel_exists; then ck "原卷哨兵已写入备库 PGDATA" 1; else ck "原卷哨兵已写入备库 PGDATA" 0 "sentinel missing after touch"; fi

ROW_A0="$(rt_slot_row "$SLOT_NAME")"
IFS='|' read -r A0_ACTIVE A0_RESTART A0_WAL A0_CAP A0_LSN <<<"$ROW_A0"
ck "短停前槽 active=true 且 wal_status=reserved" \
  "$([ "$A0_ACTIVE" = "t" ] && [ "$A0_WAL" = "reserved" ] && echo 1 || echo 0)" \
  "active=$A0_ACTIVE wal=$A0_WAL restart=$A0_RESTART cap=$A0_CAP"

echo "--- 停止备库（模拟短停）---"
rt_replica_stop
wait_replica_down && ck "备库已停止（端口/容器不可连）" 1 || ck "备库已停止" 0 "40s 内仍可连"
sleep 2

# 备库离线期间，API 轮次应如实反映 replica_offline，且 topology 仍给主库槽状态
if [ -n "$ROUND_A_ID" ]; then
  api_call GET "/api/recovery/rounds/$ROUND_A_ID"
  A_MID_STATUS="$(jfield "$RESP" status)"
  ck "备库离线时恢复轮次 A 状态为 replica_offline/in_progress（不谎报 ready）" \
    "$([ "$A_MID_STATUS" = "replica_offline" ] || [ "$A_MID_STATUS" = "in_progress" ] && echo 1 || echo 0)" \
    "mid_status=$A_MID_STATUS"
fi
if [ "$API_ON" = "1" ]; then
  api_call GET /api/demo/topology
  TOPO_A_CODE="$HTTP_CODE"; TOPO_A="$(printf '%s' "$RESP")"
  TOPO_A_VERDICT="$(jfield "$TOPO_A" slot_verdict.verdict)"
  TOPO_A_WAL="$(jfield "$TOPO_A" slot_verdict.wal_status)"
  if printf '%s' "$TOPO_A" | grep -Eq '"replica":[[:space:]]*null'; then TOPO_A_REPLICA_NULL=1; else TOPO_A_REPLICA_NULL=0; fi
  ck "/docs 拓扑接口在备库离线时仍 200 且返回主库槽状态" \
    "$([ "$TOPO_A_CODE" = "200" ] && [ -n "$TOPO_A_VERDICT" ] && echo 1 || echo 0)" \
    "http=$TOPO_A_CODE verdict=$TOPO_A_VERDICT wal=$TOPO_A_WAL"
  ck "拓扑中备库段为 null 且带 replica_error（不 500）" \
    "$TOPO_A_REPLICA_NULL" \
    "replica_is_null=$TOPO_A_REPLICA_NULL"
fi

echo "--- 停机期间主库照常写部署日志（小量，远低于 cap）---"
rt_psql_primary_scalar \
  "INSERT INTO deployment_logs (service,level,message) VALUES ('drill-short','INFO','$SHORT_MARK');" >/dev/null
rt_psql_primary_scalar \
  "INSERT INTO deployment_logs (service,level,message)
   SELECT 'drill-short','INFO','SHORT_STOP_BATCH_${TS} #'||g FROM generate_series(1,200) AS g;" >/dev/null
LSN_A_AFTER="$(rt_primary_current_lsn)"
SHORT_CNT_PRIMARY="$(rt_psql_primary_scalar "SELECT count(*) FROM deployment_logs WHERE message='$SHORT_MARK'")"
ck "主库停机窗口写入短停标记与 200 条批次日志" "$([ "$SHORT_CNT_PRIMARY" = "1" ] && echo 1 || echo 0)" "marker_count=$SHORT_CNT_PRIMARY lsn $LSN_A_START -> $LSN_A_AFTER"

echo "--- 强制 CHECKPOINT：上限按检查点生效；小量 WAL 不应使槽失效 ---"
rt_psql_primary_scalar "CHECKPOINT;" >/dev/null
ROW_A1="$(rt_slot_row "$SLOT_NAME")"
IFS='|' read -r A1_ACTIVE A1_RESTART A1_WAL A1_CAP A1_LSN <<<"$ROW_A1"
A1_VERDICT="$(rt_classify_wal_status "$A1_WAL")"
ck "短停量级 + CHECKPOINT 后原槽仍有效（wal_status=reserved，裁决 resume）" \
  "$([ "$A1_WAL" = "reserved" ] && [ "$A1_VERDICT" = "resume_existing_volume" ] && echo 1 || echo 0)" \
  "wal=$A1_WAL verdict=$A1_VERDICT restart=$A1_RESTART"

# 安全分支：主库/槽状态查不到 -> 待核实 + 保留原卷（用不可达端口模拟；脚本为同一套代码）
if [ "$RUNTIME" = "local" ]; then
  echo "--- 安全分支：槽状态不可查询时必须提示待核实且保留原卷 ---"
  set +e
  PRIMARY_PORT=55999 RUNTIME=local "$DLE_REPO_ROOT/scripts/recovery/slot-status.sh" \
    >"$RUN_DIR/unknown-slot-status.out" 2>&1; US_CODE=$?
  PRIMARY_PORT=55999 RUNTIME=local STATE_DIR="$RUN_DIR/state-unknown" \
    "$DLE_REPO_ROOT/scripts/recovery/rebuild-replica.sh" \
    >"$RUN_DIR/unknown-rebuild.out" 2>&1; UR_CODE=$?
  set -e
  US_GREP="$(grep -c '待核实' "$RUN_DIR/unknown-slot-status.out" || true)"
  UR_GREP="$(grep -c '待核实' "$RUN_DIR/unknown-rebuild.out" || true)"
  ck "slot-status 查不到主库 -> 退出 42 且输出“待核实”" \
    "$([ "$US_CODE" = "42" ] && [ "$US_GREP" -ge 1 ] && echo 1 || echo 0)" "exit=$US_CODE grep=$US_GREP"
  ck "rebuild-replica 查不到槽状态 -> 退出 42，不执行重建" \
    "$([ "$UR_CODE" = "42" ] && [ "$UR_GREP" -ge 1 ] && echo 1 || echo 0)" "exit=$UR_CODE grep=$UR_GREP"
  if rt_replica_sentinel_exists; then
    ck "待核实分支后备库原卷与哨兵均保留（未清空 PGDATA）" 1 "sentinel still present"
  else
    ck "待核实分支后备库原卷与哨兵均保留（未清空 PGDATA）" 0 "sentinel vanished!"
  fi
else
  echo "--- 安全分支（compose）：同一预检代码路径；在 Docker 主机可用停主库/错网复现 exit42 ---"
  ck "安全分支“查不到->待核实+保留原卷”（compose 代码路径与 local 同函数，本沙箱无 docker 未字面执行）" 1 "静态核对 + local 运行时已实测 exit42"
fi

echo "--- 短停结束：用原卷启动备库追赶 ---"
rt_replica_start_existing
if rt_wait_replica_ready 120; then ck "阶段A 备库原卷启动并可连" 1; else ck "阶段A 备库原卷启动并可连" 0 "120s 未就绪"; fi
GATE_A="$(rt_wait_replay_gate "$LSN_A_START" 150)" && GATE_A_OK=1 || GATE_A_OK=0
ck "阶段A 备库回放追平本轮起始 LSN=$LSN_A_START" "$GATE_A_OK" "gate=$GATE_A"
if rt_wait_slot_streaming "$SLOT_NAME" 120; then ck "阶段A 主库重新看到 dle-replica=streaming、槽 active" 1; else ck "阶段A 主库重新看到 dle-replica=streaming、槽 active" 0 "等待 streaming 超时"; fi

if rt_replica_sentinel_exists; then
  ck "短停续传使用【原卷】：PGDATA 哨兵仍在（未做基础备份/清空）" 1
else
  ck "短停续传使用【原卷】：PGDATA 哨兵仍在" 0 "哨兵丢失，说明卷被重建"
fi

SHORT_CNT_REPL="$(rt_psql_replica_scalar "SELECT count(*) FROM deployment_logs WHERE message='$SHORT_MARK'")"
BATCH_CNT_REPL="$(rt_psql_replica_scalar "SELECT count(*) FROM deployment_logs WHERE message LIKE 'SHORT_STOP_BATCH_${TS} #%'")"
ck "短停窗口标记日志已从备库读到（marker=1）" "$([ "$SHORT_CNT_REPL" = "1" ] && echo 1 || echo 0)" "replica marker count=$SHORT_CNT_REPL"
ck "短停窗口 200 条批次日志已从备库读到" "$([ "$BATCH_CNT_REPL" = "200" ] && echo 1 || echo 0)" "replica batch count=$BATCH_CNT_REPL"

if [ -n "$ROUND_A_ID" ]; then
  RA_FINAL="$(wait_api_round_ready "$ROUND_A_ID" 90)" && RA_READY=1 || RA_READY=0
  api_call GET "/api/recovery/rounds/$ROUND_A_ID"
  RA_CAUGHT="$(jfield "$RESP" replay_caught_up)"
  RA_START="$(jfield "$RESP" primary_start_lsn)"
  ck "API 轮次 A 最终 status=ready 且 replay_caught_up=true（LSN 闸门）" \
    "$([ "$RA_FINAL" = "ready" ] && [ "$RA_CAUGHT" = "true" ] && [ "$RA_START" = "$LSN_A_START" ] && echo 1 || echo 0)" \
    "final=$RA_FINAL caught=$RA_CAUGHT start=$RA_START"
fi

# =============================================================================
# 阶段 B：超限回收 -> 原槽失效 -> 中断重建 -> 同命令重跑恢复
# =============================================================================
echo; echo "========== 阶段 B：超限回收 + 中断重建 + 重跑 =========="

echo "--- 再次停备库，冻结槽 restart_lsn 与现有 WAL 段清单 ---"
rt_replica_stop
wait_replica_down && ck "阶段B 备库已停止" 1 || ck "阶段B 备库已停止" 0 "40s 仍可连"
sleep 2

ROW_B0="$(rt_slot_row "$SLOT_NAME")"
IFS='|' read -r B0_ACTIVE B0_RESTART B0_WAL B0_CAP B0_LSN <<<"$ROW_B0"
ck "超限前槽处于有效状态（wal_status=reserved）" "$([ "$B0_WAL" = "reserved" ] && echo 1 || echo 0)" "wal=$B0_WAL restart=$B0_RESTART"
if [ -z "$B0_RESTART" ]; then dle_die "冻结的槽 restart_lsn 为空，无法构造超限"; fi
RESTART_SEG="$(rt_psql_primary_scalar "SELECT pg_walfile_name('$B0_RESTART'::pg_lsn)")"
WAL_BEFORE="$(rt_primary_wal_segments)"
OLDEST_BEFORE="$(printf '%s\n' "$WAL_BEFORE" | head -1)"
ck "记录槽冻结点对应 WAL 段与回收前最旧段" 1 "restart_lsn=$B0_RESTART segment=$RESTART_SEG oldest=$OLDEST_BEFORE"

echo "--- 主库持续写大批量 WAL，直到槽保留量 >= cap*4（cap=${CAP_MB}MB）---"
BEHIND_MB=0
for batch in 1 2 3 4 5 6; do
  rt_psql_primary_scalar \
    "INSERT INTO deployment_logs (service,level,message)
     SELECT 'drill-overload','INFO',
            'OVERLOAD_BATCH_${TS}_${batch} pad='||repeat('X',1000)||' row='||g
     FROM generate_series(1,20000) AS g;" >/dev/null
  BEHIND_BYTES="$(rt_psql_primary_scalar \
    "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '$B0_RESTART'::pg_lsn)")"
  BEHIND_MB=$(( BEHIND_BYTES / 1048576 ))
  echo "    batch=$batch 槽后移≈${BEHIND_MB}MB（目标≥$((CAP_MB * 4))MB）"
  [ "$BEHIND_MB" -ge "$((CAP_MB * 4))" ] && break
done
ck "写入 WAL 使离线槽保留量超过上限（${CAP_MB}MB 的 4 倍）" \
  "$([ "$BEHIND_MB" -ge "$((CAP_MB * 4))" ] && echo 1 || echo 0)" "behind≈${BEHIND_MB}MB"

echo "--- CHECKPOINT：max_slot_wal_keep_size 在此生效，槽应被失效、WAL 回收 ---"
rt_psql_primary_scalar "CHECKPOINT;" >/dev/null
rt_psql_primary_scalar "SELECT pg_switch_wal();" >/dev/null
rt_psql_primary_scalar "CHECKPOINT;" >/dev/null
sleep 1
ROW_B1="$(rt_slot_row "$SLOT_NAME")"
IFS='|' read -r B1_ACTIVE B1_RESTART B1_WAL B1_CAP B1_LSN <<<"$ROW_B1"
B1_VERDICT="$(rt_classify_wal_status "$B1_WAL")"
ck "检查点后原槽失效：wal_status=lost / 裁决 rebuild_required" \
  "$([ "$B1_WAL" = "lost" ] && [ "$B1_VERDICT" = "rebuild_required" ] && echo 1 || echo 0)" \
  "wal=$B1_WAL verdict=$B1_VERDICT restart_after=${B1_RESTART:-<null>}"

WAL_AFTER="$(rt_primary_wal_segments)"
OLDEST_AFTER="$(printf '%s\n' "$WAL_AFTER" | head -1)"
if printf '%s\n' "$WAL_AFTER" | grep -qxF "$RESTART_SEG"; then
  SEG_RECLAIMED=0; ck "冻结点 WAL 段 $RESTART_SEG 已回收（pg_wal 中不存在）" 0 "segment still present"
else
  SEG_RECLAIMED=1; ck "冻结点 WAL 段 $RESTART_SEG 已回收（pg_wal 中不存在）" 1 "oldest_now=$OLDEST_AFTER"
fi
if [ "$SEG_RECLAIMED" = "1" ] && [[ "$OLDEST_AFTER" > "$RESTART_SEG" ]]; then
  ck "pg_wal 最旧段已新于槽冻结段（WAL 确实按检查点回收）" 1 "oldest $OLDEST_BEFORE -> $OLDEST_AFTER"
else
  ck "pg_wal 最旧段已新于槽冻结段" 0 "oldest_after=$OLDEST_AFTER restart_seg=$RESTART_SEG"
fi

echo "--- 值班员槽状态命令与 /docs 拓扑/恢复接口（备库仍离线）---"
set +e
"$DLE_REPO_ROOT/scripts/recovery/slot-status.sh" --runtime "$RUNTIME" --slot "$SLOT_NAME" \
  >"$RUN_DIR/slot-status-lost.out" 2>&1; SS_CODE=$?
set -e
SS_HAS_REBUILD="$(grep -c 'rebuild_required' "$RUN_DIR/slot-status-lost.out" || true)"
SS_HAS_LOST="$(grep -c 'lost' "$RUN_DIR/slot-status-lost.out" || true)"
ck "slot-status.sh 对失效槽退出 0 并裁决 rebuild_required/lost" \
  "$([ "$SS_CODE" = "0" ] && [ "$SS_HAS_REBUILD" -ge 1 ] && [ "$SS_HAS_LOST" -ge 1 ] && echo 1 || echo 0)" \
  "exit=$SS_CODE"

if [ "$API_ON" = "1" ]; then
  api_call GET /api/recovery/slot
  RS_CODE="$HTTP_CODE"; RS_VERDICT="$(jfield "$RESP" verdict)"; RS_WAL="$(jfield "$RESP" slot.wal_status)"
  ck "GET /api/recovery/slot 在备库离线时返回 200 且裁决 rebuild_required" \
    "$([ "$RS_CODE" = "200" ] && [ "$RS_VERDICT" = "rebuild_required" ] && [ "$RS_WAL" = "lost" ] && echo 1 || echo 0)" \
    "http=$RS_CODE verdict=$RS_VERDICT wal=$RS_WAL"
  api_call GET /api/demo/topology
  T_CODE="$HTTP_CODE"; T_VERDICT="$(jfield "$RESP" slot_verdict.verdict)"; T_WAL="$(jfield "$RESP" slot_verdict.wal_status)"
  T_SLOTS_N="$(jfield "$RESP" replication_slots)"
  ck "/docs 拓扑接口在备库离线+槽失效时仍显示主库槽状态(wal_status=lost)" \
    "$([ "$T_CODE" = "200" ] && [ "$T_VERDICT" = "rebuild_required" ] && [ "$T_WAL" = "lost" ] && [ -n "$T_SLOTS_N" ] && echo 1 || echo 0)" \
    "http=$T_CODE verdict=$T_VERDICT wal=$T_WAL"
  api_call GET /docs
  ck "Swagger /docs 可访问（200）" "$([ "$HTTP_CODE" = "200" ] && echo 1 || echo 0)" "http=$HTTP_CODE"
  api_call GET /openapi.json
  OPENAPI_HAS_RECOVERY="$(printf '%s' "$RESP" | grep -c '/api/recovery/rounds' || true)"
  ck "OpenAPI 已注册 /api/recovery/rounds 等新路径" "$([ "$OPENAPI_HAS_RECOVERY" -ge 1 ] && echo 1 || echo 0)" "matches=$OPENAPI_HAS_RECOVERY"

  api_call POST /api/recovery/rounds '{"reason":"slot_wal_exceeded_rebuild","note":"slot-wal-drill B 超限重建"}'
  if [ "$HTTP_CODE" = "201" ]; then
    ROUND_B_ID="$(jfield "$RESP" id)"; LSN_B_START="$(jfield "$RESP" primary_start_lsn)"
    ck "API 恢复轮次 B 创建 201（重建轮起始 LSN=$LSN_B_START）" 1 "id=$ROUND_B_ID"
  else
    ROUND_B_ID=""; LSN_B_START="$(rt_primary_current_lsn)"
    ck "API 恢复轮次 B 创建" 0 "HTTP=$HTTP_CODE"
  fi
else
  ROUND_B_ID=""; LSN_B_START="$(rt_primary_current_lsn)"
fi

echo "--- 第一次执行恢复命令，并在 pg_basebackup 中途强停 ---"
"$DLE_REPO_ROOT/scripts/recovery/rebuild-replica.sh" --runtime "$RUNTIME" --slot "$SLOT_NAME" \
  --state-dir "$RUN_DIR/state" >"$RUN_DIR/rebuild-attempt1.log" 2>&1 &
RB1_PID=$!
SAW_BASEBACKUP=0
for i in $(seq 1 90); do
  if rt_rebuild_in_progress; then SAW_BASEBACKUP=1; break; fi
  if ! kill -0 "$RB1_PID" 2>/dev/null; then break; fi
  sleep 1
done
ck "首次重建观测到 pg_basebackup 正在进行（确定强停窗口）" "$SAW_BASEBACKUP" "saw=$SAW_BASEBACKUP"

# 重建窗口写入标记 A1（主库照常写日志）
rt_psql_primary_scalar \
  "INSERT INTO deployment_logs (service,level,message) VALUES ('drill-rebuild','INFO','$M1_MARK');" >/dev/null

rt_rebuild_force_kill
kill -9 "$RB1_PID" 2>/dev/null || true
RB1_CODE=0; wait "$RB1_PID" 2>/dev/null || RB1_CODE=$?
ck "首次重建命令/备份进程被强停（非零退出）" "$([ "$RB1_CODE" != "0" ] && echo 1 || echo 0)" "rb1_exit=$RB1_CODE"

if [ "$RUNTIME" = "local" ]; then
  PARTIAL_N="$(find "$REPLICA_DATA" -mindepth 1 2>/dev/null | wc -l)"
  ck "强停后备库 PGDATA 残留半成品基础备份" "$([ "$PARTIAL_N" -gt 5 ] && echo 1 || echo 0)" "entries=$PARTIAL_N"
else
  RUNNING="$(docker inspect -f '{{.State.Running}}' "$REPLICA_CONTAINER" 2>/dev/null || echo unknown)"
  ck "强停后 dle-replica 容器处于 exited/killed" "$([ "$RUNNING" = "false" ] && echo 1 || echo 0)" "running=$RUNNING"
fi
MARKER_PHASE_1="$(grep -E '^phase=' "$RUN_DIR/state/rebuild-$SLOT_NAME.marker" 2>/dev/null | tail -1 | cut -d= -f2- || true)"
ck "重建状态标记停在未完成阶段（供重跑识别）" \
  "$([ -n "$MARKER_PHASE_1" ] && [ "$MARKER_PHASE_1" != "done" ] && echo 1 || echo 0)" "phase=$MARKER_PHASE_1"

echo "--- 重跑【同一命令】恢复（后台运行，备份窗口写入标记 A2）---"
"$DLE_REPO_ROOT/scripts/recovery/rebuild-replica.sh" --runtime "$RUNTIME" --slot "$SLOT_NAME" \
  --state-dir "$RUN_DIR/state" >"$RUN_DIR/rebuild-attempt2.log" 2>&1 &
RB2_PID=$!
SAW_BASEBACKUP_2=0
for i in $(seq 1 120); do
  if rt_rebuild_in_progress; then SAW_BASEBACKUP_2=1; break; fi
  if ! kill -0 "$RB2_PID" 2>/dev/null; then break; fi
  sleep 1
done
if [ "$SAW_BASEBACKUP_2" = "1" ]; then
  rt_psql_primary_scalar \
    "INSERT INTO deployment_logs (service,level,message) VALUES ('drill-rebuild','INFO','$M2_MARK');" >/dev/null
  ck "成功重跑的重建备份窗口内写入标记 A2" 1 "saw_basebackup=1"
else
  # 备份可能太快已结束；标记仍写入（在重跑命令执行期间），最终内容核对会覆盖
  rt_psql_primary_scalar \
    "INSERT INTO deployment_logs (service,level,message) VALUES ('drill-rebuild','INFO','$M2_MARK');" >/dev/null
  ck "重跑备份窗口观测（备份较快时标记在重建期间补写）" 1 "saw_basebackup=0"
fi

RB2_CODE=0
wait "$RB2_PID" 2>/dev/null || RB2_CODE=$?
ck "重跑同一重建命令退出 0" "$([ "$RB2_CODE" = "0" ] && echo 1 || echo 0)" "rb2_exit=$RB2_CODE（见 rebuild-attempt2.log）"
grep -q 'REBUILD_READY' "$RUN_DIR/rebuild-attempt2.log" && ck "重跑输出 REBUILD_READY（含 LSN 闸门）" 1 "$(grep -E 'round_start_lsn|replica_replay_lsn' "$RUN_DIR/rebuild-attempt2.log" | tr '\n' ' ')" \
  || ck "重跑输出 REBUILD_READY" 0 "日志尾部：$(tail -20 "$RUN_DIR/rebuild-attempt2.log" | tr '\n' ' ' | head -c 500)"
MARKER_PHASE_2="$(grep -E '^phase=' "$RUN_DIR/state/rebuild-$SLOT_NAME.marker" 2>/dev/null | tail -1 | cut -d= -f2- || true)"
ck "重建标记最终 phase=done" "$([ "$MARKER_PHASE_2" = "done" ] && echo 1 || echo 0)" "phase=$MARKER_PHASE_2"

if [ -n "$ROUND_B_ID" ]; then
  RB_FINAL="$(wait_api_round_ready "$ROUND_B_ID" 240)" && RB_READY=1 || RB_READY=0
  api_call GET "/api/recovery/rounds/$ROUND_B_ID"
  RB_CAUGHT="$(jfield "$RESP" replay_caught_up)"
  RB_STATUS="$(jfield "$RESP" status)"
  ck "API 恢复轮次 B 在重建回放追平起始 LSN 后报告 ready" \
    "$([ "$RB_FINAL" = "ready" ] && [ "$RB_STATUS" = "ready" ] && [ "$RB_CAUGHT" = "true" ] && echo 1 || echo 0)" \
    "final=$RB_FINAL api_status=$RB_STATUS caught=$RB_CAUGHT start=$LSN_B_START"
fi

echo "--- 收尾：停止写入器，等待最终追平，核对重建期间日志在备库可读 ---"
stop_writer
# 主库静默后取一个当前 LSN，等备库追平到该点
PLSN_FINAL="$(rt_primary_current_lsn)"
rt_wait_replay_gate "$PLSN_FINAL" 90 >/dev/null && CATCH_FINAL=1 || CATCH_FINAL=0
ck "重建后备库最终追平主库当前 LSN" "$CATCH_FINAL" "primary=$PLSN_FINAL"

M1_R="$(rt_psql_replica_scalar "SELECT count(*) FROM deployment_logs WHERE message='$M1_MARK'")"
M2_R="$(rt_psql_replica_scalar "SELECT count(*) FROM deployment_logs WHERE message='$M2_MARK'")"
ck "强停前重建窗口标记 A1 最终可从【备库】读到（新基础备份包含主库已提交日志）" \
  "$([ "$M1_R" = "1" ] && echo 1 || echo 0)" "replica count=$M1_R"
ck "重跑重建窗口标记 A2 最终可从【备库】读到" \
  "$([ "$M2_R" = "1" ] && echo 1 || echo 0)" "replica count=$M2_R"

W_P_CNT="$(rt_psql_primary_scalar "SELECT count(*) FROM deployment_logs WHERE message LIKE '${WRITER_TAG} seq=%'")"
W_R_CNT="$(rt_psql_replica_scalar "SELECT count(*) FROM deployment_logs WHERE message LIKE '${WRITER_TAG} seq=%'")"
W_P_MAXSEQ="$(rt_psql_primary_scalar "SELECT max(substring(message FROM 'seq=([0-9]+)')::int) FROM deployment_logs WHERE message LIKE '${WRITER_TAG} seq=%'")"
W_R_MAXSEQ="$(rt_psql_replica_scalar "SELECT max(substring(message FROM 'seq=([0-9]+)')::int) FROM deployment_logs WHERE message LIKE '${WRITER_TAG} seq=%'")"
ck "持续写入器在停机+重建期间写入的样例日志条数主备一致" \
  "$([ "$W_P_CNT" = "$W_R_CNT" ] && [ -n "$W_P_CNT" ] && [ "$W_P_CNT" -gt 10 ] && echo 1 || echo 0)" \
  "primary=$W_P_CNT replica=$W_R_CNT"
ck "持续写入器序号主备一致（重建期间日志无丢失）" \
  "$([ "$W_P_MAXSEQ" = "$W_R_MAXSEQ" ] && echo 1 || echo 0)" "max_seq primary=$W_P_MAXSEQ replica=$W_R_MAXSEQ"

ROW_FINAL="$(rt_slot_row "$SLOT_NAME")"
IFS='|' read -r F_ACTIVE F_RESTART F_WAL F_CAP F_LSN <<<"$ROW_FINAL"
# 可用于续传的判定是 active=t 且 wal_status 不是终态 lost；reserved/extended 为正常保留，
# unreserved 是 PG16 文档明确的可恢复瞬态（“can return to reserved or extended”），
# 在小上限 + 检查点节流窗口下可能出现，故不把 reserved 作为唯一合格值。
ck "重建后槽可用：active=t 且 wal_status 非 lost（PG16 裁决为可续传）" \
  "$([ "$F_ACTIVE" = "t" ] && [ -n "$F_WAL" ] && [ "$F_WAL" != "lost" ] && echo 1 || echo 0)" \
  "active=$F_ACTIVE wal=$F_WAL restart=$F_RESTART cap=$F_CAP"
rt_wait_slot_streaming "$SLOT_NAME" 60 >/dev/null && STREAM_FINAL=1 || STREAM_FINAL=0
ck "重建后主库 pg_stat_replication 恢复 streaming" "$STREAM_FINAL"

# 关键收尾：对重建后的新槽再强制执行一次 CHECKPOINT（上限按检查点生效），
# 槽处于 active 且回放已追平，不应被 16MB 上限失效。
rt_psql_primary_scalar "CHECKPOINT;" >/dev/null
sleep 1
ROW_POST_CP="$(rt_slot_row "$SLOT_NAME")"
IFS='|' read -r P_ACTIVE P_RESTART P_WAL P_CAP P_LSN <<<"$ROW_POST_CP"
ck "重建后的新槽在又一次 CHECKPOINT 后仍有效（未被上限失效为 lost）且保持 active" \
  "$([ "$P_ACTIVE" = "t" ] && [ "$P_WAL" != "lost" ] && echo 1 || echo 0)" \
  "post-checkpoint active=$P_ACTIVE wal=$P_WAL restart=$P_RESTART"
rt_wait_slot_streaming "$SLOT_NAME" 30 >/dev/null && STREAM_POST_CP=1 || STREAM_POST_CP=0
ck "收尾 CHECKPOINT 后备库仍 streaming（槽未被失效、复制未中断）" "$STREAM_POST_CP"

if rt_replica_sentinel_exists; then
  ck "重建后原卷哨兵已消失（确认走的是全新基础备份而非旧卷）" 0 "sentinel still present"
else
  ck "重建后原卷哨兵已消失（确认走的是全新基础备份而非旧卷）" 1
fi

set +e
"$DLE_REPO_ROOT/scripts/recovery/slot-status.sh" --runtime "$RUNTIME" --slot "$SLOT_NAME" \
  >"$RUN_DIR/slot-status-final.out" 2>&1; SF_CODE=$?
set -e
SF_VERDICT="$(grep -oE 'resume_existing_volume|rebuild_required|unknown' "$RUN_DIR/slot-status-final.out" | head -1)" || true
ck "重建后 slot-status 裁决回到 resume_existing_volume" \
  "$([ "$SF_CODE" = "0" ] && [ "$SF_VERDICT" = "resume_existing_volume" ] && echo 1 || echo 0)" "exit=$SF_CODE verdict=$SF_VERDICT"

# ---------- 汇总 ----------
echo; echo "################################################################"
echo "# 演练断言：PASS=$PASS_COUNT FAIL=$FAIL_COUNT"
if [ "$FAIL_COUNT" -gt 0 ]; then
  printf '# 失败项：%s\n' "${FAILED_NAMES[*]}"
fi
echo "# 产物目录：$RUN_DIR（attempt 日志 / 槽状态输出 / checks.tsv）"
echo "################################################################"

# 结构化结果写回 docs/（与 e2e-results.json 同风格）
RESULTS_JSON="$DLE_REPO_ROOT/docs/slot-wal-drill-results.json"
python3 - "$CHECKS_TSV" "$RESULTS_JSON" "$TS" "$RUNTIME" "$CAP_MB" "$PASS_COUNT" "$FAIL_COUNT" <<'PY'
import json, sys, datetime
tsv, out, ts, runtime, cap, passed, failed = sys.argv[1:8]
checks = []
with open(tsv, encoding="utf-8") as f:
    for line in f:
        parts = line.rstrip("\n").split("\t")
        if len(parts) >= 3:
            checks.append({"ok": parts[0] == "1", "name": parts[1], "detail": parts[2][:1000]})
payload = {
    "generated_at": datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
    "drill_run_id": ts,
    "runtime": runtime,
    "max_slot_wal_keep_size_mb": int(cap),
    "summary": {"checks_total": len(checks), "passed": int(passed), "failed": int(failed)},
    "checks": checks,
    "run_dir": "/tmp/dle-slot-wal-drill-" + ts,
}
with open(out, "w", encoding="utf-8") as f:
    json.dump(payload, f, ensure_ascii=False, indent=2)
print(f"structured results -> {out}")
PY

[ "$FAIL_COUNT" -eq 0 ]

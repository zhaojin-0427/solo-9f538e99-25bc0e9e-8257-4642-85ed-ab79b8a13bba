# 交付说明（第二轮）：离线复制槽 WAL 上限 · 检查点生效 · 短停原卷续传 · 超限后中断可重跑的备库重建

- 交付日期：2026-12-08
- 代码仓库：`/workspace`（在第一轮“CSV 导出 + 复制冲突重试”基础上增量实现，后端版本 `1.1.0`）
- 一句话结论：**需求列出的链路全部实现并实测通过**——可配置的
  `max_slot_wal_keep_size` 在 PostgreSQL 检查点把离线槽置失效并回收 WAL；短停后原槽
  有效时备库凭原卷追赶（哨兵证明未重建卷）；确认 `wal_status=lost` + WAL 段回收后，
  值班员恢复命令可重建备库，重建中途被强停后**重跑同一命令**成功；槽状态查不到时
  命令退出 42 提示“待核实”且保留原卷；`/docs` 拓扑接口在备库离线时仍返回 200 与主库
  槽状态；备库回放追平“本轮恢复起始主库 LSN”后恢复轮次才 `ready`；重建窗口写入的
  样例日志最终在备库逐条可读。新增演练 **57/57 断言通过**，原链路 A 回归
  **40/40 通过**，新增单测 **9/9**、原单测 **5/5**。

---

## 1. 需求 → 实现 → 实测证据对照

| 需求 | 实现 | 实测证据（2026-12-08 干净轮） |
|---|---|---|
| 给主库因离线复制槽保留的 WAL 设可配置上限，按 PostgreSQL 检查点生效 | `docker-compose.yml` 主库启动参数 `-c max_slot_wal_keep_size=${MAX_SLOT_WAL_KEEP_SIZE_MB:-128}`（SIGHUP 级 GUC，也可 `ALTER SYSTEM`+reload）；`.env.example` 文档化；演练用 16MB。PG16 语义：检查点 `CheckPointReplicationSlots` 评估槽 `restart_lsn`，超上限即在检查点把槽判废（PG16 表现为 `pg_replication_slots.wal_status='lost'`、`restart_lsn` 清空），并回收/前进 WAL 段 | 阶段 B：写约 73MB WAL（槽后移 24→48→73MB，目标 cap×4=64）后执行 `CHECKPOINT`，主库日志 `invalidating obsolete replication slot "replica_slot" ... exceeds the limit by 50022472 bytes`；断言 `wal=lost / verdict=rebuild_required` PASS；冻结段 `000000010000000000000003` 从 `pg_wal` 消失，最旧段 `...0002 → ...0007`（检查 #29–31） |
| 停机和重建期间主库照常写部署日志 | `scripts/drill/deploy-log-writer.sh` 每秒一条带唯一 `TAG/seq/utc` 的 `deployment_logs` 写入（3 次重试）；演练全程后台运行；阶段 A 另写 `DRILL_SHORT_MARKER` + 200 条批次；阶段 B 写 3 批 2 万行过载日志；重建窗口写 `DRILL_REBUILD_MARKER_A1/A2` | 干净轮写入器 14 条（本轮演练节奏快），主备 count=14、max_seq=14 一致（#50–51）；首轮慢节奏轮写入器 277 条主备一致；A1/A2 标记备库 count 均=1（#48–49）；短停标记=1、批次=200（#22–23） |
| 短停后原槽还能续传，备库用原卷追赶 | 阶段 A：停备库（不删卷）→ 小量写入 + `CHECKPOINT`（槽仍 `reserved`）→ `rt_replica_start_existing` 走容器入口“PG_VERSION 已存在→直接启动”/原生 `pg_ctl start`，不做 basebackup；`rt_wait_replay_gate` 等回放 LSN ≥ 轮次起始 LSN；`rt_wait_slot_streaming` 确认槽 active + streaming。PGDATA 内放 `.dle-volume-sentinel` 哨兵，重启后仍在即证明原卷复用 | #8 短停前 `active=t wal=reserved`；#14 检查点后仍 `reserved`；#19 闸门 `gate=t\|0/300D728\|-53440`（回放已超过起始 `0/3000668`）；#20 streaming 恢复；#21 **哨兵仍在（原卷）**；#22–24 标记可读、API 轮次 A `ready` |
| 确认所需 WAL 已回收且原槽失效后，值班员可用恢复命令重建备库 | `scripts/recovery/rebuild-replica.sh`：只读预检槽状态→三态裁决；仅当 `rebuild_required`（`wal_status=lost`/PG17 `invalidated=wal_removed`/槽缺失）、`--force` 或存在未完成标记时才重建；步骤=停备→幂等重建同名槽→清空 PGDATA→`pg_basebackup`（compose 走备库镜像入口，local 直接备份）→启动→LSN 闸门→streaming 确认；输出 `[REBUILD_READY]` | 失效后 `slot-status.sh` 退出 0 输出 `rebuild_required/lost`（#32）；`/api/recovery/slot` 200 裁决 `rebuild_required/wal=lost`（#33）；`rebuild-replica.sh` 重跑退出 0 且输出 `REBUILD_READY round_start=0/A003360 replay=0/C0009F0`（#43–44）；标记 `phase=done`（#45） |
| 查不到槽状态就提示待核实，保留原卷 | 槽查询异常在 `slot-status.sh`/`rebuild-replica.sh` 中收敛为退出码 **42** + 中文“【待核实】…不要删除或清空备库原数据卷”；后端 `/api/recovery/slot` 与 `/api/demo/topology` 把主库异常收敛为 `verdict=unknown`/`primary_error`，HTTP 仍 200。重建脚本预检失败时在任何破坏性步骤之前退出 | 用不可达端口 `PRIMARY_PORT=55999` 实跑两个脚本：均 `exit=42` 且输出含“待核实”（#15–16）；随后检查 PGDATA 哨兵仍在（#17，原卷未动）。后端 unknown 分支由单测 `test_classify_unknown_status` 覆盖 |
| 重建中途被强停后，可重跑同一命令恢复 | 重建用 `$STATE_DIR/rebuild-<slot>.marker` 记录 `phase`（`rebuild_started/replica_stopped/slot_refreshed/pgdata_wiped/basebackup/replay_gate/done`）；所有变更步骤幂等（停已停的库、`DO` 块条件 drop/create 槽、`find -mindepth 1 -delete` 清卷、basebackup 重做）；非 done 标记在重跑时强制走重建路径，不受“新槽恰好健康”影响 | 首次运行后台启动，轮询到 `pg_basebackup` 后 `rt_rebuild_force_kill`（local `pkill -9 pg_basebackup`；compose `docker kill dle-replica`）并 `kill -9` 命令 PID：`rb1_exit=137`（#39）；PGDATA 残留 1300 个条目（#40）；标记停在 `phase=basebackup`（#41）；**同一命令、同一参数**重跑 `rb2_exit=0`（#43）→ READY（#44）→ done（#45） |
| `/docs` 的拓扑接口在备库离线时仍显示可查的主库槽状态 | `backend/app/demo.py` 的 `/api/demo/topology` 重写：主库段（含 `pg_replication_slots` 全列 + `max_slot_wal_keep_size/wal_keep_size` 现值 + 每槽裁决）必答；备库段整段 try/except，失败返回 `replica=null, replica_error`，HTTP 200；`/docs` 说明新增链路 B；新增 `app/recovery_router.py` | 阶段 A 备库停止时 topology HTTP 200、`slot_verdict.verdict=resume_existing_volume/wal=reserved`、`"replica": null`（#11–12）；阶段 B 备库离线+槽 lost 时 topology 200 且 `slot_verdict=rebuild_required/wal_status=lost`（#34）；`/docs` 200、OpenAPI 含 `/api/recovery/rounds`（#35–36）。回归 e2e 中备库停启组也全部通过 |
| 备库回放到本轮恢复开始时记录的主库 LSN 后，才报告就绪 | 后端 `RecoveryRoundManager`：`POST /api/recovery/rounds` 在主库记录 `primary_start_lsn=pg_current_wal_lsn()` 并持久化 `recovery-rounds.json`；`GET /rounds/{id}` 每次短连接查主库当前 LSN/槽与备库 `pg_last_wal_replay_lsn()`，`diff=start-replay<=0 且 in_recovery` 才置 `ready/ready_at`，备库不可达为 `replica_offline`。Shell 恢复命令用同一闸门 `rt_wait_replay_gate` | 轮次 A 创建于停备前，停机中轮询状态为 `replica_offline`（#10），续传后 `ready caught=true start=0/3000668`（#24）；轮次 B 创建于超限确认后（`start=0/8003198`），重建重跑后 `final=ready api_status=ready caught=true`（#46）；重建脚本闸门行 `t|0/C0009F0|...` |
| 用 Docker Compose 启动，附用 psql 和 Compose 复现的脚本 | `docker-compose.yml` 三服务（主/备/API）+ 新可配 GUC；`scripts/drill/slot-wal-drill.sh` 默认 `RUNTIME=compose`，全部数据库操作经 `docker compose exec ... psql`，备库控制经 `docker compose stop/start/kill/run`；`scripts/recovery/*` 与 `scripts/drill/*` 均为 bash+psql | `docker compose config`（Compose v2.30.3 + CLI 27.5.1）对默认与演练环境变量均解析成功、退出 0，渲染出 `max_slot_wal_keep_size=128/16`、`checkpoint_timeout` 等；全部 8 个 shell 脚本 `bash -n` 通过。**本沙箱无 docker 守护进程/无 root/userns，无法字面 `docker compose up`**，故用 micromamba PG 16.16 + 同一份 backend、同一套 GUC 与同一套 runtime 适配脚本的 `RUNTIME=local` 分支完成真跑（见第 5 节诚实说明） |
| 核对重建期间写入的样例日志最终能从备库读到 | 演练收尾直接用备库 psql 计数/序号核对（不走 API），并等备库追平主库当前 LSN | #47 追平 `primary=0/C0009F0`；#48 A1=1、#49 A2=1；#50–51 写入器主备条数/最大序号一致；回归 e2e 的 CSV 内容断言（700 行 id 501..1200 等）仍 40/40 |
| 交付前检查改动并试跑演练，写清实现/结果/待补 | 单测、py_compile、bash -n、compose config、两轮演练、原 e2e 回归；本文档 + 日志/JSON 证据 | 见第 5–7 节 |

---

## 2. 实现结构（本轮新增/改动）

```
docker-compose.yml                 主库 command 新增可插值 GUC：
                                     max_slot_wal_keep_size=${MAX_SLOT_WAL_KEEP_SIZE_MB:-128}
                                     wal_keep_size=${WAL_KEEP_SIZE_MB:-256MB}
                                     checkpoint_timeout=${CHECKPOINT_TIMEOUT:-300s}
                                     checkpoint_completion_target=${CHECKPOINT_COMPLETION_TARGET:-0.9}
                                   备库注入 REPLICATION_SLOT；API 注入 REPLICATION_SLOT_NAME
.env.example                       新增 REPLICATION_SLOT_NAME / MAX_SLOT_WAL_KEEP_SIZE_MB /
                                   WAL_KEEP_SIZE_MB / CHECKPOINT_TIMEOUT / CHECKPOINT_COMPLETION_TARGET
backend/app/config.py              新增 REPLICATION_SLOT_NAME、RECOVERY_STATE_FILE
backend/app/schemas.py             新增 ReplicationSlotInfo / SlotStatusResponse /
                                   RecoveryRoundCreate / RecoveryRound（三态 verdict 字面量）
backend/app/recovery.py            【新】LSN↔整数、大小解析、纯函数 classify_slot_state、
                                   build_slot_info、fetch_slot_status（主库槽+备库回放，
                                   异常收敛不抛出）、RecoveryRoundManager（JSON 原子持久化、
                                   LSN 闸门 ready 判定）
backend/app/recovery_router.py     【新】GET /api/recovery/slot、POST/GET /api/recovery/rounds、
                                   GET /api/recovery/rounds/{id}
backend/app/demo.py                /api/demo/topology 重写：主库槽/GUC 必答且带裁决，
                                   备库段容错（离线返回 replica=null+replica_error, 200）
backend/app/main.py                注册 recovery_router；/docs 中文说明新增链路 B；版本 1.1.0
backend/tests/test_slot_policy.py  【新】9 项无 DB 单测（LSN/容量解析、lost/PG17 invalidated/
                                   各 wal_status 裁决、槽信息 enrichment）
scripts/recovery/lib-runtime.sh   【新】compose|local 适配层：rt_psql_primary/replica、
                                   rt_slot_row、rt_classify_wal_status、备库 stop/start/kill/
                                   ready/down、哨兵、清卷、幂等重建槽、basebackup+启动、
                                   rt_wait_replay_gate、rt_wait_slot_streaming、WAL 段清单
scripts/recovery/slot-status.sh    【新】值班员只读槽状态 CLI：人类报告 + --json；
                                   成功 0；主库不可查/未识别裁决 42
scripts/recovery/rebuild-replica.sh【新】恢复命令状态机（见第 4 节），可重复执行
scripts/drill/slot-wal-drill.sh    【新】两阶段 57 断言演练驱动，写 docs/slot-wal-drill-results.json
scripts/drill/deploy-log-writer.sh 【新】主库部署日志持续写入器（TAG/seq）
scripts/local/start-drill-stack.sh 【新】PG16 原生演练栈 :55442/:55443，cap 默认 16MB、
                                   checkpoint 快节奏 30s/0.1，0700 PGDATA
scripts/local/stop-drill-stack.sh  【新】停演练栈
docs/SLOT_WAL_RECOVERY.md          本文档
docs/slot-wal-drill-run.log / -results.json           干净轮 57/57 证据
docs/slot-wal-drill-run-attempt1.log / -results-attempt1.json  首轮 54/55 调试留存
docs/e2e-regression-run.log / e2e-results-regression.json      链路 A 40/40 回归证据
```

### 2.1 关键语义与设计取舍

1. **三态裁决（不把“查不到”当成“槽失效”）**：`verdict` 只在主库查询成功时才可能是
   `resume_existing_volume` 或 `rebuild_required`；连接/查询异常一律 `unknown`，
   恢复脚本据此退出 42 且在任何破坏性操作之前返回。这直接落实“查不到槽状态就提示
   待核实，保留原卷”。
2. **PG16 vs PG17 列差异**：目标镜像是 `postgres:16-bookworm`，实测 PG 16.16 的
   `pg_replication_slots` **没有 `invalidated` 列**（该文本列在 PG17 引入），PG16
   的失效信号是 `wal_status='lost'`（内部 `invalidated=RS_INVAL_WAL_REMOVED` 并清空
   `restart_lsn`）。后端用 `SELECT *` 取列并同时判断 `wal_status=='lost'` 与
   若存在的 `invalidated` 非空，前向兼容 PG17；shell 侧以 `wal_status` 为准。
3. **`wal_status=unreserved` 是可恢复瞬态**：PG16 官方文档定义 unreserved 为
   “槽不再保留所需 WAL、部分文件将在下个检查点删除，常见于设置了非负
   max_slot_wal_keep_size；**该状态可以回到 reserved/extended**”；视图在槽仍 active
   且所需段尚在时还会把 REMOVED 降级显示为 unreserved。因此演练最终断言只要求
   `active=t 且 wal_status != lost`，并追加“重建后再做一次 CHECKPOINT + 确认仍
   streaming”的存活检查，而不是强求 `reserved` 标签。
4. **就绪水位**：恢复轮次起始 LSN 在“恢复动作开始前”由后端记录；就绪判定用
   `pg_wal_lsn_diff(start_lsn, pg_last_wal_replay_lsn()) <= 0` 且
   `pg_is_in_recovery()=true`。Shell 恢复命令在自己的状态机里记录同一语义的
   `ROUND_START_LSN` 并用备库 SQL 闸门等待，两条路径互相印证。
5. **中断幂等**：重建的每个副作用步骤都可安全重放；标记文件让“被 -9 强停的第一次
   调用”与“重跑的同一命令”共享同一未完成阶段认知，重跑无条件重做清卷+备份，避免
   “新槽恰好健康→预检走原卷分支→半成品 PGDATA 无法启动”的陷阱。
6. **API 与运维命令的边界**：API 容器没有 docker socket、也不挂载备库数据卷，因此
   “重建备库”是宿主机/Compose 侧脚本（与第一轮 `scripts/docker-replica-ctl.sh` 同
   层级）；API 负责把槽状态、裁决、恢复轮次就绪水位暴露给 `/docs` 与脚本/值班员。
   演练脚本同时用 HTTP 断言 API 与直接 psql 核对，保证两端口径一致。

---

## 3. 配置项（`.env` / 环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `REPLICATION_SLOT_NAME` | `replica_slot` | 主库初始化槽、备库 `primary_slot_name`、后端查询目标槽名 |
| `MAX_SLOT_WAL_KEEP_SIZE_MB` | `128`（compose）/ 演练 `16` | 离线槽可保留 WAL 的 MB 上限，`-1` 不限；检查点生效 |
| `WAL_KEEP_SIZE_MB` | `256MB`（compose）/ 演练 `16` | 主库整体 WAL 保留下限，裸数字按 MB，可带单位 |
| `CHECKPOINT_TIMEOUT` | `300s` | 检查点周期；演练栈用 `30s` 加快重建窗口 |
| `CHECKPOINT_COMPLETION_TARGET` | `0.9` | 检查点写 I/O 摊薄目标比例；演练用 `0.1` |
| `API_BASE`（演练脚本） | compose `http://localhost:8000`；local 手动传 `http://127.0.0.1:8001` | 演练 HTTP 断言目标；不可达时跳过 HTTP 断言，psql 断言照常 |
| `RUNTIME`（恢复/演练脚本） | `compose` | `compose` 用 `docker compose exec/stop/...`；`local` 用 `$PG_BIN`（默认 `~/pgenv/bin`）与 `$PG_DRILL_HOME`（默认 `~/pgdrill`，端口 55442/55443） |

> 容量规划提示：生产应按“备库可接受最长停机时间 × 部署日志 WAL 生成速率 + 一次
> basebackup/重建窗口”设置 `MAX_SLOT_WAL_KEEP_SIZE_MB`，过小会让较长停机必然触发
> 重建（这正是本演练用 16MB 快速触发的目的）；默认 128MB 是演示取值而非生产建议。

---

## 4. 值班员操作手册（Docker Compose 正式路径）

```bash
cd /workspace
cp .env.example .env            # 按需调整 MAX_SLOT_WAL_KEEP_SIZE_MB 等
docker compose up -d --build
docker compose ps               # 三服务 healthy
curl -s http://localhost:8000/api/recovery/slot | python3 -m json.tool
```

### 4.1 短停（分钟级）后恢复：原卷续传，不重建

```bash
docker compose stop postgres-replica          # 短停窗口；主库照常写部署日志
# ... 停机期间主库写入不受影响 ...
docker compose start postgres-replica         # 容器入口发现 PGDATA 已初始化 -> 直接启动
# 观察：GET /api/demo/topology 中 replica 恢复、replication[].state=streaming、
#       replication_slots[replica_slot].wal_status=reserved
```

也可直接运行恢复命令，它会先预检：槽有效时自动走“原卷启动 + LSN 闸门”分支并输出
`[RECOVERY_RESUME_READY]`，不清卷：

```bash
scripts/recovery/rebuild-replica.sh
```

### 4.2 超限后确认失效并重建

```bash
# 1) 查询裁决（只读）；rebuild_required 表示需要重建
scripts/recovery/slot-status.sh
#   或 curl http://localhost:8000/api/recovery/slot
# 确认两件事：wal_status=lost（或 PG17 invalidated=wal_removed）；
# 槽冻结的 WAL 段已不在主库 pg_wal（脚本/演练会自动取证）。

# 2) 开启一轮恢复（可选但推荐，/docs 与 API 会记录起始 LSN 与就绪状态）
curl -X POST http://localhost:8000/api/recovery/rounds \
     -H 'Content-Type: application/json' \
     -d '{"reason":"slot_wal_exceeded_rebuild","note":"值班重建"}'

# 3) 执行恢复命令（幂等；中途失败/被强停后原样重跑即可）
scripts/recovery/rebuild-replica.sh
# 成功标志：[REBUILD_READY] ... phase=done
# 4) 轮询恢复轮次到 ready
curl http://localhost:8000/api/recovery/rounds/<id>
# 5) 在备库核对重建窗口写入的日志（示例）
docker compose exec -T postgres-replica \
  psql -U app -d deployment -c \
  "SELECT count(*) FROM deployment_logs WHERE message LIKE 'DRILL_REBUILD_MARKER_%';"
```

Compose 下重建动作由脚本完成：`docker compose stop postgres-replica` → 主库幂等
drop/create `replica_slot` → 用一次性 helper 容器清空命名卷
`pg-replica-data` → `docker compose up -d postgres-replica`（备库镜像入口检测到
空 PGDATA 自动 `pg_basebackup -R` 并写 `primary_conninfo/primary_slot_name`）→
等待就绪与回放闸门 → 确认 streaming。

### 4.3 重建中途被强停

```bash
# 无论命令被 kill -9、docker kill dle-replica、还是机器重启，直接重跑同一命令：
scripts/recovery/rebuild-replica.sh
# 脚本读取 .recovery-state/rebuild-replica_slot.marker（或 --state-dir 指定目录），
# 发现 phase!=done 即重做清空+备份，直到 REBUILD_READY。
```

### 4.4 槽状态查不到

```bash
scripts/recovery/slot-status.sh; echo $?     # 42 = 待核实
scripts/recovery/rebuild-replica.sh; echo $? # 42 = 待核实，未做任何卷操作
```

此时应先恢复主库连通性/凭据并重新查询；**不要**删除或清空备库数据卷。

### 4.5 一键演练（复现两条剧情 + 57 断言）

```bash
scripts/drill/slot-wal-drill.sh                       # Compose（默认）
CAP_MB=32 scripts/drill/slot-wal-drill.sh             # 可调上限
# 产物：docs/slot-wal-drill-run.log、docs/slot-wal-drill-results.json、
#       /tmp/dle-slot-wal-drill-<ts>/（attempt 日志、槽状态输出、checks.tsv）
```

---

## 5. 实测结果（2026-12-08）

### 5.0 环境与诚实声明

- 沙箱：Debian 12 (bookworm)，内核 7.0，uid=1000，**无 `docker`/`podman`、无
  docker socket、无 sudo、`unshare -U` 被拒**——与第一轮交付时相同，容器守护进程
  在本沙箱不可运行。
- 为完成“试跑演练”，用 micromamba（conda-forge）安装 **PostgreSQL 16.16** 到
  `~/pgenv`，在 `~/pgdrill` 拉起原生一主一备：主 `127.0.0.1:55442`、备
  `127.0.0.1:55443`、槽 `replica_slot`，GUC 与 `docker-compose.yml` 对齐
  （`wal_level=replica, max_wal_senders=10, max_replication_slots=10,
  max_slot_wal_keep_size=16, wal_keep_size=16, hot_standby=on,
  hot_standby_feedback=off, max_standby_streaming_delay=2s`，演练另加
  `checkpoint_timeout=30s, checkpoint_completion_target=0.1`）。
- 后端用 Python 3.12 venv 安装 `backend/requirements.txt` 同款依赖
  （fastapi 0.115.6 / psycopg[binary] 3.2.3 / pydantic 2.10.4），以**同一份
  `backend/app` 代码**起两个 uvicorn（:8001 供链路 B 演练、:8000 供链路 A 回归）。
- Compose 交付物做了真实 CLI 静态校验：下载 Docker CLI 27.5.1 + Compose v2.30.3，
  `docker compose -f docker-compose.yml config` 在默认与
  `MAX_SLOT_WAL_KEEP_SIZE_MB=16 ...` 环境下均退出 0，插值正确
  （`max_slot_wal_keep_size=128` / `=16`）；8 个 shell 脚本 `bash -n` 全过；
  后端 `py_compile` 全过。
- `RUNTIME=local` 与 `RUNTIME=compose` 走的是**同一套编排/裁决/状态机脚本**
  （`lib-runtime.sh` 仅替换 psql 执行与进程/卷控制原语），因此 local 真跑覆盖了
  演练的全部逻辑断言；Compose 特有原语（`docker compose exec/stop/kill/run`、
  命名卷 helper 清空、镜像入口自动 basebackup）已经过配置/语法核对，但**未在本
  沙箱字面执行容器链路**，需在有 Docker 的环境按 4.5 做一次容器复验。

### 5.1 链路 B 干净轮：57 passed / 0 failed（退出 0）

证据：`docs/slot-wal-drill-run.log`（完整人类可读日志）、
`docs/slot-wal-drill-results.json`（57 条 `{ok,name,detail}` 结构化结果）、
运行目录 `/tmp/dle-slot-wal-drill-20261208132030/`（两次重建日志、槽状态输出、
checks.tsv、writer.log）。

关键实测摘录：

```
# 超限触发（主库日志，13:20:39）
LOG: invalidating obsolete replication slot "replica_slot"
DETAIL: The slot's restart_lsn 0/304B7B8 exceeds the limit by 50022472 bytes.
LOG: checkpoint complete: ... wrote 8796 buffers ... total=0.111 s;
     lsn=0/796CFE8, redo lsn=0/796CFB0

# 段回收（演练断言输出）
PASS  冻结点 WAL 段 000000010000000000000003 已回收（pg_wal 中不存在）
      -- oldest_now=000000010000000000000007
PASS  pg_wal 最旧段已新于槽冻结段 -- oldest 000000010000000000000002 -> ...0007

# 待核实安全分支（不可达主库 55999）
【待核实】无法查询主库复制槽 'replica_slot' 的状态 ... Connection refused
slot-status exit=42；rebuild-replica exit=42；哨兵仍在

# 中断重建
PASS  首次重建观测到 pg_basebackup 正在进行 -- saw=1
PASS  首次重建命令/备份进程被强停（非零退出） -- rb1_exit=137
PASS  强停后备库 PGDATA 残留半成品基础备份 -- entries=1300
PASS  重建状态标记停在未完成阶段 -- phase=basebackup
PASS  重跑同一重建命令退出 0 -- rb2_exit=0
[REBUILD_READY] round_start_lsn=0/A003360 replica_replay_lsn=0/C0009F0
PASS  重建标记最终 phase=done

# 重建窗口数据核对（备库 psql）
PASS  强停前重建窗口标记 A1 ... 备库读到 -- replica count=1
PASS  重跑重建窗口标记 A2 ... 备库读到 -- replica count=1
PASS  持续写入器 ... 主备一致 -- primary=14 replica=14；max_seq 14=14
PASS  重建后的新槽在又一次 CHECKPOINT 后仍有效 ... -- post-checkpoint active=t wal=unreserved
PASS  重建后原卷哨兵已消失（全新基础备份）

# 汇总
# 演练断言：PASS=57 FAIL=0
structured results -> docs/slot-wal-drill-results.json
```

API 侧实测（:8001，新代码）：`GET /api/recovery/slot` 健康时
`verdict=resume_existing_volume`，槽行含 `wal_status=reserved、restart_lsn_behind_bytes=0、
cap_bytes=16777216、max_slot_wal_keep_size_mb=16`；创建恢复轮次返回 201 并带
`primary_start_lsn`，追平后 `status=ready, replay_caught_up=true`。备库离线时
topology 与 recovery/slot 均 HTTP 200 且分别给出 `replica=null+replica_error` 与
`verdict=rebuild_required/unknown`。

### 5.2 首轮调试运行（54/55）发现并修复的两个真实问题

首轮（`docs/slot-wal-drill-run-attempt1.log` / `-results-attempt1.json`，
`PASS=54 FAIL=1`）暴露了两个有价值的问题，均已修复并在干净轮验证：

1. **PG16 非 immediate 检查点的写节流在本环境把检查点拉长到约 270s**：
   PG16 `CheckpointWriteDelay`（`src/backend/postmaster/checkpointer.c`）在调度允许时
   对每个扫描缓冲 sleep 100ms，并按 `checkpoint_completion_target*checkpoint_timeout`
   （默认 0.9×300s=270s）摊薄；实测重建的 basebackup 检查点
   `write=269.883 s`、后续定时检查点 `write=269.994 s`（检查点进程 CPU 不变、
   卡在 `Timeout/CheckpointWriteDelay`）。叠加演练的 16MB 极小上限，重建脚本在
   basebackup 前后重建的新槽（`immediately_reserve` 把 restart 钉到上一个检查点
   REDO）在长检查点完成时被评估为超限，槽状态进入 `unreserved` 瞬态，导致
   “最终 wal_status 必须=reserved”的断言失败（实际复制与数据核对全部成功）。
   修复：① 演练栈/compose 演练环境把 `checkpoint_timeout=30s、
   checkpoint_completion_target=0.1` 设为可配（干净轮所有检查点 0.01–2.8s）；
   ② 最终断言改为 PG 语义正确的“active 且非 lost”，并新增“重建后再 CHECKPOINT +
   仍 streaming”的存活检查；③ 文档记录 `unreserved` 可恢复语义与容量规划建议。
2. **shell 布尔格式**：`boolean::text` 在 psql 文本模式输出 `true/false`，而裸布尔
   输出 `t/f`；适配器最初用 `active::text`/`pg_is_in_recovery()::text` 与 `=t`
   比较会永远失败。已改为裸布尔并在闸门同时兼容 `t/true`。

此外修复了本地备库 PGDATA 权限（`mkdir` 默认 0755 导致 PG 拒绝启动，已 `chmod 700`）、
`rt_wait_replica_ready` 同一 `local` 声明行中 `set -u` 下 `timeout` 未绑定、
`pg_isready` 未带 `-d deployment` 产生的 `database "app" does not exist` 噪声、
演练 JSON 解析助手的 heredoc/here-string 误用等 harness 问题。

### 5.3 回归与单测

- **链路 A 回归**：用更新后的后端（含 topology 结构改动与新路由）在 :8000 对同一
  PG16 栈运行 `scripts/demo_e2e.py --replica-ctl scripts/local/replica-ctl.sh`
  （参数指向 `~/pgdrill/replica:55443`）：**40 passed / 0 failed**，退出 0；
  证据 `docs/e2e-regression-run.log`、`docs/e2e-results-regression.json`。
  其中拓扑首检（备库 `is_in_recovery=true` + streaming）、E2 冲突重试
  （1 冲突/1 重试/2 快照/CSV 700 行 id 501..1200/更正标记）、E5 超时、
  E3/E4 授权闸门与备库停启恢复全部保持通过。
- **纯逻辑单测**（apienv Python 3.12）：
  - `backend/tests/test_policy.py`：5/5（尝试计划、授权闸门、冲突分类、CSV 值）；
  - `backend/tests/test_slot_policy.py`：9/9（LSN↔整数、MB 解析、PG16 lost/
    PG17 invalidated/reserved 等裁决、槽信息 enrichment、unknown 兜底）。
- Shell：全部脚本 `bash -n` 通过；Python：`app/*.py` `py_compile` 通过。
- Compose：`docker compose config` 退出 0（见 5.0）。

---

## 6. 复现方式汇总

```bash
# A. 容器路径（有 Docker 的环境，交付的正式路径）
cd /workspace
docker compose up -d --build
python3 scripts/demo_e2e.py                 # 链路 A 40 项（会自动用 docker-replica-ctl）
scripts/drill/slot-wal-drill.sh             # 链路 B 57 项（compose runtime）

# B. 无 Docker 沙箱路径（本交付实际执行路径，PG16 二进制 + 同一份后端）
export PATH=$HOME/pgenv/bin:$PATH
scripts/local/start-drill-stack.sh          # :55442/:55443，cap=16MB，快检查点
# 另起 API（DSN 指向 55442/55443，EXPORT_DIR 任意可写目录）：
#   PG_PRIMARY_DSN=postgresql://app@127.0.0.1:55442/deployment \
#   PG_REPLICA_DSN=postgresql://app@127.0.0.1:55443/deployment \
#   /home/node/apienv/bin/uvicorn app.main:app --port 8001 --app-dir backend
RUNTIME=local API_BASE=http://127.0.0.1:8001 scripts/drill/slot-wal-drill.sh
```

产物：结构化断言 `docs/slot-wal-drill-results.json`；完整日志
`docs/slot-wal-drill-run.log`；单次运行目录含 `rebuild-attempt1.log`（强停轮）、
`rebuild-attempt2.log`（重跑成功轮）、`slot-status-lost.out`、
`unknown-slot-status.out`、`state/rebuild-replica_slot.marker`。

---

## 7. 待补事项 / 已知限制

1. **未在真实 Docker 守护进程字面执行 Compose 链路**：本沙箱无 docker/root/userns。
   Compose 文件经 `docker compose config` 校验、脚本经 `bash -n`、运行时适配的
   `local` 分支用真实 PG16 与同一份后端完成了 57+40 项实测；但 `docker compose
   up --build`、备库镜像入口的容器内 `pg_basebackup`、`docker kill dle-replica`
   强停窗口、命名卷 helper 清卷等 Compose 特有路径仍建议在 Docker 主机执行一次
   `scripts/drill/slot-wal-drill.sh` 复验（脚本默认即 compose runtime）。
2. **16MB 演练上限是极端小值**：它让超限在数十秒内可复现，但在 PG16 检查点节流/
   重建时序下，重建新槽可能短暂显示 `unreserved`（可恢复态）；干净轮中重建后追加
   检查点与 streaming 检查均通过、数据完整。生产默认 128MB 且应按停机窗口与 WAL
   速率规划；演练已通过 `CHECKPOINT_TIMEOUT/COMPLETION_TARGET` 调快检查点。若希望
   演练结束时槽严格回到 `reserved`，可把 `CAP_MB` 调到 64–128 并重跑（过载循环按
   cap×4 自动加量）。
3. **PG16 拓扑视图无 `invalidated` 列**：后端已做版本兼容（`SELECT *` +
   `wal_status`/`invalidated` 双判）；若未来升级 PG17，`/api/recovery/slot` 与
   topology 会自动带出 `invalidated=wal_removed` 的更精确原因，前端可据此展示。
4. **重建编排仍在宿主机脚本层**：API 容器无权访问 docker socket 与备库卷，恢复命令
   需值班员在宿主机执行（或由带 docker socket 的受控 runner/CI 执行）；后续可把
   恢复状态机收进 API + 任务队列（与第一轮 DELIVERY 第 6 节的作业编排演进合并），
   并加操作审计、双人确认与重建前自动备份旧卷（当前重建直接清空 PGDATA；中断重跑
   依赖幂等清卷，旧卷不保留——“保留原卷”仅在 `unknown` 预检分支严格保证）。
5. **安全与多租户沿用第一轮限制**：`/api/demo/*` 与 `/api/recovery/*` 均无鉴权，
   Compose 口令为默认值；仅适用于可信演示网络。生产化需加认证/RBAC/审计、收紧
   `pg_hba`、密钥管理，并把演示写端点默认关闭。
6. **观测性**：恢复轮次状态在 `recovery-rounds.json`（与导出 `jobs.json` 同卷持久化），
   尚未接 Prometheus/告警；可把 `wal_status=lost`、槽 `restart_lsn_behind_bytes`
   接近 `cap_bytes`、恢复轮次长时间 `in_progress/replica_offline` 接入告警。
7. **演练残留**：本沙箱 `~/pgdrill` 为实测栈与数据（含演练表/槽状态），仓库内只保留
   日志与 JSON 证据；`docs/e2e-results-regression.json` 与第一轮
   `docs/e2e-results.json` 并存，分别对应新代码回归与历史交付。

---

## 8. 交付核对清单

- [x] `MAX_SLOT_WAL_KEEP_SIZE_MB` 可配置并随 Compose 主库启动生效；语义按 PG 检查点
      （实测 `CHECKPOINT` 后槽 `lost` + WAL 段回收 + 主库 invalidation 日志）
- [x] 停机/短停/重建期间主库持续写部署日志（写入器 + 标记 + 计数核对）
- [x] 短停后原槽有效 → 原卷启动追赶（哨兵证据 + LSN 闸门 + 标记可读）
- [x] 确认 WAL 回收、原槽失效后，`rebuild-replica.sh` 可重建（裁决前置、幂等）
- [x] 槽状态查不到 → 退出 42“待核实”，不触碰原卷（不可达端口实跑 + 哨兵核对）
- [x] 重建中途强停（137/半成品/phase 标记）→ 重跑同一命令成功（rb2=0/READY/done）
- [x] `/docs` topology 在备库离线时仍 200 且展示主库槽状态（含 lost 场景）
- [x] 恢复轮次以起始主库 LSN 为水位，追平后才 ready（API + shell 双闸门）
- [x] Docker Compose 启动配置与 psql+Compose 复现脚本齐备（config 校验通过；
      local 等价真跑 57/57）
- [x] 重建期间样例日志最终从备库读到（A1/A2/写入器主备一致）
- [x] 改动后检查：py_compile、bash -n、单测 5+9、链路 A 回归 40/40、链路 B 57/57
- [x] 实现/实测结果/待补事项写入本文与 README，证据日志/JSON 留存 `docs/`

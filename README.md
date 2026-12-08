# 部署日志 CSV 导出 · PostgreSQL 一主一备物理复制 · 复制冲突重试 · 离线槽 WAL 上限与备库重建演练

值班员从 **备库** 导出部署日志 CSV；主库清理旧行并 `VACUUM` 时，备库上跨越清理点的
快照读会被**恢复冲突**取消。本项目用 FastAPI + Docker Compose（PostgreSQL 16 一主一备
物理流复制）实现两条演练链路：

- **链路 A（原有）复制冲突重试**：在 Swagger `/docs` 发起导出，演示时可在**首批读完后
  暂停**；暂停期间在主库更正样例日志、删除旧行并 `VACUUM`，备库回放后第二批读被冲突
  取消；worker 在**调用方给定的总时限内另开新快照重试**；只有显式
  `allow_primary_fallback=true` 才允许转主库；每份 CSV **完整取自同一个快照**，全部
  写完并原子改名后才开放下载。
- **链路 B（新增）离线复制槽 WAL 上限与备库重建**：主库
  `max_slot_wal_keep_size` 可由 `MAX_SLOT_WAL_KEEP_SIZE_MB` 配置，超上限后
  **PostgreSQL 在检查点把离线槽置失效（PG16：`wal_status=lost`）并回收 WAL**；
  短停后原槽仍有效时备库**复用原卷**续传追赶；确认 WAL 已回收、原槽失效后，值班员
  运行 `scripts/recovery/rebuild-replica.sh` 重建备库，命令中途被强停后**重跑同一
  命令**即可恢复；槽状态查不到时命令以退出码 42 提示“待核实”且**保留原卷**；
  `/api/demo/topology` 在备库离线时仍返回 200 与主库槽状态；恢复轮次
  `POST /api/recovery/rounds` 记录起始主库 LSN，备库回放追平后才 `ready`。

## 快速启动（Docker Compose，交付路径）

```bash
cd /workspace
cp .env.example .env        # 可选；默认口令/端口/槽 WAL 上限见 .env.example
docker compose up -d --build
docker compose ps          # 三个服务：postgres-primary / postgres-replica / api
```

- Swagger：http://localhost:8000/docs
- 健康检查：http://localhost:8000/health
- 拓扑：`GET http://localhost:8000/api/demo/topology`（主库 `pg_is_in_recovery=false`，
  `replication_slots[]` 含 `replica_slot` 的 `active/wal_status/restart_lsn/verdict`；
  备库离线时 `replica=null` + `replica_error`，HTTP 仍 200）
- 槽裁决：`GET http://localhost:8000/api/recovery/slot`
  （`resume_existing_volume` / `rebuild_required` / `unknown` 三态）
- 恢复轮次：`POST /api/recovery/rounds` → 轮询 `GET /api/recovery/rounds/{id}`，
  `status=ready` 当且仅当备库回放 LSN 追平本轮 `primary_start_lsn`
- 宿主机端口：API `8000`、主库 `54321`、备库 `54322`（可在 `.env` 改）

> 备库容器首次启动时用 `pg_basebackup` 从主库做物理基础备份，并配置
> `standby.signal`、`primary_conninfo` 与永久复制槽 `replica_slot`。

## 复制槽 WAL 上限与重建演练（链路 B，约 2 分钟）

一键脚本用 **psql + Compose**（或无 Docker 沙箱里的原生 PG16）复现两段剧情并做
57 项断言：

```bash
# Docker Compose 路径（脚本自动用 16MB 小上限 + 快检查点重建演练栈）
scripts/drill/slot-wal-drill.sh

# 常用可调：CAP_MB=16（槽 WAL 上限）、CHECKPOINT_TIMEOUT=30s
CAP_MB=32 scripts/drill/slot-wal-drill.sh
```

脚本流程与断言：

1. **阶段 A 短停续传（原卷）**：记录恢复轮次起始 LSN → 在备库 PGDATA 放原卷哨兵 →
   `docker compose stop postgres-replica` → 主库持续写入带标记的部署日志（小量，不触
   上限）→ `CHECKPOINT`（上限生效点）后槽仍 `reserved` → 用原卷启动备库 → 回放追平
   起始 LSN、恢复 streaming → 哨兵仍在（证明未重建卷）→ 短停标记与 200 条批次日志
   从备库读到 → API 轮次 A `ready`；备库离线期间 topology 仍显示主库槽状态。
   另用不可达主库端口验证 `slot-status.sh` / `rebuild-replica.sh` 均退出 42、输出
   “待核实”，且原卷哨兵保留。
2. **阶段 B 超限回收 + 中断重建**：停备库并冻结槽 `restart_lsn` 与 WAL 段清单 →
   主库写约 73MB WAL（槽后移 ≥ cap×4）→ `CHECKPOINT` 后槽 `wal_status=lost`、
   冻结段 `pg_walfile_name(restart_lsn)` 已不存在、最旧段前进 → topology/`/api/recovery/slot`
   裁决 `rebuild_required` → 创建恢复轮次 B → 后台运行
   `scripts/recovery/rebuild-replica.sh`，观测到 `pg_basebackup` 后强杀容器/备份进程
   （退出 137，PGDATA 残留 1300+ 半成品文件，标记停在 `phase=basebackup`）→
   **重跑同一命令** → `REBUILD_READY`、标记 `phase=done`、API 轮次 B `ready` →
   强停前后两个重建窗口标记 `DRILL_REBUILD_MARKER_A1/A2_*` 与持续写入器
   `DRILL_WRITER_*` 的 277（或本轮实际条数）条日志、最大序号在主备一致 →
   重建后再 `CHECKPOINT` 槽仍非 `lost` 且 streaming；原卷哨兵消失（确为全新基础备份）。

配套运维命令（也可单独使用）：

```bash
scripts/recovery/slot-status.sh                 # 只读查询槽状态与裁决（退出码 0/42）
scripts/recovery/rebuild-replica.sh              # 恢复命令：先预检裁决，再原卷续传或重建
scripts/drill/deploy-log-writer.sh --tag T      # 主库部署日志持续写入器（演练自动起停）
```

Compose 运行时适配在 `scripts/recovery/lib-runtime.sh`（`RUNTIME=compose|local`）；
无 Docker 的本机实测路径：

```bash
# 已用 micromamba 在 ~/pgenv 装好 PG16 时：
RUNTIME=local API_BASE=http://127.0.0.1:8001 scripts/drill/slot-wal-drill.sh
# 脚本会自动调用 scripts/local/start-drill-stack.sh 拉起 :55442/:55443 演练栈；
# 另需用 backend/ 依赖在 :8001 起 API（DSN 指向 55442/55443）。
```

最近一次干净实测：**57/57 断言通过**，证据见
[`docs/SLOT_WAL_RECOVERY.md`](docs/SLOT_WAL_RECOVERY.md)、
[`docs/slot-wal-drill-run.log`](docs/slot-wal-drill-run.log)、
[`docs/slot-wal-drill-results.json`](docs/slot-wal-drill-results.json)；
首轮调试运行（54/55，暴露并修复了检查点节流与断言口径问题）保留在
`docs/slot-wal-drill-run-attempt1.log`。

## /docs 冲突演示剧本（链路 A，约 1 分钟）

1. `POST /api/demo/seed` —— 造 1200 条样例（含 500 条 30 天前旧行，消息含逗号/引号）。
2. `POST /api/exports`，请求体：
   ```json
   {"name":"conflict-demo","batch_size":300,"deadline_seconds":180,
    "pause_after_first_batch":true,"allow_primary_fallback":false,"source":"replica"}
   ```
   返回 `201` 与作业 `id`。
3. 轮询 `GET /api/exports/{id}`，直到 `status="paused"`（首批 300 行已写临时文件，
   备库快照事务仍开着）。
4. `POST /api/demo/correct`，body `{"id":501,"message":"CORRECTED_MARKER_501"}` —— 更正样例。
5. `POST /api/demo/cleanup`，body `{"retention_days":14,"vacuum":true}` ——
   主库删除 500 条旧行并 `VACUUM`；端点会等备库回放 LSN 追平。
6. `POST /api/exports/{id}/resume` —— 放行；第二批读被恢复冲突取消，worker 自动另开
   备库快照重试，作业变为 `completed`。
7. `GET /api/exports/{id}/download` 下载 CSV：应为 **700 行、id 恰为 501..1200、
   含更正标记**（证明整份 CSV 来自清理后的同一个新快照，没有拼接首批残片）。
8. 看 `GET /api/exports/{id}` 的 `metrics`：
   `conflict_cancellations=1, retries=1, snapshot_attempts=2`，
   `batch_reads_issued=5 / batch_reads_succeeded=4`。

**超时剧本**：发起 `deadline_seconds=6` 且 `pause_after_first_batch=true` 的导出，
paused 后不 resume → 约 6 秒后 `status=failed, error_code=deadline_exceeded`，
下载返回 409；此前完成的作业下载不受影响。

**授权闸门剧本**：`docker stop dle-replica` 后，
- `allow_primary_fallback=true` 的导出会在两次备库尝试失败后转主库完成；
- `allow_primary_fallback=false` 的导出直接失败
  `replica_failed_primary_not_allowed`，全程不读主库；
- `docker start dle-replica` 后备库凭复制槽继续流式复制。

## 自动化实测

```bash
# 链路 A：冲突重试 / 授权闸门（40 项断言）
python3 scripts/demo_e2e.py                 # 纯标准库；自动识别 docker 中的 dle-replica
python3 scripts/demo_e2e.py --base-url http://localhost:8000 \
    --replica-ctl scripts/local/replica-ctl.sh   # 本地原生 PG 运行时

# 链路 B：槽 WAL 上限 / 短停续传 / 超限中断重建（57 项断言）
scripts/drill/slot-wal-drill.sh             # Docker Compose 运行时（默认）
RUNTIME=local API_BASE=http://127.0.0.1:8001 scripts/drill/slot-wal-drill.sh
```

最近一次实测（2026-12-08，本沙箱无 Docker 守护进程，链路 B 用 PG 16.16 原生主备 +
同一份 backend 代码按 Compose 同 GUC 实测；Compose 文件经 `docker compose config`
校验）：

- 链路 B 干净轮：**57/57 通过**，证据
  [`docs/slot-wal-drill-run.log`](docs/slot-wal-drill-run.log)、
  [`docs/slot-wal-drill-results.json`](docs/slot-wal-drill-results.json)；
  实现与过程见 [`docs/SLOT_WAL_RECOVERY.md`](docs/SLOT_WAL_RECOVERY.md)。
- 链路 A 回归：**40/40 通过**（新后端代码 + 拓扑容错改动后），
  [`docs/e2e-regression-run.log`](docs/e2e-regression-run.log)、
  [`docs/e2e-results-regression.json`](docs/e2e-results-regression.json)。
- 纯逻辑单测：`backend/tests/test_policy.py` 5/5、`backend/tests/test_slot_policy.py` 9/9。
- 上一版链路 A 的历史证据：[`docs/DELIVERY.md`](docs/DELIVERY.md)、
  [`docs/e2e-run.log`](docs/e2e-run.log)、[`docs/e2e-results.json`](docs/e2e-results.json)。

## 目录

```
docker-compose.yml                  # 一主一备 + API 编排（含 max_slot_wal_keep_size 等可配 GUC）
.env.example                        # 端口/口令/槽名/槽 WAL 上限/检查点节奏/默认时限
docker/postgres/01-primary-init.sh  # 主库首启：复制账号/槽/表/pg_hba
docker/postgres-replica/            # 备库镜像：pg_basebackup 入口
backend/                            # FastAPI 应用
  app/config.py db.py schemas.py exporter.py demo.py exports_router.py main.py
  app/recovery.py                   # 槽状态三态裁决 + 恢复轮次 LSN 就绪水位（新增）
  app/recovery_router.py             # /api/recovery/slot|rounds（新增）
  tests/test_policy.py              # 导出策略单测（5 项）
  tests/test_slot_policy.py         # 槽裁决/LSN/容量单测（9 项，新增）
scripts/demo_e2e.py                 # 链路 A 端到端实测驱动（40 项断言）
scripts/docker-replica-ctl.sh       # compose 运行时备库 stop/start
scripts/recovery/
  lib-runtime.sh                    # compose|local 运行时适配（psql/停启/清卷/备份/闸门）
  slot-status.sh                    # 值班员槽状态查询（退出 0/42，只读）
  rebuild-replica.sh                # 恢复命令：预检裁决→原卷续传或幂等重建（可重跑）
scripts/drill/
  slot-wal-drill.sh                 # 链路 B 一键演练（57 项断言，两阶段）
  deploy-log-writer.sh              # 停机/重建期间主库部署日志持续写入器
scripts/local/                      # 无 Docker 沙箱的等效原生 PG 实测 harness
  start-drill-stack.sh / stop-drill-stack.sh   # 链路 B 的 PG16 :55442/:55443 演练栈
  start-local-stack.sh / replica-ctl.sh / run-api-local.sh / probe_conflict.py
docs/
  SLOT_WAL_RECOVERY.md              # 本轮槽上限与重建：实现 / 实测结果 / 待补项（新增）
  DELIVERY.md                       # 上一轮 CSV 导出/冲突重试交付说明
  slot-wal-drill-run*.log/json      # 链路 B 实测证据（干净轮 + 首轮调试留存）
  e2e-regression-run.log/json       # 链路 A 在新代码上的 40/40 回归证据
```

## 说明

本项目是演示/验证用途：`/api/demo/*` 是无鉴权写端点，Compose 口令为默认值，
作业与恢复轮次状态为单机 JSON 持久化。生产化改造清单见
[`docs/DELIVERY.md`](docs/DELIVERY.md) 的“待补项”与
[`docs/SLOT_WAL_RECOVERY.md`](docs/SLOT_WAL_RECOVERY.md) 的“待补事项”。

# 部署日志 CSV 导出 · PostgreSQL 一主一备物理复制 · 复制冲突重试演示

值班员从 **备库** 导出部署日志 CSV；主库清理旧行并 `VACUUM` 时，备库上跨越清理点的
快照读会被**恢复冲突**取消。本项目用 FastAPI + Docker Compose（PostgreSQL 16 一主一备
物理流复制）实现：

- 在 Swagger `/docs` 发起导出，演示时可在**首批读完后暂停**；
- 暂停期间在主库更正样例日志、删除旧行并 `VACUUM`，备库回放后第二批读被冲突取消；
-  worker 在**调用方给定的总时限内另开新快照重试**；只有显式 `allow_primary_fallback=true`
  才允许转主库；
- 每份 CSV **完整取自同一个快照**，全部写完并原子改名后才开放下载；
- 到期未完成即 `failed(deadline_exceeded)`；**之前已完成的 CSV 仍可下载**；
- 每个作业报告**实际读库批次数、冲突次数、重试次数、各次快照**。

## 快速启动（Docker Compose，交付路径）

```bash
cd /workspace
cp .env.example .env        # 可选；默认口令/端口见 .env.example
docker compose up -d --build
docker compose ps          # 三个服务：postgres-primary / postgres-replica / api
```

- Swagger：http://localhost:8000/docs
- 健康检查：http://localhost:8000/health
- 拓扑：`GET http://localhost:8000/api/demo/topology`（主库 `pg_is_in_recovery=false`，
  备库 `true`，`pg_stat_replication` 中 `dle-replica` 为 `streaming`）
- 宿主机端口：API `8000`、主库 `54321`、备库 `54322`（可在 `.env` 改）

> 备库容器首次启动时用 `pg_basebackup` 从主库做物理基础备份，并配置
> `standby.signal`、`primary_conninfo` 与永久复制槽 `replica_slot`。

## /docs 演示剧本（约 1 分钟）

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
python3 scripts/demo_e2e.py                 # 纯标准库；自动识别 docker 中的 dle-replica
python3 scripts/demo_e2e.py --base-url http://localhost:8000 \
    --replica-ctl scripts/local/replica-ctl.sh   # 本地原生 PG 运行时
```

最近一次实测：**40/40 检查通过**，证据见 [`docs/DELIVERY.md`](docs/DELIVERY.md)、
[`docs/e2e-run.log`](docs/e2e-run.log)、[`docs/e2e-results.json`](docs/e2e-results.json)。

## 目录

```
docker-compose.yml                  # 一主一备 + API 编排
.env.example                        # 端口/口令/默认时限
docker/postgres/01-primary-init.sh  # 主库首启：复制账号/槽/表/pg_hba
docker/postgres-replica/            # 备库镜像：pg_basebackup 入口
backend/                            # FastAPI 应用
  app/config.py db.py schemas.py exporter.py demo.py exports_router.py main.py
  tests/test_policy.py              # 无 DB 策略单测（5 项）
scripts/demo_e2e.py                 # 端到端实测驱动（40 项断言）
scripts/docker-replica-ctl.sh       # compose 运行时备库 stop/start
scripts/local/                      # 无 Docker 沙箱的等效原生 PG 实测 harness
docs/DELIVERY.md                    # 交付说明：实现 / 实测结果 / 待补项
```

## 说明

本项目是演示/验证用途：`/api/demo/*` 是无鉴权写端点，Compose 口令为默认值，
作业状态为单机 JSON 持久化。生产化改造清单见 `docs/DELIVERY.md` 的“待补项”。

# 交付说明：部署日志 CSV 导出（FastAPI + PostgreSQL 一主一备物理复制 + 冲突重试）

- 交付日期：2026-12-07
- 代码仓库：`/workspace`（git 工作区，基于初始提交 `31344eb`）
- 一句话结论：**需求要求的链路已全部实现并实测通过**——中途取消后的“冲突 → 总时限内另开
  快照重试 → 完整单快照 CSV 原子发布”复现成功（E2：1 次冲突、1 次重试、2 个快照、
  CSV 700 行且 id 恰为 501..1200）；超时按 `deadline_exceeded` 报错且历史成品可下载；
  转主库严格受 `allow_primary_fallback` 授权控制。端到端脚本 **40/40 断言通过**。

---

## 1. 需求 → 实现对照

| 需求 | 实现 | 实测证据 |
|---|---|---|
| FastAPI 接 PostgreSQL 一主一备物理复制 | `docker-compose.yml` 三个服务；主库 `postgres:16-bookworm`，备库自定义镜像首启 `pg_basebackup -R` 物理克隆 + `standby.signal` + `primary_conninfo` + 永久槽 `replica_slot`；GUC 对齐（`wal_level=replica`、`hot_standby=on`、`hot_standby_feedback=off`、`max_standby_streaming_delay=2s`） | `/api/demo/topology`：主库 `is_in_recovery=false`，备库 `true`，`pg_stat_replication` 中 `dle-replica/streaming/async`，LSN 一致 |
| 在 `/docs` 发起 CSV 导出 | FastAPI 自带 Swagger `/docs`（中文说明内含完整剧本）；`POST /api/exports` 异步建作业返回 201 | `/docs` 返回 200，`/openapi.json` 注册全部 10 个路径 |
| 首批读完后暂停，更正样例并在主库 VACUUM | 请求参数 `pause_after_first_batch`；worker 读完首批后在**保持快照事务与连接**的情况下等 `threading.Event`；`POST /api/demo/correct`（主库 UPDATE）、`POST /api/demo/cleanup`（主库 DELETE + `VACUUM (ANALYZE)`，并等备库回放追平） | E2 轮询到 `paused` 且 `rows_exported=300`；correct 更新 id=501；cleanup `deleted=500, vacuum=true, replay.caught_up=true, wal_diff_bytes=0` |
| 回放冲突取消读取后，总时限内另开快照重试 | 每次尝试新开连接并 `START TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY`；冲突分类后按计划进入 `replica-retry`（新快照）；总时限为跨尝试墙钟预算，每批前/暂停等待都检查 | E2 尝试 1 命中恢复冲突失败，尝试 2（角色 `replica-retry`，新快照 `757:757:` → 新 id）成功；指标 `conflict=1, retries=1, attempts=2` |
| 经允许才可转主库 | 尝试计划由 `allow_primary_fallback` 决定：默认 `[replica/initial, replica/retry]`；仅当显式 `true` 才追加 `primary/primary-fallback`；代码路径上未授权时根本不会创建主库读连接 | E3（授权、停备库）：3 次尝试 `sources=["replica","primary"]` 经主库完成；E4（未授权）：`error_code=replica_failed_primary_not_allowed`，`sources_attempted=["replica"]` |
| 每份 CSV 完整取自一次快照，写完才开放下载 | 每次尝试重写隐藏临时文件 `.<id>.csv.tmp`；keyset 分批（`WHERE id > %s ORDER BY id LIMIT n`）全部走同一快照；逐批 flush、结束 fsync；`os.replace` 原子改名后才置 `completed`；下载端点对非 completed 返回 409 | E2 最终 CSV 700 行、id 严格 `501..1200`、含更正标记、无 id≤500（若拼接了首批残片必然出现 1..300）；E5/E4 下载均 409；E1/E2 在后续失败后重下 SHA-256 不变 |
| 到期未完成报错，之前成品仍可下载 | `deadline_seconds` 硬预算；到期抛 `DeadlineExceeded` → 作业 `failed/deadline_exceeded`，清理临时文件；作业间文件与记录独立，`jobs.json` 原子持久化 | E5 `deadline_seconds=6`：23:07:44 创建、23:07:50 终态，`error_message="首批读完后等待 /resume 超过总时限 6s"`；其后 E1/E2 重下哈希一致；API 重启后 5 个作业与 E1 CSV（1200 行）仍可下载 |
| 报告实际读库、冲突、重试次数 | 每作业 `metrics` + 每尝试 `attempts[]`（源/角色/快照 id/批数/行数/错误码/SQLSTATE/原文/是否冲突） | 见第 5 节实测表；`GET /api/exports/{id}` 与 `/docs` 响应均可查看 |
| Docker Compose 启动 | `docker-compose.yml` + 后端镜像 `backend/Dockerfile` + 备库镜像 `docker/postgres-replica/` + 主库初始化脚本 | YAML/结构与全部 shell `bash -n` 核对通过；**本沙箱无 Docker 守护进程，未能在此字面执行 compose**（见 5.0 诚实说明），改用完全相同的 GUC 与同一份代码做了原生主备实测 |
| 核对改动 + 实测 + 交付说明 | 策略单测 5/5；冲突探针；40 项 e2e；本说明 + 日志/JSON 证据 | 全部留存于 `docs/` 与 `scripts/` |

---

## 2. 实现结构

```
docker-compose.yml                 编排：postgres-primary / postgres-replica / api
.env.example                       端口(54321/54322/8000)、口令、默认时限与批大小
docker/postgres/01-primary-init.sh 首启：replicator(REPLICATION LOGIN)、物理槽 replica_slot、
                                   deployment_logs 表/索引、演示用 pg_hba 规则（幂等，已实测可重复执行）
docker/postgres-replica/
  Dockerfile                       FROM postgres:16-bookworm + replica-entrypoint.sh
  replica-entrypoint.sh            空 PGDATA -> pg_basebackup -Fp -Xs -P -R -> 补全
                                   primary_conninfo(含口令) 与 primary_slot_name -> 官方入口启动
backend/
  requirements.txt                 fastapi 0.115.6 / uvicorn[standard] 0.34.0 /
                                   psycopg[binary] 3.2.3 / pydantic 2.10.4
  Dockerfile                       python:3.12-slim，uvicorn app.main:app
  app/config.py                    环境变量 DSN / EXPORT_DIR / 默认时限批大小 / 超时
  app/db.py                        连接工厂；恢复冲突与连接故障分类（消息 + SQLSTATE）
  app/schemas.py                   请求/作业/指标/尝试模型（同时作为持久化记录）
  app/exporter.py                  ExportManager + worker：计划、快照读循环、暂停闸门、
                                   时限、重试、CSV 写入与原子发布、jobs.json 持久化与重启恢复
  app/demo.py                      /api/demo/seed|correct|cleanup|state|topology + 回放追平等待
  app/exports_router.py            POST/GET /api/exports、GET/{id}、POST/{id}/resume、GET/{id}/download
  app/main.py                      FastAPI 应用、/docs 中文说明、/health、启动幂等建表
  tests/test_policy.py             无 DB 策略单测（尝试计划/授权/冲突分类/CSV 值），5 项全过
scripts/
  demo_e2e.py                      端到端驱动（纯标准库，40 断言，写 docs/e2e-results.json）
  docker-replica-ctl.sh            compose 运行时 `docker stop/start dle-replica`
  local/start-local-stack.sh        无 Docker 沙箱：micromamba PG16 二进制拉起同 GUC 主备
  local/replica-ctl.sh             原生运行时备库 stop/start（e2e 第 5 组用）
  local/run-api-local.sh           venv 启动同一 FastAPI 代码
  local/probe_conflict.py          最小冲突复现探针
docs/
  DELIVERY.md                      本文件
  e2e-run.log                      最终一次 40/40 完整运行日志
  e2e-results.json                结构化结果（全部检查 + 5 个作业完整记录）
  e2e-run-attempt1-partial.log    调试过程首次运行日志（保留，记录两个已修复的 harness 问题）
README.md                          快速上手与 /docs 剧本
```

### 2.1 一致性与发布语义（核心不变量）

1. **一次尝试 = 一个快照**：每次尝试新开 psycopg 连接（`autocommit=True` 以便显式
   `START TRANSACTION`），执行 `START TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY`，
   并 `SELECT pg_current_snapshot()::text` 记录快照 id 到 `attempts[].snapshot`。
2. **分批但不跨快照**：用 keyset 分页 `SELECT id,... FROM deployment_logs WHERE id > %s
   ORDER BY id LIMIT n`，所有批次在同一事务/快照内；不使用会跨越快照的混合读取。
3. **临时文件重写 + 原子发布**：`EXPORT_DIR/.<job_id>.csv.tmp` 每次尝试以 `"w"` 截断重写
   （因此失败尝试的首批残片不可能进入最终文件）；写完 `flush + os.fsync`，关闭后
   `os.replace` 为 `<job_id>.csv` 并 fsync 目录；作业状态在 replace 之后才置 `completed`，
   `download_url` 此时才出现。下载端点只服务 `completed` 且文件存在的作业，否则 409。
4. **总时限**：`deadline_wall_ts = 创建时刻 + deadline_seconds`；在每个尝试开始前、
   每批 SELECT 前、暂停事件等待（`event.wait(timeout=剩余)`）处检查；到期统一
   `failed/deadline_exceeded` 并删除临时文件。另设 `statement_timeout=30s` 兜底单条批读。
5. **重试与授权计划**：
   - `source=replica`（默认）：`[replica/initial → replica/replica-retry]`；
     `allow_primary_fallback=true` 时再追加 `[primary/primary-fallback]`。
   - `source=primary`：仅 `[primary/primary-initial]`（调用方显式指定主库）。
   - 计划逐步骤执行，前一步失败才进入下一步；任何一步成功即发布并结束。
6. **冲突识别**：`is_recovery_conflict()` 命中消息 `conflict with recovery`
   （或 SQLSTATE `40001` 且消息含 recovery）。实测中暂停点冲突表现为空闲事务上的
   **FATAL 连接终止**（见 5.2），psycopg 包装异常 `sqlstate=None` 但消息完整，分类可靠；
   活跃查询被取消的经典 `ERROR ... conflict with recovery`（40001）同样命中。
7. **作业隔离与持久化**：每个作业独立 id/文件/线程；`jobs.json` 原子写（tmp+replace）
   记录全部作业；API 重启后加载记录，把残留 `queued/running/paused` 标记为
   `interrupted_by_process_restart`（执行线程已不存在），**completed 作业与 CSV 原样可下载**
   （已实测）。

### 2.2 指标口径（`GET /api/exports/{id}` → `metrics`）

| 字段 | 含义 |
|---|---|
| `snapshot_attempts` | 开启的快照事务数（= 尝试次数；每次尝试一条新连接） |
| `retries` | 首次尝试之后另开快照的次数（`replica-retry`、`primary-fallback` 等角色各计一次） |
| `batch_reads_issued` | 实际向 PostgreSQL 发出的分批 SELECT 条数；**被冲突取消的那一批也计入** |
| `batch_reads_succeeded` | 成功返回的批次数 |
| `conflict_cancellations` | 命中恢复冲突取消的次数 |
| `rows_exported` / `bytes_written` | 最终成功快照导出的行数 / CSV 字节数 |
| `sources_attempted` | 实际接触过的数据源（`replica` / `primary`） |
| `attempts[]` | 每次尝试的 `number/source/role/status/snapshot/batches/rows/conflict/error_code/error_sqlstate/error_message` |

---

## 3. 启动与复现

### 3.1 Docker Compose（交付的正式启动方式）

```bash
cd /workspace
docker compose up -d --build
docker compose ps                 # 期望 3 个服务 healthy / running
curl -s http://localhost:8000/health
# 浏览器打开 http://localhost:8000/docs 按 README 的剧本操作
# 自动化 40 项断言（宿主机需有 python3 标准库与 docker CLI）：
python3 scripts/demo_e2e.py
# 脚本会自动发现 docker 中的 dle-replica 并用 scripts/docker-replica-ctl.sh 控制停/启
```

端口可在 `.env` 调整：`API_HOST_PORT=8000`、`PRIMARY_HOST_PORT=54321`、
`REPLICA_HOST_PORT=54322`。数据保存在命名卷 `pg-primary-data / pg-replica-data / export-data`；
`docker compose down -v` 会清空主备数据并重新做基础备份。

### 3.2 无 Docker 环境的等效实测路径（本沙箱实际使用）

沙箱是无 root、无 docker socket、禁止 user namespace 的 Debian 12 容器，无法运行
Docker 守护进程；为完成“实测”，用 micromamba 安装免 root 的 PostgreSQL 16.16，
按 compose 中**完全相同的 GUC** 拉起原生一主一备，并用 venv 运行同一份 `backend/`：

```bash
# 1) 安装 PG16 二进制到 ~/pgenv（conda-forge）
#    （本环境用 micromamba create -p ~/pgenv -c conda-forge postgresql=16.*）
# 2) 启动原生主备 :55432/:55433
scripts/local/start-local-stack.sh
# 3) 安装后端依赖并启动 API :8000（DSN 指向 55432/55433，导出目录 ~/pgdemo/exports）
python3 -m venv ~/apivenv && ~/apivenv/bin/pip install -r backend/requirements.txt
scripts/local/run-api-local.sh
# 4) 冲突最小探针
~/apivenv/bin/python scripts/local/probe_conflict.py
# 5) 全量 e2e（指定原生备库控制脚本）
~/apivenv/bin/python -I scripts/demo_e2e.py \
    --replica-ctl /workspace/scripts/local/replica-ctl.sh
# 6) 纯逻辑单测
~/apivenv/bin/python backend/tests/test_policy.py
```

两条路径运行的是**同一份应用代码、同一套数据库参数与同一个 e2e 驱动**；区别仅在进程编排。

---

## 4. 演示操作的 HTTP 顺序（/docs 可直接点）

| 步 | 方法与路径 | 关键 body / 说明 |
|---|---|---|
| 0 | `GET /api/demo/topology` | 确认 streaming 复制 |
| 1 | `POST /api/demo/seed` | `{"rows":1200,"old_rows":500,"reset":true}` |
| 2 | `POST /api/exports` | `{"name":"conflict-demo","batch_size":300,"deadline_seconds":180,"pause_after_first_batch":true,"allow_primary_fallback":false}` |
| 3 | `GET /api/exports/{id}` 轮询 | 等到 `status="paused"` |
| 4 | `POST /api/demo/correct` | `{"id":501,"message":"CORRECTED_MARKER_501"}` |
| 5 | `POST /api/demo/cleanup` | `{"retention_days":14,"vacuum":true}`（删 500 旧行 + VACUUM + 等回放） |
| 6 | `POST /api/exports/{id}/resume` | 放行第二批 |
| 7 | `GET /api/exports/{id}` | 看 `completed` 与 metrics |
| 8 | `GET /api/exports/{id}/download` | 下载 700 行单快照 CSV |

超时变体：步骤 2 改用 `"deadline_seconds":6` 且保持暂停，步骤 3 后不做 4–6，轮询至
`failed/deadline_exceeded`，再下载该 id 得到 409，并重新下载早先作业验证仍 200。

---

## 5. 实测结果（2026-12-07，最终一轮 40/40 全绿）

证据文件：`docs/e2e-run.log`（完整人类可读日志）、`docs/e2e-results.json`（结构化）、
CSV 工件在 `/tmp/dle-e2e-artifacts/` 与 API 导出目录 `~/pgdemo/exports/`。

### 5.0 环境与核对

- 沙箱：Debian 12 (bookworm)，内核 7.0，uid=1000，`CapEff=0`，无 `docker`/`podman`、
  无 `/var/run/docker.sock`、`unshare -U` 被拒、无 sudo —— 容器化守护进程在该沙箱不可行。
- 替代实测栈：PostgreSQL **16.16**（conda-forge，`postgres (PostgreSQL) 16.16`），
  主 `127.0.0.1:55432` / 备 `127.0.0.1:55433`，复制槽 `replica_slot`，
  `pg_stat_replication.state=streaming`，LSN 反复对齐（`wal_diff_bytes=0`）。
- 应用运行时：Python 3.11.2 venv；fastapi 0.115.6、starlette 0.41.3、uvicorn 0.34.0、
  psycopg[binary] 3.2.3、pydantic 2.10.4（与 `backend/requirements.txt` 一致）。
- 静态核对：`docker-compose.yml` YAML 解析通过且三服务/绑定文件/卷齐全；
  7 个 shell 脚本全部 `bash -n` 通过；交付的主库初始化脚本对运行中的 PG 实际执行成功
  （角色/槽/表/索引/hba 均符合预期，重复执行幂等）；`/docs` → 200，OpenAPI 含全部路由；
  `backend/tests/test_policy.py` 5/5 通过。

### 5.1 冲突探针（`scripts/local/probe_conflict.py`，PASS）

独立最小复现：备库 `REPEATABLE READ` 快照读首批 1..300 → 主库 `DELETE id<=500; VACUUM`
→ 等回放追平 → 原快照事务第二批 `id>300` 读取报错；另开新快照读到 501..1000 共 500 行。
关键输出：

```
[probe] snapshot1=745:745: first batch ids 1..300 n=300
[probe] primary deleted=500, vacuum done, lsn=0/3082528
[probe] replica replayed to 0/3082528 (diff=-22088)
[probe] second batch raised psycopg.OperationalError
[probe]   sqlstate=None
[probe]   message=consuming input failed: terminating connection due to conflict with recovery
DETAIL:  User query might have needed to see row versions that must be removed.
HINT:  In a moment you should be able to reconnect to the database and repeat your command.
server closed the connection unexpectedly
[probe] new snapshot sees count=500 min=501 max=1000
[probe] PASS: 冲突取消可复现，新快照重试读到清理后的完整结果
```

这确认了：在“首批后暂停、清理发生在暂停期间”的时序下，冲突以**空闲快照事务被
FATAL 终止连接**的形式到达下一次读；应用的消息级分类与“每尝试新连接/新快照”设计正好覆盖。

### 5.2 全量 e2e（`scripts/demo_e2e.py`）：40 passed / 0 failed，退出码 0

五个作业的实测指标（最终一轮，UTC 2026-12-07 23:07）：

| 作业 (id) | 剧本 | 终态 | 快照尝试 | 重试 | 冲突 | 批读发出/成功 | CSV 行/字节 | 数据源 | 错误码 |
|---|---|---|---:|---:|---:|---:|---:|---|---|
| E1 baseline (`8a191282511a`) | 1200 行直接导备库 | completed | 1 | 0 | 0 | 5 / 5 | 1200 / 139,839 | replica | — |
| E2 conflict-retry (`c0f2e3178816`) | 首批 300 暂停→更正 501→删 500+VACUUM→resume | **completed** | **2** | **1** | **1** | **5 / 4** | **700 / 81,863** | replica（未转主） | — |
| E5 timeout (`69d0db03f456`) | deadline=6s，暂停后不 resume | **failed** | 1 | 0 | 0 | 1 / 1（首批 200） | 无文件 | replica | `deadline_exceeded` |
| E3 fallback-allowed (`464781de573b`) | 停备库 + `allow_primary_fallback=true` | completed | 3 | 2 | 0 | 2 / 2（主库批读） | 700 / 81,863 | replica→replica→**primary** | — |
| E4 fallback-denied (`f94c87550528`) | 停备库 + `allow_primary_fallback=false` | failed | 2 | 1 | 0 | 0 / 0（连接被拒） | 无文件 | **仅 replica** | `replica_failed_primary_not_allowed` |

E2 实际记录的冲突原文（`attempts[0].error_message`）：

```
OperationalError: consuming input failed: terminating connection due to conflict with recovery
DETAIL:  User query might have needed to see row versions that must be removed.
HINT:  In a moment you should be able to reconnect to the database and repeat your command.
server closed the connection unexpectedly ...
```

E2 内容一致性断言（全部 PASS）：

- 下载 200，表头 `id,service,level,message,created_at`；
- CSV 数据行 **700**，id 序列严格等于 `[501..1200]`（keyset 顺序）；
- `id=501` 的 message 恰为 `CORRECTED_MARKER_ROW_501_1796684861`（更正发生在新快照之前，
  且重试快照在清理之后）；
- 不含任何 `id<=500` 的已删除行；
- 样例消息中的中文、逗号、双引号被 `csv` 模块正确转义，`csv.reader` 解析无误。

超时与历史成品（PASS）：

- E5 创建 `23:07:44`、终态 `finished_at=23:07:50`（与 6s 预算吻合），
  `error_message="首批读完后等待 /resume 超过总时限 6s"`；
- E5 下载 `GET /api/exports/69d0db03f456/download` → **409**；
- E1、E2 在 E5 失败后重新下载均 200，**SHA-256 与首次下载完全一致**
  （`hash_match=True`）。

授权闸门（PASS）：

- `replica-ctl.sh stop` 停止备库后，E3 前两次备库尝试均 `Connection refused`
  （`127.0.0.1:55433`），第三次以 `primary-fallback` 角色在主库新快照完成 700 行；
- E4 两次备库尝试失败后作业失败，消息明确包含
  `调用方未授予转主库许可（allow_primary_fallback=false），按策略不接触主库读`；
  下载 409；
- `replica-ctl.sh start` 后备库恢复，`/api/demo/topology` 再次看到
  `dle-replica=streaming` 且 LSN 对齐（`0/3178918`）。

重启持久化（额外人工核对，PASS）：

- 重启 API 进程后 `GET /api/exports` 仍返回 5 个作业及正确状态/指标；
- E1 下载 200（`Content-Disposition: attachment; filename="e1-baseline-8a191282.csv"`），
  1200 行、id 1..1200。

调试过程中发现并修复的两个真实问题（首轮日志保留在
`docs/e2e-run-attempt1-partial.log`）：

1. seed SQL 误用 `interval 'second'`（非法区间字面量）导致 500 → 改为
   `make_interval(secs => ...)`，修复后 seed 1200 行与清理删除 500 均符合预期；
2. 回放等待函数复用一条空闲事务连接，该连接自身也被恢复冲突终止、随后在死连接上
   空转 30s 误报 `caught_up=false` → 改为每轮短生命周期 `autocommit` 连接轮询、
   出错即弃用，修复后 cleanup 的 `replay.caught_up=true` 且等待耗时回到毫秒级。

---

## 6. 待补项 / 已知限制

1. **容器化全链路尚未在本沙箱实跑**：环境无 Docker/root/userns，`docker compose up --build`
   与镜像构建未在此执行；compose 配置、Dockerfile、入口脚本已做静态/等价实测核对，
   应用代码与 PG 参数已在原生 PG16 上完整验证。请在有 Docker 的环境执行
   `docker compose up -d --build && python3 scripts/demo_e2e.py` 做一次容器复验
   （e2e 会自动使用 `scripts/docker-replica-ctl.sh` 停启 `dle-replica`）。
2. **无鉴权与多租户**：`/api/demo/*` 含 TRUNCATE/DELETE/VACUUM 等破坏性写操作，
   导出与下载也无认证；当前仅适用于可信演示网络。生产化需要加认证（如 OIDC/API Key）、
   RBAC、操作审计、速率限制，并把 demo 写端点与导出 API 分离/默认关闭。
3. **单机作业编排**：worker 是 API 进程内线程，作业状态为本地 `jobs.json`；
   API 多副本/重启期间运行中的作业会被标记中断（成品仍在）。规模化应换用
   Celery/RQ + 共享数据库/对象存储 + 队列与租约，下载走预签名 URL。
4. **导出范围固定**：目前仅 `deployment_logs` 的 5 个固定列、按 id keyset 分页；
   通用任意表/列、WHERE 过滤、时间范围、增量导出、超大表的服务端游标与流式上传
   （S3/OSS）、ZIP/压缩、字段类型格式化策略（如 Excel 公式注入防护：对 `= + - @`
   开头文本加前缀/引号）尚未实现。
5. **时限的中断粒度**：总时限在尝试间/批次间/暂停等待处生效，单条批读另有
   `statement_timeout=30s` 兜底；若要立即取消一个挂起的查询，需要显式
   `pg_cancel_backend`/取消信号与看门狗，目前不做异步强杀。
6. **复制拓扑为异步单备 + 物理槽**：未配置同步备库、自动故障切换（Patroni/repmgr）
   或备份/PITR；演示用 `hot_standby_feedback=off + max_standby_streaming_delay=2s`
   是为了让冲突可复现且节奏快，生产通常评估 `hot_standby_feedback=on`（减少冲突但
   可能增加主库膨胀）与更宽松的延迟。
7. **可观测性**：指标只在作业响应/`jobs.json` 中，未接 Prometheus/日志聚合/告警；
   e2e 是断言脚本而非常驻 CI（可把 `scripts/demo_e2e.py` 与 `backend/tests/test_policy.py`
   接入 CI，先起 compose 再跑）。
8. **密钥管理**：`.env.example` 含默认口令且 compose 默认值内置 `app-pass/repl-pass`；
   生产应通过 `.env`（不入库）/Docker secrets/密钥管理器注入，并收紧 `pg_hba` 网段。

---

## 7. 交付物核对清单

- [x] `docker-compose.yml`：一主一备物理复制 + API，卷/端口/健康检查/依赖顺序完整
- [x] 后端 FastAPI：`/docs` 可用；导出/轮询/暂停继续/下载/列表/拓扑/演示控制共 10 个路径
- [x] 单快照 + 原子发布 + 写完才开放下载（代码保证 + CSV 内容断言 + 409 断言）
- [x] 中途取消后重试：真实恢复冲突复现，E2 1 冲突 / 1 重试 / 2 快照，重试成功
- [x] 总时限：E5 6s 到期 `deadline_exceeded`；失败不可下载；历史成品哈希不变
- [x] 主库转用授权闸门：E3 授权经主库成功；E4 未授权失败且不读主库；备库恢复复制
- [x] 读库/冲突/重试次数在 API 响应与结果 JSON 中可查
- [x] Docker Compose 启动方式与 /docs 操作步骤写入 README 与本说明
- [x] 实测日志 `docs/e2e-run.log`、结构化结果 `docs/e2e-results.json`、探针与单测
- [x] 待补项如实列出（含“本沙箱未字面运行 docker compose”的环境限制）

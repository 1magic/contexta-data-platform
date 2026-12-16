# 数据开发流程（模型 + 编排）

> 本文是**规范性文档**：模型和编排的改动从开发到上线的契约都在这里。
> “怎么用”看 [`USAGE.md`](USAGE.md)，“为什么这样做”看 [`README.md`](README.md)，
> CI 细节看 [`CICD.md`](CICD.md)。本文只回答**流程本身**：环境、生命周期、并发、回滚、质量门。
>
> 决策记录见 `data-model/docs/adr/0013-data-development-workflow.md`。

---

## 0. 一句话

**SQLMesh 是模型层，Spark/Trino 是执行层；Dagster 决定“何时跑”，不负责“怎么算”。**
开发在 dev 环境验证，PR 在临时栈预演，生产由人工门触发；prod state 只有一个写入口。

非目标：本文不实现 Spark on k8s（P2）、SQLMesh Job/锁/回滚（P3）、剩余 mig 作业迁移（P4），
只定义它们的接口与边界。

---

## 1. 职责边界

> **ADR 0014（2026-12-15）起职责边界改为按角色划分**：
> `data-model` 收缩为模型包（manifest / `sqlmesh/models` / `schemas` / `spark` 作业 / 模型测试）；
> `data-platform` 拥有接入、解析提取、目录建表、SQLMesh/Spark 运行时、Dagster 编排、服务层、CI/CD 与发布。
> 平台读取模型仓 `main`（部署时钉 SHA）并生成运行时配置；模型仓不持凭据、不 import 平台内部代码。

| 仓 | 负责 | 不负责 |
|---|---|---|
| `data-model` | 模型包：`manifest.yaml`、`sqlmesh/` 模型与 audits/tests、`schemas/`、`spark/` 转换作业 | 运行时配置、凭据、接入/解析/调度/CI |
| `data-platform` | 接入、解析提取、目录与建表、运行时、编排、服务层、基础设施、验证与发布 | 模型 SQL 内容 |

跨仓接口：**模型包契约（manifest）+ 平台运行时可执行工程**；catalog 表与 Dagster asset key 仍是运行时边界。

---

## 2. 环境契约

当前拓扑是 **A**：CI 临时栈 + 本地 dev + prod。按可演进到 **B（长期 staging）** 设计：
新增环境只允许“加一行配置”，不改变下面的不变量。

| 环境 | 用途 | 栈 | SQLMesh env | 数据来源 | 写隔离 | 生命周期 | 谁能执行 |
|---|---|---|---|---|---|---|---|
| `local-dev` | 本地开发/调试 | 本地 `STACK=prod` 或 `STACK=test` | `dev_<user>` | 本地栈 raw | 视图落 `<schema>__dev`；不同版本独立物理表（P0 已验证）；`ctx dev` 拒绝写共享湖仓 | 手动清理 | 开发者 |
| `ci-pr` | PR 验证 | CI 临时栈 `contexta-test` | PR 环境 | 测试栈种子 | 独立 bucket/state，用完即毁 | job 时长 | CI |
| `prod` | 生产 | 生产栈（当前本地，目标 k8s） | `prod` | 生产 raw | **唯一写入口** | 永久 | 发布负责人 |
| `staging`（未来） | 预演/回归 | 共享栈 | `staging` | 脱敏/接近生产 | 独立 state/bucket | 常驻 | 平台/发布负责人 |

### 2.1 不变量

1. **prod state 只有一个写入口**。CI 和 dev 永远不写 prod state / warehouse。
2. **dev 不对 prod 版本做 `--restate-model`**。同栈里未改动的模型与 prod 共享物理表，
   SQLMesh 会直接拒绝 dev restate「正被生产使用的版本」；改动后的 dev 版本有自己的物理表。
   该隔离由 `verify/p0_sandbox_isolation.py`（GH workflow `sandbox-p0`）定期验证。
3. **栈与 SQLMesh env 是两个维度**。不得只改其中一个；测试栈写进生产是历史事故。
4. **新增环境只加配置**。staging 到来时只新增 env 文件、端口/桶、`SQLMESH_ENV=staging`，
   不改变上述规则。

### 2.2 演进到 B 的接口

- 约定 `STACK`（栈：`prod` / `test` / 未来的 `staging`）与 `SQLMESH_ENV`（`prod` / `dev` / 未来的 `staging`）分离。
- `make env-check` 校验：当前组合合法、地址与栈匹配、k8s 模式禁止 `localhost` / `host.docker.internal`。
- 新增 staging 时，`make env-check` 是唯一需要扩展的校验点。

---

## 3. 变更生命周期

### 3.1 本地开发

1. 从 `data-model` main 拉分支。
2. `make -C data-platform/infra plan-dev STACK=test`：在 dev 环境看 plan diff（视图落 `__dev`）。
3. `make test`（契约测试）、`sqlmesh lint`、按需 `make verify-quick`。
4. 不要试图在 dev restate prod 当前版本（SQLMesh 会拒绝）；需要重算共享层时走 prod 的 `transform` / `parse` / `mig-flex` 或平台 promotion。
5. `ctx dev ingest/parse` 只写本地栈；连接共享湖仓（profile 里设 `CONTEXTA_SHARED_LAKEHOUSE=1`）时命令会直接拒绝（exit 5）。

### 3.2 PR

1. **static**：`plan_guard --static`、`pytest data-model/tests`、`sqlmesh lint`。
2. **sqlmesh-bot**：CI 临时栈里创建 PR 环境、产出 prod preview，回写 PR 注释/check。
3. **Plan guard**：在 bot 之后跑一次只读 `plan prod`，用 `plan_guard --plan` 阻断 Breaking。
   放行需要 `allow-breaking` label（见 6.1）。
4. 评审重点：plan diff、Breaking、列契约、`external_models.yaml` 同步。

### 3.3 合并

合并只代表代码进 main，**不等于部署**；不自动部署、不自动合并。

### 3.4 生产部署（人工门 A）

标准序列已收敛为一条命令，减少漏步：

```bash
make -C data-platform/infra deploy STACK=prod          # 人工确认；DRY=1 只打印
```

它内部依次执行：

```text
plan（只读 diff） → schedule-off → transform（plan --auto-apply + restate）
→ schedule-on → verify
```

约束：

- 只允许 `STACK=prod`；测试栈不允许走 `deploy`。
- `schedule-off/on` 用于避开 daemon 的整点 tick，抢同一份 state。
- `verify` 失败时 `schedule-on` 仍会恢复（trap 保证）。
- Phase 3 后，`transform` 的内部实现改为“创建并等待 k8s Job”，对外命令与审批模型不变。

### 3.5 观测

- 每小时 `ingest_all`；失败经 `alert_on_run_failure` → jsonl / webhook。
- `make daemon-status` 看心跳与调度；`make verify-quick` 做日常回归。

---

## 4. 并发与 state 写契约

| 规则 | 说明 | 执行方式 |
|---|---|---|
| prod state 单写者 | 同一时刻只允许一个会改 state 的进程 | Dagster `max_concurrent_runs=1` + P3 advisory lock |
| CI/dev 不写 prod state | CI 只在临时栈/PR 环境 | 地址与凭据隔离 + `make env-check` |
| dev 禁止 restate | dev 与 prod 共享物理表 | CI 静态检查 + `plan-dev` 守卫 |
| `plan` / `run` 都算写 | 两者都会改 snapshots/intervals | P3 锁覆盖两者 |
| 锁粒度 | 按 state schema 全局锁，避免跨 environment 的 snapshot 竞争 | P3 实现 |

P3 锁契约（本文只定义，不实现）：

- `pg_try_advisory_lock`（fail-fast，busy 退出码）+ Dagster 退避重试；或 `pg_advisory_lock` + `lock_timeout`。
- 连接在 Job 期间保持；进程崩溃/驱逐由 Postgres 自动释放。
- 释放发生在 state 变更全部结束之后。

---

## 5. 发布与回滚契约

**发布单位**：一次 `plan prod`（可带一组 `--restate-model`）= 一个回滚单位。

### 5.1 三层回滚，必须区分

| 层 | 对象 | 手段 | 负责 |
|---|---|---|---|
| state | SQLMesh state（PG `state` schema） | 部署前 `pg_dump -n state`，失败恢复后重跑 plan 对齐 | P3 |
| 数据 ref | Nessie tag/branch | 部署前打 `pre-plan-<ts>` tag；`make tag` / `make rollback` | P3 + 人工 |
| 服务发布 | release pointer / 索引批次 | `make svc-rollback` / `release-switch` | 现有 release 流程 |

### 5.2 回滚纪律

- **Nessie 分支是共享写入目标**：raw mirror 与 SQLMesh 都往同一分支提交。
  因此默认**不要 reset 分支**，只恢复 state 再重算；只有在“分支专供 SQLMesh 写”时才 reset。
- 回滚窗口里停掉写入者：本地停 daemon；生产暂停该环境的 schedule，而不是停整个调度器。
- 成功部署打 `prod-<ts>` tag 作为审计锚点，记录 plan id / Nessie commit / 行数。

### 5.3 失败处理

- plan 校验失败（未动数据）：直接退出，无需回滚。
- apply 中途失败：持锁 → 恢复 state 快照 → 重跑 plan 对齐 → 释放锁 → 告警。
- Job 超时/被删：Dagster 感知失败；锁由 Postgres 自动释放；按上一条收敛。

---

## 6. 质量门与执行矩阵

每条规则必须对应一个自动检查或显式人工门，否则会腐烂。

| 规则 | 检查/执行 | 阶段 |
|---|---|---|
| 声明一致性（EXTERNAL/契约/表定义/模型路径/FROM 可解析） | `plan_guard --static` | 现状 |
| 契约正反例 | `pytest data-model/tests` | 现状 |
| SQL 规范 | `sqlmesh lint` | 现状 |
| Breaking change 阻断 | `plan_guard --plan`（CI required check；`allow-breaking` label 放行） | Phase 1 |
| dev 禁止 restate | CI 静态检查 + `plan-dev` 守卫 | Phase 1 |
| 环境组合合法 | `make env-check` | Phase 1 |
| 部署不漏步 | `make deploy`（人工确认 / `DRY=1`） | Phase 1 |
| 运行时 DoD | `make verify-quick` / `make verify`（guard 回滚） | 现状 |
| 数据质量 | 关键模型 `audits:`（`make audit` / `verify-audit`） | 现状 |
| 空壳物理表 | `make verify-shell`（视图不得指向空壳；未引用空壳=0） | 现状 |
| 空壳清理 | `make tablegc`（默认只读；`APPLY=1` 才删） | 手动 |
| 生产 state 并发 | P3 advisory lock | Phase 3 |
| 发布可回滚 | state 快照 + Nessie tag | Phase 3 |
| 失败可见 | Dagster 告警 | 现状 |

### 6.1 Breaking 放行

- 默认阻断 plan 中的 `(Breaking)`。
- 放行方式：PR 加 `allow-breaking` label，CI 将 `--allow-breaking` 传给 `plan_guard --plan`。
- 放行必须在 PR 描述里写明原因；Breaking 涉及 gateway/dialect/start 或删列，不能靠“看起来没事”。

---

## 7. 执行面接口（P2 / P3 / P4）

### 7.1 统一执行面契约（P3 对外）

- **输入**：环境名、命令（`plan` / `run`）、模型集合、plan hash、超时、日志目录。
- **输出**：退出码、plan id、snapshot 数、行数、Nessie commit、完整日志。
- **调用方**：Phase 3 前是 `make deploy`（门 A）；Phase 3 后可由 Dagster 创建（未来门 C）。
- **约束**：Job 内必须持 state 锁；日志走 stdout（`--log-to-stdout`），不依赖只读代码目录。

### 7.2 P2（Spark on k8s）→ 流程

- 提供：executor 镜像、`CONTEXTA_SPARK_MASTER=k8s://...`、namespace/SA/RBAC、
  in-cluster `CONTEXTA_CATALOG_URI` / `S3_ENDPOINT`、dynamic allocation。
- 验收：flex 在 k8s 上跑通且 `make verify-mig-flex` parity 不变。
- 流程约束：k8s 地址必须是集群内地址，禁止 `localhost` / `host.docker.internal`（`make env-check` 校验）。

### 7.3 P3（Job + 锁 + 回滚）→ 流程

- 实现第 4、5 节的契约；Phase 3 完成后，`make transform` 内部从“本地 subprocess”切换为
  “创建并等待 k8s Job”。
- 验收：并发 plan 第二个被锁挡住；中途失败可恢复 state；Job 超时/删除能被 Dagster 感知；
  成功元数据完整。

### 7.4 P4（迁移剩余 mig 作业）→ 流程

- 每个迁移的作业必须：声明 `gateway`/`dialect`、声明 EXTERNAL 输入、提供 parity/verify 脚本。
- 迁移完成后自动继承 P3 的 Job/锁/回滚语义；未迁移的作业列入“流程外”清单并标注弃用计划。

---

## 8. P0 兼容层的生命周期

- 现状：SQLMesh 0.236.x 的 `SparkEngineAdapter._get_data_objects` 对 Iceberg v2 表失败，
  导致 `FULL` 模型 0 行。`data-model/transforms/sqlmesh_spark_compat.py` 是**临时补丁**。
- 入口：`sqlmesh_patched.py`（CLI）、`sqlmesh_cicd_patched.py`（CI bot）。
- 移除信号：日志出现 `compat patch skipped`（说明上游已不再匹配 bug 特征）。
- 移除动作：删除两个 wrapper 的 `apply()` 调用，删除兼容层与 `SPARK_COMPAT.md`，
  把 Makefile / CI 指回原始入口。负责人：模型层维护者。

---

## 9. 参考

- 环境与启动：[`USAGE.md`](USAGE.md)
- 设计与坑：[`README.md`](README.md)
- CI 细节：[`CICD.md`](CICD.md)
- Spark on k8s：[`SPARK_K8S.md`](SPARK_K8S.md)
- 决策：`data-model/docs/adr/0013-data-development-workflow.md`

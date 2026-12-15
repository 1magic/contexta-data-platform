# ADR 0013：数据开发流程以 SQLMesh 为模型层、人工门为发布边界

- 状态：已采纳（2026-12-14）
- 影响范围：`data-platform/infra/WORKFLOW.md`（新，规范）/ `data-platform/infra/CICD.md`（对齐）/ `data-platform/infra/Makefile`（`env-check` / `deploy` / `plan-dev` 守卫）/ `data-model/.github/workflows/model-ci.yml`（Breaking 门）/ `data-platform/infra/ROADMAP.md`（§5.3 标 superseded）
- 相关：ADR 0006（发布控制面）、ADR 0010（回滚是两个门）、`infra/README.md`、`infra/USAGE.md`、`infra/SPARK_K8S.md`

## 背景

平台已经具备 SQLMesh（Trino/Spark 双 gateway）、Dagster 编排、Nessie 版本目录、PG 保存 state 与 run storage。但“开发流程”散落在 `CICD.md`、`README.md`、`USAGE.md`、Makefile 注释和 CI workflow 中：

- 环境只有“本地 prod 栈 / 本地 test 栈 / CI 临时栈”的隐含约定，没有可演进的环境契约；
- CI 只出 plan 预览，Breaking **不自动阻断**；
- 生产发布靠人工在部署机按顺序敲命令，容易漏 `schedule-off/on`；
- 并发只靠 Dagster `max_concurrent_runs=1`，挡不住 CI、手动命令、backfill 同时写 state；
- 回滚有三层（state / Nessie ref / 服务发布），文档里没有区分，容易用错；
- `ROADMAP §5.3` 写着“放弃 SQLMesh Spark gateway”，与当前实现（保留 gateway + P0 兼容层）冲突。

P3（把 `sqlmesh plan/run` 包成 k8s Job + state 写锁 + 回滚）需要一套稳定的上游契约；先定流程，再实现执行面。

## 决策

### D1：SQLMesh 是模型层，Spark/Trino 是执行层

- 不再把“是否用 SQLMesh 模型”当作可选项：纯 SQL 能表达的模型都进 SQLMesh；Spark 模型用 `gateway spark` / `dialect spark`。
- `ROADMAP §5.3` 的“放弃 gateway、改独立作业”标为 **superseded**，保留历史正文，不删除。
- P0 兼容层（`sqlmesh_spark_compat.py`）是**临时补丁**，不改变“模型层归 SQLMesh”的判断。
  移除信号：日志出现 `compat patch skipped`。

### D2：环境拓扑采用 A，但按可演进到 B 设计

- 当前：CI 临时栈 + 本地 dev + prod（无长期 staging）。
- 不变量：prod state 单写者；CI/dev 不写 prod；dev 禁止 restate；栈与 SQLMesh env 分开。
- 演进接口：`STACK`（prod/test/未来 staging）与 `SQLMESH_ENV`（prod/dev/未来 staging）分离；
  `make env-check` 是唯一需要扩展的校验点。
- 不在本阶段实现 staging；新增 staging 只加配置，不改流程。

### D3：生产发布门采用 A（人工在部署机执行）

- 生产凭据不进 CI；CI 只跑临时栈。
- P3 只替换“执行载体”（本地 subprocess → k8s Job），**不改变审批模型**。
- 未来若要自动发布，走门 C（Dagster 审批后创建 Job），不在本期。
- 门 B（GitHub Environment）只有在解决 OIDC 与 CI→集群网络边界后才考虑。

### D4：prod state 单写者，锁是 P3 的硬要求

- Dagster `max_concurrent_runs=1` 只能约束 Dagster 自己发起的 run，**不是充分条件**。
- P3 必须在 `plan` / `run` 前获取 Postgres advisory lock（按 state schema 全局锁）；
  进程崩溃由 Postgres 自动释放。
- dev 与 prod 共享物理表，因此 dev 不得 restate；该规则必须可检查。

### D5：发布单位是“一次 prod plan”，回滚分三层

- 发布 = 一次 `plan prod`（可带一组 `--restate-model`）；回滚单位相同。
- 三层回滚必须区分：
  1. state：`pg_dump -n state` 快照，失败恢复后重跑 plan 对齐（P3）；
  2. 数据 ref：Nessie tag/branch；默认**不 reset 分支**，因为 raw mirror 也在同一分支写；
  3. 服务发布：`make svc-rollback` / `release-switch`，沿用现有 release 流程。
- 成功部署打 `prod-<ts>` tag 作为审计锚点。

### D6：每条规则必须绑定检查或显式人工门

- 自动检查：`plan_guard --static`、契约测试、`sqlmesh lint`、`plan_guard --plan`（Breaking）、
  `make env-check`、`make verify`、Dagster 告警。
- 人工门：生产 `make deploy` 的确认；Breaking 的 `allow-breaking` label + PR 说明。
- 不把“应该遵守”写成规则：没有检查的规则要么补检查，要么明确标为人工门。

## 后果

- 新增 `data-platform/infra/WORKFLOW.md` 作为流程的单一规范；`CICD.md` 只保留 CI/发布细节并链接它。
- CI 增加 Breaking 门与 dev-restate 静态检查；`sqlmesh-bot` 作为 required check（放行需 label）。
- Makefile 增加 `env-check`、`deploy`，并给 `plan-dev` 增加 restate 守卫。
- `ROADMAP §5.3` 标 superseded，指向本 ADR；不删除历史。
- P2/P3/P4 的实现计划只允许在本 ADR 定义的接口内落地，不改变环境不变量与审批模型。

## 仍未做（明确列出）

- staging 环境（只定义接口，不实现）。
- 模型 `audits:`（关键模型的最小审计集需要单独评估）。
- P2 Spark on k8s、P3 Job/锁/回滚、P4 剩余 mig 作业迁移（各自独立计划）。
- 自动发布（明确非目标，保留人工门）。

# ADR 0015：可观测性分层设计与平台/数据作业运维边界

## 状态

已接受（2026-12-16）。本 ADR 只定边界与信号模型；具体采集栈按阶段落地。

## 背景

Contexta 的组件自带 UI（Swagger / Dagster UI / Trino UI / MinIO Console / Nessie UI）各自
服务不同任务。需要一套统一的**可观测层**回答：现在是否健康、现在跑的是哪一版、数据是否
新鲜且与索引配对、一次请求/一次 run 经历了什么、是否退化或需要告警。

同时，平台基础设施（PG / Trino / Nessie / MinIO / Dagster daemon / CI / secrets）与数据作业
（接入、契约、bronze/silver/parse/Spark、新鲜度与质量）是不同故障域、技能与 SLA，需要清晰的
运维责任边界。

## 决策

### D1：不合并组件 UI

组件 UI 保留为深度工具；不自研统一管理前端。可观测性通过 **Metrics / Logs / Traces + PG 业务账本
+ 告警/看板** 提供，不重写组件功能。只新增只读 HTTP 面（`/metrics`、`/ops/status`），不做合并后台。

### D2：五层信号

1. **Metrics**：统一前缀 `contexta_`，低基数 label（`env` / `route` / `mode` / `source` / `asset` 等）；
   禁止把问题文本、chunk_id、trace_id、用户标识放进 label。API 暴露 `/metrics`（Prometheus 格式），
   批处理作业通过 OTel OTLP 推 Collector。
2. **Logs**：JSON 行输出，统一字段 `ts/level/service/env/component/event/trace_id/run_id/asset/...`；
   不记录密钥与原始问题/答案/正文；敏感字段在 logger 层脱敏。
3. **Traces**：沿用 OTel + 业务 `trace_id`（`contexta.trace_id` attribute）；RAG 请求覆盖
   `retrieve → validate → judge → generate → cite`；批处理/部署/Spark 有根 span，`
   traceparent` 跨子进程传播；错误/拒答/降级/慢请求全留，其余可采样。
4. **业务账本（PG 事实源）**：`ops.ingest_state` / `run_evidence` / `eval_report` /
   `release_manifest` / `release_pointer` / `chat_log` / `bad_case` / `model_deployment`、
   `gov.contract_violation`、`idx.index_release`；观测系统只读，不在这里写日志/指标。
5. **告警与 Runbook**：告警必须带 `owner`、`severity`、`runbook` 字段；按 owner 路由到
   平台运维或数据作业运维；P1 实时通道，P2 IM，P3 日报/看板。

### D3：平台运维 vs 数据作业运维

- **逻辑上分开**：平台运维负责基础设施、迁移/DDL、secrets、runner、CI/CD、Dagster daemon、
  观测栈、发布通道与审批、备份/DR；数据作业运维负责源与契约、调度内容、接入失败、水位/新鲜度、
  契约违规、数据侧作业失败与 backfill/restate、数据质量确认。
- **基础设施与观测栈不拆**：一套 PG/湖仓/Dagster/CI/Collector/Prometheus/Grafana/Tempo/Loki；
  看板分视图（Platform Overview / Data Pipelines / Model & Release / RAG Service / Eval & Quality），
  不是两套栈。
- **组织分阶段**：当前规模用同一团队/值班轮值 + 两套 runbook、权限与告警路由；当 SLA 要求 24/7
  双线、多业务线或多租户审计隔离时，再拆独立团队与值班组。
- **操作权限**：数据作业运维通过受控入口（Dagster UI / `ctx` / 受控脚本）操作，不直接做 DDL、
  不接触基础设施 secrets 与 state 库；生产发布与 override 需平台审批留痕。

### D4：告警与 runbook

- 告警规则必须带 `owner`（`platform` / `data-ops` / `model`）和 `runbook` 链接；Dagster 失败告警
  至少带 `owner` / `severity` / `runbook`。
- Runbook 目录：`docs/runbooks/platform/`、`docs/runbooks/data-ops/`。
- 跨边界故障（部署失败、索引与数据不配对）先由平台分诊，再由数据作业运维确认数据版本。

### D5：安全、保留与降级

- 生产组件 UI 仅内网/VPN 或统一认证反代访问；Grafana 只读；PG 观测只读角色；
- 观测失败不得影响主业务路径：OTel/metrics/log 导出不可用时降级为 no-op 或本地文件并打 warning；
- 保留策略：Prometheus 15–90d、Tempo 7–14d、Loki 14–30d、PG 账本按表配置
  （部署/发布/评测长期留档；运行证据与 chat log 按合规窗口归档）。

## 后果

- 组件 UI 保持独立演进，避免重写与鉴权耦合；
- 所有运维问题能按 owner 路由到正确 runbook；
- 指标/日志/链路接入是渐进式的：先 `/metrics` + JSON logs + RAG 指标，再补数据/发布/告警栈；
- 未完成项：Prometheus/Tempo/Loki/Grafana/Alertmanager 可选 compose profile、完整指标覆盖率、
  runbook 与告警规则测试、只读观测 PG 角色、OTLP Collector 部署。

## 实现进度（2026-12-16 阶段 A）

已落地：
- `serve/metrics.py`：无第三方依赖的 Prometheus 文本指标；HTTP / RAG 指标 + 从 PG/Nessie 缓存的业务 gauge
  （index ready/pairing、release pointer、model deployment、ingest、run_evidence、contract violation、eval）；
- `serve/logging_json.py`：结构化 JSON 日志 + trace_id + 敏感字段/问题文本脱敏；
- `serve/api.py`：`GET /metrics`、HTTP 中间件记录请求指标与结构化请求日志；
- `serve/rag.py`：RAG 请求/延迟/引用/最高分指标，日志中问题文本改为 `q_len/q_hash`；
- `verify/m36_observability.py` + `make verify-observability`（已加入 `QUICK`）：17 项验收；
- `observability/` 可选栈配置：Prometheus 抓取/告警规则（带 owner/severity/runbook）、Alertmanager 按 owner 路由、
  Tempo + OTel Collector（OTLP traces）、Loki + Promtail（Docker 日志采集）、Grafana provisioning 与 8 张看板；
  `make obs-up-core`（Prometheus + Grafana）/ `make obs-up`（完整档）与对应 down 目标。
  已在本地 test 栈实测：Prometheus 抓取/规则、Alertmanager、Tempo 接收 OTLP、Loki 收到容器日志、Grafana 三个数据源与看板加载。
- 只读观测 PG 角色：迁移 `0024_observer_role.sql` 创建 `contexta_observer`（ops/gov/idx 只读、无写/DDL/mig 权限）；
  `verify-observability` 含权限边界断言。
- 流水线埋点：`ctx deploy` 的 `deploy.plan` span + started/completed/failed 事件；Spark job_runner 的
  `spark.job` span + 事件（Dagster 将 run_id 作为 `CONTEXTA_TRACE_ID` 透传给子进程）；ingest.run 的
  `ingest.run` span + completed/failed 事件；parse.run 的 span + `parse.completed` 事件。
- Grafana 6 张看板（新增 Logs）与 Loki→Tempo 派生字段（`otel_trace_id`）；`make obs-check` 校验
  compose / promtool / 配置单测；可选 OTLP exporter 依赖在 `infra/requirements-observability.txt`。
- RAG 分阶段耗时指标 `contexta_rag_stage_duration_seconds{stage}`（并加 RAG 看板面板）；
- Grafana 新增 `Contexta · Ops Home` 作为默认首页（状态卡 + 观测/组件 UI/runbook 聚合入口；
  组件 UI 仍独立，不做功能合并）；
- 数据作业角色入口 `Contexta · Data Ops Home`（数据新鲜度/失败/契约违规/run evidence/评测/坏例 +
  Dagster/Trino/Logs/表清单/runbook），新增 gauge `contexta_bad_cases_open` /
  `contexta_bad_cases_high_severity_open`；
- Alertmanager 路由已用本地 receiver 实测：platform → `/platform-alerts`，data-ops → `/data-ops-alerts`；
- 观测端口默认绑定 `127.0.0.1`（生产需放在认证网关/VPN 后面），`obs-check` 校验配置。

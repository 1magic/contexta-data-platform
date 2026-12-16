# 编排作业失败

- **告警**：Dagster 失败 sensor，`owner=data-ops`，`severity=P2`，runbook 指向本文件
- **先看**：Dagster UI run 的 failing step、`ops.run_evidence`、`make verify-ingest` / `parse` 输出
- **分类**：
  - 源不可达 / 凭据 → 修源或联系平台更新 secrets；
  - 契约/坏数据 → 看 `gov.contract_violation`，必要时隔离坏对象；
  - SQL/Spark 逻辑错误 → 模型开发修复，数据作业补跑；
  - Spark 运行时/集群/资源/湖仓写入 → 升级平台运维。
- **补跑**：按需重跑对应 asset/source，保持幂等；prod backfill/restate 遵守审批流程；
  失败不会自动写 prod 以外环境。
- **禁止**：手工删 Postgres 水位/证据行、绕过门禁直接写 raw/bronze。

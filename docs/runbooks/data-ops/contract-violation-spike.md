# 契约违规激增

- **告警**：`owner=data-ops`，`ContractViolationSpike`
- **先看**：`gov.contract_violation` 按 `source_id/contract/failed_field` 聚合；对应批次对象。
- **处置**：
  1. 区分源侧坏数据 vs 契约版本不匹配；
  2. 源侧问题通知源负责人并跟踪修复；契约变更走平台评审（contract schema + plan_guard）；
  3. 保留违规证据，不通过删表/改 raw 掩盖；
  4. 长期比例升高时评估是否拆分源或调整门禁策略。

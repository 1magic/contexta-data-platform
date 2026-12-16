# 源接入过期

- **告警**：`owner=data-ops`，`IngestStale`（serving 源最近成功 > 75m）
- **先看**：
  - `ops.ingest_state` 的 `last_success_at` / `last_batch_id` / `consecutive_failures`；
  - `ops.run_evidence` 最近失败阶段与 error；
  - 源端可达性（S3/MySQL 凭据与网络）。
- **处置**：
  1. 源端问题：联系源负责人/修凭据（凭据由平台维护 secrets，联系平台运维变更）；
  2. 门禁拒绝：查 `gov.contract_violation` 字段路径，确认是数据坏还是契约误判；
  3. 恢复后按需 `make ingest SRC=...` 或等待下一次定时；不要手工改水位表；
  4. 若依赖容器/湖仓写入失败，升级平台运维。

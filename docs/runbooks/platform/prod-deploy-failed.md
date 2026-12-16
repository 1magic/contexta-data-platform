# 生产部署失败

- **告警**：`owner=platform`，`ProdDeployFailed` / `ops.model_deployment` 最新 prod 行 `status=failed`
- **先看**：`ctx deploy prod` 输出、PG `ops.model_deployment` 最近记录、目标环境 `make migrate-status`
- **门禁类失败**：
  - 未审批：需要 `--approved` 或受保护 Environment 审批；
  - 无同 SHA test 成功记录：先 `ctx deploy test`；紧急才 `--override-reason`（需审批并会记录）；
  - 迁移未应用/账本写入失败：先跑 `make migrate`，不要跳过审计。
- **运行失败**：查 SQLMesh plan 输出与目标湖仓连接；失败不会自动回滚，按上一次成功 SHA
  `ctx deploy prod --model-ref <sha> --approved` 回退。

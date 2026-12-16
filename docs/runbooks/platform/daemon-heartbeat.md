# Dagster daemon 心跳过期

- **告警**：`owner=platform`，`DaemonHeartbeatStale`（心跳 > 5m）或调度 tick 缺失 > 70m
- **先看**：`make -C data-platform/infra daemon-status STACK=...`、`make ps`
- **定位**：
  1. 容器是否 Running、restart policy 是否 `unless-stopped`；
  2. 容器内 `DAGSTER_PG_HOST/PORT` 是否指到本栈（测试栈 5433）；
  3. 心跳行是否在 `daemon_heartbeats` 更新、`job_ticks` 是否产出；
  4. 若代码/配置变更后异常，回退变更；不要手工往 PG 伪造心跳。
- **恢复**：`make daemon-up`；确认心跳恢复且下一次 tick 为 SUCCESS。若 run 失败见
  `data-ops/asset-run-failed.md`。

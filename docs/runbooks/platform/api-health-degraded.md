# API / 依赖健康降级

- **告警**：`owner=platform`，`ApiHealthDegraded` / `/healthz` 非 `ok`
- **先看**：`curl -s localhost:8000/healthz`、`make -C data-platform/infra health STACK=...`
- **定位**：
  1. `status=degraded` 且 `pg=error:*` → PG 容器/连接/密码；不要先重启 API；
  2. `status=no_index` → 还没建索引，跑 `make index`（不是故障）；
  3. `published_release_id` 与 `release_id` 不一致 → 查发布指针与索引批次；
  4. `tracing=off/on:discarded` → 检查 `CONTEXTA_OTEL_EXPORT`（不阻断服务，记录后处理）。
- **升级**：依赖容器无法恢复 / 数据损坏 → 平台负责人 P1；与数据版本相关通知数据作业运维。

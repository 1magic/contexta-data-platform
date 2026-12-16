# Runbooks

按运维责任分目录；告警 payload 的 `runbook` 字段指向这里的对应文档。

| 目录 | 负责角色 | 覆盖 |
| --- | --- | --- |
| [`platform/`](platform/) | 平台运维 | 基础设施、daemon、索引与发布一致性、部署失败、API 健康 |
| [`data-ops/`](data-ops/) | 数据作业运维 | 接入新鲜度、契约违规、作业失败、评测门禁 |

边界与 RACI 见 [ADR 0015](../adr/0015-observability-and-ops-boundary.md)。

# 平台运维 Runbook

责任：PG / Trino / Nessie / MinIO / Dagster daemon / CI / secrets / 发布通道 / 观测栈 / 备份恢复。

## 索引

- [API / 依赖健康降级](api-health-degraded.md)
- [Dagster daemon 心跳过期](daemon-heartbeat.md)
- [索引与数据版本不配对](index-data-mismatch.md)
- [发布指针链不闭合](release-pointer-broken.md)
- [生产部署失败](prod-deploy-failed.md)

## 常用工具

`make health STACK=...`、`make ps`、`make daemon-status`、`make daemon-up`、`make index-stats`、
`make release-current`、`make checklist`、`make verify-*`、`docker compose logs`。

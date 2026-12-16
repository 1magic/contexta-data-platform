# 数据作业运维 Runbook

责任：源与契约、调度内容、接入新鲜度、契约违规、bronze/silver/parse/Spark 作业失败、
backfill/restate 与数据质量确认。基础设施/运行时故障升级到平台运维。

## 索引

- [源接入过期](ingest-stale.md)
- [编排作业失败](asset-run-failed.md)
- [契约违规激增](contract-violation-spike.md)
- [评测门禁失败](eval-gate-failed.md)

## 常用工具

`make ingest SRC=...`、`make seed`/`seed-corpus`、`make parse`、`make transform`、`make verify-ingest`、
`make verify-parse`、`make badcases`、Dagster UI（run/asset）、`ops.ingest_state` /
`gov.contract_violation` 只读查询。

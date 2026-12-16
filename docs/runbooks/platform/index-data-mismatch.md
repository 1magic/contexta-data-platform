# 索引与数据版本不配对

- **告警**：`owner=platform`，`IndexDataMismatch`（`index.data_release_id != Nessie main`）
- **先看**：`make -C data-platform/infra index-stats STACK=...`、Trino 查 `silver.doc_chunk` 数量、
  `make refs-log`
- **原因分类**：
  1. 数据在索引构建后又有写入（正常任务顺序问题）→ 重建索引 `make index`（无变化会秒级空转）；
  2. 索引构建失败 → 查 run_evidence / 日志；
  3. 手工改过 idx 表或回滚了 Nessie → 按 `make verify-rebuild` / 发布指针流程恢复。
- **注意**：定时任务里 `build_index` 依赖所有写 Nessie 的资产（含 mig/flex），不要移除该依赖。

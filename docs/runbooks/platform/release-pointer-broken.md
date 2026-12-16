# 发布指针链不闭合

- **告警**：`owner=platform`，`ReleasePointerBroken`（`ops.release_pointer` → manifest → 索引批次）
- **先看**：`make -C data-platform/infra release-current`、`make checklist`、`make verify-release-state`
- **处置**：
  1. 确认指针里的 `release_id` 是否存在 `ops.release_manifest`；
  2. 确认 `components.index_release` 指向的 `idx.index_release` 存在且有行；
  3. 不直接改表；使用发布/回滚入口（`svc-rollback` / `make release-switch`）切回上一个完整 manifest；
  4. 记录事件到发布记录/值班日志。

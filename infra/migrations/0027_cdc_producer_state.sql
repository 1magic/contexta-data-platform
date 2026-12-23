-- CDC producer 位点（binlog file/pos）：跨宿主机/容器共享一份游标。
--
-- 为什么不放本地文件：容器里的 .dagster 是命名卷、宿主机是目录，两边看不到对方的
-- `<source>.json`；切换执行侧时会重新做全量快照。放 PG 后与 ops.ingest_state 同库，
-- 备份范围也自然包含它。

CREATE TABLE IF NOT EXISTS ops.cdc_producer_state (
    source_id     text PRIMARY KEY,
    log_file      text NOT NULL,
    log_pos       bigint NOT NULL CHECK (log_pos >= 0),
    snapshot_done boolean NOT NULL DEFAULT false,
    updated_at    timestamptz NOT NULL DEFAULT now()
);

-- 和 ops.ingest_state 一样只给 contexta_model 读写，不给 DELETE（运行记录不许删）。
GRANT SELECT, INSERT, UPDATE ON ops.cdc_producer_state TO contexta_model;

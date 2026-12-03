-- 三张「运行记录」表。它们存在的唯一理由：出了问题能回答「当时是什么状态」。
--
-- 这三张表是两仓唯一的写权限交集：结构归 data-platform（只有它能 ALTER），
-- 数据由 data-model 的接入作业写（受限角色，见 0004_roles.sql）。
-- 硬塞给平台写会失真——平台不知道游标推到哪了。

-- ① 游标 / 水位。提交式推进：先落盘（Iceberg commit），再更新这里。
--    反过来就是「进程被杀、这批数据永远丢、系统还以为跑过了」。
CREATE TABLE IF NOT EXISTS ops.ingest_state (
    source_id            text        NOT NULL,
    partition_key        text        NOT NULL DEFAULT '',   -- 多分区源的额外维度；单分区源留空串
    cursor_updated_at    timestamptz,                       -- 双游标之一：源侧更新时间
    cursor_id            text,                              -- 双游标之二：同一时间戳内的打破平局键
    last_batch_id        text,
    last_snapshot_id     bigint,                            -- 对应 Iceberg 快照，出事时按它回查
    last_success_at      timestamptz,
    consecutive_failures integer     NOT NULL DEFAULT 0,    -- 连续失败计数，到阈值让 Dagster 停这个源
    updated_at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, partition_key)
);

-- ② 每次运行一条证据。跨仓回查的锚点是 snapshot_id：
--    平台侧发现索引不对时，能顺着它找到是哪次接入、哪次 apply 产生的数据。
CREATE TABLE IF NOT EXISTS ops.run_evidence (
    run_id        text        PRIMARY KEY,                  -- run_<ulid>
    source_id     text        NOT NULL,
    batch_id      text        NOT NULL,
    stage         text        NOT NULL
                  CHECK (stage IN ('fetch', 'gate', 'land', 'record', 'build_index', 'release')),
    status        text        NOT NULL
                  CHECK (status IN ('started', 'succeeded', 'failed', 'skipped')),
    rows_read     bigint,
    rows_landed   bigint,
    rows_rejected bigint,
    snapshot_id   bigint,
    started_at    timestamptz NOT NULL,
    finished_at   timestamptz,
    detail        jsonb       NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS run_evidence_source_time
    ON ops.run_evidence (source_id, started_at DESC);

-- ③ 契约违规。不是日志，是待处理工单：每条都要有人认领，否则门禁形同虚设。
CREATE TABLE IF NOT EXISTS gov.contract_violation (
    id           bigserial   PRIMARY KEY,
    occurred_at  timestamptz NOT NULL DEFAULT now(),
    source_id    text        NOT NULL,
    batch_id     text,
    asset_ref    text,                                     -- asset_id 或 uri，能定位到具体对象
    contract     text        NOT NULL,                     -- 例：doc_asset@1.0.0
    failed_field text        NOT NULL,                     -- 例：object.sha256 —— 只记字段路径，不记整份报文
    severity     text        NOT NULL
                 CHECK (severity IN ('reject', 'quarantine')),
    payload      jsonb       NOT NULL DEFAULT '{}'::jsonb  -- 只放能定位问题的片段，PII 字段必须已脱敏
);

CREATE INDEX IF NOT EXISTS contract_violation_source_time
    ON gov.contract_violation (source_id, occurred_at DESC);

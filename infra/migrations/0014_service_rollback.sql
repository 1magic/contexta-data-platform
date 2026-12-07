-- 回滚记账：回滚是最需要事后能解释的操作，而它恰恰只留下「结果」不留「过程」。
--
-- 写这张表之前，回滚成功后库里只有两个变化：指针换了一行、索引批次换了一行。
-- 从这两行看不出「是谁在什么时候、因为什么、把三件里的哪几件退回去了」，
-- 更看不出「数据那一件是不是退失败了但被补偿掩盖了」。
--
-- 所以这里记的是**每一件单独的结果**，不是一个总体的 success 布尔：
-- 三件套会失败成各种半途的样子（数据退了索引没退、索引退了数据 409），
-- 而每一种的处置完全不同。把它们压成一个 ok 字段，等于把处置权丢了。
CREATE TABLE IF NOT EXISTS ops.service_rollback (
    rollback_id    text        PRIMARY KEY,
    env            text        NOT NULL,
    from_release   text,
    to_release     text        NOT NULL,
    from_index     text,
    to_index       text,
    from_data      text,
    to_data        text,
    -- 每件：{"part":"index","result":"ok","detail":"…"}，result ∈ ok / skipped / failed / compensated
    parts          jsonb       NOT NULL DEFAULT '[]'::jsonb,
    -- 整体结论。partial 是常态而不是异常：它的意思是「有人在半路上按了停」。
    outcome        text        NOT NULL,
    reason         text,
    by_user        text        NOT NULL,
    at             timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT service_rollback_outcome_ck
        CHECK (outcome IN ('complete', 'partial', 'refused', 'undone'))
);
CREATE INDEX IF NOT EXISTS service_rollback_at_idx
    ON ops.service_rollback (env, at DESC);

COMMENT ON TABLE  ops.service_rollback IS '回滚账：每件（指针/索引/数据）单独一行结果，不是总体布尔。';
COMMENT ON COLUMN ops.service_rollback.parts IS '三件套逐件结果。partial 是常态：它说明半路上停下来了。';
COMMENT ON COLUMN ops.service_rollback.outcome IS 'complete=三件都退 / partial=退了部分 / refused=一件没动 / undone=被后一次回滚撤销';

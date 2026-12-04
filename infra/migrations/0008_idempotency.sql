-- 幂等键（B9）。
--
-- 计划 §4.3 的 12 张表里没有它，但 §6.6 的 B9 明确要求
-- 「idempotency_key 落库」，而落库就得有地方落。见 ADR 0004。
--
-- 为什么不能塞进 ops.audit_event：
--   审计是 append-only，它的价值在于「发生过什么」。幂等键的价值在于
--   「**这件事只允许发生一次**」，那是个唯一约束，不是一行日志。
--   用 append 表 + 查重来实现幂等，唯一性只在代码里成立 —— 并发下必然穿帮。
--   而幂等键失效的现场是「重复扣款 / 重复建单」，不是「日志多一行」。

CREATE TABLE IF NOT EXISTS ops.idempotency_key (
    -- 全局唯一，不是 (scope, key) 联合唯一。
    -- 联合唯一会让「同一个 key 打到两个不同接口」静默成立，两次都执行 ——
    -- 那正好是幂等键要防的事。全局唯一时这种误用会报 409，当场可见。
    key           text        PRIMARY KEY,
    scope         text        NOT NULL,
    -- 请求体的哈希。同 key 不同请求必须被拒绝，不能返回上一次的结果：
    -- 「我改了参数重试，却拿到旧答案」比直接报错难查一万倍。
    request_hash  text        NOT NULL,
    -- in_progress / done / failed
    status        text        NOT NULL DEFAULT 'in_progress',
    -- 首次执行的响应体，重放时原样返回。
    -- 存整份而不是存「一个 id」：幂等的承诺是「同样的请求得到同样的响应」，
    -- 只存 id 的话，重放时的响应得重新拼一遍，而重新拼就可能和第一次不一样。
    -- 代价是这张表会长大 —— P3 加 TTL 清理（按 completed_at），现在不预留列。
    response      jsonb,
    created_at    timestamptz NOT NULL DEFAULT now(),
    completed_at  timestamptz,
    CONSTRAINT idempotency_key_status_ck
        CHECK (status IN ('in_progress', 'done', 'failed'))
);

COMMENT ON TABLE  ops.idempotency_key IS '幂等键。一行 = 一次「只许生效一次」的请求，同时也是它的调用账。';
COMMENT ON COLUMN ops.idempotency_key.request_hash IS '请求体哈希；同 key 不同 hash 一律 409，不返回旧结果。';
COMMENT ON COLUMN ops.idempotency_key.response IS '首次响应快照。重放原样返回，保证「同请求同响应」字面成立。';

-- 查「最近的重放」用（运维看幂等命中率），也用于 P3 的 TTL 清理。
CREATE INDEX IF NOT EXISTS idempotency_key_created
    ON ops.idempotency_key (created_at DESC);

-- 权限：**一条都不给** contexta_model。
-- 和 0004 同一个理由 —— 这张表属于服务态，数据侧的作业不该看见它，
-- 更不该能「顺手写一个 key 把别人的请求挡掉」。

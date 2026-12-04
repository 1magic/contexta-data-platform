-- 请求台账 + 坏例回捞（计划 C8 的取数源、C10 的落点）
--
-- 这两张表解决的是同一件事：**「昨天那个答错的请求」必须能被重新找到。**
--
-- 之前服务的全部痕迹是 stdout 里一行 JSON。它能帮上「现在正在发生什么」的忙
-- （`tail -f` 看得见），但帮不上三个真问题：
--
--   1. 延迟 P95 / 成本 / 覆盖率算不出来 —— 它们要按 release_id / mode / 天 聚合，
--      而 grep 不是聚合工具；
--   2. 「差评」无处可落 —— 用户说「这条答案不对」，能留下的只有一张截图；
--   3. 答错了要复现 —— 日志里有问句，但没有**当次检索到的那些块**，
--      所以"同样的问句现在跑一遍"和"当时跑出来的"分不清是同一个结果还是两个。
--
-- 第 3 条是这一对表存在的真正理由。可复现不是「再查一次看看」，
-- 是「把当时的结果存下来，和现在的结果逐条比」—— 差异本身才是证据：
-- 一致的差异 = 索引变了；不一致 = 检索不确定（而它不该不确定，m17 已经钉死了这条）。


-- ── ops.chat_log：一次问答一行 ────────────────────────────────────────────
-- append-only。**不更新、不删除**（除清理策略）——
-- 台账的用处全在「它没被改过」这一点上，能被改写的台账读出来的结论都不可信。
--
-- 主键用 trace_id 而不是自增 id：trace_id 是响应里已经发出去的那个值，
-- 用户拿着它来找人，人用它来查库。多一个自增 id 只会多一层翻译。
CREATE TABLE IF NOT EXISTS ops.chat_log (
    trace_id        text        PRIMARY KEY,
    asked_at        timestamptz NOT NULL DEFAULT now(),

    question        text        NOT NULL,
    answer          text        NOT NULL,

    -- 三态分开存，而不是「一个 status 字符串」：
    -- refused 与 degraded 是**正交**的两件事（见 rag.py docstring），
    -- 压成一个枚举，'refused_degraded' 这种组合要么丢、要么变成一个谁也想不起来的词。
    refused         boolean     NOT NULL DEFAULT false,
    refusal_reason  text,
    degraded        boolean     NOT NULL DEFAULT false,
    degraded_reason text,

    n_citations     integer     NOT NULL DEFAULT 0,
    -- 引用到的是哪些锚点。算「引用正确率」要它，捞「答了但没引用」的坏例也要它。
    cited_ids       jsonb       NOT NULL DEFAULT '[]'::jsonb,

    -- 当次检索的完整快照：chunk_id + 分数 + 模式 + 门槛。
    -- **这是复现的全部本钱**。不留它，"复现"就只能靠"再跑一遍"，而那证明了
    -- 「现在是这个结果」，证明不了「当时是那个结果」。
    retrieval       jsonb       NOT NULL DEFAULT '{}'::jsonb,

    mode            text        NOT NULL,           -- hybrid / lexical / vector
    release_id      text        NOT NULL,           -- 索引批次；空索引时为 none
    -- 谁产生的这一行。**这个列决定了指标的口径能不能分开**：
    -- 把评测流量和线上流量混在一张表里算 P95，得到的是两个东西的加权平均，
    -- 而它既不是线上的延迟也不是评测的延迟。
    origin          text        NOT NULL DEFAULT 'api',   -- api / cli / eval / verify
    elapsed_ms      integer     NOT NULL DEFAULT 0,
    -- provider 自己报的 token 用量。mock 期恒为 0 —— 写 0 而不是 NULL：
    -- 「这次真的用了 0 token」和「我们没记」是两件事，而后者会让成本指标
    -- 悄悄变成一个永远算不出来的指标。
    prompt_tokens   integer     NOT NULL DEFAULT 0,
    completion_tokens integer   NOT NULL DEFAULT 0,

    CONSTRAINT chat_log_mode_ck CHECK (mode IN ('hybrid', 'lexical', 'vector')),
    CONSTRAINT chat_log_origin_ck CHECK (origin IN ('api', 'cli', 'eval', 'verify')),
    -- 拒答必须有理由。理由为空说明代码里有个分支忘了填 —— 那种分支在值班时
    -- 表现为「它拒答了，但不知道为什么」，等于没有这条记录。
    CONSTRAINT chat_log_refusal_reason_ck
        CHECK (NOT refused OR (refusal_reason IS NOT NULL AND refusal_reason <> ''))
);

COMMENT ON TABLE  ops.chat_log IS '一次问答一行，append-only。延迟 / 成本 / 覆盖率三个指标的取数源。';
COMMENT ON COLUMN ops.chat_log.retrieval IS '当次检索快照（chunk_id + 分数 + 模式）。没有它就无法证明「同样的问句当时返回了别的东西」。';
COMMENT ON COLUMN ops.chat_log.origin IS 'api / cli / eval / verify。混着算 P95 得到的是既不是线上也不是评测的第三个数字。';

-- 时间倒序是唯一的主查询形状（「最近发生了什么」），所以索引就这一条。
-- 按 release_id / origin 过滤时它照样能用（前缀无关，走的是 asked_at 的 B-tree 扫描）；
-- 真要按维度聚合到几十万行时再补，现在补是猜。
CREATE INDEX IF NOT EXISTS chat_log_asked_at_idx ON ops.chat_log (asked_at DESC);


-- ── ops.bad_case：捞出来的坏例 ────────────────────────────────────────────
-- 为什么不是「一条 SQL 查 chat_log 就完了」：
-- 查询算得出「哪些请求拒答了」，算不出**「这条谁在处理、处理到哪一步了」**。
-- 后者是工作流状态，必须落地。这就是这张表和上面那张表分开的理由 ——
-- 一个是事实，一个是待办。
CREATE TABLE IF NOT EXISTS ops.bad_case (
    bad_case_id text        PRIMARY KEY,          -- bc_<12 hex>
    trace_id    text        NOT NULL REFERENCES ops.chat_log (trace_id) ON DELETE CASCADE,

    -- 来自哪条规则 / 谁的判断。**来源必须能区分机器和人的**：
    -- 规则捞的坏例可以关掉规则让它消失，人报的坏例不能 ——
    -- 混成一种，规则一改就把「用户抱怨过」这件事一起抹了。
    source      text        NOT NULL,             -- rule:refused / rule:degraded / rule:no_citation / human:thumbs_down
    severity    smallint    NOT NULL DEFAULT 2,   -- 1 低 / 2 中 / 3 高
    status      text        NOT NULL DEFAULT 'open',   -- open / triaged / fixed / wontfix
    note        text        NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT bad_case_severity_ck CHECK (severity BETWEEN 1 AND 3),
    CONSTRAINT bad_case_status_ck
        CHECK (status IN ('open', 'triaged', 'fixed', 'wontfix')),
    -- 同一个请求的同一个原因只留一条：sweep 是幂等的，跑十遍不会长出十条待办。
    -- 没有这条约束，"每天扫一次"这个用法第二天就会把表灌成一堆重复项。
    CONSTRAINT bad_case_dedup_uk UNIQUE (trace_id, source)
);

COMMENT ON TABLE  ops.bad_case IS '捞出来的坏例（含人工差评）。带 trace_id 可回放当次检索。';
COMMENT ON COLUMN ops.bad_case.source IS 'rule:* 是规则捞的，human:* 是人报的。规则可以关，人报的不能。';

CREATE INDEX IF NOT EXISTS bad_case_open_idx ON ops.bad_case (status, severity DESC, created_at DESC);

-- 权限：ops 一律不给 contexta_model（沿用 0010 的判断）。
-- 台账里全是**用户问了什么**，那是业务数据里最不该被下游作业随手读的一份。

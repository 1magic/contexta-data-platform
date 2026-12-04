-- 发布控制面骨架（计划 B15）：manifest + 指针 + 评测证据
--
-- 这三张表解决的是同一件事：**「我们发出去的是哪一版」必须能被回答，且答案不能改口。**
--
-- 为什么它现在才建：P1 之前服务只有一份索引、一个进程，问「哪一版」等于问
-- 「现在跑的是什么」。有了批次、有了回滚的可能之后，这个问题变成真问题 ——
-- 而且它的错误形态特别坏：不是报错，是**两个组件各说各的版本，两边都自称正确**。


-- ── ops.eval_report：评测证据 ────────────────────────────────────────────
-- 计划 §4.3 的 release_manifest 里有一列 eval_report_id，但 12 张表的清单里
-- 没有评测报告本身的位置 —— 又一处「点了名字没给落点」。
-- 这里补最小的形态：够回答「这次发布依据的是哪次评测、它过没过、评了多少条」。
-- 完整的评测系统是 §6.7 的 C8–C13，那时这张表会长出更多列（分层配比、逐条明细），
-- 但**「有没有证据」这个判断从今天起就能做**。
CREATE TABLE IF NOT EXISTS ops.eval_report (
    eval_report_id  text        PRIMARY KEY,
    golden_set_size integer     NOT NULL,
    metrics         jsonb       NOT NULL,
    passed          boolean     NOT NULL,
    note            text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    -- 0 条评测也算「有报告」，但它不能算「有证据」—— 判断放在 release.py 里，
    -- 不放在 CHECK 里：约束是数据的事，「能不能发布」是流程的事，混在一起
    -- 会让「我想先存一份草稿报告」变成写不进去。
    CONSTRAINT eval_report_size_ck CHECK (golden_set_size >= 0)
);

COMMENT ON TABLE ops.eval_report IS '评测证据。release_manifest.eval_report_id 指向它 —— 没有它就不许生成 manifest。';


-- ── ops.release_manifest：一次发布的不可变凭证 ──────────────────────────
-- append-only。回滚不改这里，回滚是「把指针指回旧的 manifest」——
-- 所以每一次「发出去过什么」都留着，包括被回滚掉的那些。
--
-- digest 是 components 的哈希。它让「同样的六个组件」有一个短标识：
-- 两次发布组件完全相同 → digest 相同 → 可以据此判断「这次其实没改动什么」。
CREATE TABLE IF NOT EXISTS ops.release_manifest (
    release_id        text        PRIMARY KEY,
    digest            text        NOT NULL,
    -- 六个组件。用 jsonb 而不是六列：组件的**构成**还会变（P3 要加 canary 配置），
    -- 而加一列要迁移、要改所有查询；jsonb 加一个键不用。代价是「有哪些组件」
    -- 只能靠代码里的常量保证，所以 release.py 里那份 COMPONENTS 就是契约本身。
    components        jsonb       NOT NULL,
    -- 单独提出来做列（而不是留在 components 里），因为它是**跨仓配对校验的锚点**：
    -- 计划 §4.4 要求 manifest.data_snapshot_id 与 index_release.data_release_id 互指。
    -- 藏进 jsonb 就得每次从 JSON 里掏出来比，而配对校验是这个表存在的理由之一。
    data_snapshot_id  text        NOT NULL,
    eval_report_id    text        NOT NULL REFERENCES ops.eval_report (eval_report_id),
    -- 红线（回滚阈值）也进 manifest：**发布时就把「什么情况下自动回滚」写死**，
    -- 而不是出事了再商量。事后定阈值的组织，最后都会定成「再观察观察」。
    redlines          jsonb       NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE  ops.release_manifest IS '一次发布的不可变凭证。回滚不改它，改指针。';
COMMENT ON COLUMN ops.release_manifest.digest IS 'components 的哈希 —— 六个组件相同则相同。';
COMMENT ON COLUMN ops.release_manifest.data_snapshot_id IS '发布时的 Nessie commit。与索引批次的 data_release_id 必须互指（计划 §4.4）。';

-- 「同一份组件集合只能发布一次」不设唯一约束：允许重发（比如灰度被打断后重来），
-- 但 release_id 每次不同，所以两次都会留下。想查「这个 digest 发过几次」是查询的事。


-- ── ops.release_pointer：服务实际在读的那一版 ────────────────────────────
-- **upsert，不是 append。** 它表达的是「现在」而不是「历史」——
-- 历史在 manifest 里，指针只回答「此刻服务应该用哪一版」。
--
-- env 是主键，所以「同一个环境只有一个当前版本」是数据库能强制的事实，
-- 不是靠调用方自觉。这和 idx.index_release 上那条「同时只有一个 ready」是同一个判断：
-- 服务态最怕的不是选错版本，是**两个版本同时活着**，一半请求读到新的、一半读到旧的，
-- 而两者都自称正确。那种 bug 不报错，只给出无法复现的答案。
CREATE TABLE IF NOT EXISTS ops.release_pointer (
    env         text        PRIMARY KEY,
    release_id  text        NOT NULL REFERENCES ops.release_manifest (release_id),
    updated_by  text        NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE  ops.release_pointer IS '当前生效的发布版本。服务每请求读一次，不缓存 —— 改指针即生效，不重启。';
COMMENT ON COLUMN ops.release_pointer.updated_by IS '谁切的。回滚是人的决定，必须留名。';

-- 权限：**一条都不给** contexta_model。
-- 发布控制面是平台的，数据侧作业不该能改「服务用哪一版」——
-- 那等于允许一个数据任务决定线上行为。0004 的白名单里没有 ops 的这三张，是刻意的。

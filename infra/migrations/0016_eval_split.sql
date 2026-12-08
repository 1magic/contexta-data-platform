-- 评测报告记上「这份跑的是哪一部分数据」（2026-12-08，待办 36）
--
-- 为什么值得加一列：holdout 的全部价值在于**它只被看一次**。
-- 而在加这一列之前，「看了几次」这件事在库里查不出来 —— 报告只有 label
-- （`hybrid` / `vector`），同一份 holdout 跑十遍和跑一遍长得一模一样。
-- 于是「不拿 holdout 调参」这条纪律只能靠人记住，而人记不住。
--
-- 三个取值，不是两个：
--   full    v1 时代的全量 41 条（历史报告都是这个，回填默认值）
--   dev     调参用的那 26 条
--   holdout 出结论用的那 15 条
--
-- `full` 必须留着而不是并进 `dev`：以前的报告是在全量上跑的，
-- 把它们改写成 `dev` 会让「这份报告的 41 条里有 15 条后来变成了 holdout」
-- 这段历史消失 —— 而那些报告正是「拿验收集调参」的证据，不能抹。
--
-- 加列而不是建新表：split 是报告的属性，不是报告的从属实体。
-- 建一张 eval_split 表就要在每次读报告时 JOIN，而读报告的地方（release.py
-- 的 check_eval_evidence）只想知道「有没有证据」，不该为了一列多一跳。

ALTER TABLE ops.eval_report
    ADD COLUMN IF NOT EXISTS split text NOT NULL DEFAULT 'full';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'eval_report_split_ck'
    ) THEN
        ALTER TABLE ops.eval_report
            ADD CONSTRAINT eval_report_split_ck
            CHECK (split IN ('full', 'dev', 'holdout'));
    END IF;
END $$;

COMMENT ON COLUMN ops.eval_report.split IS
    'full=全量（v1 时代，含后来的 holdout 条目）/ dev=调参 / holdout=出结论。'
    ' holdout 的条数就是这个数据集被看过的次数 —— 大于 1 时它已经不是 holdout 了。';

-- 按 split 查「这个数据集被看了几次」是唯一的高频查询，建个索引。
-- 表小到几百行，索引现在没用 —— 建它的理由是这个查询会被反复手敲，
-- 而「要不要建索引」的答案不该取决于表当前多大。
CREATE INDEX IF NOT EXISTS eval_report_split_idx ON ops.eval_report (split, created_at DESC);

-- 评测报告记上「这次用的检索窗口是几条」（2026-12-09，top_k 5→10 当天）
--
-- 和 0017（embedding_model）、0018（judge_name）是同一个理由，第三个变量：
-- `eval_gate.baseline()` 取最近一份 passed 报告当基线，然后比 max_drop。
-- 而 `top_k_hit_rate` 的定义本身就带着 k —— 「锚点在 top-k 里算命中」。
-- k=5 和 k=10 是两个不同的量：同一份金标集，实测 81.8% vs 100.0%。
--
-- 不记这一列，抬 k 的那天门禁会报「涨了 18 个点，很好」——
-- 而真实事件是「尺子换了」，不是「检索变强了」。
-- 这和 0017 里「换编码器被报成退步」是同一类错误，方向相反而已。
--
-- 回填：2026-12-09 之前的报告全部是 top_k=5。这不是推测，是可证的：
--   ① 金标集 `scoring.top_k` 一直是 5（data-model 的 git 历史）；
--   ② 更关键的是旧 `evaluate.run()` 的写法是
--      `top_k = int(scoring.get("top_k", top_k))` —— **声明值无条件覆盖参数**。
--      所以哪怕有人传了 `--top-k 3`，真正跑的也还是 5。
--      （这个 bug 后来修成了「冲突即抛」，见 infra/README 坑 95；
--        修它的直接动因是它让 `make eval K=10` 静默跑成 K=5，
--        我拿它验证「加大窗口能否救回多跳题」，两次数字一模一样，
--        差点写下「加大窗口没用」——实际能救回 6 条。）
--
-- 换句话说：那个 bug 的副作用是，历史上不可能存在非 5 的报告。
-- 唯一能证伪这条回填的证据，是一份 created_at < 2026-12-09 且 top_k 不是 5 的报告 ——
-- 它不存在，而且按当时的代码不可能存在。

ALTER TABLE ops.eval_report
    ADD COLUMN IF NOT EXISTS top_k int;

COMMENT ON COLUMN ops.eval_report.top_k IS
    '这份分数用的检索窗口。top_k_hit_rate 的定义依赖它（锚点在 top-k 内算命中），'
    ' k=5 与 k=10 不是同一个量（实测 81.8% vs 100.0%），跨 k 比较无效。'
    ' NULL = 2026-12-09 之前的历史报告，可证全部为 5（见 migrations/0019 的回填说明）。';

UPDATE ops.eval_report
   SET top_k = 5
 WHERE top_k IS NULL
   AND created_at < '2026-12-09 00:00:00+00';

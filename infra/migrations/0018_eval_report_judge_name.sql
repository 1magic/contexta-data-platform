-- 评测报告记上「这份分数有没有经过生成侧判定」（2026-12-09，接 judge 当天）
--
-- 和 0017（embedding_model）是同一个理由，只是换了一个变量：
-- `eval_gate.baseline()` 取最近一份 passed 报告当基线，然后比 max_drop。
-- 而「判定关」和「判定开」两种配置下的 refusal_accuracy 不是同一个量 ——
-- 关着的时候上限就是检索层的 37.5%（区间重叠，无解），开着是 100%。
-- 拿关着的当基线去比开着的，报出来是「涨了 62 个点，很好」；
-- 反过来（判定服务挂了、退回关着）报出来是「跌了 62 个点」——
-- 而真实事件是「额外的保险没上班」，主链路一点没坏。
--
-- 这一列的取值是 `serve/judge.py` 的 `provider_name()`：
--   ''        判定关（默认）
--   'deepseek' 真判定
-- 空串而不是 NULL 表示「确实没开」，NULL 留给「当时没记录」。
--
-- 回填：2026-12-09 之前的报告全部是「判定关」—— 不是推测，
-- 那时候 `serve/judge.py` 还不存在，代码里没有任何一条路径能调判定。
-- 这一点可以从 git 历史里证实，所以这里可以写死。

ALTER TABLE ops.eval_report
    ADD COLUMN IF NOT EXISTS judge_name text;

COMMENT ON COLUMN ops.eval_report.judge_name IS
    '这份分数有没有经过生成侧判定（serve/judge.py 的 provider_name()）。'
    ' 空串 = 判定关；NULL = 2026-12-09 之前的历史报告，当时该模块还不存在。'
    ' 判定开关会改变 refusal_accuracy 的量纲，跨配置比较是无效的。';

UPDATE ops.eval_report
   SET judge_name = ''
 WHERE judge_name IS NULL
   AND created_at < '2026-12-09 00:00:00+00';

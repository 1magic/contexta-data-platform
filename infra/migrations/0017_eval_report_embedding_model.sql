-- 评测报告记上「这份分数是哪个编码器算的」（2026-12-08，换 bge-m3 当天）
--
-- 为什么这一列不能省：
-- `eval_gate.baseline()` 取「最近一份 passed 的报告」当基线，然后比 max_drop。
-- 但换了编码器之后，旧报告的分数和新报告**根本不是同一个东西的度量** ——
-- mock-hash-v1 的 refusal_accuracy 37.5% 和 bge-m3 的 12.5% 放在一起比，
-- 得出的结论是「系统退步了」，而真实情况是「尺子换了」。
--
-- 这不是假设，是这次实际撞上的：
--   换编码器 → 命中率 72.7% → 81.8%（+9.1pt，真收益）
--            → 拒答率 37.5% → 12.5%（-25pt，也是真的，但原因在融合机制不在编码器）
--   门禁红了，理由是「refusal 跌 25% > 允许 5%」——
--   这句话字面没错，但它把一个「换了尺子」的事件报成了「退步」。
--
-- 和 `release_id_for(data_release_id, fingerprint, embedding_model)` 同一个道理：
-- 模型名进了索引批次号，所以换模型自动是新批次、不会新旧混用。
-- 评测报告也该这样 —— **分数必须记住它是谁算的**，否则跨模型的比较是假的。
--
-- 可空而不是 NOT NULL + 回填：历史报告确实不知道自己是哪个编码器算的
-- （那时候只有 mock 一个，没人觉得需要记）。回填成 'mock-hash-v1' 是**猜**，
-- 而这一列存在的全部意义就是「不猜」。NULL = 不知道，读的人自己决定要不要采信。
-- 新报告一律写入真实值，所以 NULL 只会出现在 2026-12-08 之前的那批里。

ALTER TABLE ops.eval_report
    ADD COLUMN IF NOT EXISTS embedding_model text;

COMMENT ON COLUMN ops.eval_report.embedding_model IS
    '这份分数由哪个编码器算出（serve/embedding.py 的 Embedder.name）。'
    ' NULL = 2026-12-08 之前的历史报告，当时未记录 —— 不猜，读的人自己决定是否采信。'
    ' 跨编码器比较是无效的：同一份金标集在 mock 和 bge-m3 上的 refusal_accuracy'
    ' 本来就不是同一个量。';

-- 回填只回填「确定能确定」的：2026-12-08 之前的报告全部出自 mock-hash-v1。
-- 判据是时间而不是「猜」，因为 mock 是那天之前唯一的编码器（_KNOWN 里只有它）。
-- 这一点是可以从代码历史里证实的，不是推测 —— 所以这里可以写死。
UPDATE ops.eval_report
   SET embedding_model = 'mock-hash-v1'
 WHERE embedding_model IS NULL
   AND created_at < '2026-12-08 09:20:00+00';

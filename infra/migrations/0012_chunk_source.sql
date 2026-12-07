-- 索引块记住自己从哪个源来（计划 §4.5 的「可审计」那一半）
--
-- 起因是一个具体的错：索引里有 286 块，其中 160 块来自 `seed_verify`（DoD 探针源），
-- **比真语料还多**。而当时没有任何一个字段能问出这件事 —— 只能对 `object_uri` 做
-- 字符串匹配（`LIKE '%/_verify/%'`）。这是典型的「平时看起来能用、改一次就静默失效」：
-- 哪天源的前缀从 `_verify/` 换成 `_probe/`，这条审计就再也查不到东西，
-- 而报告依然会打印「0 块测试数据」—— 一个永远绿的数字。
--
-- 所以加这一列，不是为了过滤（过滤在 silver 侧按源做，见 lexical_index.read_chunks），
-- 是为了让「索引里到底有什么」成为一个可以按字段聚合的问题，而不是靠猜字符串。
--
-- 允许 NULL：老的批次没有这一列，而它们是**回滚的退路**，不能为了整齐去回填。
-- 回滚到一个 NULL 源的老批次时，服务照常工作（检索不用这一列），
-- 只是那批的构成问不出来 —— 这个代价比改历史批次小。

ALTER TABLE idx.chunk_lexical
    ADD COLUMN IF NOT EXISTS source_id text;

ALTER TABLE idx.chunk_embedding
    ADD COLUMN IF NOT EXISTS source_id text;

COMMENT ON COLUMN idx.chunk_lexical.source_id IS
    '块来自哪个源（sources/*.yaml 的 source_id）。NULL = 加这一列之前建的批次。';

COMMENT ON COLUMN idx.chunk_embedding.source_id IS
    '同 chunk_lexical.source_id。两路必须记同一个值 —— 只记一路的话，'
    '「这一块是词法有向量没有」这类不一致查不出来。';

-- 按源聚合是体检（make corpus-check）的常规动作，给它一条索引。
CREATE INDEX IF NOT EXISTS chunk_lexical_source_idx
    ON idx.chunk_lexical (index_release_id, source_id);

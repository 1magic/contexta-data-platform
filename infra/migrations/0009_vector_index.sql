-- 向量索引（P1 的 B4 要求两张索引表，0007 只建了词法那张 —— 这里是欠的那一张）
--
-- 为什么它迟到了：P1 的顺序是「先让链路带电，再谈召回」，词法那一路足以让
-- raw → chunk → 索引 → answer 全通，于是 B6 的「向量单路」被跳过了。
-- 现在补它，不是回头补债，是因为 B12（RRF 融合）没有它就没有第二路可融 ——
-- 融合的前提是**有两个各自独立、各自会犯错的排序**。


-- ── idx.chunk_embedding：一块一行向量 ─────────────────────────────────────
-- 列结构和 idx.chunk_lexical **逐列对齐**（除了 vec / embedding_model 替换掉
-- text / normalized_idents）。这不是复制粘贴的懒，是为了让「两路命中」在
-- RRF 融合时是同一个结构体：如果向量表少一列 asset_id，融合时就要回词法表 join 补齐，
-- 而 join 那一下如果碰上批次切换，就会把 A 批的引用贴到 B 批的答案上 ——
-- 这种错配永远不报错。
--
-- 代价是 text 存了两份。不心疼：一行 1024 维 float4 是 4KB，
-- 正文只有几百字节 —— 重复的那点空间在向量面前是零头。
CREATE TABLE IF NOT EXISTS idx.chunk_embedding (
    index_release_id   text    NOT NULL
        REFERENCES idx.index_release (index_release_id) ON DELETE CASCADE,
    chunk_id           text    NOT NULL,
    asset_id           text    NOT NULL,
    object_uri         text    NOT NULL,
    anchor_id          text    NOT NULL,
    chunk_no           integer NOT NULL,
    char_start         bigint  NOT NULL,
    char_end           bigint  NOT NULL,
    text               text    NOT NULL,
    -- 模型名与维度一起记在行上（也在 index_release.embedding_model 上记一份）。
    -- 行上这一份不是冗余：它是**这一行向量的出处**。批次级的记录只说明「这批是
    -- 哪个模型建的」，行级记录能在出问题时回答「这一行为什么和旁边那行不一样」——
    -- 而那种行级不一致（有人手工 UPDATE 过、或者某次 build 中途换了模型）
    -- 恰恰是 B14「重建结果不一致」三种成因里最难查的一种。
    embedding_model    text    NOT NULL,
    vec                vector(1024) NOT NULL,
    PRIMARY KEY (index_release_id, chunk_id)
);

COMMENT ON TABLE  idx.chunk_embedding IS '向量索引（P1-B4）。整批可由 build 重建，不是数据的权威副本。';
COMMENT ON COLUMN idx.chunk_embedding.embedding_model IS '这一行向量的出处。换模型 = 新批次，不允许新旧混用。';
COMMENT ON COLUMN idx.chunk_embedding.vec IS 'vector(1024)。维度必须与 embedding_model 的输出维度一致，选错只能重建表 + 重灌。';

-- HNSW：m=16 / ef_construction=64（计划 §4.5 定的参数）。
-- 为什么是 HNSW 而不是 IVFFlat：IVFFlat 需要**先有数据再训练**（用 k-means 分桶），
-- 而我们的表是「一批批重建」的 —— 换批次就等于换分布，训练参数会随之失效。
-- HNSW 增量插入，不需要训练，批次重建对它只是「又插了一批」。
-- 代价是索引更大、内存占用更高，P1 的规模下这不是问题。
--
-- 注意：**建索引时表是空的**。这是对的 —— 先建索引再灌数，插入时就是走 HNSW 的
-- 增量路径；反过来（先灌后建）每一步插入都要重排，而且中途失败会留下一个
-- 「有数据没索引」的表，查询照样能跑、只是慢，没人会发现。
CREATE INDEX IF NOT EXISTS chunk_embedding_hnsw
    ON idx.chunk_embedding USING hnsw (vec vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);

-- 取「某文档的全部块」用，和词法表那条同构（融合后展开上下文时按 chunk_no 取邻居）。
CREATE INDEX IF NOT EXISTS chunk_embedding_asset
    ON idx.chunk_embedding (index_release_id, asset_id, chunk_no);

-- 权限：和 0007 一样，**一条都不给** contexta_model。
-- idx 整个 schema 都在 0004 的白名单之外，这里不补 GRANT 不是漏了，
-- 是「新增 idx 表时顺手补个权限让它能读」正是最容易发生的越界。

-- 词法索引（P1 薄切的第一层，不接 embedding）
--
-- 服务态的第一张真表。它和 ops/gov 那些表的区别是：**它全是可再生的**。
-- 删掉它，跑一次 build 就能原样长回来 —— 所以它带 index_release_id，
-- 而且 index_release_id 是对 (数据版本 + 语料指纹) 算出来的，不是 uuid。
--
-- 为什么要有 pg_bigm（而不是 PG 自带的全文检索，也不是 pg_trgm）：
--   · PG 内置 tsvector 靠**空格切词**，中文整段没有空格，一个「词」就是整句甚至整段，
--     索引建得出来但等于没用。
--   · pg_trgm 的索引单元是三元组，中文查询词绝大多数是两个字（「重启」「退款」「超时」），
--     去掉 LIKE 的通配符之后连一个完整三元组都凑不出来 → 索引不可用，退化成全表扫描。
--     它是「差一点」，但差的那一点正好是全部。
--   · pg_bigm 的索引单元是二元组，两个字正好一个 bigram。不是「更好用」，是「能不能用」。
-- pg_bigm 没进 Debian / PGDG 仓库，所以它被编进了基础镜像（见 infra/Dockerfile.postgres）。

CREATE EXTENSION IF NOT EXISTS pg_bigm;


-- ── idx.index_release：索引的「批次账」 ─────────────────────────────────────
-- 一行 = 一次构建，不可变（除了 state）。它回答三个问题：
--   这批索引是从哪份数据建的？（data_release_id = Nessie commit hash）
--   建了多少块？            （chunk_count）
--   现在服务读的是哪一批？  （state = 'ready'，全库唯一）
--
-- append 而不是覆盖：回滚就是把旧批次改回 ready，数据一行都不用重建。
CREATE TABLE IF NOT EXISTS idx.index_release (
    index_release_id  text        PRIMARY KEY,
    data_release_id   text        NOT NULL,
    embedding_model   text,
    chunk_count       integer     NOT NULL,
    state             text        NOT NULL,
    built_at          timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT index_release_state_ck
        CHECK (state IN ('building', 'ready', 'failed', 'superseded'))
);

COMMENT ON TABLE  idx.index_release IS '索引批次账。索引是可再生的从属物，这张表证明它从哪来。';
COMMENT ON COLUMN idx.index_release.data_release_id IS '构建时的 Nessie main commit hash —— 数据侧与索引侧配对的那根线（B19）。';
COMMENT ON COLUMN idx.index_release.embedding_model IS '词法批次为 NULL。P2 加向量时这一列才用得上，同一套记账不动。';

-- 「同一时刻只有一个 ready」必须是数据库能强制的事实，不能靠调用方自觉。
-- 服务态最怕的不是查得慢，是**两个索引同时活着**：一半请求读到旧块，另一半读到新块，
-- 而两者都自称正确。这种 bug 不会报错，只会给出无法复现的答案。
CREATE UNIQUE INDEX IF NOT EXISTS index_release_single_ready
    ON idx.index_release (state) WHERE state = 'ready';


-- ── idx.chunk_lexical：一块一行，可检索、可引用 ────────────────────────────
-- 主键是 (index_release_id, chunk_id) 而不是 chunk_id：
--   允许新旧两批索引共存，回滚才有意义。服务查询永远带 index_release_id 过滤。
--
-- 除了 text，还冗余了 asset_id / object_uri / anchor_id / char 区间。
-- 这一条是刻意的，理由在 ADR 0003：**服务的读路径不能依赖第二个存储**。
-- 检索命中之后要立刻拼出引用（文档地址 + 字符区间），如果这一步要去 Trino 查，
-- 那么 Iceberg 一慢，检索接口就跟着慢；Iceberg 一挂，检索接口就跟着挂。
-- 但冗余的是「引用所需的定位信息」，不是正文的权威副本 —— 权威仍在 Iceberg，
-- 这里的东西随批次整批重建，随时可以丢。
CREATE TABLE IF NOT EXISTS idx.chunk_lexical (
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
    -- 规范化后的标识符（小写、去掉 - 和 _），前后各留一个空格：
    --   查「E-1042」和「E1042」都能命中同一行，但「E-10420」不会命中「E1042」。
    --   精确性来自**查询模式里的空格**，不是来自索引类型 —— 所以它和 text 可以共用一种索引。
    normalized_idents  text    NOT NULL DEFAULT '',
    PRIMARY KEY (index_release_id, chunk_id)
);

COMMENT ON TABLE  idx.chunk_lexical IS '词法索引（P1 薄切）。整批可由 build 重建，不是数据的权威副本。';
COMMENT ON COLUMN idx.chunk_lexical.normalized_idents IS '规范化标识符串，形如 " e1042 inc0012345 "，前后带空格用于精确整词匹配。';

-- 两个 GIN：一个管正文（中文子串），一个管标识符（精确代码）。
-- 分开建而不是合成一列，是因为它们回答的问题不同 ——
-- 合成一列会让「查 E1042」也去匹配正文里的每一个 e1042 字样，把精确查找变成模糊查找。
CREATE INDEX IF NOT EXISTS chunk_lexical_text_bigm
    ON idx.chunk_lexical USING gin (text gin_bigm_ops);

CREATE INDEX IF NOT EXISTS chunk_lexical_idents_bigm
    ON idx.chunk_lexical USING gin (normalized_idents gin_bigm_ops);

-- 取「某文档的全部块」用（引用展开上下文时按 chunk_no 顺序取邻居）。
CREATE INDEX IF NOT EXISTS chunk_lexical_asset
    ON idx.chunk_lexical (index_release_id, asset_id, chunk_no);

-- 权限：**一条都不给** contexta_model。
-- 0004 的白名单里有 ops/gov 三张表，idx 全部缺席 —— 那是刻意的：
-- 服务态索引跟数据侧无关，数据侧的作业不该能读写它。
-- 这里再写一遍注释，是因为「新增了表，顺手补个 GRANT 让它能读」是最容易发生的越界。

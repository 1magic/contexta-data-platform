-- 退役清单：让某些资产退出**服务视图**，但不从数据里消失
--
-- 起因是一个会自己长大的问题：`seed_verify` 每跑一次 DoD 就往 `_verify/<时间戳>/`
-- 造一批探针文档，其中 `lexprobe.md` 的正文每次一模一样（时间戳只写在标题里）。
-- 于是同一句话在语料里堆了 22 份副本，**每跑一次回归 +1**。
--
-- 为什么不能删 raw：raw 是只追加的审计层。删了它，「当时到底接进来了什么」
-- 就再也答不上来 —— 而那正是审计存在的唯一理由。测试留下的东西也是账。
--
-- 为什么不在索引里按源一刀切：DoD 有几处断言测的正是「新造的文档能不能被检索到」，
-- 把整个测试源切掉，这些断言会一起变红，而它们红得有道理（那条链路就是生产路径）。
-- 所以要精确到 asset：退役「旧的同文副本」，留下最新的一份。
--
-- 这张表是**可逆的**：删掉一行，那个资产就回到服务视图（下次重建索引生效）。
-- 不是软删除标记 `deleted=true` —— 那暗示「将来会真删」，而这里根本没有「删」这个动作。

CREATE TABLE IF NOT EXISTS idx.retired_asset (
    asset_id    text        PRIMARY KEY,
    reason      text        NOT NULL,
    retired_by  text        NOT NULL,
    retired_at  timestamptz NOT NULL DEFAULT now(),

    -- reason 不许写「清理」「无用」这种词：三个月后看到它的人必须能判断能不能恢复。
    -- 判据是「如果我没参与当时那次清理，这句话能让我做出正确决定吗」。
    CONSTRAINT retired_asset_reason_ck
        CHECK (length(btrim(reason)) >= 8)
);

COMMENT ON TABLE idx.retired_asset IS
    '退出服务视图的资产。raw/silver 一行不动，只是索引不再收它们（可逆）。';

COMMENT ON COLUMN idx.retired_asset.reason IS
    '为什么退役。写不出理由说明还没想清楚，而这张表里每一行都会影响检索结果。';

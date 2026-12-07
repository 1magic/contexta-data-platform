"""向量索引：写入 `idx.chunk_embedding` + 在「当前 ready 批次」里检索。

和 `lexical_index.py` 的分工：那边管**批次账**和词法行，这边只管向量行。
批次号不在这里生成 —— 一批索引是一个整体（词法 + 向量），两个批次号会打架，见 `build()`。


────────────────────────────────────────────────────────────────────────
这个文件里唯一值得吵一架的问题：批次共存时 HNSW 会少给结果
────────────────────────────────────────────────────────────────────────
索引表的主键是 (index_release_id, chunk_id)，新旧两批**共存**（回滚要用）。
而 HNSW 索引是**全表一个**，不可能按批次分（批次号是动态的，部分索引需要常量）。

于是查询变成：`ORDER BY vec <=> q LIMIT k` + `WHERE index_release_id = '当前批'`。

pgvector 的过滤是 **post-filter**：先用 HNSW 走出 k 个全局最近邻，再套 WHERE 过滤。
两批各占一半时，过滤后大概只剩 k/2 条 —— 而且**不报错**。表现是
「检索结果总是比别人少一半」，页面上看起来像「这个库本来就这些文档」。

这不是理论风险，是每一个「带过滤的 ANN 检索」都要处理一次的东西。
处理办法是 pgvector 0.8 的 `hnsw.iterative_scan`：不够 k 条就继续往里走，
直到够了或者走完。代价是延迟随过滤率上升，收益是「结果条数不随批次状态变化」——
对服务来说后者重要得多：一个条数会变的接口，下游的所有阈值都失去意义。

`strict_order` 保证结果按真实距离严格排序，`relaxed_order` 允许轻微乱序但更快。
这里选 **relaxed_order**：融合那一层（RRF）**只看排名不看分数**，
所以「第 7 名和第 8 名谁真更近」不影响任何结论，而它省下的延迟是实打实的。
"""

from __future__ import annotations

import psycopg

from serve.embedding import EMBEDDING_DIM, Embedder

# 查询时每批的候选数。计划 §4.5：`SET hnsw.ef_search = 40`（召回/延迟的甜点区）。
# 40 必须 ≥ 返回条数，否则 HNSW 连 k 个候选都没走完就返回了。
DEFAULT_EF_SEARCH = 40


def _vec_literal(vec: list[float]) -> str:
    """把 Python 列表转成 pgvector 的文本表示 `[0.1,0.2,...]`。

    不用 pgvector-python 的适配器：那需要 `pgvector.psycopg.register_vector(conn)`，
    也就是**每个连接都要注册**。漏注册的那个连接不会报错，它会把列表转成
    Postgres 数组 `{0.1,0.2}` 然后被 vector 的输入函数拒绝 —— 报错信息是
    「类型 vector 的输入语法无效」，看起来像 SQL 写错了，实际是连接没注册。

    COPY 尤其要注意：COPY 不支持类型适配器，只能给文本。所以这里统一走文本，
    COPY 和普通 INSERT 用同一套。
    """
    return "[" + ",".join(f"{v:.7g}" for v in vec) + "]"


def write(
    conn: psycopg.Connection,
    index_release_id: str,
    rows: list[dict],
    embedder: Embedder,
) -> int:
    """把一个批次的向量写进 PG。调用方负责事务和批次状态。

    `rows` 必须和词法那边**是同一批**（同一个 read_chunks 的返回值）。
    两次读 silver 再去重对齐的写法看起来更省内存，但那会让「词法有这行、向量没这行」
    变成一个可能的状态 —— 而这种缺口在查询侧表现为「这条明明在词法里能搜到，
    向量就是搜不到」，不报错、只能靠人盯着比对。
    """
    texts = [r["text"] or "" for r in rows]
    vectors = embedder.encode(texts)

    if len(vectors) != len(rows):  # 适配器实现错了才会到这里，但错得值一个断言
        raise RuntimeError(f"编码器返回 {len(vectors)} 条向量，语料 {len(rows)} 条")

    bad = next((i for i, v in enumerate(vectors) if len(v) != EMBEDDING_DIM), None)
    if bad is not None:
        # 维度不对不要等到 INSERT 报「expected 1024 dimensions」——
        # 那时候已经写了一半，而且错误里不会说是**哪一行**的模型不对。
        raise RuntimeError(
            f"第 {bad} 条向量维度是 {len(vectors[bad])}，表要求 {EMBEDDING_DIM}"
            f"（encoder={embedder.name}）"
        )

    with conn.cursor() as cur, cur.copy(
        """
        COPY idx.chunk_embedding (
            index_release_id, chunk_id, asset_id, object_uri, anchor_id,
            chunk_no, char_start, char_end, text, embedding_model, vec, source_id
        ) FROM STDIN
        """
    ) as copy:
        for r, vec in zip(rows, vectors):
            copy.write_row(
                (
                    index_release_id,
                    r["chunk_id"],
                    r["asset_id"],
                    r["object_uri"],
                    r["anchor_id"],
                    int(r["chunk_no"]),
                    int(r["char_start"]),
                    int(r["char_end"]),
                    r["text"] or "",
                    embedder.name,
                    _vec_literal(vec),
                    r.get("source_id"),
                )
            )
    return len(rows)


def search(
    conn: psycopg.Connection,
    query_vec: list[float],
    limit: int = 10,
    ef_search: int = DEFAULT_EF_SEARCH,
) -> list[dict]:
    """在当前 ready 批次里做**余弦**最近邻。

    返回的行结构和 `lexical_index.search()` 逐列一致（外加 score）。
    这一条是为了让融合层能不看来源地处理两条路的结果 —— 如果两路返回的键不一样，
    融合代码里就会长出 `if source == 'vec': ... else: ...` 的分支，
    而那种分支正是「融合看起来写了、实际只有一路在起作用」的常见来源。

    `score` 是余弦相似度（1 = 完全同向），不是距离。理由：RRF 只用排名，
    但 DoD 要拿它和词法分做对比，而「相似度越大越相关」比「距离越小越相关」
    在断言里不容易写反。
    """
    if len(query_vec) != EMBEDDING_DIM:
        raise ValueError(f"查询向量维度 {len(query_vec)} ≠ {EMBEDDING_DIM}")

    # 两个会话参数都必须在**查询之前**、且在同一事务里生效。
    # `SET LOCAL` 的事务边界是句号：出了事务就复位，所以它不会污染连接池里的下一个请求
    # —— 这一点比听起来重要：如果这里是普通的 SET，那么「某次查询把 ef_search 调到 200」
    # 会一直留在那条连接上，而连接复用的顺序是不可预期的，于是延迟问题会随机地出现。
    #
    # **SET 是 utility statement，不吃参数占位符。** 写成 `SET LOCAL x = %s` 会得到
    # `syntax error at or near "$1"` —— 而且这个错发生在 SQL 层，看起来像拼写问题。
    # 所以这里用 f-string，靠 int() 保证注入不可能（它连小数点都过不去）。
    conn.execute(f"SET LOCAL hnsw.ef_search = {int(ef_search)}")
    conn.execute("SET LOCAL hnsw.iterative_scan = relaxed_order")

    cur = conn.execute(
        """
        WITH current AS (
            SELECT index_release_id FROM idx.index_release WHERE state = 'ready'
        )
        SELECT c.index_release_id, c.chunk_id, c.asset_id, c.object_uri, c.anchor_id,
               c.chunk_no, c.char_start, c.char_end, c.text,
               1 - (c.vec <=> %(q)s::vector) AS score
          FROM idx.chunk_embedding c
          JOIN current USING (index_release_id)
         -- **第二个排序键不是装饰，是正确性的一部分。**
         -- 语料里同一段文字常出现在多份文档里（历史探针、模板文档），
         -- 它们的向量**完全相同** → 距离完全相同 → 只按距离排序时，
         -- 谁在前由物理行序（ctid）决定。而物理行序在「清空重灌」之后会变。
         -- 表现是 B14 可重建性红：批次号一样、向量逐字节一样，但检索顺序不一样。
         -- 那次排查花了不少时间才把它归因到「缺 tie-break」而不是「编码不确定」。
         --
         -- 代价：多列排序会让规划器少一个走 HNSW 的理由（HNSW 只对单列距离有序）。
         -- 在这个规模下无所谓（本来就不走），规模上来之后如果要它，
         -- 正确的做法是「先用索引取 k×2 条，再在内存里按 (距离, chunk_id) 排」——
         -- 而不是把确定性丢掉。确定性不能拿性能换，因为它是可测性的前提。
         ORDER BY c.vec <=> %(q)s::vector, c.chunk_id
         LIMIT %(limit)s
        """,
        {"q": _vec_literal(query_vec), "limit": limit},
    )
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def encode_query(embedder: Embedder, question: str) -> list[float]:
    """查询侧的编码。单独一个函数是为了让「查询和文档必须用同一个编码器」
    这件事有一个**唯一**的落点 —— 两边各写一次 `embedder.encode_one()`
    的结果是：某天有人给查询加了 "query: " 前缀（有些模型要求），
    而文档没加。模型不会报错，它只是让召回悄悄变差。"""
    return embedder.encode_one(question or "")


def main() -> int:  # pragma: no cover - 手工排查用
    import argparse

    from serve import lexical_index as lx

    ap = argparse.ArgumentParser(description="向量索引：看状态 / 手工查一次")
    ap.add_argument("q", nargs="?", help="查询文本；不给就只看状态")
    ap.add_argument("--k", type=int, default=5)
    args = ap.parse_args()

    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT index_release_id, chunk_count, embedding_model FROM idx.index_release "
            "WHERE state = 'ready'"
        ).fetchone()
        print("ready 批次：", row or "（无）")

        if args.q:
            from serve.embedding import get_embedder

            emb = get_embedder()
            hits = search(conn, encode_query(emb, args.q), args.k)
            for h in hits:
                print(f"  {h['score']:.4f}  {h['chunk_id'][:24]}  {h['text'][:50]}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


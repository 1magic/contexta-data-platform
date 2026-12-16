"""DoD：向量索引（计划 B4 的第二张表 / B6 的向量那一半）。

B4 要求「两张索引表」，`0007` 只建了词法那张。这张表补上之后，
最容易被糊弄过去的地方全在**「索引建出来了」和「索引真的在工作」之间**：

  ① 形状要真对 —— 维度必须是 1024（不是「有个 vector 列就行」）、
     HNSW 的方法名和 m / ef_construction 必须是计划定的值。
     写错这两个参数不会报错，只会让召回率悄悄掉，而召回率没人日常监控。
  ② 两路必须对齐 —— 词法 194 行、向量 194 行，但指向 193 个 chunk 也能通过行数检查。
     所以查的是**对称差**：两边的 chunk_id 集合必须一模一样。
  ③ **同进程确定性** —— 同一段文本编码两次，向量等价（余弦 ≥ `VEC_COS_FLOOR`）。
  ④ **跨进程确定性** —— 两个不同 `PYTHONHASHSEED` 的进程编码同一段文本，
     向量必须等价。这条是本文件里最值钱的一条：
     用 Python 内置 `hash()` 实现特征哈希时，① 全绿、③ 全绿、跑两次构建也看不出问题，
     只有这一条会红。而它的后果是「同一份语料重建出两批不同的向量」，
     表现为 B14「重建后结果不一致」偶尔红、偶尔绿，查起来像见了鬼。
     ⚠️ **2026-12-08 起判据是「余弦 ≥ 0.9999」而不是「逐字节相同」。**
     云编码器（bge-m3-siliconflow）的逐字节不可复现是结构性的：服务端多副本
     混合精度，实测 20 次编码出 8 个版本、200 条编两遍 69.5% 的 md5 不同，
     但两两余弦最小 0.9999323 且 top-10 检索结果完全重合。
     留着逐字节断言 = 留一条永远红、永远不会被修的断言。详见 `VEC_COS_FLOOR`。
  ⑤ **判别力** —— 相近文本的余弦必须高于无关文本，且间隔 ≥ 0.15。
     同时要**承认它的弱项**：同码不同写法（E-1042 / E1042）的相似度，
     必须高于不同码（E-1042 / E-1043），说明标识符上向量分不太开 ——
     正好印证计划 §4.5「向量对标识符是弱项，所以词法不是补充，是另一半」。
     注意「无关文本相似度接近 0」这条**已经删除**：真语义模型给任何两段中文
     都有非零基础相关度（实测 0.4059），那不是缺陷，是分数的含义变了。
  ⑥ 检索可用且有序 —— 分数落在 [-1, 1]、降序、top-1 确实和查询相关。
  ⑦ **可重建**（B14 的一半）—— 强制重建后批次号不变，且同一条 chunk 的向量
     等价。批次号变了说明哈希里混进了时间戳/uuid；向量掉到 0.9 以下说明编码器换了。
  ⑧ **换模型 = 新批次**（计划 §4.5 的硬要求）—— 用另一个编码器建批，
     批次号必须不同，旧批次必须变成 superseded。否则「换了模型」这句话在库里没有痕迹，
     而服务会继续用旧向量、却显示新模型名。
  ⑨ **容量基线**（B4 明确要求的交付物）—— 灌 1 万条，打印插入耗时与查询耗时，
     并用 EXPLAIN 确认**这个规模下 HNSW 真的被规划器选中**。
     这一条同时诚实地回答一个当前规模回答不了的问题：194 行时规划器根本不走 HNSW
     （成本估算让它选了 btree + 排序），所以「HNSW 好用」在这个语料上无法被证明 ——
     只能用 1 万条的基准表来证明「它在这个维度与规模下是可用的」。
  ⑩ 权限边界 —— `contexta_model` 对两张 idx 表零授权（新增 idx 表最容易手滑 GRANT）。

退出码：
  0  全过
  3  环境没起来（PG / Trino / 索引没建）
  4  有条目没通过
  5  链路执行失败（造数 / 清理报错）
"""

from __future__ import annotations

import hashlib
import json
import os
import struct
import subprocess
import sys
import time

PLATFORM = __import__("pathlib").Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

# **这两个脚本的 embedding 必须 live，不能走夹具。**
# 本脚本 ⑤ 测「同一段文本编两次，余弦 ≥ 0.9999」。
# 走夹具的话两次读到同一个文件，余弦恒等于 1.0 —— 断言必然过，
# 但它什么都没验证，只是把恒真式写成了绿灯。
# 生成侧仍然 mock（这些脚本不验答案）。
from _env import harden  # noqa: E402

harden(embedding="live")

from serve import lexical_index as lx  # noqa: E402
from serve import vector_index as vx  # noqa: E402
import serve.embedding as emb_module  # noqa: E402
from serve.embedding import EMBEDDING_DIM, HashEmbedder, get_embedder  # noqa: E402

BENCH_ROWS = 10_000

# 「这一组跑没跑」必须和「跑过了没红」分开记。
# ⑨ 灌 1 万条 + 建 HNSW 是整个 DoD 里最贵的一步（占了本项的大半时间），
# 而它要的号**不会因为代码改动而变** —— 日常改代码时跳过它没有任何信息损失，
# 夜间全量再跑一次拿基线。但跳过**绝不能被读成通过**：结尾小计里要单列。
SLOW = bool(os.environ.get("SLOW"))

results: list[tuple[str, bool, str]] = []
skipped: list[str] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def vec_digest(vec: list[float]) -> str:
    """向量的**逐字节**指纹。

    用 struct 打包成 float64 再做哈希，而不是 `repr(vec)`：
    repr 会受浮点格式化精度影响，而 `0.1` 和 `0.10000000000000001`
    在数学上同一个数，repr 出来也可能是同一个串 —— 那样这个断言就测不出细微差异。
    打包成字节是唯一没有解释空间的比较方式。
    16 位够用了：这一列全部是 [-1,1] 之间的归一化值。

    ⚠️ **2026-12-08 起它不再用于断言，只留作诊断。** 云编码器（bge-m3-siliconflow）
    的逐字节不可复现是结构性的（服务端多副本混合精度，实测 69.5% 的条目两次
    编码 md5 不同），所以「确定性」的判据统一改成余弦 ≥ `VEC_COS_FLOOR`。
    保留这个函数是因为排查时还想看一眼「到底是不是同一个字节串」——
    但它不该再决定 PASS/FAIL。
    """
    return hashlib.sha256(b"".join(struct.pack("<d", v) for v in vec)).hexdigest()[:16]


# 向量「等价」的阈值。和 `verify/m17_rebuild_index.py` 的 `VEC_COS_FLOOR` 同一个数、
# 同一个理由：云编码器的抖动在 1e-5 量级（实测最差 1-cos = 6.8e-05），
# 而「换了个模型 / 后端 / 维度」会掉到 0.9 以下。0.9999 正好把两者分开。
#
# 这条替换掉了原来三处「逐字节相同」的断言。**不是放宽，是换成能抓问题的判据**：
# 逐字节那条在云 API 上永远红，永远红的断言等于没有断言。
VEC_COS_FLOOR = 0.9999


def parse_vec(text: str) -> list[float]:
    """pgvector 的 `[0.1,0.2,...]` → float 列表。"""
    return [float(x) for x in text.strip().strip("[]").split(",")]


def cosine(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b))


def pg() -> "object":
    return lx.pg_conn()


def _real_chunk_count(conn) -> int:
    row = conn.execute(
        "SELECT chunk_count FROM idx.index_release WHERE state = 'ready'"
    ).fetchone()
    return int(row[0]) if row else 0


# ---------------------------------------------------------------- ① 形状


def group_shape() -> bool:
    print("\n① 表与索引的形状（维度 / HNSW 参数，写错了不报错只是变慢变差）")
    with pg() as conn:
        exists = conn.execute(
            "SELECT to_regclass('idx.chunk_embedding') IS NOT NULL"
        ).fetchone()[0]
        if not check("idx.chunk_embedding 存在", exists):
            return False

        dim = conn.execute(
            "SELECT atttypmod FROM pg_attribute "
            "WHERE attrelid = 'idx.chunk_embedding'::regclass AND attname = 'vec'"
        ).fetchone()[0]
        check(
            f"vec 维度 = {EMBEDDING_DIM}（实际 {dim}）",
            dim == EMBEDDING_DIM,
            "" if dim == EMBEDDING_DIM else "维度与 embedding.EMBEDDING_DIM 不一致，插入会失败",
        )

        am, valid = conn.execute(
            "SELECT am.amname, i.indisvalid FROM pg_index i "
            "JOIN pg_class c ON c.oid = i.indexrelid "
            "JOIN pg_am am ON am.oid = c.relam "
            "WHERE c.relname = 'chunk_embedding_hnsw'"
        ).fetchone()
        check("索引用的是 hnsw 而不是 btree/ivfflat", am == "hnsw", f"实际 {am}")
        check("索引有效（不是 INVALID，建索引中途失败会留下这种）", bool(valid))

        opts = conn.execute(
            "SELECT reloptions FROM pg_class WHERE relname = 'chunk_embedding_hnsw'"
        ).fetchone()[0] or []
        want = {"m=16", "ef_construction=64"}
        got = set(opts)
        check(
            "HNSW 参数 m=16 / ef_construction=64（计划 §4.5 定的值）",
            want.issubset(got),
            f"实际 {sorted(got)}",
        )
    return True


# ---------------------------------------------------------------- ② 两路对齐


def group_pairing() -> bool:
    print("\n② 两路对齐（行数相同不代表指向同一批块，查的是对称差）")
    with pg() as conn:
        rid = lx.current_ready(conn) if hasattr(lx, "current_ready") else conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()
        rid = rid[0] if isinstance(rid, tuple) else rid
        if not check("存在 ready 批次", bool(rid), "先跑 make index"):
            return False

        lex_n, vec_n = conn.execute(
            "SELECT (SELECT count(*) FROM idx.chunk_lexical   WHERE index_release_id = %s),"
            "       (SELECT count(*) FROM idx.chunk_embedding WHERE index_release_id = %s)",
            (rid, rid),
        ).fetchone()
        check(f"两路行数相同（词法 {lex_n} / 向量 {vec_n}）", lex_n == vec_n and lex_n > 0)

        diff = conn.execute(
            """
            SELECT count(*) FROM (
                (SELECT chunk_id FROM idx.chunk_lexical   WHERE index_release_id = %(r)s
                 EXCEPT
                 SELECT chunk_id FROM idx.chunk_embedding WHERE index_release_id = %(r)s)
                UNION ALL
                (SELECT chunk_id FROM idx.chunk_embedding WHERE index_release_id = %(r)s
                 EXCEPT
                 SELECT chunk_id FROM idx.chunk_lexical   WHERE index_release_id = %(r)s)
            ) t
            """,
            {"r": rid},
        ).fetchone()[0]
        check(
            "两路指向完全相同的 chunk 集合（对称差为空）",
            diff == 0,
            "" if diff == 0 else f"{diff} 个块只在其中一侧 —— 融合时会各说各话",
        )

        # 批次上记的模型名要和行上记的对得上。对不上说明「有人手工 UPDATE 过」
        # 或者「build 中途换过模型」，两种都是 B14 里最难查的成因。
        row_model, rel_model = conn.execute(
            "SELECT (SELECT DISTINCT embedding_model FROM idx.chunk_embedding "
            "         WHERE index_release_id = %s),"
            "       (SELECT embedding_model FROM idx.index_release WHERE index_release_id = %s)",
            (rid, rid),
        ).fetchone()
        check(
            "行上的模型名唯一，且与批次记录一致",
            row_model is not None and row_model == rel_model,
            f"行 {row_model!r} / 批次 {rel_model!r}",
        )
    return True


# ---------------------------------------------------------------- ③④ 确定性


def group_determinism() -> None:
    print("\n③ 同进程确定性（容易过，但测不出真正的问题）")
    emb = get_embedder()
    text = "重启网关的步骤：先摘流量，再重启进程，最后回放积压消息"
    a, b = emb.encode_one(text), emb.encode_one(text)
    # 判据从「逐字节」改成「余弦」。理由见 `VEC_COS_FLOOR`：
    # 云编码器的抖动是结构性的，逐字节断言在它上面永远红。
    c_same = cosine(a, b)
    check(
        f"同一段文本编码两次，向量等价（余弦 ≥ {VEC_COS_FLOOR}）",
        c_same >= VEC_COS_FLOOR,
        f"余弦 {c_same:.8f}",
    )
    norm = sum(v * v for v in a) ** 0.5
    check(
        "向量已 L2 归一化（模长 ≈ 1）",
        # 1e-9 是 mock 时代的容差 —— 它自己算的 double，误差在 1e-16。
        # 云 API 返回的是 float32 转出来的，实测差 8.7e-9，1e-9 会误判成「没归一化」。
        abs(norm - 1.0) < 1e-6,
        f"模长 {norm:.12f}",
    )
    empty = emb.encode_one("")
    check(
        "空文本得到非零向量（零向量会让余弦的分母为零 → NaN 排在最前）",
        any(v != 0 for v in empty),
    )

    print("\n④ 跨进程确定性（换进程后向量必须等价 —— 抓「进程级状态影响了结果」）")
    # 子进程输出**向量本身**而不是它的哈希：哈希只能回答「一样/不一样」，
    # 而这里需要知道「差多少」——云 API 的抖动让「不一样」成为常态，
    # 唯一有意义的问题是「差得离不离谱」。
    snippet = (
        "import sys, json;"
        f"sys.path.insert(0, {str(PLATFORM)!r});"
        "from serve.embedding import get_embedder;"
        f"print(json.dumps(get_embedder().encode_one({text!r})))"
    )
    vecs: dict[str, list[float] | None] = {}
    errs: dict[str, str] = {}
    for seed in ("0", "12345"):
        env = dict(os.environ, PYTHONHASHSEED=seed)
        out = subprocess.run(
            [sys.executable, "-c", snippet], capture_output=True, text=True, env=env, check=False
        )
        try:
            vecs[seed] = json.loads((out.stdout or "").strip())
        except Exception:  # noqa: BLE001
            vecs[seed] = None
            errs[seed] = (out.stderr or "")[-200:]

    ok_both = all(v is not None for v in vecs.values())
    c_cross = cosine(vecs["0"], vecs["12345"]) if ok_both else 0.0
    check(
        f"两个 PYTHONHASHSEED 下向量等价（余弦 ≥ {VEC_COS_FLOOR}）",
        ok_both and c_cross >= VEC_COS_FLOOR,
        f"余弦 {c_cross:.8f}" if ok_both else f"子进程失败：{errs}",
    )
    c_parent = cosine(vecs["0"], a) if ok_both else 0.0
    check(
        f"子进程算出的向量与父进程等价（余弦 ≥ {VEC_COS_FLOOR}）",
        ok_both and c_parent >= VEC_COS_FLOOR,
        f"余弦 {c_parent:.8f}",
    )


# ---------------------------------------------------------------- ⑤ 判别力


def group_discrimination() -> None:
    print("\n⑤ 判别力（它必须能分对错，也必须承认自己的弱项）")
    emb = get_embedder()
    base = "重启网关的步骤：先摘流量，再重启进程"
    near = "重启网关的步骤：先摘流量再重启进程，最后回放积压"
    far = "合同约定的付款周期是 30 天"

    d_near = cosine(emb.encode_one(base), emb.encode_one(near))
    d_far = cosine(emb.encode_one(base), emb.encode_one(far))
    check(
        f"相近文本 > 无关文本（{d_near:.4f} > {d_far:.4f}）",
        d_near > d_far + 0.2,
        "" if d_near > d_far + 0.2 else "差距太小，说明编码器没把语义重叠变成信号",
    )
    # ── 「无关文本接近 0」是 mock 时代的假设，真模型下不成立也不该成立 ──
    # 实测（bge-m3）：「重启网关…」vs「合同约定的付款周期是 30 天」= **0.4059**。
    # 这不是缺陷：语义模型给任何两段中文都有一个非零的基础相关度，
    # 0 附近只对完全无关的符号串才出现。判据改成它真正该保证的东西 ——
    # **相关与无关之间要有足够宽的间隔**，因为检索排序用的是相对位置，不是绝对值。
    check(
        "相关与无关之间有明显间隔（≥ 0.15）",
        d_near - d_far >= 0.15,
        f"相关 {d_near:.4f} / 无关 {d_far:.4f} / 间隔 {d_near - d_far:.4f}",
    )

    same_code = cosine(
        emb.encode_one("错误 E-1042 表示鉴权失败"),
        emb.encode_one("错误 E1042 表示鉴权失败"),
    )
    diff_code = cosine(
        emb.encode_one("错误 E-1042 表示鉴权失败"),
        emb.encode_one("错误 E-1043 表示限流"),
    )
    check(
        f"同码不同写法 > 不同码（{same_code:.4f} > {diff_code:.4f}）",
        same_code > diff_code,
    )
    # 这一条是「承认弱项」而不是「炫耀能力」：不同错误码之间 0.4+ 的相似度，
    # 意味着**光靠向量分不开 E-1042 和 E-1043**。计划 §4.5 说的就是这个。
    check(
        f"但不同码之间仍显著相似（{diff_code:.4f} > 0.3）—— 向量对标识符是弱项，词法不是补充是另一半",
        diff_code > 0.3,
        "若这条失败，说明语料里标识符太稀疏，反而该质疑测试素材而不是实现",
    )


# ---------------------------------------------------------------- ⑥ 检索


def group_search() -> bool:
    print("\n⑥ 向量检索可用且有序")
    emb = get_embedder()
    with pg() as conn:
        hits = vx.search(conn, vx.encode_query(emb, "重启网关"), 5)
        if not check("向量路检索返回结果", len(hits) > 0, f"{len(hits)} 条"):
            return False

        scores = [h["score"] for h in hits]
        check("分数降序（ORDER BY 生效）", scores == sorted(scores, reverse=True), str(scores[:3]))
        check("分数落在 [-1, 1]（1 - 余弦距离，不是距离本身）", all(-1.001 <= s <= 1.001 for s in scores))
        # ── 从「top-5 里有相关」收回到「top-1 相关」（2026-12-08，换真嵌入当天）──
        #
        # 当初放宽的实测依据（348 块，mock-hash-v1）：
        #     "重启网关"  → 0.200 "## 租户删除" / 0.175 "# API 网关重启…" / 0.169 "## 网关层配额"
        #     假查询噪声上界 → 0.182
        # 也就是**正解 0.175 低于噪声上界 0.182**，top-1 在那套编码器下没有判别力。
        # 原因不是 bug：特征哈希按 n-gram 落桶，6 个字的标题块特征极稀疏，
        # 随便撞上两三个共享桶就能拿到高余弦（短块虚高）。
        #
        # 换成 bge-m3-siliconflow 之后同一句查询的 top-1 是
        #     0.8031 "# API 网关重启标准操作步骤"
        # 前 5 条全部相关，噪声上界降到 0.5415 之下（见 `fusion.DEFAULT_CUTOFFS`）。
        # **判别力回来了，判据就该收回来** —— 否则这条断言永远比系统能承诺的弱一档，
        # 弱到「检索排序坏了」它也不会红。
        top = hits[0]
        if isinstance(emb, HashEmbedder):
            # mock-hash-v1 只是字面 n-gram 落桶，上面注释的实测已经说明它没有 top-1 判别力；
            # 本地/CI 未配置真嵌入时恢复原来的 top-5 判据，配置了真嵌入则走下面的严格 top-1。
            check(
                "top-5 中有与查询相关的结果（mock-hash-v1 无 top-1 判别力）",
                any(any(k in h["text"] for k in ("重启", "网关")) for h in hits),
                str([h["text"][:20].strip() for h in hits]),
            )
        else:
            check(
                "top-1 与查询相关（含『重启』或『网关』）",
                any(k in top["text"] for k in ("重启", "网关")),
                f"{round(top['score'], 3)} {top['text'][:30].strip()}",
            )

        # 返回的行必须带齐引用所需的定位信息 —— 融合之后要立刻拼引用，
        # 少一列就得回词法表 join，而 join 那一下碰上批次切换就会挂错账。
        need = {
            "index_release_id", "chunk_id", "asset_id", "object_uri",
            "anchor_id", "chunk_no", "char_start", "char_end", "text", "score",
        }
        missing = need - set(hits[0])
        check("返回结构与词法路逐列一致（融合层不需要按来源分支）", not missing, f"缺 {sorted(missing)}")

        rids = {h["index_release_id"] for h in hits}
        cur = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()[0]
        check("返回的行全部属于当前 ready 批次", rids == {cur}, f"{rids}")
    return True


# ---------------------------------------------------------------- ⑦ 可重建


def group_rebuild() -> bool:
    print("\n⑦ 可重建（B14：清空重灌后结果必须一致）")
    with pg() as conn:
        before = conn.execute(
            """
            SELECT index_release_id, chunk_id, vec::text
              FROM idx.chunk_embedding
             WHERE index_release_id = (SELECT index_release_id FROM idx.index_release WHERE state='ready')
             ORDER BY chunk_id LIMIT 1
            """
        ).fetchone()
    if not check("能取到当前批次的一条向量作为基准", before is not None):
        return False
    rid_before, chunk_before, vec_before = before

    rebuilt = lx.build(force=True)
    if not check("强制重建成功", rebuilt.state == "built", rebuilt.summary()):
        return False
    check(
        "批次号不变（含时间戳/uuid 的话这里必红）",
        rebuilt.release_id == rid_before,
        f"{rebuilt.release_id} vs {rid_before}",
    )

    with pg() as conn:
        after = conn.execute(
            "SELECT vec::text FROM idx.chunk_embedding "
            "WHERE index_release_id = %s AND chunk_id = %s",
            (rebuilt.release_id, chunk_before),
        ).fetchone()
    c_rebuild = (
        cosine(parse_vec(vec_before), parse_vec(after[0])) if after is not None else 0.0
    )
    check(
        f"同一条 chunk 重建后向量等价（余弦 ≥ {VEC_COS_FLOOR}）",
        after is not None and c_rebuild >= VEC_COS_FLOOR,
        f"余弦 {c_rebuild:.8f}" if after is not None else "重建后该 chunk 不存在",
    )
    return True


# ---------------------------------------------------------------- ⑧ 换模型 = 新批次


class ProbeEmbedder(HashEmbedder):
    """只用于本 DoD 的第二个编码器：名字不同、算法相同。

    为什么需要它：要验证「换模型 → 新批次号」，就必须有两个模型名；
    而引入真模型要联网、要烧额度。名字不同是这件事的**全部充分条件** ——
    批次号哈希的是名字，不是向量内容。算法相同反而更干净：
    如果两批的批次号相同，那一定是名字没进哈希，而不是「模型碰巧算出一样的向量」。
    """

    name = "mock-hash-probe-v1"


def group_model_switch() -> None:
    print("\n⑧ 换模型 = 新批次（计划 §4.5：换 embedding 是一次完整发布，不能新旧混用）")
    normal = get_embedder()
    with pg() as conn:
        rid_normal = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()[0]

    probe = ProbeEmbedder()
    switched = lx.build(embedder=probe)
    try:
        check("换成另一个编码器后构建成功", switched.state in ("built", "skipped"), switched.summary())
        check(
            "批次号变了（模型名进了哈希）",
            switched.release_id != rid_normal,
            f"{switched.release_id} vs {rid_normal}",
        )
        with pg() as conn:
            ready = conn.execute(
                "SELECT index_release_id, embedding_model FROM idx.index_release WHERE state='ready'"
            ).fetchone()
            old_state = conn.execute(
                "SELECT state FROM idx.index_release WHERE index_release_id = %s", (rid_normal,)
            ).fetchone()
            check(
                "当前 ready 就是新模型那一批，且记的模型名正确",
                ready == (switched.release_id, probe.name),
                str(ready),
            )
            check(
                "旧批次变成 superseded（不是被删掉 —— 回滚要用）",
                old_state is not None and old_state[0] == "superseded",
                str(old_state),
            )
            still = conn.execute(
                "SELECT count(*) FROM idx.chunk_lexical WHERE index_release_id = %s", (rid_normal,)
            ).fetchone()[0]
            check("旧批次的词法行还在（回滚时数据不需要重建）", still > 0, f"{still} 行")
    finally:
        # 无论上面哪一条红了，都要把服务恢复到正常模型那一批 ——
        # 一个 DoD 把环境改成 probe 批次就走人，下一次 make verify 会以为是数据坏了。
        back = lx.build(force=True, embedder=normal)
        print(f"        （已恢复：{back.summary()}）")

    # ── ⑧-b 换模型这件事，**在生产链路里也生效吗** ────────────────────────
    #
    # 上面那几条证明的是「给了另一个 embedder，批次号会变」—— 那验的是算法，
    # 不是接线。真正的问法是：**容器里的 `build_index` 拿得到这个模型名吗。**
    #
    # 实测 2026-12-08：`docker-compose.yml` 的 `dagster-daemon.environment` 里
    # 没有 `CONTEXTA_EMBEDDING_MODEL`，`.env.example` 里也没有这个键。
    # 于是换模型那天会发生：宿主机 `make index` 建真模型批次，容器里定时 run
    # 建 mock 批次（批次号不同，因为模型名进了哈希），**mock 批次把 ready 指针顶回去**。
    # 服务继续按字面相似答，`embedding_model` 列上写着 mock-hash-v1，全程不报错。
    # 这和坑 87（告警地址配了但没透传）是同一个模子：配置在了，路没通。
    print("\n⑧-b 换模型的接线（不是算法，是「容器里读不读得到这个变量」）")
    try:
        import yaml

        compose = yaml.safe_load(
            (PLATFORM / "infra" / "docker-compose.yml").read_text(encoding="utf-8")
        )
        env = ((compose.get("services") or {}).get("dagster-daemon") or {}).get("environment") or {}
        if isinstance(env, list):  # compose 两种写法都合法，别只认一种
            env = dict(x.split("=", 1) for x in env if "=" in x)
        check(
            "daemon 容器透传了 CONTEXTA_EMBEDDING_MODEL（build_index 在容器里跑）",
            "CONTEXTA_EMBEDDING_MODEL" in env,
            f"daemon 的 environment 里有 {sorted(env)[:8]}…",
        )
        check(
            "默认留空（= 走 DEFAULT_MODEL，加了这一行不改变现有行为）",
            not str(env.get("CONTEXTA_EMBEDDING_MODEL", "")).strip()
            or "${" in str(env.get("CONTEXTA_EMBEDDING_MODEL", "")),
            str(env.get("CONTEXTA_EMBEDDING_MODEL")),
        )
        example = (PLATFORM / "infra" / ".env.example").read_text(encoding="utf-8")
        check(
            ".env.example 里有这个键（「不知道要配」比「配错了」更难发现）",
            "CONTEXTA_EMBEDDING_MODEL" in example,
        )
    except Exception as e:  # noqa: BLE001
        check("能读到 docker-compose.yml 并解析 daemon 的 environment", False,
              f"{type(e).__name__}: {e}")

    # Protocol 是给「实现一个适配器」的人看的，漏一个方法就是让他在查询侧炸。
    # `encode_one` 第一版不在 Protocol 里，但 `vector_index.encode_query()` 一直在调它。
    proto = getattr(emb_module, "Embedder", None)
    check(
        "Embedder 契约声明了 encode_one（查询侧一直在调它，漏了就是 AttributeError）",
        proto is not None and hasattr(proto, "encode_one"),
        f"Embedder 的成员：{sorted(n for n in dir(proto) if not n.startswith('_'))[:8]}",
    )


# ---------------------------------------------------------------- ⑨ 容量基线


def group_capacity() -> None:
    """B4 的交付物：「灌 1 万条打印耗时——这个数字就是后面容量估算的基线」。

    用临时表而不是往真表里塞：真表塞了 1 万条假向量之后，「两路对齐」那一组
    会因为词法侧只有 194 行而变红 —— 于是 DoD 自己把自己的前提弄坏了。
    临时表测完就 DROP，它测的是**索引本身的性能**，不是数据。

    这一组也顺带回答一个当前规模回答不了的问题：194 行时规划器根本不走 HNSW
    （成本估算选了 btree + 排序）。所以「HNSW 好不好用」在这个语料上无法证明，
    只能证明「它在这个维度、这个规模下会被选中且跑得动」。
    """
    print(f"\n⑨ 容量基线（灌 {BENCH_ROWS} 条 —— B4 要求的数字，同时证明这个规模下 HNSW 会被选中）")
    table = "idx._bench_vec"
    with pg() as conn:
        try:
            conn.execute(f"DROP TABLE IF EXISTS {table}")
            conn.execute(
                f"CREATE UNLOGGED TABLE {table} ("
                "  id integer PRIMARY KEY,"
                f"  vec vector({EMBEDDING_DIM}) NOT NULL)"
            )

            # 造确定性数据（不用 random：随机种子变了，每次基线数字就不可比）。
            # 用带符号的稀疏向量，形状接近真实 embedding（大部分维度接近零）。
            def bench_vec(i: int) -> str:
                d = hashlib.blake2b(str(i).encode(), digest_size=64).digest()
                vals = [0.0] * EMBEDDING_DIM
                for j in range(0, 64, 2):
                    idx = int.from_bytes(d[j : j + 2], "big") % EMBEDDING_DIM
                    vals[idx] = 1.0 if d[j] & 1 else -1.0
                norm = sum(v * v for v in vals) ** 0.5 or 1.0
                return "[" + ",".join(f"{v / norm:.5f}" for v in vals) + "]"

            t0 = time.perf_counter()
            with conn.cursor() as cur, cur.copy(
                f"COPY {table} (id, vec) FROM STDIN"
            ) as copy:
                for i in range(BENCH_ROWS):
                    copy.write_row((i, bench_vec(i)))
            insert_ms = (time.perf_counter() - t0) * 1000

            bench_index = table.replace(".", "_") + "_hnsw"
            t0 = time.perf_counter()
            conn.execute(
                f"CREATE INDEX {bench_index} ON {table} "
                "USING hnsw (vec vector_cosine_ops) WITH (m = 16, ef_construction = 64)"
            )
            index_ms = (time.perf_counter() - t0) * 1000

            check(
                f"灌 {BENCH_ROWS} 条耗时 {insert_ms:.0f} ms（约 {insert_ms / BENCH_ROWS:.3f} ms/条）",
                insert_ms < 120_000,
                "这个数字是后续容量估算的基线（B4）",
            )
            check(
                f"建 HNSW 索引耗时 {index_ms:.0f} ms（{index_ms / 1000:.1f} s）",
                index_ms < 300_000,
                "m=16/ef_construction=64，1024 维",
            )

            conn.execute("ANALYZE " + table)
            probe = bench_vec(0)
            conn.execute("SET LOCAL hnsw.ef_search = 40")
            t0 = time.perf_counter()
            plan = conn.execute(
                f"EXPLAIN ANALYZE SELECT id FROM {table} ORDER BY vec <=> %s::vector LIMIT 20",
                (probe,),
            ).fetchall()
            query_ms = (time.perf_counter() - t0) * 1000
            plan_text = "\n".join(str(p[0]) for p in plan)

            check(
                f"近邻查询耗时 {query_ms:.1f} ms（含 EXPLAIN 开销，只看数量级）",
                query_ms < 5_000,
            )
            # 只认序扫之外的**索引扫描**。写成「计划里含某个表名」是自欺：
            # 表名出现在 Seq Scan 那一行里，断言照样绿，而它证明的恰恰是反的。
            used_hnsw = f"Index Scan using {bench_index}" in plan_text
            check(
                f"{BENCH_ROWS} 条规模下规划器确实走 HNSW 索引",
                used_hnsw,
                (plan_text.splitlines()[1] if len(plan_text.splitlines()) > 1 else plan_text)[:110],
            )

            # ── 当前真实语料的规模，规划器不走 HNSW。这不是缺陷，写下来是为了 ──
            # 让下一个人不用重新发现一次：194 行时顺序扫 + 排序比索引还快，
            # PG 的成本估算选序扫是**对的**。所以「HNSW 好不好用」在现有语料上无法证明，
            # 上面那组基准才是它可用的证据。
            real_plan = conn.execute(
                "EXPLAIN SELECT chunk_id FROM idx.chunk_embedding "
                "WHERE index_release_id = (SELECT index_release_id FROM idx.index_release "
                "                          WHERE state = 'ready') "
                "ORDER BY vec <=> %s::vector LIMIT 5",
                (probe,),
            ).fetchall()
            real_text = "\n".join(str(r[0]) for r in real_plan)
            real_uses_hnsw = "Index Scan using chunk_embedding_hnsw" in real_text
            print(
                f"        事实：当前真实语料（{_real_chunk_count(conn)} 行）"
                f"规划器{'走' if real_uses_hnsw else '不走'} HNSW"
                f" —— {'规模已增长到需要它' if real_uses_hnsw else '194 行的规模下顺序扫更快，这是对的'}"
            )
        finally:
            conn.execute(f"DROP TABLE IF EXISTS {table}")
            conn.commit()


# ---------------------------------------------------------------- ⑩ 权限


def group_permissions() -> None:
    print("\n⑩ 权限边界（新增 idx 表最容易手滑 GRANT）")
    with pg() as conn:
        for tbl in ("idx.chunk_embedding", "idx.chunk_lexical"):
            row = conn.execute(
                "SELECT has_table_privilege('contexta_model', %s, 'SELECT'),"
                "       has_table_privilege('contexta_model', %s, 'INSERT')",
                (tbl, tbl),
            ).fetchone()
            check(
                f"contexta_model 对 {tbl} 无读写权限",
                row == (False, False),
                f"SELECT={row[0]} INSERT={row[1]}",
            )


def main() -> int:
    print("=" * 78)
    print("DoD · 向量索引（B4 第二张表 / B6 向量路）")
    print("=" * 78)

    try:
        with pg() as conn:
            conn.execute("SELECT 1")
    except Exception as e:  # noqa: BLE001
        print(f"\n[环境] PG 连不上：{type(e).__name__}: {e}")
        return 3

    if not group_shape():
        print("\n[环境] 表/批次没准备好，后面的组没有意义")
        return 3

    ok_pair = group_pairing()
    group_determinism()
    group_discrimination()
    ok_search = group_search()
    group_rebuild()
    group_model_switch()
    if SLOW:
        group_capacity()
    else:
        # 跳过时说清楚「跳的是什么、怎么补回来」，而不是让这一组凭空消失 ——
        # 小计里也不会变，靠结尾那行「跳过 N 组」交代。
        print(f"\n⑨ 容量基线 —— **跳过**（灌 {BENCH_ROWS} 条要建 HNSW，是这个 DoD 最贵的一步；"
              f"要跑就 SLOW=1 make verify-vector）")
        skipped.append(f"⑨ 容量基线（{BENCH_ROWS} 条基准，SLOW=1 才跑）")
    group_permissions()

    total = len(results)
    passed = sum(1 for _, ok, _ in results if ok)
    print("\n" + "=" * 78)
    print(f"{passed}/{total} 通过" + (f"（另有 {len(skipped)} 组**未跑**，不是通过）" if skipped else ""))
    for s in skipped:
        print(f"  未跑：{s}")
    if passed != total:
        print("\n未通过：")
        for label, ok, detail in results:
            if not ok:
                print(f"  ✗ {label}")
                if detail:
                    print(f"    {detail}")
        return 4
    if not (ok_pair and ok_search):
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

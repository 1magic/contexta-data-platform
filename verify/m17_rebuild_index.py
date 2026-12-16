"""DoD：索引可重建性（计划 B14）—— 清空重灌之后，检索结果必须逐条一致。

计划的原文是「清空 `idx.*` 后重灌，检索结果与删前逐条一致」，并且加了一句判断：

    B14 不过，说明架构漏了，不是脚本写得不好。
    「清空索引再重灌，结果不一致」只有三种可能：
      ① 有 embedding 直接写进 PG、没进 silver（数据真相漏了一块）；
      ② 有人手工改过 `idx.*`；
      ③ 重灌时用了不同的 embedder 版本。
    三种都是架构泄漏，必须当场清掉 —— 带着它进 P3，你的「回滚」其实回滚不了，
    因为你根本重建不出当时的索引。

这段话是这套索引设计（「索引是可再生的从属物」）能不能成立的总验收。
所以这里做的不是「跑一次 build 看行数对不对」，而是**真的把三张表清空**：

  ① **清空后必须查不到任何东西** —— 这条先跑。如果 TRUNCATE 之后还能搜到内容，
     说明索引数据存在于别处（有人往 PG 里塞了不经过 build 的行、或者服务缓存了结果）。
     这才是「数据真相漏了一块」最直接的证据，而平时的检查永远发现不了。
  ② 重灌后**批次号必须与清空前完全相同**。批次号 = hash(数据版本 : 语料指纹 : 编码器名)，
     它不变量说明「索引的标识只由数据决定」，没有时间戳、uuid 或任何外部状态混进去。
  ③ 重灌后**检索结果逐条同序**（不只是条数相同）。
  ④ 重灌后**向量等价**（逐条余弦 ≥ `VEC_COS_FLOOR`，抽样 20 条）。
     这一条抓住的是「用了不同的 embedder 版本」—— 批次号不含模型版本时它会红。
     它**不**要求逐字节相同：云编码器做不到（服务端多副本混合精度，实测
     69.5% 的条目两次编码 md5 不同），而那种抖动不影响检索。
     判据的取舍见 `VEC_COS_FLOOR` 的注释。

关于「清空」的边界：TRUNCATE 的是**全部批次**，不只是当前 ready 那一批。
只清当前批次的测法证明不了「从零可重建」—— 旧批次里可能藏着只有它才有的东西。
这个测试的语义就是「假设一台新机器」，而一台新机器上确实什么历史都没有。

── 但「假设一台新机器」不等于「把这一台砸了」（2026-12-08 重写）──

清空的不只是「旧批次」—— 指针当前指着的那一批、以及所有 superseded 批次
（**回滚的退路**）也一起没了，而且**不可重建**：批次号 = hash(数据版本 : 语料指纹 :
编码器)，其中「数据版本」是 Nessie main，数据往前走了，旧批次就回不来。

第一版的处理是「清完再续接」（`restore_release()`）—— 它只修指针，修不了退路。
于是每跑一次全量回归，上一次发布的**上一版**就永久消失，而那正是发布出问题时
唯一能回去的地方。库里还会多出成排的「manifest 指向的批次不在库里」墓碑。

现在的顺序是：**拷一份 → 清空 → 重建 → 比对 → 把拷贝原样放回**（`serve/index_keep.py`）。

  语义一字不改：该清的还是清（① 那两条靠真 TRUNCATE 才证得出来），
  该查不到的还是查不到，该比的一条不少。
  变的只是代价 —— 从**永久销毁**变成**临时占用**，而拷贝比重建便宜一个数量级
  （m17 本来就要重算全部 embedding，拷贝只是搬字节）。

三个配套，缺一个这个方案就会自己变成新坑：

  · **残留闸**（⓪）：起手先查 `idx.keep_*` 在不在。在 → 拒绝开始。
    因为那意味着上次崩在「清空」和「放回」之间，`keep_*` 是三张表唯一的副本，
    再清一次就把它覆盖了。
  · **放回是一个事务**：TRUNCATE + INSERT 要么全成要么全不成。
  · **恢复入口** `make index-restore`：残留闸不能只是个报错。

⑤ 组因此从「续接指针」变成「清空前后的可回目标数必须**相等**」。
注意判据是**相等**，不是 `> 0` —— `> 0` 挡不住「从 3 个退路烧到 1 个」，
而这一次要防的恰恰就是那种「还剩一个所以看着没事」。

退出码：
  0  全过
  3  环境没起来（PG / Trino / 语料读不到，或备份建不出来 —— 此时**没有清空**）
  4  有条目没通过
  5  重建失败（真表已从备份放回，服务不受影响）
  6  idx 下有残留备份表：上一次没走完，拒绝开始（先 `make index-restore`）
"""

from __future__ import annotations

import io
import os
import sys

PLATFORM = __import__("pathlib").Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

# **这两个脚本的 embedding 必须 live，不能走夹具。**
# 本脚本 ⑤ 测「清空重建之后向量还对得上」。
# 走夹具的话两次读到同一个文件，余弦恒等于 1.0 —— 断言必然过，
# 但它什么都没验证，只是把恒真式写成了绿灯。
# 生成侧仍然 mock（这些脚本不验答案）。
from _env import harden  # noqa: E402

harden(embedding="live")

from serve import index_keep as kp  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import rag  # noqa: E402
from serve import rollback as rb  # noqa: E402

# 用来比对的两组查询。刻意选三种形态：
#   · 自然语言问句（走切片 + 向量）
#   · 精确标识符（走 normalized_idents）
#   · 语料里不存在的概念（走「什么都没有」这条路径 —— 它也必须可复现）
PROBES = [
    "重启网关的步骤是什么",
    "E-1042 是什么错误",
    "支付网关排障",
    "重复扣款怎么处理",
    "玻利维亚的食蚁兽迁徙路线",
]

results: list[tuple[str, bool, str]] = []

# 向量比对的容差。**不是「差不多就行」，是量出来的。**
#
# 2026-12-08 接硅基流动 bge-m3 时实测（EMBEDDING_SWITCH.md 第五节）：
#   · 同一段文本编 20 次 → 8 个不同版本
#   · 200 条编两遍 → 69.5% 的 md5 不同
#   · 但两两余弦最小 0.9999323，且 top-10 检索结果完全重合
# 根因是服务端多副本 + 混合精度（分量差 2.48e-03 ≈ fp16 的精度），不可消除。
#
# 所以这条断言的语义从「逐字节相同」改成「向量等价」：
# 0.9999 比实测最差值（0.9999323）低一个量级，留出余量，
# 但仍然能抓住「换了个模型 / 换了后端 / 换了维度」这类真正的问题
# —— 那些的余弦会掉到 0.9 以下，而不是 0.9999 附近。
VEC_COS_FLOOR = 0.9999

# 融合分数容差。原来 1e-9 是为了抓「真的变了」，但那要求向量逐字节稳定。
# RRF 分数只由排名决定，排名稳定它就稳定；而 `score` 字段（余弦）会跟着抖动
# 变在 1e-5 量级，所以放到 1e-4 —— 仍然远小于「排序真的变了」带来的跳变。
SCORE_TOL = 4


def _parse_vec(text: str) -> list[float]:
    """把 pgvector 的 `[0.1,0.2,...]` 文本解析成 float 列表。"""
    return [float(x) for x in text.strip().strip("[]").split(",")]


def _cos(a: list[float], b: list[float]) -> float:
    """真余弦。不假设模长 = 1 —— 抖动后模长也会差最后几位，点积会骗人。"""
    dot = sum(x * y for x, y in zip(a, b))
    na = sum(x * x for x in a) ** 0.5
    nb = sum(y * y for y in b) ** 0.5
    return dot / (na * nb) if na and nb else 0.0


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def snapshot() -> dict:
    """把「当前索引能回答什么」拍成一张快照。

    记的是 chunk_id 序列而不是分数：分数里可能有浮点末位差异，而序列才是
    「检索结果一致」的语义。分数另外单独比一次，容差见 `SCORE_TOL`。

    **向量抽样存原始文本，不存 md5。** 原来存 md5 是为了「逐字节相同」那条断言，
    但云编码器做不到（见模块顶部 `VEC_COS_FLOOR` 的注释）：md5 算不出余弦，
    而余弦才是能区分「抖动」和「真的换了个模型」的那个量。
    抽样从 3 条加到 20 条 —— 余弦比对很便宜，而 3 条抓不住 69.5% 的抖动率。
    """
    with lx.pg_conn() as conn:
        rid = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()
        rows = {}
        for q in PROBES:
            hits, _rel, strategy = rag.retrieve(q, 5)
            rows[q] = {
                "ids": [h["chunk_id"] for h in hits],
                "strategy": strategy,
                # **只比融合分（rrf_score），邻居行记 None。**
                #
                # 2026-12-08 踩到：`rag.retrieve()` 在融合之后会做一次
                # `lx.neighbors()` 邻居扩展，扩进来的行**没有 rrf_score**，
                # 只有原始余弦 `score`。原来的写法 `h.get("rrf_score", h.get("score"))`
                # 于是拿邻居的余弦去比 —— 而余弦在云编码器上必然抖（1-cos ≤ 6.8e-05），
                # 这一条就红成「重建结果不一致」，实际上排名一个没变。
                #
                # 排名一致已经由 `ids` 那条覆盖了。这里比分数是为了抓更隐蔽的漂移：
                # **排名一样但融合分变了**（RRF_K 被改、两路权重被改）。
                # 邻居的分数不属于这个范畴，记 None 而不是拿它凑数。
                "scores": [
                    round(h["rrf_score"], SCORE_TOL) if "rrf_score" in h else None
                    for h in hits
                ],
            }
        # **按当前 ready 批次统计，不是全表。**
        # 全表行数里含所有 superseded 批次（回滚的退路），而它们清空后必然消失 ——
        # 拿全表比，等于要求「重建出来的索引把历史批次也一起复原」，那不是可重建，
        # 那是可回溯。这两件事的语义完全不同：前者说「同样的数据产出同样的索引」，
        # 后者说「同样的数据产出同样的历史」，而历史本来就该由发布记录保存，不是索引。
        counts = conn.execute(
            "SELECT (SELECT count(*) FROM idx.chunk_lexical   WHERE index_release_id = %s),"
            "       (SELECT count(*) FROM idx.chunk_embedding WHERE index_release_id = %s)",
            (rid[0] if rid else "", rid[0] if rid else ""),
        ).fetchone()
        whole = conn.execute(
            "SELECT (SELECT count(*) FROM idx.chunk_lexical),"
            "       (SELECT count(*) FROM idx.chunk_embedding),"
            "       (SELECT count(*) FROM idx.index_release)"
        ).fetchone()
        sample = conn.execute(
            "SELECT chunk_id, vec::text FROM idx.chunk_embedding "
            "WHERE index_release_id = %s ORDER BY chunk_id LIMIT 20",
            (rid[0] if rid else "",),
        ).fetchall()
    return {
        "release_id": rid[0] if rid else None,
        "rows": rows,
        "lexical_n": counts[0],
        "vector_n": counts[1],
        "whole_lexical": whole[0],
        "whole_vector": whole[1],
        "whole_release": whole[2],
        "vec_sample": {c: t for c, t in sample},
    }


def usable_targets() -> list[str]:
    """此刻**真的**能回去的发布版本。

    判据和 `checklist.check_rollback()` 是同一套（那边数 `usable` 也是这两个条件）：
      · `blocked_by is None` —— 批次还在库里、而且有行
      · `not is_ready`        —— 排除「回去 = 待在原地」的当前批次
    两边判据必须一致，否则会出现「DoD 说退路还在、清单说没有」这种自相矛盾。
    """
    return sorted(t["release_id"] for t in rb.targets()
                  if t["blocked_by"] is None and not t["is_ready"])


def main() -> int:
    print("=" * 78)
    print("DoD · 索引可重建性（B14）—— 真清空，真重灌，真放回")
    print("=" * 78)

    # ── ⓪ 前置 ─────────────────────────────────────────────────────────
    # 顺序不能换：先查残留，再查数据侧读不读得到，最后才备份。
    print("\n⓪ 前置（能重建、能备份，才允许清空）")
    res = kp.residue()
    if res:
        print(f"  [拒绝] idx 下还有上次留下的备份表：{', '.join(res)}")
        print("        说明上一次 m17 清空了真表、却没放回去 —— 那三张表唯一的副本就在备份里。")
        print("        现在再清一次会把它覆盖掉。先执行：make index-restore")
        return 6
    check("idx 下没有残留备份表（上一次走完了）", not res, "idx.keep_* 一个都不在")

    try:
        rows_now = lx.read_chunks()
    except Exception as e:  # noqa: BLE001
        print(f"  [环境] 读不到 silver.doc_chunk：{type(e).__name__}: {e}")
        print("  → 不执行清空。索引保持原样。")
        return 3
    if not check(f"silver 里读得到 {len(rows_now)} 块（清空后能从这里重建）", len(rows_now) > 0):
        return 3
    try:
        data_release = lx.data_release()
        check(f"Nessie main 可读（{data_release[:12]}）", bool(data_release))
    except Exception as e:  # noqa: BLE001
        print(f"  [环境] Nessie 读不到：{type(e).__name__}: {e}")
        return 3

    # ── ① 快照 ─────────────────────────────────────────────────────────
    print("\n① 清空前：拍一张快照")
    before_state = rb.state()
    print(f"        发布态（清空前）：{before_state['verdict']} —— {before_state['detail'][:80]}")
    before = snapshot()
    if not check("有 ready 批次", before["release_id"] is not None, str(before["release_id"])):
        return 3
    print(
        f"        当前批次 {before['lexical_n']} 词法 + {before['vector_n']} 向量；"
        f"全表 {before['whole_lexical']} + {before['whole_vector']}"
        f" / {before['whole_release']} 个批次"
    )
    check(
        f"快照：词法 {before['lexical_n']} 行 / 向量 {before['vector_n']} 行 / "
        f"{len(PROBES)} 条查询",
        before["lexical_n"] > 0 and before["vector_n"] > 0,
    )
    answered = sum(1 for v in before["rows"].values() if v["ids"])
    check(f"快照里 {answered}/{len(PROBES)} 条查询有结果", answered > 0)

    # 退路单独记一笔：⑥ 要拿它和收尾后比，判据是**相等**（不是 > 0）。
    before_targets = usable_targets()
    print(f"        可回目标 {len(before_targets)} 个："
          f"{', '.join(before_targets) if before_targets else '（一个都没有）'}")

    # ── ② 备份 ─────────────────────────────────────────────────────────
    # **备份不在 try 里。** 没备份成功就根本不该进到清空那一步；
    # 反过来写（先 try 再备份）会出现「备份失败 → finally 去放回一份不存在的备份」。
    print("\n② 先拷一份（清空之前）")
    try:
        keep_n = kp.backup()
    except Exception as e:  # noqa: BLE001
        print(f"  [环境] 备份失败，**不清空**：{type(e).__name__}: {e}")
        print("  → 索引保持原样。多半是磁盘或权限。")
        return 3
    check(
        f"备份行数 == 清空前全表行数（{keep_n['chunk_lexical']} 词法 / "
        f"{keep_n['chunk_embedding']} 向量 / {keep_n['index_release']} 批次）",
        (keep_n["chunk_lexical"], keep_n["chunk_embedding"], keep_n["index_release"])
        == (before["whole_lexical"], before["whole_vector"], before["whole_release"]),
        f"备份 {keep_n} vs 快照 "
        f"{before['whole_lexical']}/{before['whole_vector']}/{before['whole_release']}",
    )

    # ── ③ 清空 → ④ 重灌（这两步是本体，整段包在 try/finally 里）──────────
    after = None
    try:
        print("\n③ 清空 idx.*（**全部批次**，不只是当前 ready 那批）")
        with lx.pg_conn() as conn:
            conn.execute("TRUNCATE idx.chunk_lexical, idx.chunk_embedding, idx.index_release")
            conn.commit()

            left = conn.execute(
                "SELECT (SELECT count(*) FROM idx.chunk_lexical),"
                "       (SELECT count(*) FROM idx.chunk_embedding),"
                "       (SELECT count(*) FROM idx.index_release)"
            ).fetchone()
        check("三张表都空了", left == (0, 0, 0), str(left))

        # **这一条是 B14 里最容易被跳过、也最有价值的一条。**
        # 清空之后如果还能搜到内容，说明索引数据不只在 idx 里 ——
        # 那意味着「删掉索引就能重建」这个前提是假的。
        with lx.pg_conn() as conn:
            hits, _rel, _st = rag.retrieve("重启网关的步骤是什么", 5)
        check(
            "清空后检索查不到任何东西（索引数据没有第二处存放地）",
            hits == [],
            f"{len(hits)} 条 —— 若不为 0，说明有人绕过 build 往 idx 里塞过东西",
        )

        print("\n④ 从 silver 重灌")
        try:
            rebuilt = lx.build(force=True)
        except Exception as e:  # noqa: BLE001
            check("重灌成功", False, f"{type(e).__name__}: {e}")
            print("\n[致命] 重建失败 —— 说明索引不是可再生的。真表会从备份放回。")
            return 5
        if not check("重灌成功", rebuilt.state == "built", rebuilt.summary()):
            print("\n[致命] 重建失败 —— 说明索引不是可再生的。真表会从备份放回。")
            return 5

        # 快照必须在**放回之前**拍。放到 finally 之后拍，⑤ 比的会是
        # 「备份和它自己」—— 永远相等，等于没比。
        after = snapshot()
    finally:
        # 无论上面怎么炸，真表都要回到清空前。
        # 这里刻意**不是**「再 build 一次」：当初 build 失败的那个原因（Trino 读不到）
        # 在 finally 里同样成立 —— 那是拿同一个动作重试一件已经失败的事。
        print("\n        （把备份原样放回三张真表）")
        try:
            back = kp.restore()
            kp.drop()
            print(f"        放回 {back['chunk_lexical']} 词法 / "
                  f"{back['chunk_embedding']} 向量 / {back['index_release']} 批次")
        except Exception as e:  # noqa: BLE001
            print(f"        [致命] 备份没放回去：{type(e).__name__}: {e}")
            print("        idx.keep_* 还在（真表可能是空的）—— 执行 make index-restore 恢复。")

    # ── ⑤ 比对 ─────────────────────────────────────────────────────────
    print("\n⑤ 比对：清空前 vs 重灌后")
    check(
        "批次号完全相同（标识只由数据决定，没有时间戳/uuid 混进去）",
        after["release_id"] == before["release_id"],
        f"{after['release_id']} vs {before['release_id']}",
    )
    check(
        f"行数相同（词法 {after['lexical_n']} / 向量 {after['vector_n']}）",
        (after["lexical_n"], after["vector_n"]) == (before["lexical_n"], before["vector_n"]),
        f"before {before['lexical_n']}/{before['vector_n']} → after {after['lexical_n']}/{after['vector_n']}",
    )

    bad_ids, bad_scores, bad_strategy = [], [], []
    for q in PROBES:
        b, a = before["rows"][q], after["rows"][q]
        if a["ids"] != b["ids"]:
            bad_ids.append(f"{q[:14]}: {b['ids'][:2]} → {a['ids'][:2]}")
        if a["scores"] != b["scores"]:
            bad_scores.append(
                f"{q[:14]}: {b['scores']} → {a['scores']}"
            )
        if a["strategy"] != b["strategy"]:
            bad_strategy.append(f"{q[:14]}: {b['strategy']} → {a['strategy']}")
    check(
        "检索结果逐条同序（不只是条数相同）",
        not bad_ids,
        "; ".join(bad_ids[:3]),
    )
    check(
        f"融合分数逐条相同（1e-{SCORE_TOL} 内）",
        not bad_scores,
        "; ".join(bad_scores[:2]),
    )
    check(
        "策略标签相同（说明两条路各自的行为也没变）",
        not bad_strategy,
        "; ".join(bad_strategy[:2]),
    )

    # ── 向量：逐条余弦，不是 md5 ──────────────────────────────────────
    #
    # 为什么不再比 md5：云编码器（硅基流动 bge-m3）实测 69.5% 的条目两次编码
    # md5 不同，但余弦最小 0.9999323、top-10 完全重合。md5 在这里区分不了
    # 「fp16 抖动」和「换了个模型」，而余弦能 —— 后者会掉到 0.9 以下。
    # 断言的价值在于它能抓住什么，不在于它有多严格。
    bad_vec, min_cos, worst_id = [], 1.0, ""
    for cid, before_t in before["vec_sample"].items():
        after_t = after["vec_sample"].get(cid)
        if after_t is None:
            bad_vec.append(f"{cid[:8]}: 重建后缺失")
            continue
        c = _cos(_parse_vec(before_t), _parse_vec(after_t))
        if c < min_cos:
            min_cos, worst_id = c, cid[:8]
        if c < VEC_COS_FLOOR:
            bad_vec.append(f"{cid[:8]}: cos={c:.6f}")
    check(
        f"向量逐条余弦 ≥ {VEC_COS_FLOOR}"
        f"（抽样 {len(before['vec_sample'])} 条，最小 {min_cos:.8f} @ {worst_id}）",
        not bad_vec and bool(before["vec_sample"]),
        "; ".join(bad_vec[:3])
        or "低于阈值说明换的不只是精度 —— 查模型名、维度、后端",
    )

    # ── ⑥ 放回之后：发布态与退路都要回到清空前 ─────────────────────────
    # 这一组是 2026-12-08 新增的。它替代了原来的「续接指针」——
    # 因为退路不是靠「再发一版」补回来的，是靠「从来没被销毁」保住的。
    print("\n⑥ 复原：退路不能少一条")
    st_final = rb.state()
    check(
        "收尾时发布指针不悬空",
        st_final["verdict"] != rb.DANGLING,
        f"{st_final['verdict']}：{st_final['detail'][:100]}",
    )
    check(
        "ready 批次和清空前是同一批（放回的是原件，不是重建件）",
        st_final.get("ready") == before["release_id"],
        f"清空前 {before['release_id']} → 收尾后 {st_final.get('ready')}",
    )

    with lx.pg_conn() as conn:
        now = conn.execute(
            "SELECT (SELECT count(*) FROM idx.chunk_lexical),"
            "       (SELECT count(*) FROM idx.chunk_embedding),"
            "       (SELECT count(*) FROM idx.index_release)"
        ).fetchone()
    check(
        "三张表行数与清空前逐项相同（词法 / 向量 / 批次）",
        tuple(now) == (before["whole_lexical"], before["whole_vector"], before["whole_release"]),
        f"清空前 {before['whole_lexical']}/{before['whole_vector']}/{before['whole_release']}"
        f" → 收尾后 {now[0]}/{now[1]}/{now[2]}",
    )

    # **这一条是这次重写的全部理由。** 判据是**相等**，不是 `> 0`：
    # `> 0` 挡不住「从 3 个退路烧到 1 个」，而那种「还剩一个所以看着没事」
    # 正是原来的 m17 每天在做的事。
    after_targets = usable_targets()
    check(
        f"可回目标数与清空前相等（{len(before_targets)} 个）—— 这一条才是「没烧退路」",
        after_targets == before_targets,
        f"清空前 {before_targets} → 收尾后 {after_targets}",
    )
    check(
        "idx 下没有残留备份表（放回成功并已清理）",
        kp.residue() == [],
        str(kp.residue()),
    )

    pinned_rows = 0
    if st_final.get("pinned"):
        with lx.pg_conn() as conn:
            pinned_rows = rb.rows_of(conn, st_final["pinned"])
        check(
            "指针 → manifest → 索引批次 链条闭合（指针那一批真的有行）",
            pinned_rows > 0,
            f"批次 {st_final.get('pinned')}：{pinned_rows} 行",
        )
    else:
        print("  指针 → manifest → 索引批次 —— **跳过**（尚未发布，没有指针可闭合）")

    total = len(results)
    passed = sum(1 for _, ok, _ in results if ok)
    print("\n" + "=" * 78)
    print(f"{passed}/{total} 通过")
    if passed != total:
        print("\n未通过：")
        for label, ok, detail in results:
            if not ok:
                print(f"  ✗ {label}")
                if detail:
                    print(f"    {detail}")
        print(
            "\n注意：⑤ 那几条的红不是在说脚本写得不好。按计划的判断，"
            "「清空重灌后结果不一致」只有三种成因，三种都是架构泄漏：\n"
            "  ① 有 embedding 直接写进 PG、没进 silver；\n"
            "  ② 有人手工改过 idx.*；\n"
            "  ③ 重灌时用了不同的 embedder 版本。\n"
            "⑥ 那几条的红是另一件事：退路被烧掉了 —— 那不是「结果不一致」，"
            "是「回不去了」。"
        )
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

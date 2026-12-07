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
  ④ 重灌后**向量逐字节相同**（抽样比对）。这一条抓住的是「用了不同的 embedder 版本」——
     批次号不含模型版本时它会红，而向量变了、批次号没变是最难查的一种。

关于「清空」的边界：TRUNCATE 的是**全部批次**，不只是当前 ready 那一批。
只清当前批次的测法证明不了「从零可重建」—— 旧批次里可能藏着只有它才有的东西。
代价是历史批次（回滚用的退路）会被清掉；这个测试的语义就是「假设一台新机器」，
而一台新机器上确实什么历史都没有。

**但这个代价必须当场付清，不能留给下一个人。**（2026-12-07 补）

清空的不只是「旧批次」—— 指针**当前指着的**那一批也一起没了，而它**不可重建**：
批次号 = hash(数据版本 : 语料指纹 : 编码器)，其中「数据版本」是 Nessie main，
raw 落过一批新数据它就是新的。数据往前走了，旧批次回不来。

于是这个 DoD 每跑一次，服务就进入「自称有一版、检索什么都返回不了」的状态 ——
而其余 DoD 全绿，因为没有一个在看指针。这个状态活了整整一轮才被人撞上。

所以 ⑤ 组是收尾义务：**清空 → 重建 → 续接**（`rollback.restore_release()`，
写 `service_rollback(outcome='restored')`，评测证据标 `inherited`）。
断言写在修之后，否则这一组会留一条「它确实坏了」的假红。

顺带一个不该被藏的后果：**续接只修指针，修不了回滚退路**。
清空之后 superseded 批次一个不剩，所以 checklist 的「回滚可用」会从 ✓ 掉到 ⚠
（「没有一个能回去的版本」）—— 那是事实，不是误报。要恢复退路只能真发一版。

退出码：
  0  全过
  3  环境没起来（PG / Trino / 语料读不到）
  4  有条目没通过
  5  重建失败（此时索引是空的，必须立刻人工介入）
"""

from __future__ import annotations

import contextlib
import io
import os
import sys

PLATFORM = __import__("pathlib").Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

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


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def snapshot() -> dict:
    """把「当前索引能回答什么」拍成一张快照。

    记的是 chunk_id 序列而不是分数：分数里可能有浮点末位差异（向量归一化在不同
    CPU 指令集下可能差最后一位），而序列才是「检索结果一致」的语义。
    分数另外单独比一次，容差放宽到 1e-9 —— 见 ③。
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
                # 融合分的精度只到 1e-5 就够了；这里留 1e-9 是为了抓「真的变了」
                "scores": [round(h.get("rrf_score", h.get("score", 0.0)), 9) for h in hits],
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
            "       (SELECT count(*) FROM idx.chunk_embedding)"
        ).fetchone()
        sample = conn.execute(
            "SELECT chunk_id, md5(vec::text) FROM idx.chunk_embedding "
            "WHERE index_release_id = %s ORDER BY chunk_id LIMIT 3",
            (rid[0] if rid else "",),
        ).fetchall()
    return {
        "release_id": rid[0] if rid else None,
        "rows": rows,
        "lexical_n": counts[0],
        "vector_n": counts[1],
        "whole_lexical": whole[0],
        "whole_vector": whole[1],
        "vec_sample": {c: h for c, h in sample},
    }


def main() -> int:
    print("=" * 78)
    print("DoD · 索引可重建性（B14）—— 真清空，真重灌")
    print("=" * 78)

    # ── 前置：先确认数据侧读得到，再动破坏性操作 ────────────────────────
    # 顺序很重要：**先确认能重建，再清空**。反过来如果 Trino 正好挂了，
    # 这个 DoD 会把索引清空然后重建失败 —— 服务直接不可用，而它是个「测试」。
    print("\n⓪ 前置（能重建才允许清空）")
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

    # ── 快照 ────────────────────────────────────────────────────────────
    print("\n① 清空前：拍一张快照")
    before_state = rb.state()
    print(f"        发布态（清空前）：{before_state['verdict']} —— {before_state['detail'][:80]}")
    before = snapshot()
    if not check("有 ready 批次", before["release_id"] is not None, str(before["release_id"])):
        return 3
    print(
        f"        当前批次 {before['lexical_n']} 词法 + {before['vector_n']} 向量；"
        f"全表 {before['whole_lexical']} + {before['whole_vector']}"
        f"（差值是 {len(PROBES) and ''}历史批次，清空后会消失 —— 那是发布记录的事，不是索引的）"
    )
    check(
        f"快照：词法 {before['lexical_n']} 行 / 向量 {before['vector_n']} 行 / "
        f"{len(PROBES)} 条查询",
        before["lexical_n"] > 0 and before["vector_n"] > 0,
    )
    answered = sum(1 for v in before["rows"].values() if v["ids"])
    check(f"快照里 {answered}/{len(PROBES)} 条查询有结果", answered > 0)

    # ── 清空 ────────────────────────────────────────────────────────────
    print("\n② 清空 idx.*（**全部批次**，不只是当前 ready 那批）")
    rebuilt = None
    try:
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

        # ── 重灌 ────────────────────────────────────────────────────────
        print("\n③ 从 silver 重灌")
        try:
            rebuilt = lx.build(force=True)
        except Exception as e:  # noqa: BLE001
            check("重灌成功", False, f"{type(e).__name__}: {e}")
            print("\n[致命] 索引现在是空的。必须人工重建：make index")
            return 5
        if not check("重灌成功", rebuilt.state == "built", rebuilt.summary()):
            print("\n[致命] 索引现在是空的。必须人工重建：make index")
            return 5
    finally:
        # 无论上面怎么炸，只要索引还是空的就必须补回来 ——
        # 一个测试把环境搞坏然后退出，下一个人会以为数据坏了。
        if rebuilt is None or rebuilt.state != "built":
            print("\n        （兜底：重新建一次索引）")
            with contextlib.suppress(Exception):
                print(f"        {lx.build(force=True).summary()}")

    # ── 比对 ────────────────────────────────────────────────────────────
    print("\n④ 比对：清空前 vs 重灌后")
    after = snapshot()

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
            bad_scores.append(f"{q[:14]}: {b['scores'][:2]} → {a['scores'][:2]}")
        if a["strategy"] != b["strategy"]:
            bad_strategy.append(f"{q[:14]}: {b['strategy']} → {a['strategy']}")
    check(
        "检索结果逐条同序（不只是条数相同）",
        not bad_ids,
        "; ".join(bad_ids[:3]),
    )
    check(
        "融合分数逐条相同（1e-9 内）",
        not bad_scores,
        "; ".join(bad_scores[:2]),
    )
    check(
        "策略标签相同（说明两条路各自的行为也没变）",
        not bad_strategy,
        "; ".join(bad_strategy[:2]),
    )

    check(
        f"向量逐字节相同（抽样 {len(before['vec_sample'])} 条，按 chunk_id 对齐）",
        after["vec_sample"] == before["vec_sample"] and bool(before["vec_sample"]),
        "变了说明编码过程有不确定性 —— 换机器/换进程就会不一样",
    )

    # ── 复原：这个 DoD 销毁了发布态，就当场续接回去 ─────────────────────
    # 破坏不是副作用，是这个测试的**本体**：不清空全部批次，就证明不了
    # 「旧批次里没有独占信息」。但「本体」不等于「可以不管收拾」——
    # 清空前指针声明的那一批，绑的是当时那个 Nessie commit；数据往前走之后
    # **物理上重建不回来**。于是每跑一次全量回归，服务就变成
    # 「自称有一版、检索却答不出」，而其余 29 项全绿（没有一个在看指针）。
    print("\n⑤ 复原：发布指针不能悬空")
    st_after = rb.state()
    if st_after["verdict"] == rb.DANGLING:
        print(f"        本 DoD 销毁了 {st_after.get('pointer_release')} 的索引批次 "
              f"{st_after.get('pinned')}（数据已前进，重建不回来）→ 续接回现实")
        try:
            fixed = rb.restore_release(by="m17")
        except Exception as e:  # noqa: BLE001
            fixed = {"action": "error", "detail": f"{type(e).__name__}: {e}"}
        if fixed.get("action") == "restored":
            print(f"        续接成 {fixed['release_id']}"
                  f"（账 {fixed['rollback_id']}，评测证据继承 {fixed['eval_report_id']}）")
        elif fixed.get("action") == "not_needed":
            print("        （调用时已经不悬空了 —— 期间有人修过）")
        else:
            print(f"        [警告] 续接没成功：{fixed.get('detail') or fixed.get('reason')}")

    # 断言放在修之后：先修再断言，否则这一组会留一条「它确实坏了」的假红。
    st_final = rb.state()
    destroyed = st_after["verdict"] == rb.DANGLING
    check(
        "收尾时发布指针不悬空（清空销毁的那一版已经续接）" if destroyed
        else "收尾时发布指针不悬空",
        st_final["verdict"] != rb.DANGLING,
        f"{st_final['verdict']}：{st_final['detail'][:100]}",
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
    if before_state["verdict"] in (rb.OK, rb.DRIFTED):
        # 反过来验一次「这个 DoD 确实在销毁发布态」。这一条红了不是坏事也不是好事，
        # 是**事实变了**：说明 m17 不再销毁指针批次（比如将来改成保护式清空），
        # 那时该做的是重写这一条，而不是把它删掉当作没发生。
        check(
            "清空前发布态自洽 → 清空后悬空：销毁是「真清空」的代价，已续接并记账",
            destroyed,
            f"清空前 {before_state['verdict']} → 清空后 {st_after['verdict']}",
        )
    if destroyed:
        # 这一条防的是「把续接当成发布用」：续接那一版的评测证据是**继承**来的，
        # 不是对这批内容重评过的。写进 components 就是为了让这一条可断言，
        # 而不是靠后来的人记得「m17 之后那一版不算数」。
        with lx.pg_conn() as conn:
            ev = conn.execute(
                "SELECT components->>'eval_evidence' FROM ops.release_manifest "
                "WHERE release_id = %s", (st_final.get("pointer_release"),)
            ).fetchone()
        check(
            "续接出来的那一版自带标记（eval_evidence=inherited，不会被当成发布）",
            bool(ev) and ev[0] == "inherited",
            f"eval_evidence = {ev[0] if ev else '（读不到）'}",
        )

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
            "\n注意：这一组的红不是在说脚本写得不好。按计划的判断，"
            "「清空重灌后结果不一致」只有三种成因，三种都是架构泄漏：\n"
            "  ① 有 embedding 直接写进 PG、没进 silver；\n"
            "  ② 有人手工改过 idx.*；\n"
            "  ③ 重灌时用了不同的 embedder 版本。"
        )
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""索引批次回收：把「superseded 全留」改成「留得起的才留」。

## 起因是一个很朴素的数字

语料 144 块，`idx.chunk_lexical` 428 行、`idx.chunk_embedding` 428 行 —— **3 倍**。
原因是每次重建索引都多一个批次，而 `state='superseded'` 的批次一行不删，注释统一写着
「留着是回滚要用」。这句话在 `serve/rollback.py` 之前是**假**的（没有门能回到那批），
有了门之后它是**真**的 —— 但真的会涨。

于是判据变成：**留多少批，才既够回滚、又不至于无限涨**。

## 回收的安全性依赖第三件

如果一个批次删了，还能不能再回来？能 —— 从 manifest 的 `data_snapshot_id` 重建。
但那要求「能按旧 commit 读数据」，也就是回滚三件套里的第三件（`serve/nessie.py`）。

这就是为什么这两件事要一起做：**回收不是压缩，是可再生的前提被验证之后才敢做的删除。**
顺序反过来（先回收再补数据侧），会有一个窗口：批次删了，而旧 commit 上的数据还读不到，
那时候「重建」只是一句话。

## 保护集：四类，各有各的理由

  ① 当前 `ready`           —— 删了服务当场没索引
  ② 当前指针 manifest 指向的 —— 删了 `state()` 立刻判 dangling
  ③ 最近 `keep` 个 superseded —— 刚被顶掉的那批最可能是「这次回滚要用」的
  ④ 回收后必须还剩至少 1 个**可回目标**（有 manifest 签字 + 行还在 + 不是 ready）

④是硬约束，不满足就**整批不删**，不是一个一个删到刚好 ——
「删了 3 个之后发现不该删第 4 个」这种半途状态，比不删更难收拾。
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import lexical_index as lx  # noqa: E402
from serve import release as rel  # noqa: E402
from serve import rollback as rb  # noqa: E402


class RecycleRefused(Exception):
    """和 RollbackRefused 一个风格：这不是出错，是「按规矩这次不该删」。"""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


def _survey(env: str) -> dict:
    """库里的全貌。**读一遍就够了** —— 回收的判据全在这一份里算。"""
    with lx.pg_conn() as conn:
        batches = [
            {"index_release_id": r[0], "state": r[1], "data_release_id": r[2],
             "embedding_model": r[3], "chunk_count": r[4],
             "built_at": r[5].isoformat() if r[5] else None,
             "rows": rb.rows_of(conn, r[0])}
            for r in conn.execute(
                "SELECT index_release_id, state, data_release_id, embedding_model,"
                "       chunk_count, built_at"
                "  FROM idx.index_release ORDER BY built_at DESC"
            ).fetchall()
        ]
        ready = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()
        ready = ready[0] if ready else None
        # **所有**环境的指针：`idx.*` 是共享的一份索引，任何一处指针在用的批次
        # 都不能回收 —— 见 plan() 里那段注释。
        #
        # 刻意不再单独查「当前 env 的指针」：`pointers.get(env)` 就是它。
        # 两个字段并存时，下一个人会以为它们回答两个问题 —— 而它们回答同一个，
        # 只是其中一个后来没人读了。
        pointers = dict(conn.execute(
            "SELECT env, release_id FROM ops.release_pointer").fetchall())
        manifest_refs: dict[str, list[str]] = {}
        for rel_id, idx_rid in conn.execute(
            "SELECT release_id, components->>'index_release' FROM ops.release_manifest"
        ).fetchall():
            if idx_rid:
                manifest_refs.setdefault(idx_rid, []).append(rel_id)
    return {"batches": batches, "ready": ready, "pointers": pointers,
            "manifest_refs": manifest_refs}


def plan(keep: int = 1, env: str | None = None, before: str | None = None) -> dict:
    """算出「哪些能删、删了还剩什么」。**只读，可以放心跑。**

    返回里刻意把 `protected` 按理由分开（不是一坨 id）：因为「这个批次为什么留着」
    是回收这件事里唯一会被追问的问题，而 `keep_recent` 和 `need_one_target`
    对应完全不同的调整方向 —— 一个调 `--keep`，一个是根本不该删。
    """
    env = env or rel.DEFAULT_ENV
    s = _survey(env)
    batches = s["batches"]
    by_id = {b["index_release_id"]: b for b in batches}

    protected: dict[str, str] = {}
    if s["ready"]:
        protected[s["ready"]] = "当前 ready（删了服务当场没索引）"

    # ── 指针指向的批次：**所有环境的**，不只是当前这个 env 的 ──
    #
    # `idx.*` 是**一份**索引，`ops.release_pointer` 才是按 env 分的。也就是说
    # prod 和 verify 共用同一批索引行，只是各记各的指针。
    #
    # 第一版只保护「当前 env 的指针」，于是 `recycle.apply(env='verify')` 会把
    # prod 指针声明的那一批当成可回收对象删掉 —— 而 prod 的指针还在，指向一个
    # 没行了的批次。症状不是报错，是「服务自称有一版、检索什么都返回不了」。
    #
    # 这个洞一直存在，只是以前被挡住：旧 `m17` 之后指针指的就是 ready 批次，
    # 而 ready 本来就在保护集里，两条路保护的是同一个 id，看不出差别。
    # 2026-12-08 m17 改成「原样放回」之后，指针重新指回一个 superseded 批次，
    # 差别立刻显形（坑 83 / 84）。
    #
    # 判据：**回收的单位是「共享的索引」，不是「某个环境的索引」** ——
    # 任何一处指针在用的批次，谁都不能删。
    if s["pointers"]:
        with lx.pg_conn() as conn:
            rows = conn.execute(
                "SELECT release_id, components->>'index_release' "
                "  FROM ops.release_manifest WHERE release_id = ANY(%s)",
                (list(s["pointers"].values()),),
            ).fetchall()
        by_rel = {rel_id: idx_rid for rel_id, idx_rid in rows if idx_rid}
        for penv, rel_id in sorted(s["pointers"].items()):
            rid = by_rel.get(rel_id)
            if rid:
                # **不覆盖已有的理由。** 同一个批次常常既是 ready 又被某个指针指着，
                # 而「当前 ready（删了服务当场没索引）」比「某处的指针指着它」
                # 更接近「为什么绝对不能删」。报告里 `why` 只留一条，
                # 留的就该是最强的那条 —— 弱的写上去，等于把严重性往下调了一档。
                protected.setdefault(rid, f"{penv} 的指针 {rel_id} 声明的那一批")

    # 最近 keep 个**有 manifest 签字**的 superseded 批次（按 built_at 倒序；batches 已排好）
    #
    # ── 为什么要加「有 manifest 签字」这个条件 ──
    # 第一版按纯时间取「最近 keep 个 superseded」。这等于把「回滚的退路」定义成了
    # 「最近被顶掉的那一批」—— 而 ADR 0010 已经定过：回滚的单位是**发布版本**，
    # 回到一个没人评过的批次不算回滚。于是那个被保护下来的批次根本回不去
    # （`targets()` 里不会有它），却占着一整份向量。
    #
    # 症状很隐蔽：`make recycle` 说「保护了 1 个」，报告看起来很保守、很安全，
    # 而实际上那一份是纯浪费。判据从「按时间」改成「按凭证」之后，
    # 保护和可回目标这两件事才对得上 —— 留着的那些，正是回得去的那些。
    recent = [b["index_release_id"] for b in batches
              if b["state"] == "superseded"
              and b["index_release_id"] in s["manifest_refs"]
              and b["index_release_id"] not in protected]
    for rid in recent[:max(0, keep)]:
        protected[rid] = f"最近 {keep} 个被顶掉且有发布签字的批次之一"

    candidates = [b for b in batches if b["index_release_id"] not in protected]

    # ── 时间窗：只动 before 之前的批次 ────────────────────────────────────
    # 这条不是为了省事，是因为**回收是全库的、不可逆的**。
    # 没有窗口时，一次 `make recycle` 会把它能看见的所有旧批次都当成候选 ——
    # 本地演练无所谓，生产上等于「谁跑谁就把别人的退路删了」，
    # 而跑的人往往只是想清掉自己刚造的那批。
    #
    # 窗口也让回收变成**可以现在决定、将来生效**的：写下「回收 12-07 之前的所有批次」，
    # 那之后新建的批次自动免疫，不管谁在什么时候跑这条命令。
    # 这一条是 ADR 0009「退役而非删除」的延续：删除的动作要有一个可复述的范围，
    # 而不是「你运行的那一刻库里有什么」。
    skipped = []
    if before:
        inside, skipped = [], []
        for b in candidates:
            (inside if (b["built_at"] or "") < before else skipped).append(b)
        candidates = inside
    else:
        skipped = []

    # ④ 硬约束：删完还剩几个「有 manifest 签字 + 行还在 + 不是 ready」的批次
    def _targets_after(ids: set[str]) -> list[str]:
        out = []
        for rid, rel_ids in s["manifest_refs"].items():
            b = by_id.get(rid)
            if rid in ids or b is None or b["rows"] == 0 or rid == s["ready"]:
                continue
            out.append(rid)
        return out

    targets_before = _targets_after(set())
    # ④ 的输入是「**将被删掉的**集合」，不是「保留的」。
    # 第一版这里写的是「全部 - 候选」（保留集），于是「在被删集合里就跳过」的判断
    # 刚好反了 —— 结果是：保护集算得好好的，判据却把保护当成了删除，
    # 于是「删完就没有可回目标」这一天永远不来，硬约束形同不存在。
    # m26 ⑧ 抓到的就是它：库真被删了一行，而 plan 说 blocked 是 None。
    targets_after = _targets_after({b["index_release_id"] for b in candidates})

    rows_freed = sum(b["rows"] for b in candidates)
    return {
        "env": env,
        "total_batches": len(batches),
        "total_rows": sum(b["rows"] for b in batches),
        "protected": [{"index_release_id": k, "why": v} for k, v in protected.items()],
        "candidates": candidates,
        "rows_freed": rows_freed,
        "rows_left": sum(b["rows"] for b in batches) - rows_freed,
        "targets_before": targets_before,
        "targets_after": targets_after,
        # 窗口本身要进报告：`skipped_by_window` 为 0 时，「窗口挡住了东西」和
        # 「本来就没有东西可挡」长得一模一样 —— 不把它显式摆出来，人没法分辨。
        "before": before,
        "skipped_by_window": skipped,
        "blocked": (
            "删完就没有可回目标了 —— 回收之前先确认至少有一个发布版本"
            if targets_before and not targets_after else None
        ),
    }


def apply(keep: int = 1, env: str | None = None, before: str | None = None) -> dict:
    """真删。先 `plan()` 拿判据，判据不过就整批不删。"""
    p = plan(keep=keep, env=env, before=before)
    if p["blocked"]:
        raise RecycleRefused("no_target_left", p["blocked"])
    if not p["candidates"]:
        raise RecycleRefused("nothing_to_recycle",
                             f"{p['total_batches']} 个批次全部在保护集里")

    ids = [c["index_release_id"] for c in p["candidates"]]
    with lx.pg_conn() as conn:
        conn.autocommit = False
        for rid in ids:
            # 行和账一起删。只删账不删行的话，那些行永远查不到主人，
            # 而「表变大了但批次数没变」这件事没有任何一处会报出来。
            conn.execute("DELETE FROM idx.chunk_lexical   WHERE index_release_id = %s", (rid,))
            conn.execute("DELETE FROM idx.chunk_embedding WHERE index_release_id = %s", (rid,))
            conn.execute("DELETE FROM idx.index_release   WHERE index_release_id = %s", (rid,))
        conn.commit()

    return {**p, "recycled": ids, "n_recycled": len(ids)}


# ------------------------------------------------------------------ CLI


def main(argv: list[str] | None = None) -> int:
    import argparse

    ap = argparse.ArgumentParser(description="索引批次回收：留够回滚的，删掉多余的")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name, helptext in (("plan", "算一遍：哪些能删、删了还剩什么（只读）"),
                           ("apply", "真删")):
        sp = sub.add_parser(name, help=helptext)
        sp.add_argument("--keep", type=int, default=1,
                        help="除当前 ready / 指针批次外，再留几个最近被顶掉的批次（默认 1）")
        sp.add_argument("--json", action="store_true")
        sp.add_argument("--before", default=None,
                        help="只回收这个时刻（ISO 8601）之前建好的批次；之后的免疫")
    args = ap.parse_args(argv)

    try:
        out = (plan(keep=args.keep, before=args.before) if args.cmd == "plan"
               else apply(keep=args.keep, before=args.before))
    except RecycleRefused as e:
        print(f"[不删] {e.reason}：{e.detail}")
        return 4

    if getattr(args, "json", False):
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0

    print(f"批次 {out['total_batches']} 个 / 行 {out['total_rows']} 条"
          f" → 删 {len(out['candidates'])} 个批次 / {out['rows_freed']} 行"
          f" → 剩 {out['rows_left']} 行")
    print("\n保护集：")
    for x in out["protected"]:
        print(f"  · {x['index_release_id']:<26} {x['why']}")
    if out["candidates"]:
        print("\n待删：")
        for c in out["candidates"]:
            print(f"  ✂ {c['index_release_id']:<26} {c['rows']:>4} 行  "
                  f"{c['state']:<11} {str(c['built_at'])[:19]}")
    if out.get("before"):
        print(f"\n时间窗：只动 {out['before']} 之前的批次"
              f"（窗口外跳过 {len(out['skipped_by_window'])} 个）")
        for c in out["skipped_by_window"]:
            print(f"  ⏸ {c['index_release_id']:<26} {c['rows']:>4} 行  {str(c['built_at'])[:19]}")
    print(f"\n可回目标：{len(out['targets_before'])} → {len(out['targets_after'])}")
    if out["blocked"]:
        print(f"  ⛔ {out['blocked']}")
    if args.cmd == "apply" and getattr(out, "get", None) and "recycled" in out:
        print(f"\n已删 {out['n_recycled']} 个批次。要回来得从 manifest 的 data_snapshot 重建索引。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

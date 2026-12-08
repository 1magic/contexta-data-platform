"""语料体检：索引里到底有什么（坑 62 / 待办 29 的可见性那一半）。

为什么需要它：这个项目出过一个「安静」的问题 —— 索引里 286 块，160 块来自
DoD 探针源，比真语料还多，而**没有任何一个地方能看出这件事**。
总块数只会变大，变大在报告里不像错误，只像「语料在长」。

更糟的是它顺着判分口径咬人：标注判分是 `set(top_ids) & set(evidence_ids)` 交集，
所以同文副本数就是标注成本。副本 22 份时，标一条要填 22 个锚点，
而每跑一次回归变成 23 份。**基准自己在动**，而「分数掉了」既可能是系统退化，
也可能只是又跑了一次 verify —— 这两件事的处置完全相反。

所以这里不判对错，只把三个数摆出来：**谁贡献了多少块、同文最多几份、退役挡掉了多少**。
三个数一起看，才能回答「现在这批索引能不能拿来标注」。

退出码：0 = 没有需要人处理的事；1 = 有（写入方式见输出的建议）。
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
for p in (str(DATA_MODEL), str(PLATFORM)):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import lexical_index as lx  # noqa: E402

# 测试源在服务视图里占到这个比例就该看人一眼。10% 不是科学常数，
# 是「用户问十个问题，至少九个答的是真文档」这个体验底线。
TEST_SHARE_WARN = 0.10


def ready_by_source() -> tuple[str | None, list[dict]]:
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT index_release_id, chunk_count FROM idx.index_release "
            "WHERE state = 'ready' LIMIT 1"
        ).fetchone()
        if not row:
            return None, []
        rid = row[0]
        rows = conn.execute(
            """
            SELECT coalesce(source_id, '<NULL:老批次>') AS sid, count(*) AS n
              FROM idx.chunk_lexical WHERE index_release_id = %s
             GROUP BY 1 ORDER BY 2 DESC
            """,
            (rid,),
        ).fetchall()
        dup = conn.execute(
            "SELECT coalesce(max(n), 0) FROM ("
            "  SELECT text, count(DISTINCT asset_id) AS n"
            "    FROM idx.chunk_lexical WHERE index_release_id = %s GROUP BY 1) x",
            (rid,),
        ).fetchone()[0]
    return rid, [{"source_id": s, "chunks": int(n)} for s, n in rows] + [{"_dup": int(dup)}]


def retired_summary() -> dict:
    with lx.pg_conn() as conn:
        n_assets = conn.execute("SELECT count(*) FROM idx.retired_asset").fetchone()[0]
        last = conn.execute(
            "SELECT reason, retired_by, retired_at FROM idx.retired_asset "
            "ORDER BY retired_at DESC LIMIT 1"
        ).fetchone()
    return {
        "assets": int(n_assets),
        "reason": last[0] if last else "",
        "by": last[1] if last else "",
        "at": last[2].isoformat() if last else "",
    }


def gate_breakdown() -> dict:
    """把「银层全量 − 服务视图」这个差额拆成两笔：serving 闸挡的、退役闸挡的。

    ── 为什么必须拆（坑 90）─────────────────────────────────────────────
    原来这里只打一行「退役 119 个资产，服务视图少收 432 块」，而 432 里
    **一块都不是退役挡的** —— 全部来自 `serving: false` 的探针源（`seed_verify`），
    整源被 `serving` 白名单挡在外面。退役的 119 条记录作用在同一批资产上，
    所以它们一个块也没额外挡住。那句归因把 serving 的功劳记在了退役头上。

    拆开的理由是**处置相反**：
      serving 挡的是「本来就不该被搜到」的源 → 差额大是健康的，别管它；
      退役挡的是「该在服务里、但这一份不该」的资产 → 差额大说明治理跑偏，
      要么 `--keep` 调错了，要么有人的重复副本没治。
    一个数混着两种含义时，看到它的人只能猜；而猜的方向恰好相反。
    """
    try:
        from serve import retire as rt

        info = rt.inert()
    except Exception as e:  # noqa: BLE001 —— 体检不该因为连不上 Trino 整场挂掉
        return {"ok": False, "error": str(e)[:80], "inert": 0, "effective": 0, "by_gate": {}}

    chunks = info.get("chunks") or {}
    by_gate = {
        "retired_serving_off": sum(chunks.get(a, 0) for a in info["inert"]),
        "retired_serving_on": sum(chunks.get(a, 0) for a in info["effective"]),
    }
    return {
        "ok": True,
        "inert": len(info["inert"]),
        "effective": len(info["effective"]),
        "unknown": len(info["unknown"]),
        "by_gate": by_gate,
    }


def report() -> tuple[list[str], int]:
    lines: list[str] = []
    warns: list[str] = []
    now = datetime.now().strftime("%Y-%m-%d %H:%M")

    rid, ready = ready_by_source()
    if not rid:
        return ["没有 ready 批次。先 `make index`。"], 1

    dup = next((r["_dup"] for r in ready if "_dup" in r), 0)
    ready = [r for r in ready if "_dup" not in r]
    total_ready = sum(r["chunks"] for r in ready) or 1

    lines.append(f"语料体检  {now}")
    lines.append(f"服务视图  {rid}（{total_ready} 块）")
    lines.append("")
    lines.append(f"  {'源':<16}{'块数':>6}{'占比':>8}")
    for r in ready:
        lines.append(f"  {r['source_id']:<16}{r['chunks']:>6}{r['chunks'] / total_ready:>7.0%}")

    # 全量（含退役）对照 —— 差距要拆成两笔账，不能一句「退役挡掉的」
    full = {r["source_id"]: r for r in lx.chunk_counts_by_source()}
    full_total = sum(r["chunks"] for r in full.values())
    ret = retired_summary()
    blocked = full_total - total_ready
    br = gate_breakdown()

    lines.append("")
    lines.append(f"全量语料  {full_total} 块（银层，含已退役）")
    if br["ok"]:
        retired_blocked = br["by_gate"]["retired_serving_on"]
        lines.append(
            f"差额      {blocked} 块 ＝ serving 闸挡掉 {blocked - retired_blocked}"
            f" ＋ 退役闸挡掉 {retired_blocked}"
        )
        lines.append(
            f"退役清单  {ret['assets']} 条：有效 {br['effective']}"
            f" ｜ 空转 {br['inert']}（资产属于 serving:false 的源，serving 闸已整源挡住）"
        )
    else:
        lines.append(f"差额      {blocked} 块（拆解失败：{br['error']}）")
        lines.append(f"退役      {ret['assets']} 个资产")
    if ret["assets"]:
        lines.append(f"          {ret['at'][:10]} by {ret['by']}：{ret['reason'][:48]}")
    lines.append(f"同文副本  最多 {dup} 份（1 是健康值；这就是标一条要填几个锚点）")

    # ── 判断 ──
    lines.append("")
    from ingest import registry

    testing = set(registry.test_sources())
    test_chunks = sum(r["chunks"] for r in ready if r["source_id"] in testing)
    share = test_chunks / total_ready
    if share > TEST_SHARE_WARN:
        warns.append(
            f"服务视图里 {test_chunks} 块（{share:.0%}）来自测试源 {sorted(testing)} —— "
            f"这些块会被真实用户检索到。治本办法是写真文档（待办 18），"
            f"临时办法是 make retire 退役到可接受比例"
        )
    if dup > 1:
        warns.append(
            f"最大同文副本 {dup} 份 —— 判分是交集，标一条要填 {dup} 个锚点。"
            f"如果它们是测试探针造成的，make retire suggest 看建议"
        )
    if blocked >= full_total * 0.5 and ret["assets"]:
        # 差额过半本身不一定是问题：如果它全由 serving 闸造成，说明探针被正确隔离了。
        # 只有当「退役闸真的挡了过半」时，才是治理跑偏（拿退役当数据治理用）。
        if br["ok"] and br["by_gate"]["retired_serving_on"] >= full_total * 0.5:
            warns.append(
                f"退役闸挡掉了过半的块（{br['by_gate']['retired_serving_on']}/{full_total}）"
                f"—— 退役是给少量资产用的，不是数据治理的替代品"
            )
    if br["ok"] and br["inert"]:
        warns.append(
            f"退役清单里有 {br['inert']} 条空转记录（资产属于 serving:false 的源，"
            f"serving 闸已整源挡住，它们一块也没挡）—— 清掉：make retire-gc"
        )

    if not warns:
        lines.append("✓ 没有需要处理的事。")
        return lines, 0

    lines.append("⚠ 需要人看一眼：")
    for w in warns:
        lines.append(f"  · {w}")
    return lines, 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="语料体检：索引里到底有什么")
    ap.parse_args(argv)
    lines, code = report()
    print("\n".join(lines))
    return code


if __name__ == "__main__":
    raise SystemExit(main())

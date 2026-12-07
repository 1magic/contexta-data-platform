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

    # 全量（含退役）对照 —— 差距就是退役挡掉的
    full = {r["source_id"]: r for r in lx.chunk_counts_by_source()}
    full_total = sum(r["chunks"] for r in full.values())
    ret = retired_summary()
    blocked = full_total - total_ready

    lines.append("")
    lines.append(f"全量语料  {full_total} 块（银层，含已退役）")
    lines.append(f"退役      {ret['assets']} 个资产，服务视图少收 {blocked} 块")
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
        warns.append(
            f"退役挡掉了过半的块（{blocked}/{full_total}）—— 这通常说明退役清单在替"
            f"「清理测试数据」干活。退役是给少量资产用的，不是数据治理的替代品"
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

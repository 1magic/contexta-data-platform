"""退役清单：让资产退出服务视图，而不销毁数据（坑 62 / 待办 29 的回收路径）。

问题长这样：`seed_verify` 每跑一次 DoD 就往 `_verify/<时间戳>/` 造探针文档，
`lexprobe.md` 的正文每次一模一样（时间戳只写在标题里）。跑 22 次回归之后，
一句话在语料里有 22 份副本，而标注判分是 `set(top_ids) & set(evidence_ids)` **交集** ——
标一条 case 要把 22 个锚点全填，明天它们变成 23 个。

三条路，选了第三条：

  · 删 raw 行 —— 不行。raw 是只追加的审计层，「当时接进来了什么」是它唯一的职责，
    测试留下的东西也是账。
  · 让索引整个不收测试源 —— 试过，不行。DoD 里有几处断言测的正是
    「新造的文档能不能被检索到」，那是生产路径，探针只是它的输入。
  · **退役到 asset 粒度** —— 留最新一份，退役旧的。raw/silver 不动，
    索引不再收它们；回滚就是删一行。

这里刻意不做的事：**不自动退役真语料里的重复**。
`serving: false` 的源才是建议的作用域 —— 自动脚本碰真数据的那一天，
就是「检索结果里少了一份文档，而没人知道为什么」的那一天。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
for p in (str(DATA_MODEL), str(PLATFORM)):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import lexical_index as lx  # noqa: E402

def _who() -> str:
    """谁退役的。这个字段的价值全在「出问题能找到人问」，所以不能落成 unknown。"""
    return os.environ.get("CONTEXTA_RETIRED_BY") or os.environ.get("USER") or "unknown"


DEFAULT_BY = _who()


def retire(asset_ids: list[str], reason: str, by: str = DEFAULT_BY) -> int:
    """把资产加进退役清单。返回本次新增行数（已退役的跳过，所以重跑是幂等的）。"""
    if not asset_ids:
        return 0
    if len(reason.strip()) < 8:
        raise ValueError(f"退役理由太短：{reason!r} —— 三个月后看它的人靠这句话判断能不能恢复")
    with lx.pg_conn() as conn:
        n = 0
        for aid in asset_ids:
            n += conn.execute(
                """
                INSERT INTO idx.retired_asset (asset_id, reason, retired_by)
                VALUES (%s, %s, %s)
                ON CONFLICT (asset_id) DO NOTHING
                """,
                (aid, reason.strip(), by),
            ).rowcount
        conn.commit()
    return n


def unretire(asset_id: str) -> bool:
    """回滚单个退役。True = 真的删掉了一行。"""
    with lx.pg_conn() as conn:
        n = conn.execute("DELETE FROM idx.retired_asset WHERE asset_id = %s", (asset_id,)).rowcount
        conn.commit()
    return n > 0


def list_retired() -> list[dict]:
    with lx.pg_conn() as conn:
        rows = conn.execute(
            "SELECT asset_id, reason, retired_by, retired_at "
            "FROM idx.retired_asset ORDER BY retired_at DESC"
        ).fetchall()
    return [
        {"asset_id": a, "reason": r, "retired_by": b, "retired_at": t.isoformat()}
        for a, r, b, t in rows
    ]


def suggest(source_ids: list[str] | None = None, *, keep: int = 1) -> dict:
    """找出「同文多份」的资产，算出一组「保留」的资产（其余建议退役）。

    ── 为什么是「按资产覆盖」而不是「按文本分组各留最新」──
    第一版就是后者，跑出来 5 组、107 个待退役，而且**每组留的是不同资产**：
    「第三段」那组留 doc_e8a4…、「E-1042」那组留 doc_6289…。
    退役是按 asset 走的，一个资产要么全在要么全走 —— 于是这 5 个「保留者」
    会互相把对方的内容带回来，退役 107 个之后副本数几乎没降。
    症状很隐蔽：数字动了，问题没解决。

    所以这里当一个**集合覆盖**问题解：每组缺一份，选一个资产尽量同时补齐多组。
    22 份 lexprobe 的正文五段完全一样，所以选 1 个资产就补齐全部 5 组，
    其余 21 个全退役 —— 这才是人手工做会得到的答案。

    「最新」按 object_uri 字典序。探针 URI 里带 `YYYYMMDDTHHMMSS`，字典序即时间序，
    不用读 mtime，也不会因为文件系统时区出岔子。

    返回 {"groups": [...], "keep": [...], "retire": [...], "copies_before": n}。
    """
    from trino.dbapi import connect
    from ingest import registry

    if source_ids is None:
        source_ids = registry.test_sources()
    if not source_ids:
        return {"groups": [], "keep": [], "retire": [], "copies_before": 0}

    conn = connect(
        host=os.environ.get("TRINO_HOST", "localhost"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="contexta",
        catalog="iceberg",
        schema="silver",
    )
    cur = conn.cursor()
    src = ", ".join(f"'{s}'" for s in source_ids)

    # 每个「重复文本」→ 拥有它的资产集合
    cur.execute(
        f"""
        SELECT c.text, array_agg(DISTINCT c.asset_id) AS assets
          FROM {lx.CHUNK_TABLE} c
         WHERE c.source_id IN ({src})
         GROUP BY c.text
        HAVING count(DISTINCT c.asset_id) > {keep}
        """
    )
    # **先剔掉已经退役的**。漏了这一步会出两个错，而且都不报错：
    # ① 报告说「待退役 45 个」，其中有 43 个早就退过了 —— 数字虚高，人会以为没生效；
    # ② 更糟的是「保留者」可能选中一个已退役的资产 —— 那组在索引里就一份都不剩了。
    # 第 ② 种不会让任何断言变红（索引照建），只会让某句话从检索里消失。
    with lx.pg_conn() as _c:
        already = {r[0] for r in _c.execute("SELECT asset_id FROM idx.retired_asset").fetchall()}
    groups = [
        (t or "", [a for a in assets if a not in already])
        for t, assets in cur.fetchall()
    ]
    groups = [(t, a) for t, a in groups if len(a) > keep]

    # 资产 → 最新 URI（用来打破平手：同样的覆盖度，留新的）
    cur.execute(
        f"""
        SELECT asset_id, max(object_uri) AS newest
          FROM {lx.CHUNK_TABLE} c
         WHERE c.source_id IN ({src})
         GROUP BY asset_id
        """
    )
    newest = {a: u for a, u in cur.fetchall()}

    # 贪心集合覆盖：每次挑「还能补上最多未覆盖组」的资产，平手留最新的
    uncovered = [set(a) for _, a in groups]
    need = [max(0, keep)] * len(groups)
    chosen: list[str] = []
    while any(need):
        best, best_gain = None, 0
        for aid in {a for grp in uncovered for a in grp}:
            gain = sum(1 for i, grp in enumerate(uncovered) if need[i] and aid in grp)
            if gain > best_gain or (gain == best_gain and gain and
                                    newest.get(aid, "") > newest.get(best or "", "")):
                best, best_gain = aid, gain
        if not best:
            break
        chosen.append(best)
        for i, grp in enumerate(uncovered):
            if need[i] and best in grp:
                grp.discard(best)
                need[i] -= 1

    all_assets = {a for _, grp in groups for a in grp}
    out_groups = [
        {
            "text": t[:40],
            "copies": len(grp),
            "keep": [a for a in chosen if a in grp],
        }
        for t, grp in groups
    ]
    out_groups.sort(key=lambda d: d["copies"], reverse=True)
    return {
        "groups": out_groups,
        "keep": chosen,
        "retire": sorted(all_assets - set(chosen)),
        "copies_before": max((g["copies"] for g in out_groups), default=1),
    }


def stats() -> dict:
    with lx.pg_conn() as conn:
        n = conn.execute("SELECT count(*) FROM idx.retired_asset").fetchone()[0]
        rid = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready' LIMIT 1"
        ).fetchone()
        return {"retired": n, "ready_release": rid[0] if rid else None}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="退役清单：让资产退出服务视图（不删数据）")
    sub = ap.add_subparsers(dest="cmd", required=True)

    sub.add_parser("list", help="看退役了哪些")
    sub.add_parser("stats", help="只看计数")

    s = sub.add_parser("suggest", help="找出同文多份的资产组（默认只扫测试源）")
    s.add_argument("--apply", action="store_true", help="真的写进退役清单")
    s.add_argument("--keep", type=int, default=1, help="每组保留最新几份（默认 1）")
    s.add_argument("--reason", default="", help="--apply 时必填，写清为什么")

    u = sub.add_parser("undo", help="撤销退役：undo <asset_id>")
    u.add_argument("asset_id")

    args = ap.parse_args(argv)

    if args.cmd == "list":
        rows = list_retired()
        if not rows:
            print("退役清单是空的。")
            return 0
        for r in rows:
            print(f"{r['asset_id']}  {r['retired_at'][:19]}  {r['retired_by']}")
            print(f"    {r['reason']}")
        return 0

    if args.cmd == "stats":
        print(json.dumps(stats(), ensure_ascii=False))
        return 0

    if args.cmd == "undo":
        print("已撤销，" if unretire(args.asset_id) else "本来就不在清单里，",
              f"下次重建索引生效：make index")
        return 0

    res = suggest(keep=args.keep)
    groups, retire_ids = res["groups"], res["retire"]
    if not groups:
        print("没有需要退役的同文副本。")
        return 0
    print(f"{len(groups)} 组同文多份，最大副本 {res['copies_before']} 份；"
          f"保留 {len(res['keep'])} 个资产，待退役 {len(retire_ids)} 个（每组至少留 {args.keep} 份）：\n")
    for g in groups[:8]:
        print(f"  ×{g['copies']}  「{g['text']}」  留 {', '.join(g['keep']) or '—'}")
    if len(groups) > 8:
        print(f"  …… 其余 {len(groups) - 8} 组")

    if not args.apply:
        print("\n（预览，没写库。真要写：加 --apply --reason \"...\"）")
        return 0
    if not args.reason:
        print("\n[拒绝] --apply 必须带 --reason：一张影响检索结果的表，不该有没写理由的行。")
        return 2
    print(f"\n写入 {retire(retire_ids, args.reason)} 行。下次重建索引生效：make index")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

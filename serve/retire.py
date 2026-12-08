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
from datetime import datetime, timezone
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


def stale_batches(source_ids: list[str] | None = None, *, keep_batches: int = 3) -> dict:
    """按**批次目录**退役：测试源只保留最新的 N 个批次目录，其余全退。

    为什么还需要这一条：`suggest()` 治的是「同文副本」（同一句话多份），
    而 `m2` 每轮造 3 份**内容各不相同**的文档 —— 它们不是副本，suggest 抓不到。
    于是总量照涨：一轮回归 +15 块左右，`make corpus-check` 里 seed_verify 那一行的
    占比从 7% 一路涨到 22%。副本问题解决了，膨胀问题没有。

    判据区别：suggest 问「这句话重复了吗」，prune 问「这批探针还留着干什么」。
    探针的价值在**它被造出来的那一轮**（那一轮的断言用它），之后它就是历史。

    仍然只扫 `serving: false` 的源。keep_batches 默认 3 不是 1：
    同一个 verify 里 m2 / m9 / m13 三个探针落在三个不同时间戳目录，
    只留 1 个会把另外两个当场退掉，而它们的断言还在后面等着。
    """
    from trino.dbapi import connect
    from ingest import registry

    if source_ids is None:
        source_ids = registry.test_sources()
    if not source_ids:
        return {"keep": [], "retire": [], "batches": 0}

    conn = connect(
        host=os.environ.get("TRINO_HOST", "localhost"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="contexta",
        catalog="iceberg",
        schema="silver",
    )
    cur = conn.cursor()
    with lx.pg_conn() as _c:
        already = {r[0] for r in _c.execute("SELECT asset_id FROM idx.retired_asset").fetchall()}

    keep_ids: list[str] = []
    drop_ids: list[str] = []
    n_batches = 0
    for sid in source_ids:
        spec = registry.load(sid)
        # 必须带 s3:// 前缀：object_uri 是带协议的完整 URI，
        # 只截 `contexta-landing/_verify` 会剩下 `/_verify/2026...`，
        # 于是每个资产都被归到同一个「批次」`_verify` —— 全部算成本批，
        # 一个都不退。这种错不会报错，只会打印「1 个批次目录」，看着还挺合理。
        prefix = f"s3://{spec.root}".rstrip("/")
        cur.execute(
            f"""
            SELECT DISTINCT asset_id, object_uri
              FROM {lx.CHUNK_TABLE}
             WHERE source_id = '{sid}'
            """
        )
        per_batch: dict[str, list[str]] = {}
        for aid, uri in cur.fetchall():
            # 批次目录 = 源 root 之后的第一段。取不到（URI 形状变了）就跳过这个资产 ——
            # 宁可少退，也不要按错误的切分把真数据划进「旧批次」。
            rest = (uri or "")[len(prefix):].lstrip("/")
            batch = rest.split("/", 1)[0] if "/" in rest else ""
            if not batch:
                continue
            per_batch.setdefault(batch, []).append(aid)

        batches = sorted(per_batch, reverse=True)   # 时间戳目录，字典序即时间序
        n_batches += len(batches)
        for b in batches[:keep_batches]:
            keep_ids += [a for a in per_batch[b] if a not in already]
        for b in batches[keep_batches:]:
            drop_ids += [a for a in per_batch[b] if a not in already]

    return {
        "keep": sorted(set(keep_ids)),
        "retire": sorted(set(drop_ids)),
        "batches": n_batches,
    }


def inert() -> dict:
    """找出**空转**的退役记录：它们挡的资产，`serving` 闸早就整源挡掉了。

    ── 判据 ──────────────────────────────────────────────────────────────
    一条退役记录**有效**，当且仅当它指向的资产属于 `serving: true` 的源。
    落在 `serving: false` 的源上时，它一个块也没挡住 —— 那道闸比它粗、比它早、
    也不随资产变化。两道闸覆盖同一批资产时，细的那条是空转。

    ── 为什么这件事需要一条命令，而不是靠人记住 ──────────────────────────
    `retire suggest` 和 `retire prune` 的默认作用域都是 `registry.test_sources()`，
    也就是 `serving: false` 的源。而 `serving` 硬过滤（待办 30）做了之后，
    这个作用域上的每一条退役记录都不再改变索引 —— 但 `prune-verify` 每轮回归
    照旧在写，于是表只涨不落：2026-12-08 实测 119 条，**119 条全空转**，
    而 `corpus-check` 还在报「退役挡掉了 432 块」（那句话把 serving 的功劳
    算给了退役，见坑 90）。

    空转不是错，是**被取代**：它曾经真的在挡（serving 闸之前）。留着它的问题是
    账本开始撒谎 —— 一个 119 行的表，作用为零，却让体检报告看起来「有治理」。

    返回 {"inert": [...], "effective": [...], "unknown": [...]}：
      inert      该清的（资产属于 serving:false 的源）
      effective  该留的（资产属于 serving:true 的源 —— 这才是退役的正当用法）
      unknown    在 silver 里查不到源的（历史脏数据），不动
    """
    from trino.dbapi import connect

    from ingest import registry

    rows = list_retired()
    if not rows:
        return {"inert": [], "effective": [], "unknown": []}

    ids = [r["asset_id"] for r in rows]
    conn = connect(
        host=os.environ.get("TRINO_HOST", "localhost"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="contexta",
        catalog="iceberg",
        schema="silver",
    )
    cur = conn.cursor()
    quoted = ", ".join("'" + a.replace("'", "''") + "'" for a in ids)
    cur.execute(
        f"SELECT asset_id, source_id, count(*) FROM {lx.CHUNK_TABLE} "
        f"WHERE asset_id IN ({quoted}) GROUP BY 1, 2"
    )
    src_of: dict[str, str] = {}
    chunks_of: dict[str, int] = {}
    for aid, sid, n in cur.fetchall():
        src_of[aid] = sid
        chunks_of[aid] = chunks_of.get(aid, 0) + int(n)

    inert_ids: list[str] = []
    effective_ids: list[str] = []
    unknown_ids: list[str] = []
    for aid in ids:
        sid = src_of.get(aid)
        if not sid:
            unknown_ids.append(aid)
            continue
        try:
            spec = registry.load(sid)
        except Exception:  # noqa: BLE001 —— 源已从注册表移除，按「查不到」处理
            unknown_ids.append(aid)
            continue
        (effective_ids if spec.serving else inert_ids).append(aid)

    return {
        "inert": sorted(inert_ids),
        "effective": sorted(effective_ids),
        "unknown": sorted(unknown_ids),
        # 每条记录「曾经挡住多少块」—— 用来把体检报告里的差额拆成两笔。
        "chunks": chunks_of,
    }


def gc(*, apply: bool = False, out: Path | None = None) -> dict:
    """清掉空转的退役记录。默认只预览，`apply=True` 才删。

    删之前把整行导出到文件：退役记录里 `reason` 是「当初为什么这么判」，
    那是有价值的判断痕迹，删掉就再也想不起来。**导出比备份便宜，也比后悔便宜。**

    为什么删是安全的：这些资产本来就进不了索引（`serving: false` 整源挡着），
    删掉记录不改变任何一个块。可验证的判据是「删完重建，块数一模一样」。
    """
    res = inert()
    targets = res["inert"]
    if not apply or not targets:
        return {**res, "deleted": 0, "backup": None}

    path = out or (
        PLATFORM / ".backups" / f"retired_gc_{datetime.now(timezone.utc):%Y%m%dT%H%M%S}.json"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    keep = [r for r in list_retired() if r["asset_id"] in set(targets)]
    path.write_text(json.dumps(keep, ensure_ascii=False, indent=2), encoding="utf-8")
    with lx.pg_conn() as conn:
        n = conn.execute(
            "DELETE FROM idx.retired_asset WHERE asset_id = ANY(%s)", (targets,)
        ).rowcount
        conn.commit()
    return {**res, "deleted": n, "backup": str(path)}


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

    pr = sub.add_parser("prune", help="按批次目录退役：测试源只留最新 N 批")
    pr.add_argument("--keep-batches", type=int, default=3)
    pr.add_argument("--apply", action="store_true")
    pr.add_argument("--reason", default="")

    g = sub.add_parser("gc", help="清掉空转的退役记录（作用在 serving:false 源上的那些）")
    g.add_argument("--apply", action="store_true", help="真的删；不加只预览")
    g.add_argument("--out", default="", help="导出路径（默认 platform/.backups/…json）")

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

    if args.cmd == "gc":
        res = gc(apply=args.apply, out=Path(args.out) if args.out else None)
        print(
            f"空转 {len(res['inert'])} 条（资产属于 serving:false 的源，serving 闸已整源挡住）"
            f" ｜ 有效 {len(res['effective'])} 条 ｜ 查不到源 {len(res['unknown'])} 条"
        )
        if not args.apply:
            if res["inert"]:
                print("（预览，没删。真要删：加 --apply —— 删前会自动导出一份 json）")
            return 0
        print(f"已删 {res['deleted']} 行，导出 {res['backup']}")
        print("索引不受影响（这些资产本来就进不了服务视图）。想验证：make corpus-check")
        return 0

    if args.cmd == "prune":
        res = stale_batches(keep_batches=args.keep_batches)
        print(f"{res['batches']} 个批次目录，保留最新 {args.keep_batches} 个："
              f"留 {len(res['keep'])} 个资产，待退役 {len(res['retire'])} 个")
        if not args.apply:
            print("（预览，没写库。真要写：加 --apply --reason \"...\"）")
            return 0
        if not args.reason:
            print("[拒绝] --apply 必须带 --reason。")
            return 2
        n = retire(res["retire"], args.reason)
        print(f"写入 {n} 行。下次重建索引生效：make index")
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

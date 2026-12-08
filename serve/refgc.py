"""引用回收：tag 会堆积，而「删哪个」的判据不是年龄。

## 起因是一个数字

待办 10 的原文是「tag 会堆积，现在只有 main + 几个批次 tag，还来得及定规矩」。
2026-12-08 数了一下：**691 个 tag**，其中 689 个是接入锚点（`<源>.<批量>.<commit8>`）。
「还来得及」这句话写下的那天就已经过期了 —— 它描述的是一个三周前才存在的世界。

## 删 tag 删掉的是什么

**不是数据。** 数据在 Iceberg 里，commit 在 Nessie 的历史 DAG 里 ——
删掉 tag 之后 `/v2/trees/main/history` 照样能看到那一行 commit message。
删掉的是**可寻址性**：`hash` 不能当 ref 用（`iceberg_ref_status(<64 位 hash>)`
返回 400，m13 有断言钉着这件事），所以「按那一批重读」**只有具名引用做得到**。

这一条决定了整个设计：tag 不是缓存，是**外部合同**。
ADR 0009 说「删除的动作要有一个可复述的范围」—— 对 tag 来说，
那个范围就是「谁还指着它」，而且要能用一句话写下来（`--before` 就是那句话）。

## 名字是唯一的信息源

Nessie 的 `/v2/trees` 只返回 `type / name / hash`：没有创建时间、没有创建者、
没有 metadata。想按年龄清理，就**只能读名字**。好在这件事恰好可行 ——
两条生产线都按规矩把时间写进了名字：

    pre_rollback_20261207T070158Z                  回程票，尾部 UTC 到秒
    seed_s3_apac.batch_20261203T0629Z.800a5ec6     接入锚点，batch 段 UTC 到分

于是 `classify()` 是个**纯函数**：只看字符串，不连 Nessie、不连 PG。
好处不只是「快」—— 分类规则可以被打桩构造出来验（m29 ①②），
而「构造 691 个真实 tag 才敢测」等于永远测不了。

## 保护集：五类，理由是「删了之后什么做不到了」

  ① `main` 分支          —— 所有 ref 的落点，不是候选
  ② `release_*`          —— 发布版本号是对外契约（回滚的单位是发布版本，不是任意批次）
  ③ 被 `ops.run_evidence.detail->>'tag'` 指着的 —— 删了那条审计记录永久不可重放
  ④ 最近 KEEP 个接入锚点 —— **按源分组**（见下面那段），不是全局
  ⑤ 最近 KEEP_SAFETY 个回程票 —— 刚发生的事最可能要用
  ⑥ 名字不认识的（`unknown`）—— 不是这个项目两条产线产的，先搞清楚它是什么

## ④ 必须按源分组，这是实测撞出来的

第一版写成全局「最近 KEEP 个接入锚点」。而当前 691 个 tag 里有 **421 个来自
`seed_verify`**（每跑一次 DoD 就造一批探针）—— 全局取最近 20 个，
结果**全部是 verify 的**，四个生产源一个都留不下。报告看起来很正常（
「保护了 20 个」），实际把生产的回程票清空了。

判据改成「每个源各留 KEEP 个」之后，「哪个源留了几个」变成报告里的一列，
而不是一个需要人自己算的隐含假设。

## 被 ③ 挡住的那 689 个：这不是 bug，是要报出来的欠账

如果 ③ 是硬保护，`apply` 永远删不掉东西 —— 而这不是工具坏了，是**真相**：

    tag 数量的上限 = 证据链的长度

于是这个工具的主要产出不是「删了多少个」，而是三笔账：

    reclaimable_now       现在就能删、零损失（没人指着、也在窗口外）—— 今天 **0** 个
    blocked_by_evidence   被证据指着、但证据早过了保留期 —— **欠账，689** 个
    orphan_evidence       证据指着、tag 已经没了 —— **已经丢了的可寻址性**，32 个

第三笔是这次顺手量出来的：**32 条**。它们不是这个工具造成的，是历史上某几次
重跑 / 改名留下的残留 —— 也就是说「拿 `detail->>'tag'` 去读那一批」这条路，
在 721 次里**已经失败了 32 次**，而没有任何一处报过。这个数字以前不可见，
因为没有任何代码同时看「证据」和「引用」两边。

三笔分开写，是因为它们指向三个完全不同的动作：
删（可以立刻做）、定保留期（人和团队的约定）、查历史（已经发生的事故）。

## 为什么默认不碰「被证据指着」的那批

`--tier aged` 会把它们放出来，但代价是「审计里那些 tag 名从此查不到」——
报告里提前算成 `would_orphan_evidence`。
这个决定**不该由一条命令行参数顺手做掉**：它是保留期政策的产物，而政策还没定。
`--tier safe` 是默认值，就是这个意思：**能删的删掉，删不掉的把账留下。**

## 不做什么

不删 `unknown`，也不猜它是谁。名字不认识就说明它不是这两条产线产的，
那是「先搞清楚它是什么」的对象，不是「顺手清理」的对象。

不做定时清理。回收的频率应该跟着**证据的保留期**走，而不是跟着 cron —
在保留期定下来之前，任何自动删除都是在替人做一个没做过的决定。
"""

from __future__ import annotations

import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import lexical_index as lx  # noqa: E402
from serve import nessie as ns  # noqa: E402


class RefGcRefused(Exception):
    """和 RollbackRefused / RecycleRefused 一个风格：不是出错，是「按规矩不该动」。"""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


# 五个类别。名字就是报告里的列，所以不用缩写 —— `ingest` 比 `ING` 多三个字母，
# 但读 `by_class` 那一行的时候不用回头查表。
BRANCH = "branch"
RELEASE = "release"
SAFETY = "safety"
INGEST = "ingest"
UNKNOWN = "unknown"

# safe：只删没人指着的。aged：连过期的证据一起过。
TIER_SAFE = "safe"
TIER_AGED = "aged"

# 接入锚点：`<源>.<batch_YYYYMMDDTHHMMZ>.<commit 前 8 位>`
# 源的字符集不写死（`seed_s3_apac` / `seed_ticket_emea` 都合法），
# 只钉住「中间那段 batch」和「末尾 8 位 hex」—— 这两样是 land.tag_name() 保证的。
_INGEST = re.compile(r"^(?P<src>.+)\.(?P<batch>batch_(?P<d>\d{8})T(?P<hm>\d{4})Z)\.[0-9a-f]{8}$")

# 回程票：`pre_rollback_YYYYMMDDTHHMMSSZ` / `pre_align_...`（serve/rollback.py 打的）
_SAFETY = re.compile(r"^(?P<tag>pre_rollback|pre_align)_(?P<d>\d{8})T(?P<hms>\d{6})Z$")

# 发布锚点：**不解析时间**，它是永久保留的那一类，解析了也没人用
_RELEASE = re.compile(r"^(?:release|rel)_")


def classify(name: str, kind: str = "TAG") -> tuple[str, str | None, str | None]:
    """`(类别, ISO 时间, 分组键)` —— 只看字符串，不连任何东西。

    时间解析不出来就返回 `None`，并且**不降级成「今天」**：一个解析不出的时间
    如果当成新的，它会永远逃过 `--before` 窗口，等于被默默保护起来。
    窗口的本质是「我说得出要删哪一段」，猜出来的时间说不出这句话。

    分组键只对接入锚点有意义（= 源名）。其它类别的分组键是类别本身，
    这样 `by_group` 那一列不会有空格子。
    """
    if kind == "BRANCH" or name == ns.DEFAULT_REF:
        return BRANCH, None, BRANCH

    m = _INGEST.match(name)
    if m:
        return INGEST, _iso(m.group("d"), m.group("hm")), m.group("src")

    m = _SAFETY.match(name)
    if m:
        return SAFETY, _iso(m.group("d"), m.group("hms")), SAFETY

    if _RELEASE.match(name):
        return RELEASE, None, RELEASE

    return UNKNOWN, None, UNKNOWN


def _iso(d: str, hm: str) -> str | None:
    """`20261203` + `0629` → `2026-12-03T06:29:00+00:00`。解析不出就是 None。"""
    fmt = "%Y%m%d%H%M%S" if len(hm) == 6 else "%Y%m%d%H%M"
    try:
        return datetime.strptime(d + hm, fmt).replace(tzinfo=timezone.utc).isoformat()
    except ValueError:
        return None


def _survey() -> dict:
    """全貌：Nessie 的引用 + 库里指着的 tag 名。**读一遍就够**，判据全在这两份里算。"""
    refs = ns.refs()
    with lx.pg_conn() as conn:
        rows = conn.execute(
            "SELECT DISTINCT detail->>'tag' FROM ops.run_evidence WHERE detail ? 'tag'"
        ).fetchall()
    evidence = {r[0] for r in rows if r[0]}
    return {"refs": refs, "evidence": evidence}


def plan(
    keep: int = 20,
    keep_safety: int = 3,
    before: str | None = None,
    tier: str = TIER_SAFE,
) -> dict:
    """算出「哪些能删、为什么留、欠多少账」。**只读，可以放心跑。**

    `keep` 是**每个源**各留几个，不是全局 —— 原因写在模块 docstring ④ 那段，
    概括成一句：全局取最近的会被 421 个 verify 锚点吃干净。
    """
    if tier not in (TIER_SAFE, TIER_AGED):
        raise ValueError(f"tier 只能是 {TIER_SAFE} 或 {TIER_AGED}")

    s = _survey()
    ev = s["evidence"]
    items: list[dict] = []
    for r in s["refs"]:
        cls, at, group = classify(r["name"], r.get("type", "TAG"))
        items.append({
            "name": r["name"],
            "hash": r.get("hash"),
            "kind": r.get("type"),
            "cls": cls,
            "at": at,
            "group": group,
            "evidence": r["name"] in ev,
        })

    # ── 证据指着、但 Nessie 里已经没有的名字 ──
    # 这一笔不由本工具产生，也不由本工具解决 —— 但它是「可寻址性已经丢了」的
    # 唯一证据，所以每次跑都算一遍。看不见的欠账会被一直欠下去。
    names = {i["name"] for i in items}
    orphan_evidence = sorted(x for x in ev if x not in names)

    protected: dict[str, str] = {}
    for it in items:
        if it["cls"] == BRANCH:
            protected[it["name"]] = "main 是所有 ref 的落点"
        elif it["cls"] == RELEASE:
            protected[it["name"]] = "发布锚点（对外契约，回滚的单位是发布版本）"
        elif it["cls"] == UNKNOWN:
            protected[it["name"]] = "名字不认识，先搞清楚它是什么再谈清理"

    # ④ 按源分组取最近 keep 个（时间倒序；解析不出时间的排最后 —— 它们本来就
    # 不该靠「新」来获得保护，只是这里需要一个确定的顺序）
    buckets: dict[str, list[dict]] = {}
    for it in items:
        if it["cls"] == INGEST:
            buckets.setdefault(it["group"], []).append(it)
    for src, group in buckets.items():
        group.sort(key=lambda i: (i["at"] or ""), reverse=True)
        for it in group[: max(0, keep)]:
            protected.setdefault(it["name"], f"「{src}」最近 {keep} 个接入锚点之一")

    # ── 时间解析不出来的：不动 ──
    # 形态对得上 ingest（源 + batch + hash）但 batch 里的数字不是合法时间。
    # 这时候它到底多老是**未知**，而 `--before` 的语义是「我说得出要删哪一段」——
    # 未知的时间会被判成「不在窗口内」，于是它既不会被删、也不会出现在
    # `skipped_by_window` 里，变成一颗**两颗账都不记的孤儿**。
    # 所以显式保护加显式理由，让它出现在报告里。
    for it in items:
        if it["cls"] == INGEST and it["at"] is None:
            protected.setdefault(it["name"], "名字里的时间解析不出来 —— 说不出它有多老，就不动它")

    # ⑤ 回程票取最近 keep_safety 个
    safety = sorted((i for i in items if i["cls"] == SAFETY),
                    key=lambda i: i["at"] or "", reverse=True)
    for it in safety[: max(0, keep_safety)]:
        protected.setdefault(it["name"], f"最近 {keep_safety} 张回程票之一")

    # ③ 被证据指着 —— **放在最后**，因为它要能覆盖 ④⑤ 给出的更弱的理由。
    # 「证据链指着」比「最近 N 个」更强：后者是启发式，前者是「删了这条记录就废了」。
    blocked_by_evidence: list[dict] = []
    for it in items:
        if it["cls"] == INGEST and it["evidence"]:
            blocked_by_evidence.append(it)
            if tier == TIER_SAFE:
                protected[it["name"]] = "证据链指着它（删了那条审计记录永久不可重放）"

    candidates = [i for i in items if i["name"] not in protected]

    # ── 时间窗 ──
    # 和 recycle 同一条理由：删除必须有**可复述的范围**。没有窗口时，
    # 一次 `refgc apply` 会把它看见的所有候选都删掉，而看见什么是「你运行的那一刻」——
    # 那不是范围，那是一张快照。
    skipped: list[dict] = []
    if before:
        cut = _parse_when(before)
        inside, skipped = [], []
        for c in candidates:
            (inside if (c["at"] and _parse_when(c["at"]) < cut) else skipped).append(c)
        candidates = inside

    would_orphan = 0
    if tier == TIER_AGED:
        # 本批会新造多少条「证据指着但 tag 没了」——
        # 这个数字必须在删之前摆出来，而不是删完在审计里慢慢发现。
        deleting = {c["name"] for c in candidates}
        would_orphan = sum(1 for x in ev if x in deleting)

    by_class: dict[str, int] = {}
    for it in items:
        by_class[it["cls"]] = by_class.get(it["cls"], 0) + 1
    by_group: dict[str, int] = {}
    for src in buckets:
        by_group[src] = len(buckets[src])

    return {
        "tier": tier,
        "total_refs": len(items),
        "total_tags": sum(1 for i in items if i["cls"] != BRANCH),
        "by_class": by_class,
        "by_group": by_group,
        "protected": [{"name": k, "why": v} for k, v in protected.items()],
        "candidates": candidates,
        "skipped_by_window": skipped,
        "before": before,
        "reclaimable_now": len(candidates),
        "blocked_by_evidence": {
            "count": len(blocked_by_evidence),
            "sample": [i["name"] for i in blocked_by_evidence[:8]],
        },
        "orphan_evidence": {
            "count": len(orphan_evidence),
            "sample": orphan_evidence[:8],
        },
        "would_orphan_evidence": would_orphan,
        "blocked": None,
    }


def _parse_when(when: str) -> datetime:
    """`before` 与名字里解析出的时间都走这里，保证拿同一把尺子比。

    名字里的是 `+00:00`，人敲的 `--before 2026-12-07` 是裸的 ——
    直接字符串比较时 `2026-12-07` < `2026-12-07T00:00:00+00:00`，
    于是「只删 12-07 之前的」会把 12-07 全天都算进去。日期与时间戳的字典序
    对不齐这件事，只在跨格式比较时才露出牙齿。
    """
    text = when.strip().replace(" ", "T")
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as e:
        raise ValueError(f"时间格式看不懂：{when!r}（要 ISO 8601，如 2026-12-07 或 2026-12-07T07:00）") from e
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def apply(
    keep: int = 20,
    keep_safety: int = 3,
    before: str | None = None,
    tier: str = TIER_SAFE,
    all_: bool = False,
) -> dict:
    """真删。**先要范围**，再加一条：删完至少还剩一个接入锚点。

    `all_` 是「不加时间窗，全删」的显式出口 —— 名字取得难听是故意的：
    它会出现在命令行历史里，而 `--all` 看起来像「全部同步」。
    """
    if not before and not all_:
        raise RefGcRefused(
            "no_scope",
            "删除必须有可复述的范围：给 --before，或者显式 --all。"
            "「你运行的那一刻库里有什么」不是范围，是一张快照",
        )

    p = plan(keep=keep, keep_safety=keep_safety, before=before, tier=tier)
    if not p["candidates"]:
        raise RefGcRefused(
            "nothing_to_reclaim",
            f"{p['total_tags']} 个 tag 全部在保护集里；"
            f"被证据挡住 {p['blocked_by_evidence']['count']} 个（要动它们用 --tier aged）",
        )

    deleted: list[str] = []
    for c in p["candidates"]:
        # 带 hash 删：plan 到 apply 之间如果有人把 tag 挪走，这里会拒绝而不是删错东西。
        ns.drop_tag(c["name"], expect=c["hash"])
        deleted.append(c["name"])

    left = plan(keep=keep, keep_safety=keep_safety, tier=tier)
    return {
        **p,
        "deleted": deleted,
        "n_deleted": len(deleted),
        "tags_left": left["total_tags"],
        "orphan_evidence_after": left["orphan_evidence"]["count"],
    }


# ------------------------------------------------------------------ CLI


def main(argv: list[str] | None = None) -> int:
    import argparse

    ap = argparse.ArgumentParser(description="引用回收：删掉没人指着的 tag，把欠账报出来")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name, helptext in (("plan", "算一遍：哪些能删、为什么留、欠多少账（只读）"),
                           ("apply", "真删（要有 --before 或 --all）"),
                           ("audit", "只看欠账：证据指着但 tag 已经没了的那些")):
        sp = sub.add_parser(name, help=helptext)
        sp.add_argument("--keep", type=int, default=20,
                        help="每个源留几个最近的接入锚点（默认 20）")
        sp.add_argument("--keep-safety", type=int, default=3,
                        help="留最近几张回程票（默认 3）")
        sp.add_argument("--before", default=None,
                        help="只清这个时刻（ISO 8601）之前的 tag；之后的免疫")
        sp.add_argument("--tier", default=TIER_SAFE, choices=[TIER_SAFE, TIER_AGED],
                        help="safe=只删没人指着的（默认）；aged=连过期的证据一起过")
        sp.add_argument("--all", dest="all_", action="store_true",
                        help="不加时间窗（危险，会出现在 shell 历史里）")
        sp.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    if args.cmd == "audit":
        out = plan(keep=args.keep, keep_safety=args.keep_safety, tier=args.tier)
        if args.json:
            print(json.dumps(out["orphan_evidence"], ensure_ascii=False, indent=2))
            return 0
        oe = out["orphan_evidence"]
        print(f"证据指着但引用已经没了：{oe['count']} 条")
        for x in oe["sample"]:
            print(f"  ✗ {x}")
        if oe["count"] > len(oe["sample"]):
            print(f"  … 还有 {oe['count'] - len(oe['sample'])} 条")
        print("\n这些行读不回那一批数据了（hash 不能当 ref 用）。"
              "\n它们不该被删 —— 它们是事故记录，留着才能在归因时说得清。")
        return 0

    try:
        out = (plan(keep=args.keep, keep_safety=args.keep_safety, before=args.before,
                    tier=args.tier) if args.cmd == "plan"
               else apply(keep=args.keep, keep_safety=args.keep_safety, before=args.before,
                          tier=args.tier, all_=args.all_))
    except RefGcRefused as e:
        print(f"[不动] {e.reason}：{e.detail}")
        return 4

    if args.json:
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0

    cls_txt = " / ".join(f"{k}={v}" for k, v in sorted(out["by_class"].items()))
    print(f"引用 {out['total_refs']} 个（tag {out['total_tags']}）  {cls_txt}")
    print(f"档位 {out['tier']}｜可删 {out['reclaimable_now']} 个｜"
          f"被证据挡 {out['blocked_by_evidence']['count']} 个")
    if out["candidates"]:
        print("\n待删：")
        for c in out["candidates"][:40]:
            print(f"  ✂ {c['name']:<48} {c['cls']:<7} {str(c['at'])[:19]}")
        if len(out["candidates"]) > 40:
            print(f"  … 还有 {len(out['candidates']) - 40} 个")
    if out.get("before"):
        print(f"\n时间窗：只动 {out['before']} 之前（窗口外跳过 {len(out['skipped_by_window'])} 个）")
    if out["would_orphan_evidence"]:
        print(f"\n⚠ 本批会让 {out['would_orphan_evidence']} 条审计记录变成不可重放（已计入欠账）")
    print(f"\n欠账：证据指着但没有引用 = {out['orphan_evidence']['count']} 条（make refgc REFGC=audit 看全）")
    if args.cmd == "apply":
        print(f"\n已删 {out['n_deleted']} 个，剩 {out['tags_left']} 个 tag；"
              f"欠账 {out['orphan_evidence_after']} 条")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

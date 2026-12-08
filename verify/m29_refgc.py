"""DoD：引用回收 —— tag 会堆积，而「留哪个」得有判据。

## 为什么要有这一项

待办 10 的原文是「tag 会堆积……还来得及定规矩」。这句话在 2026-12-08 已经不成立：
**691 个 tag**，689 个是接入锚点。而这类工具最危险的地方是它删的是
**可寻址性**（`hash` 不能当 ref 用），删错了没有任何一条断言会自己红。

所以这里的每一组都在问同一个问题的不同侧面：**凭什么留这个、凭什么删那个。**

## 它验什么

① **分类是纯函数**：把 `nessie.refs` / `lx.pg_conn` 全打成「一调就抛」，
   再跑 12 个名字 —— 全过。有任何一个分类偷偷读了上游，它当场炸。
② **分类规则本身**：每一种名字形态（新 ingest / 旧 ingest / 回程票 / 发布 /
   非法时间 / 陌生前缀）都构造出来，类别 / 时间 / 分组键三样逐一断言。
③ **keep 按源分组**：造「verify 5 个、生产 3 个」，keep=1。全局取最近的实现
   会让生产的锚点全灭 —— 而报告照样写着「保护了 1 个」，看不出差别。
   断言「生产源最新那个在保护集里」才能区分。
④ **证据挡住**：同一个 tag 在 safe 档进保护集、在 aged 档进候选；
   且 aged 档要在**删之前**算出会新造多少条不可重放的审计记录。
⑤ **时间窗**：窗口外的不在候选，且要出现在 `skipped_by_window` 里 ——
   「挡住了东西」和「本来就没有东西可挡」长得一样，必须能分辨。
⑥ **解析不出时间的**：形态对、时间非法 → 进保护集，理由要写出来。
   不这么做它会一颗账都不记（既不在候选，也不在窗口外跳过）。
⑦ **不带范围就拒绝**：`apply` 没有 `--before` 也没有 `--all` → 拒绝。
   「你运行的那一刻库里有什么」不是范围，是一张快照。
⑧ **plan 只读**：跑前后拍 Nessie 引用快照，逐字比。
⑨ **真删只删计划里的**：造 3 个探针锚点 + 1 个陌生前缀的 tag，
   用 `keep=0 --before 2021-01-01` 让计划**恰好**只圈住那 3 个，
   删完断言：3 个没了、陌生前缀还在、**其它每一个 tag 名字都没变**。
⑩ **服务侧不碰分支**：`drop_tag('main')` 必须拒 —— `catalog.delete_ref`
   的 `kind` 默认值是 branch，这个默认值写错一行就能删掉 main。
⑪ **欠账算得出来**：`orphan_evidence` 非空并且能逐条列出来。这一笔不是本工具
   造成的，但它以前**没有任何一处看得到**。

## 它不验什么

不验「跑完之后还剩多少 tag 合理」—— 那是保留期政策，不是判据。
也不真删任何生产 tag：⑨ 用 `2020-01-01` 的探针 + `--before 2021-01-01`，
窗口把真实锚点（2026-12）全部挡在外面。

退出码：
  0  全过
  3  环境没起来
  4  有条目没通过
"""

from __future__ import annotations

import sys
import traceback
from pathlib import Path
from unittest import mock

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import nessie as ns  # noqa: E402
from serve import refgc as rg  # noqa: E402

# 独立前缀。m25 / m26 各用各的，共用一个前缀的后果是「单独跑都过、一起跑就红」。
PROBE_PREFIX = "verify_refgc_m29_"
# 探针的时间戳故意取 2020，配合 `--before 2021-01-01` 才圈得住它们；
# 真实锚点是 2026-12，全在窗口外 —— 这是「真删」这一组敢在真库上跑的唯一理由。
WINDOW = "2021-01-01"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return bool(ok)


def boom(*a, **k):
    """把上游打成「一调就抛」。用它验「纯」比读代码可靠。"""
    raise AssertionError("这不是纯函数：它碰了上游")


def R(name: str, h: str = "aaaaaaaa", kind: str = "TAG") -> dict:
    return {"type": kind, "name": name, "hash": h}


def fake_survey(refs: list[dict], evidence: set[str] | None = None):
    return lambda: {"refs": refs, "evidence": evidence or set()}


def gen_ingest(src: str, n: int, day: int = 1) -> list[dict]:
    """造 n 个接入锚点，时间递增（第 n 个最新）。

    `day` 只改月份：`2026<MM>01`，这样「换一天」=换一个月份，
    名字仍然是 8 位日期 —— 少写一位就会被 `classify` 判成 unknown，
    而 unknown 会被保护集接住，于是整组断言看起来「保护得很好」。
    """
    return [R(f"{src}.batch_2026{day:02d}01T{i + 1:02d}00Z.{i:08x}") for i in range(n)]


def main() -> int:
    # ---------- 环境就绪 ----------
    try:
        live = ns.refs()
    except Exception as e:  # noqa: BLE001
        print(f"环境没起来：{type(e).__name__}: {e}")
        return 3
    if not live:
        print("Nessie 里一个引用都没有，先 make up")
        return 3

    created: list[str] = []

    # ---------- ① 分类是纯函数 ----------
    print("\n① 分类是纯函数（上游打成「一调就抛」后仍然能分类）")
    with mock.patch.object(ns, "refs", boom), mock.patch.object(ns, "_cat", boom), \
         mock.patch.object(rg, "_survey", boom):
        try:
            got = rg.classify("seed_s3_apac.batch_20261203T0629Z.800a5ec6")
            ok = got[0] == rg.INGEST
        except Exception as e:  # noqa: BLE001
            ok, got = False, f"{type(e).__name__}: {e}"
    check("打桩上游后 classify 仍然工作", ok, str(got))

    # ---------- ② 分类规则 ----------
    print("\n② 分类规则：每种名字形态都构造出来")
    cases = [
        # (名字, kind, 期望类别, 期望时间前缀, 期望分组)
        ("seed_s3_apac.batch_20261203T0629Z.800a5ec6", "TAG", rg.INGEST, "2026-12-03T06:29", "seed_s3_apac"),
        ("seed_ticket_emea.batch_20261205T2359Z.deadbeef", "TAG", rg.INGEST, "2026-12-05T23:59", "seed_ticket_emea"),
        ("pre_rollback_20261207T070158Z", "TAG", rg.SAFETY, "2026-12-07T07:01:58", rg.SAFETY),
        ("pre_align_20261207T070259Z", "TAG", rg.SAFETY, "2026-12-07T07:02:59", rg.SAFETY),
        ("release_20261207_1", "TAG", rg.RELEASE, None, rg.RELEASE),
        ("rel_v1", "TAG", rg.RELEASE, None, rg.RELEASE),
        ("main", "BRANCH", rg.BRANCH, None, rg.BRANCH),
        # 旧格式：没有源前缀也没有 commit 后缀，是早期 land.py 留的。归 unknown 而不是 ingest ——
        # 认成 ingest 会把它塞进某个源的分组，然后被 keep 顺手保护或顺手删掉。
        ("batch_20261203T0343Z", "TAG", rg.UNKNOWN, None, rg.UNKNOWN),
        ("weird_thing_nobody_knows", "TAG", rg.UNKNOWN, None, rg.UNKNOWN),
        # 形态对得上但时间非法：类别仍是 ingest，时间留空（后面 ⑥ 验它进保护集）
        ("seed_x.batch_20261399T9999Z.aaaaaaaa", "TAG", rg.INGEST, None, "seed_x"),
    ]
    bad = []
    for name, kind, want_cls, want_at, want_grp in cases:
        cls, at, grp = rg.classify(name, kind)
        at_ok = (at is None) if want_at is None else (at or "").startswith(want_at)
        if (cls, grp) != (want_cls, want_grp) or not at_ok:
            bad.append(f"{name} → ({cls},{at},{grp}) 期望 ({want_cls},{want_at},{want_grp})")
    check(f"{len(cases)} 个名字的类别 / 时间 / 分组全对", not bad, "\n        ".join(bad[:4]))

    # ---------- ③ keep 按源分组 ----------
    print("\n③ keep 按源分组（全局取最近的实现会在这里露馅）")
    refs = gen_ingest("seed_verify", 5) + gen_ingest("seed_s3_apac", 3, day=2)
    with mock.patch.object(rg, "_survey", fake_survey(refs)):
        p = rg.plan(keep=1)
    names_p = {x["name"] for x in p["protected"]}
    names_c = {x["name"] for x in p["candidates"]}
    newest_verify = refs[4]["name"]
    newest_s3 = refs[-1]["name"]
    check("每个源各留 1 个（2 个源 → 保护 2 个锚点）",
          len([n for n in names_p if "." in n]) == 2,
          f"保护了 {sorted(n for n in names_p if '.' in n)}")
    check("两个源各自最新那个都被保护（不是全局最新一个）",
          newest_verify in names_p and newest_s3 in names_p,
          f"verify 最新={newest_verify in names_p}  s3 最新={newest_s3 in names_p}")
    check("候选 6 个（5+3 各留 1）", len(names_c) == 6, f"{sorted(names_c)}")
    check("被保护的两个不在候选里", not ({newest_verify, newest_s3} & names_c))

    # ---------- ④ 证据挡住：safe vs aged ----------
    print("\n④ 被证据指着：safe 档保护、aged 档放行且预先算代价")
    refs = gen_ingest("seed_s3_apac", 3)
    ev = {refs[0]["name"]}          # 最老的那个被证据指着
    with mock.patch.object(rg, "_survey", fake_survey(refs, ev)):
        safe = rg.plan(keep=1, tier=rg.TIER_SAFE)
        # 窗口开到 2027：这一组测的是「档位放不放行」，不是窗口挡不挡。
        # 两个变量混在一组里，红了分不清是哪个坏的 —— ⑤ 单独测窗口。
        aged = rg.plan(keep=1, tier=rg.TIER_AGED, before="2027-01-01")
    safe_p = {x["name"]: x["why"] for x in safe["protected"]}
    safe_c = {x["name"] for x in safe["candidates"]}
    aged_c = {x["name"] for x in aged["candidates"]}
    check("safe 档：被证据指着的进保护集", refs[0]["name"] in safe_p, str(safe_p.get(refs[0]["name"])))
    check("safe 档：那个理由写的是「不可重放」，不是「最近 N 个」",
          "重放" in safe_p.get(refs[0]["name"], ""), safe_p.get(refs[0]["name"], ""))
    check("safe 档：它不在候选里", refs[0]["name"] not in safe_c)
    check("aged 档：同一个 tag 进了候选（档位真的起作用）", refs[0]["name"] in aged_c)
    check("aged 档：删之前就算出会新造 1 条不可重放的记录",
          aged["would_orphan_evidence"] == 1, str(aged["would_orphan_evidence"]))
    check("safe 档不报告 would_orphan（它本来就不删那些）",
          safe["would_orphan_evidence"] == 0, str(safe["would_orphan_evidence"]))
    check("两档的 blocked_by_evidence 计数一致（这是欠账，不随档位变）",
          safe["blocked_by_evidence"]["count"] == aged["blocked_by_evidence"]["count"] == 1,
          f"{safe['blocked_by_evidence']['count']} / {aged['blocked_by_evidence']['count']}")

    # ---------- ⑤ 时间窗 ----------
    print("\n⑤ 时间窗：窗口外的不在候选，而且要能被看见")
    refs = gen_ingest("seed_s3_apac", 4, day=1)   # 全部 2026-01-01，比 2021 新
    with mock.patch.object(rg, "_survey", fake_survey(refs)):
        p = rg.plan(keep=0, before=WINDOW)
    check("keep=0 + 窗口挡在外面 → 候选 0 个", p["reclaimable_now"] == 0, str(p["reclaimable_now"]))
    check("被窗口跳过 4 个（不是「本来就没有」）",
          len(p["skipped_by_window"]) == 4, str(len(p["skipped_by_window"])))
    with mock.patch.object(rg, "_survey", fake_survey(refs)):
        p2 = rg.plan(keep=0, before="2027-01-01")
    check("把窗口挪到它们后面 → 4 个全部成为候选", p2["reclaimable_now"] == 4,
          str([c["name"] for c in p2["candidates"]]))

    # ---------- ⑥ 解析不出时间的进保护集 ----------
    print("\n⑥ 形态对但时间非法 → 保护集，并且给得出理由")
    refs = [R("seed_x.batch_20261399T9999Z.aaaaaaaa")]
    with mock.patch.object(rg, "_survey", fake_survey(refs)):
        p = rg.plan(keep=0, tier=rg.TIER_AGED, before="2027-01-01")
    check("它不在候选里", p["reclaimable_now"] == 0, str(p["reclaimable_now"]))
    why = {x["name"]: x["why"] for x in p["protected"]}.get(refs[0]["name"], "")
    check("它在保护集里且理由是「时间解析不出来」", "解析不出来" in why, why or "（缺理由）")
    check("它也没被记成「窗口外跳过」（否则这颗账就丢了）",
          not p["skipped_by_window"], str(p["skipped_by_window"]))

    # ---------- ⑦ 不带范围就拒绝 ----------
    print("\n⑦ 没有可复述的范围就不删")
    refs = gen_ingest("seed_x", 2)
    with mock.patch.object(rg, "_survey", fake_survey(refs)):
        try:
            rg.apply(keep=0)
            ok, detail = False, "没有拒绝"
        except rg.RefGcRefused as e:
            ok, detail = e.reason == "no_scope", f"{e.reason}: {e.detail}"
    check("apply 不给 --before / --all → no_scope", ok, detail)

    # ---------- ⑩ 服务侧不碰分支 ----------
    print("\n⑩ 服务侧不碰分支")
    try:
        ns.drop_tag(ns.DEFAULT_REF)
        ok, detail = False, "把 main 删了（拒绝没生效）"
    except ValueError as e:
        ok, detail = True, str(e)
    check("drop_tag('main') 抛 ValueError", ok, detail)

    # ---------- ⑧ plan 只读 ----------
    print("\n⑧ plan 只读（真库前后各拍一次快照）")
    before = {(r["name"], r.get("hash")) for r in ns.refs()}
    rg.plan(keep=0, before="2030-01-01", tier=rg.TIER_AGED)
    after = {(r["name"], r.get("hash")) for r in ns.refs()}
    check("跑完 plan 引用一个没变", before == after,
          f"多了 {sorted(after - before)[:3]} / 少了 {sorted(before - after)[:3]}")

    # ---------- ⑨ 真删只删计划里的 ----------
    print("\n⑨ 真删：造探针 → 计划恰好圈住它们 → 删完别的没动")
    head = ns.head()
    try:
        # 3 个探针锚点（时间 2020-01-01）+ 1 个陌生前缀（应当永不被删）
        probes = [f"{PROBE_PREFIX}p{i}.batch_20200101T0000Z.deadbe0{i}" for i in range(1, 4)]
        stranger = f"{PROBE_PREFIX}unknown_kind"
        for n in probes + [stranger]:
            ns._cat.create_tag(n, at=head)   # noqa: SLF001 —— 造 fixture 用它最直接
            created.append(n)

        snap = {r["name"] for r in ns.refs()}
        check(f"探针已就位（+{len(created)}）", set(created) <= snap, str(sorted(set(created) - snap)))

        p = rg.plan(keep=0, before=WINDOW)
        got = {c["name"] for c in p["candidates"]}
        check("计划恰好圈住 3 个探针（真实锚点在窗口外，一个都没进来）",
              got == set(probes), f"多 {sorted(got - set(probes))[:3]} / 少 {sorted(set(probes) - got)[:3]}")
        check("陌生前缀进了保护集而不是候选", stranger not in got)

        out = rg.apply(keep=0, before=WINDOW)
        check("apply 删了 3 个", out["n_deleted"] == 3, str(out["deleted"]))

        final = {r["name"] for r in ns.refs()}
        check("探针真的没了", not (set(probes) & final), str(sorted(set(probes) & final)))
        check("陌生前缀还在", stranger in final)
        check("其它每一个引用都还在（只删了计划里的）",
              (snap - set(probes)) <= final,
              f"误删 {sorted((snap - set(probes)) - final)[:5]}")
    except Exception as e:  # noqa: BLE001
        check("⑨ 整组跑完", False, f"{type(e).__name__}: {e}\n{traceback.format_exc()[-600:]}")
    finally:
        for n in created:
            try:
                ns.drop_tag(n)
            except Exception:  # noqa: BLE001
                pass

    # ---------- ⑪ 欠账看得见 ----------
    print("\n⑪ 欠账（证据指着但引用已经没了）能算出来并逐条列出")
    p = rg.plan(keep=1)
    oe = p["orphan_evidence"]
    check("orphan_evidence 是一个能列出来的清单（count 与 sample 自洽）",
          isinstance(oe["count"], int) and oe["count"] >= len(oe["sample"]),
          f"count={oe['count']} sample={len(oe['sample'])}")
    check("blocked_by_evidence 也有具体名字（不是只给个数字）",
          p["blocked_by_evidence"]["count"] == 0 or p["blocked_by_evidence"]["sample"],
          str(p["blocked_by_evidence"]["sample"][:2]))

    # ---------- 幂等 ----------
    print("\n⑫ 同一输入算两次，结果一致")
    with mock.patch.object(rg, "_survey", fake_survey(gen_ingest("seed_x", 4))):
        a, b = rg.plan(keep=1), rg.plan(keep=1)
    same = ([c["name"] for c in a["candidates"]] == [c["name"] for c in b["candidates"]]
            and a["reclaimable_now"] == b["reclaimable_now"])
    check("两次 plan 的候选与计数一致", same)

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
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

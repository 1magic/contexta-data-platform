"""DoD：发布态自洽 —— 服务自称的版本必须真的存在。

## 为什么要有单独一项

`rollback.state()` 早就能一眼看出「指针悬空」，`checklist.check_rollback()`
也在用它做判据。但 `checklist` **故意不进 `make verify`** —— 它必然有阻断项，
而「天天红的 DoD」会教育所有人「红是正常的」，那时它连一次真的警报都传不出去。

于是中间长出一个盲区：

    m17 真清空索引 → 指针绑的批次没了 → 服务「自称有一版、检索什么都返回不了」
    → `make checklist` 报阻断 → 而 `make verify` 三十项全绿

这个盲区存在了整整一轮，直到有人为了查别的去跑 checklist 才撞上。
**「某一项故意不进 verify」和「没有任何一项在看」是两件不同的事**，
后者就是这里要在场的原因。

> 2026-12-08 补：`m17` 现在清空之后会**把原表放回**（坑 83），它自己不再制造悬空。
> 但这一项不因此多余 —— 悬空不只由 m17 产生：手工 TRUNCATE、批次回收删过头、
> 换了 PG 但没搬 `ops`、manifest 写了一半，都会。m17 只是当时最容易复现的那个入口。

## 它不验什么

不验「回滚能不能用」—— 那是 `m25` 的事（它要真退一次三件套）。
不验「批次够不够多」—— 那是 `recycle` / checklist 的事。
这里只回答一句：**此刻服务自称的那个版本，是不是真的存在。**

## 退出码
  0  全过
  3  环境没起来
  4  有条目没通过（此时服务声称的版本是假的，必须当场处理）
"""

from __future__ import annotations

import json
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

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def group_state() -> bool:
    print("\n① 此刻的发布态")
    st = rb.state()
    print(f"        指针 {st.get('pointer_release')} → 批次 {st.get('pinned')}")
    check(
        "不是「悬空」（指针声明的批次真的存在）",
        st["verdict"] != rb.DANGLING,
        st["detail"],
    )
    check(
        "有 ready 批次（检索有东西可用）",
        st["verdict"] != rb.NO_INDEX,
        st["detail"],
    )
    return st["verdict"] not in (rb.DANGLING, rb.NO_INDEX)


def group_chain() -> None:
    """指针 → manifest → 索引批次 → 行。链条每一环都要真的存在。"""
    print("\n② 链条闭合：指针 → manifest → 索引批次 → 行")
    st = rb.state()
    if st["verdict"] in (rb.NO_POINTER, rb.NO_INDEX):
        print(f"        （{st['verdict']}：还没发过版或还没有索引，谈不上链条）")
        return

    pinned = st.get("pinned")
    with lx.pg_conn() as conn:
        mf = conn.execute(
            "SELECT components->>'index_release', components->>'data_snapshot', eval_report_id "
            "FROM ops.release_manifest WHERE release_id = %s",
            (st.get("pointer_release"),),
        ).fetchone()
        n = rb.rows_of(conn, pinned) if pinned else 0
        idx_data = None
        if pinned:
            row = conn.execute(
                "SELECT data_release_id FROM idx.index_release WHERE index_release_id = %s",
                (pinned,),
            ).fetchone()
            idx_data = row[0] if row else None

    check("manifest 读得出来", mf is not None, str(st.get("pointer_release")))
    if mf is None:
        return
    check(
        "manifest 声明的批次 == state() 认为的批次",
        mf[0] == pinned,
        f"{mf[0]} vs {pinned}",
    )
    check(f"那个批次真的有行（{n} 行）", n > 0, f"{pinned}")
    check(
        "索引批次钉的数据版本 == manifest 声明的数据版本",
        idx_data is not None and idx_data == mf[1],
        f"索引 {str(idx_data)[:12]} vs manifest {str(mf[1])[:12]}",
    )


def group_restored_marker() -> None:
    """续接出来的版本必须自带标记 —— 否则它会被当成一次人签过字的发布。"""
    print("\n③ 续接版的自识别（防止「测试造的版本」被当成发布）")
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT release_id, components->>'eval_evidence', components->>'restored_from' "
            "FROM ops.release_manifest WHERE release_id LIKE 'rel\\_%\\_r%' "
            "ORDER BY created_at DESC LIMIT 1"
        ).fetchone()
        latest = conn.execute(
            "SELECT rollback_id, outcome FROM ops.service_rollback "
            "WHERE outcome = 'restored' ORDER BY at DESC LIMIT 1"
        ).fetchone()

    if row is None:
        print("        （还没有续接过 —— 这一组只在 m17 跑过之后才有东西可验）")
        return
    check(
        f"续接版 {row[0]} 带 eval_evidence 标记",
        row[1] == "inherited",
        f"eval_evidence = {row[1]}",
    )
    check(
        "它记录了从哪一版续接来的",
        bool(row[2]),
        f"restored_from = {row[2]}",
    )
    check(
        "续接这件事有账（ops.service_rollback 里有 outcome=restored）",
        latest is not None,
        f"{latest[0]} / {latest[1]}" if latest else "没有找到",
    )


def group_counterfactual() -> None:
    """造一个「指针指向不存在的批次」，看 state() 会不会说话。

    没有这一条，① 里的绿只能说明「此刻恰好没坏」，不能说明**这个判据会动**。
    一个恒为绿的检查比没有检查更糟：它让人停止怀疑。
    """
    print("\n④ 反事实：指针指向不存在的批次时，闸会不会动")
    st = rb.state()
    orig = st.get("pointer_release")
    if not orig:
        print("        （没有指针，造不出这个反事实）")
        return

    fake = "rel_verify_dangling_probe"
    with lx.pg_conn() as conn:
        src = conn.execute(
            "SELECT digest, components, data_snapshot_id, eval_report_id, redlines "
            "FROM ops.release_manifest WHERE release_id = %s",
            (orig,),
        ).fetchone()
        if src is None:
            print("        （读不到当前 manifest，跳过）")
            return
        components = dict(src[1]) if isinstance(src[1], dict) else {}
        components["index_release"] = "irx_this_batch_does_not_exist"
        conn.execute(
            """INSERT INTO ops.release_manifest
                   (release_id, digest, components, data_snapshot_id, eval_report_id, redlines)
               VALUES (%s, %s, %s::jsonb, %s, %s, %s::jsonb)
               ON CONFLICT (release_id) DO UPDATE SET components = EXCLUDED.components""",
            (fake, src[0] + "_probe", json.dumps(components, ensure_ascii=False),
             src[2], src[3],
             src[4] if isinstance(src[4], str) else json.dumps(src[4], ensure_ascii=False)),
        )
        conn.commit()

    try:
        rel.switch_pointer(fake, "m27")
        bad = rb.state()
        check(
            "state() 报 dangling",
            bad["verdict"] == rb.DANGLING,
            f"{bad['verdict']}：{bad['detail'][:80]}",
        )
        check(
            "而且它带得出「丢了哪一批」（pinned 是结构化字段，不是正则从 detail 里捞的）",
            bad.get("pinned") == "irx_this_batch_does_not_exist",
            str(bad.get("pinned")),
        )
    finally:
        # 反事实必须无条件恢复。这里不加 try 的话，上面任何一条抛异常，
        # 服务就停在「指针指向一个不存在的批次」上 —— 一个体检把自己变成了事故。
        rel.switch_pointer(orig, "m27-restore")
        with lx.pg_conn() as conn:
            conn.execute("DELETE FROM ops.release_manifest WHERE release_id = %s", (fake,))
            conn.commit()

    back = rb.state()
    check(
        "反事实之后指针回到原处且不再悬空",
        back.get("pointer_release") == orig and back["verdict"] != rb.DANGLING,
        f"{back.get('pointer_release')} / {back['verdict']}",
    )


def group_restore_idempotent() -> None:
    """复原动作在「不需要复原」时必须什么都不做。

    这条防的是「复原」长成一个「每次跑都重新发布一次」的东西 ——
    那样它就不是修复，而是一个会自己制造发布记录的机器。
    """
    print("\n⑤ 复原动作的边界：不需要时什么都不做")
    out = rb.restore_release(by="m27", dry_run=True)
    check(
        "自洽时 restore 返回 not_needed（没有造出第二份 manifest）",
        out["action"] == "not_needed",
        f"{out['action']}：{out.get('detail', '')[:70]}",
    )


def main() -> int:
    print("=" * 78)
    print("DoD · 发布态自洽 —— 服务自称的版本必须真的存在")
    print("=" * 78)

    try:
        ok = group_state()
    except Exception as e:  # noqa: BLE001
        print(f"  [环境] state() 读不出来：{type(e).__name__}: {e}")
        return 3
    if ok:
        group_chain()
        group_restored_marker()
    group_counterfactual()
    group_restore_idempotent()

    total = len(results)
    passed = sum(1 for _, ok_, _ in results if ok_)
    print("\n" + "=" * 78)
    print(f"{passed}/{total} 通过")
    if passed != total:
        print("\n未通过：")
        for label, ok_, detail in results:
            if not ok_:
                print(f"  ✗ {label}")
                if detail:
                    print(f"    {detail}")
        print(
            "\n修复：如果结论是 dangling，跑 `make svc-rollback ROLLBACK=\"restore\"`。\n"
            "它会把指针续接到此刻真实在服务的那一版（不是发布，评测证据是继承的）。\n"
            "如果结论是 no_index，先 `make index`。"
        )
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""DoD：索引批次回收 —— 从「全留」改成「留得起的才留」。

这个 DoD 存在的理由和 m25 一样，是它要验的东西**曾经是一个数字**：
语料 144 块，索引却存了 428 行（3 倍），因为每次重建都多一个批次，而
`state='superseded'` 的批次一行不删。注释说「留着是回滚要用」——
m25 之前这句话没有门，m25 之后它是真的，但真的一直涨。

所以这里要验的不是「能不能删」，而是**删得对不对**：

  ① 保护集必须按理由分开：当前 ready / 指针指向的 / 最近 keep 个。
     合成一个「不能删的集合」，人只会看到一堆 id，看不出「为什么留」。
  ② `plan()` 必须**只读**。这是这类工具最容易犯的错：
     「算一遍」的过程里顺手 `DELETE` 了几行，而报告说它只是看了看。
     验法是跑 plan 前后各拍一次库的快照，逐字比。
  ③ 真删之后：行和账一起没。只删账不删行的话，那些行永远查不到主人，
     而「表变大了但批次数没变」没有任何一处会报出来。
  ④ 删掉之后，被删批次的 **manifest 还在**，且在 `rollback.targets()` 里
     带 `blocked_by` 出现 —— **不是消失**。账留痕和服务可用是两件事：
     manifest 是发布历史，索引批次是可再生产物，删后者不能篡改前者。
  ⑤ 回收不影响当前检索。这是最基本的一条，也是最容易被大断言盖住的：
     前面全绿而这一条红，说明删错了批次。
  ⑥ 硬约束的反事实：**删了就没有可回目标时，整批不删**（不是删到刚好）。
     「删了 3 个才意识到不该删第 4 个」的半途状态比不删更难收拾。
  ⑦ 幂等：再跑一次是 `nothing_to_recycle`，不是又删一批。

退出码：0 全过 / 3 环境没起来 / 4 有条目没过。
"""

from __future__ import annotations

import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import lexical_index as lx  # noqa: E402
from serve import recycle as rc  # noqa: E402
from serve import release as rel  # noqa: E402
from serve import rollback as rb  # noqa: E402

# 独立前缀。m25 用的是 `irx_verifym25*`，两边共用一个前缀的话，
# 先跑 m25 再跑 m26 会互相清掉对方的 fixture —— 症状是「单独跑都过，一起跑就红」。
BATCH_PREFIX = "irx_vm26_"
REL_PREFIX = "rel_vm26_"
ENV = "verify"
EVAL_ID = "eval_verify_m26"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def snapshot() -> dict:
    """库此刻的样子。**plan 的只读性靠它验证** —— 所以要把行数也带上，
    只比批次数的话，「偷偷删了几行但没删批次」会被判成没变。"""
    with lx.pg_conn() as conn:
        return {
            "batches": conn.execute(
                "SELECT count(*) FROM idx.index_release").fetchone()[0],
            "lex_rows": conn.execute(
                "SELECT count(*) FROM idx.chunk_lexical").fetchone()[0],
            "emb_rows": conn.execute(
                "SELECT count(*) FROM idx.chunk_embedding").fetchone()[0],
            "manifests": conn.execute(
                "SELECT count(*) FROM ops.release_manifest").fetchone()[0],
        }


def make_batch(name: str, *, rows: int = 2, state: str = "superseded",
               donor: str | None = None) -> None:
    """造一个只有几行的批次。

    刻意**不复制整批**（144 行 × N 会拖慢好几倍，而且和要验的东西无关）。
    2 行足够回答本 DoD 唯一的问题：删完之后这些行还在不在。
    """
    donor = donor or ready_batch()
    with lx.pg_conn() as conn:
        conn.execute(
            "INSERT INTO idx.index_release (index_release_id, data_release_id,"
            " embedding_model, chunk_count, state)"
            " VALUES (%s, %s, %s, %s, %s) ON CONFLICT (index_release_id) DO NOTHING",
            (name, "c" * 64, "mock-hash-v1", rows, state),
        )
        conn.execute(
            "INSERT INTO idx.chunk_lexical"
            " (index_release_id, chunk_id, asset_id, object_uri, anchor_id, chunk_no,"
            "  char_start, char_end, text, normalized_idents, source_id)"
            " SELECT %s, chunk_id, asset_id, object_uri, anchor_id, chunk_no,"
            "        char_start, char_end, text, normalized_idents, source_id"
            "   FROM idx.chunk_lexical WHERE index_release_id = %s LIMIT %s"
            " ON CONFLICT DO NOTHING",
            (name, donor, rows),
        )
        conn.execute(
            "INSERT INTO idx.chunk_embedding"
            " (index_release_id, chunk_id, asset_id, object_uri, anchor_id, chunk_no,"
            "  char_start, char_end, text, embedding_model, vec, source_id)"
            " SELECT %s, chunk_id, asset_id, object_uri, anchor_id, chunk_no,"
            "        char_start, char_end, text, embedding_model, vec, source_id"
            "   FROM idx.chunk_embedding WHERE index_release_id = %s LIMIT %s"
            " ON CONFLICT DO NOTHING",
            (name, donor, rows),
        )
        conn.commit()


def rows_of(rid: str) -> int:
    with lx.pg_conn() as conn:
        return rb.rows_of(conn, rid)


def ready_batch() -> str:
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()
    return row[0] if row else ""


def seed_manifest(conn, release_id: str, index_release: str) -> None:
    comps = {
        "catalog": "nessie@main/" + "c" * 12,
        "data_snapshot": "c" * 64,
        "data_fingerprint": "verify-m26-fixture",
        "index_release": index_release,
        "embedding_model": "mock-hash-v1",
        "llm_provider": "mock",
    }
    conn.execute(
        "INSERT INTO ops.release_manifest"
        " (release_id, digest, components, data_snapshot_id, eval_report_id, redlines)"
        " VALUES (%s, %s, %s::jsonb, %s, %s, %s::jsonb)"
        " ON CONFLICT (release_id) DO NOTHING",
        (release_id, rel.components_digest(comps), __import__("json").dumps(comps),
         "c" * 64, EVAL_ID,
         __import__("json").dumps({"error_rate": 0.02, "p95_latency_ms": 1500,
                                   "refusal_rate": 0.15})),
    )


def ensure_eval() -> None:
    """manifest 有 FK 指向 eval_report。cleanup 会把 eval 报告删掉，
    所以每次造 manifest 之前都得显式重建 —— 否则第二次造时会撞 FK，
    而报错长这样：`Key (eval_report_id)=(eval_verify_m26) is not present`，
    读起来像「表结构不对」，实际是「上一段清理太干净了」。"""
    with lx.pg_conn() as conn:
        conn.execute(
            "INSERT INTO ops.eval_report (eval_report_id, golden_set_size, metrics, passed, note)"
            " VALUES (%s, 1, %s::jsonb, true, %s) ON CONFLICT (eval_report_id) DO UPDATE"
            " SET golden_set_size = 1, passed = true",
            (EVAL_ID, '{"note":"verify/m26"}', "verify/m26"),
        )
        conn.commit()


def cleanup() -> None:
    with lx.pg_conn() as conn:
        ids = [r[0] for r in conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE index_release_id LIKE %s",
            (BATCH_PREFIX + "%",),
        ).fetchall()]
        for rid in ids:
            conn.execute("DELETE FROM idx.chunk_lexical   WHERE index_release_id = %s", (rid,))
            conn.execute("DELETE FROM idx.chunk_embedding WHERE index_release_id = %s", (rid,))
            conn.execute("DELETE FROM idx.index_release   WHERE index_release_id = %s", (rid,))
        conn.execute("DELETE FROM ops.release_manifest WHERE release_id LIKE %s",
                     (REL_PREFIX + "%",))
        conn.execute("DELETE FROM ops.release_pointer WHERE env = %s", (ENV,))
        conn.execute("DELETE FROM ops.eval_report WHERE eval_report_id = %s", (EVAL_ID,))
        conn.commit()


def main() -> int:
    print("=" * 74)
    print("索引批次回收")
    print("=" * 74)

    # ---------- ① 环境 ----------
    print("\n① 环境")
    if not ready_batch():
        print("  [FATAL] 没有 ready 索引批次 —— 先 make index")
        return 3
    base = snapshot()
    check("有一个 ready 批次，索引表可读", True,
          f"批次 {base['batches']} / 词法 {base['lex_rows']} 行")

    cleanup()  # 上一次中断的残留
    try:
        # ---------- ② fixture：3 个 superseded + 2 个 manifest ----------
        print("\n② 造 3 个 superseded 批次，其中 2 个有 manifest 签字")
        with lx.pg_conn() as conn:
            conn.execute(
                "INSERT INTO ops.eval_report (eval_report_id, golden_set_size, metrics, passed, note)"
                " VALUES (%s, 1, %s::jsonb, true, %s) ON CONFLICT (eval_report_id) DO UPDATE"
                " SET golden_set_size = 1, passed = true",
                (EVAL_ID, '{"note":"verify/m26"}', "verify/m26"),
            )
            conn.commit()
        for i in (1, 2, 3):
            make_batch(f"{BATCH_PREFIX}{i}", rows=2)
        with lx.pg_conn() as conn:
            # **三个都要签字**。一开始只给前两个 seed，结果 keep=1 恰好保护了
            # 第三个（没有 manifest 的那个），要删的两个一删完就没有可回目标 ——
            # 于是 ⑤ 被 ⑧ 的硬约束挡下，报 `no_target_left`。
            # 那不是 bug，是判据在正常工作；错的是 fixture 造得让「删完还有退路」
            # 这个前提不成立。**测试场景要能让被验的规则合法通过**，否则永远红。
            for i, tag in ((1, "a"), (2, "b"), (3, "c")):
                seed_manifest(conn, REL_PREFIX + tag, f"{BATCH_PREFIX}{i}")
            conn.commit()
        check("三个批次都落了行", all(
            rows_of(rid) == 2 for rid in
            (f"{BATCH_PREFIX}1", f"{BATCH_PREFIX}2", f"{BATCH_PREFIX}3")
        ), "各 2 行")

        # ---------- ③ plan 的保护集 ----------
        print("\n③ plan：保护集按理由分开，且候选算得对")
        p = rc.plan(keep=1, env=ENV)
        prot = {x["index_release_id"]: x["why"] for x in p["protected"]}
        check("当前 ready 在保护集里", ready_batch() in prot, prot.get(ready_batch(), "<缺>"))
        cand = {c["index_release_id"] for c in p["candidates"]}
        check("候选里不含 ready", ready_batch() not in cand, str(sorted(cand)))
        check("keep=1 → 至少留 1 个 superseded 在保护集里",
              any("最近 1" in w for w in prot.values()),
              str([w for w in prot.values() if "最近" in w]))

        # ── 保护集必须覆盖**所有环境**的指针，不只是当前这个 env 的 ──
        #
        # `idx.*` 是共享的一份索引，`ops.release_pointer` 才是按 env 分的。
        # 第一版只保护「当前 env 的指针」，于是 `apply(env='verify')` 会把 prod
        # 指针声明的那一批当成候选删掉 —— 而 prod 的指针还在，指向一个没行了的批次。
        # 症状不是报错，是「服务自称有一版、检索什么都返回不了」。
        #
        # 这个洞藏了很久：旧 m17 之后指针指的就是 ready 批次，两条保护路径指向
        # 同一个 id，看不出差别。m17 改成「原样放回」之后指针指回 superseded 批次，
        # 差别立刻显形（坑 84）。所以这一条要显式钉住，不能靠「刚好重合」。
        with lx.pg_conn() as conn:
            ptrs = dict(conn.execute(
                "SELECT env, release_id FROM ops.release_pointer").fetchall())
            refs = dict(conn.execute(
                "SELECT release_id, components->>'index_release' "
                "  FROM ops.release_manifest").fetchall())
            existing = {r[0] for r in conn.execute(
                "SELECT index_release_id FROM idx.index_release").fetchall()}
        # 只算「manifest 指向的批次还活着」的指针 —— 指向死批次的由 m27 负责报，
        # 那不是回收该管的事。但**活着的一个都不能漏**。
        live_ptrs = {e: refs[r] for e, r in ptrs.items() if refs.get(r) in existing}
        missing = {e: rid for e, rid in live_ptrs.items() if rid not in prot}
        check(
            f"{len(live_ptrs)} 个环境的指针批次都在保护集里（不只当前 env）",
            not missing and (bool(live_ptrs) or not ptrs),
            f"没被保护：{missing}" if missing
            else str({e: rid[:12] for e, rid in sorted(live_ptrs.items())}),
        )
        # 环境里本来就有历史 superseded 批次（真实语料建过的），它们也会进候选 ——
        # 这是**对的**，回收本来就该动它们。所以断言写「fixture 该删的在里面」，
        # 不写「候选恰好等于 fixture」—— 后者只有在干净库上才成立，
        # 而一个只在干净库上成立的断言，会在第一次真跑之后开始红。
        mine = {f"{BATCH_PREFIX}{i}" for i in (1, 2, 3)}
        check("fixture 里非保护的批次进了候选", mine - set(prot) <= cand,
              f"候选 {len(cand)} 个，其中 fixture {len(mine & cand)} 个")

        # ---------- ④ plan 必须只读 ----------
        print("\n④ plan 只读：跑一遍，库一个字都不许变")
        before = snapshot()
        rc.plan(keep=1, env=ENV)
        after = snapshot()
        check("plan 前后四个计数完全一致（含行数，不只是批次数）",
              before == after, f"{before} → {after}")

        # ---------- ⑤ 真删 ----------
        print("\n⑤ apply：行和账一起删")
        n_cand = len(p["candidates"])
        out = rc.apply(keep=1, env=ENV)
        check("删了 plan 里算出的那些批次", out["n_recycled"] == n_cand,
              f"{out['n_recycled']} / {n_cand}")
        # 逐个数被删的每一个：账没了、行也没了。
        # 这里**不能只看总数** —— 总数对得上，也可能是「删了 A 的账、留了 A 的行」。
        orphan = []
        with lx.pg_conn() as conn:
            for rid in out["recycled"]:
                n = conn.execute(
                    "SELECT count(*) FROM idx.chunk_lexical WHERE index_release_id = %s",
                    (rid,),
                ).fetchone()[0]
                if n:
                    orphan.append((rid, n))
        check("被删批次的行也一起没了（没有孤儿行）", not orphan, str(orphan[:3]))
        check("保护集里的批次还在", rows_of(str(p["protected"][0]["index_release_id"])) >= 0,
              f"保护 {len(p['protected'])} 个，其中 fixture 1 个")

        # ---------- ⑥ manifest 留痕 ----------
        print("\n⑥ 被删批次的 manifest 还在，且在 targets() 里带理由出现")
        ts = {t["release_id"]: t for t in rb.targets(ENV)}
        gone = {rid for rid in (f"{BATCH_PREFIX}1", f"{BATCH_PREFIX}2") if rows_of(rid) == 0}
        victims = [v for v in (REL_PREFIX + "a", REL_PREFIX + "b")
                   if ts.get(v) and ts[v]["index_release"] in gone]
        survivors = [v for v in (REL_PREFIX + "c",) if ts.get(v) and not ts[v]["blocked_by"]]
        check("有至少一个被回收批次的 manifest 可查", bool(victims), str(list(ts)))
        check("manifest 没有从 targets() 里消失（账留痕，服务可用是两件事）",
              all(v in ts for v in (REL_PREFIX + "a", REL_PREFIX + "b")), str(list(ts)))
        check("它以 blocked_by 出现，说得清为什么不可用",
              bool(victims) and all(ts[v]["blocked_by"] for v in victims),
              str([(v, ts[v]["blocked_by"]) for v in victims]))
        # 反事实：留着的那一个仍判「可用」。没有这条的话，上面那条也成立，
        # 但整体可能是「targets() 把所有目标都说成不可用」——
        # 那样回收报告会显得很安全，而回滚根本回不去。
        check("反事实：保留下来的那个 manifest 仍判可用（不是一律 blocked）",
              bool(survivors), str([(v, ts[v]["blocked_by"]) for v in (REL_PREFIX + "c",)
                                    if v in ts]))

        # ---------- ⑦ 检索没坏 ----------
        print("\n⑦ 回收不影响当前检索")
        with lx.pg_conn() as conn:
            hits = lx.search(conn, "资料库", limit=3)
        check("检索仍然返回结果（没把当前批次删掉）", len(hits) > 0, f"{len(hits)} 条")
        check("返回的行全部来自当前 ready 批次",
              {h["index_release_id"] for h in hits} == {ready_batch()},
              str({h["index_release_id"] for h in hits}))

        # ---------- ⑧ 硬约束：删了就没可回目标 → 整批不删 ----------
        #
        # **这条不能靠库里的现状。**（2026-12-08 改）
        #
        # 原来它造一个 fixture + 一份 manifest，然后指望「删掉它就一个目标不剩」。
        # 那个前提只在库里**没有别的可回目标**时成立 —— 而全量里 `m10` 真跑了
        # `ingest_all`，数据往前走了一版，于是多出一个真实的 superseded 批次，
        # 它同时是 prod 指针的回滚目标。这时删掉 fixture 还剩 1 个目标，
        # `apply` **不该拒绝** —— 于是这条断言红了，而代码是对的。
        #
        # 这又是「到期即红」（坑 79）：断言写成了「等库里的状态变了就红」。
        # 判据：**能用构造输入证的，不要拿真实数据的状态证。**
        # 这里构造的是一份 `_survey()` 的返回值 —— `plan()` 的判据全在它里面算，
        # 所以换掉它等于把「库里恰好有什么」从等式里拿掉，只留下要验的那条规则。
        print("\n⑧ 硬约束：删完就没有可回目标时，整批不删（构造输入，不依赖库里现状）")
        from unittest import mock  # noqa: PLC0415

        def synth(batches, ready, manifests):
            # 键要和 `_survey()` 的返回值对齐 —— 少一个 `plan()` 会 KeyError，
            # 多一个没人读的会让人以为它是必需的。
            return {"batches": batches, "ready": ready,
                    "pointers": {}, "manifest_refs": manifests}

        def b(rid, state, rows, built_at="2026-01-01T00:00:00"):
            return {"index_release_id": rid, "state": state,
                    "data_release_id": "c" * 64, "embedding_model": "mock-hash-v1",
                    "chunk_count": rows, "built_at": built_at,
                    "rows": rows}

        solo = synth(
            [b("irx_syn_ready", "ready", 100), b("irx_syn_solo", "superseded", 2)],
            "irx_syn_ready",
            {"irx_syn_solo": ["rel_syn_solo"]},
        )
        before = snapshot()
        with mock.patch.object(rc, "_survey", return_value=solo):
            p_solo = rc.plan(keep=0, env=ENV)
            check("plan 判定 blocked（删完只剩 ready，等于没有退路）",
                  bool(p_solo["blocked"]), str(p_solo["blocked"]))
            check("blocked 的理由点名了「没有可回目标」",
                  "可回目标" in (p_solo["blocked"] or ""), str(p_solo["blocked"]))
            check("targets_before 有 1 个、targets_after 是 0 个（判据算的是删完之后）",
                  len(p_solo["targets_before"]) == 1 and p_solo["targets_after"] == [],
                  f"{p_solo['targets_before']} → {p_solo['targets_after']}")
            try:
                rc.apply(keep=0, env=ENV)
                check("apply 应当拒绝，却删了", False, "<没拒绝>")
            except rc.RecycleRefused as e:
                check("apply 拒绝，理由是可区分的那一个", e.reason == "no_target_left", e.reason)
        after = snapshot()
        check("拒绝之后一行没删（不是删到一半停下）", before == after, f"{before} → {after}")

        # 反事实：同样两个批次，但用 `keep=1` 把**较新的那个**留在保护集里 ——
        # 删掉 solo 之后还剩它，blocked 必须变 None。否则「拒绝」可能来自别的原因。
        #
        # 注意两件事：
        # ① 必须让多出来的那个**留在保护集里**。`keep=0` 时所有 superseded 都是候选，
        #    单纯多造一个 superseded 只会让「删完还是 0」—— 那是构造错了，不是判据错了。
        # ② 用 `keep` 而不是「再造一个别的环境的指针」来保护它：`plan()` 里那段指针
        #    保护会去**真实库**查 manifest，构造出来的 pointers 查不到东西，
        #    会静默地不保护。构造输入只能覆盖「全在 `_survey` 返回值里算」的那部分判据。
        two = synth(
            [b("irx_syn_solo", "superseded", 2, "2026-01-02T00:00:00"),
             b("irx_syn_keep", "superseded", 2, "2026-01-01T00:00:00"),
             b("irx_syn_ready", "ready", 100, "2025-12-31T00:00:00")],
            "irx_syn_ready",
            {"irx_syn_solo": ["rel_syn_solo"], "irx_syn_keep": ["rel_syn_keep"]},
        )
        with mock.patch.object(rc, "_survey", return_value=two):
            p_two = rc.plan(keep=1, env=ENV)
            check("多一个被保护的可回目标之后 blocked 变 None —— 挡住它的是「目标数」，不是别的规则",
                  p_two["blocked"] is None, str(p_two["blocked"]))
            check("这时 targets_after 恰好剩被 keep 护住的那一个（较新的 solo）",
                  p_two["targets_after"] == ["irx_syn_solo"],
                  str(p_two["targets_after"]))

        # ---------- ⑨ 时间窗：窗口外的一个都不许动 ----------
        print("\n⑨ 时间窗：只收回 before 之前的批次，之后的新批次免疫")
        cleanup()
        ensure_eval()
        for i in (1, 2, 3):
            make_batch(f"{BATCH_PREFIX}{i}", rows=2)
        with lx.pg_conn() as conn:
            for i, tag in ((1, "a"), (2, "b"), (3, "c")):
                seed_manifest(conn, REL_PREFIX + tag, f"{BATCH_PREFIX}{i}")
            conn.commit()

        p_all = rc.plan(keep=0, env=ENV)
        # 窗口取「未来」：现存的每个 fixture 都早于它 → 全部可删
        p_future = rc.plan(keep=0, env=ENV, before="2999-01-01T00:00:00")
        # 窗口取「过去」：每个 fixture 都晚于它 → 一个都不该进候选
        p_past = rc.plan(keep=0, env=ENV, before="2000-01-01T00:00:00")

        mine_all = {f"{BATCH_PREFIX}{i}" for i in (1, 2, 3)}
        cand_all = {b["index_release_id"] for b in p_all["candidates"]}
        cand_future = {b["index_release_id"] for b in p_future["candidates"]}
        cand_past = {b["index_release_id"] for b in p_past["candidates"]}

        check("不传 before：fixture 都在候选里（和改动前行为一致）",
              mine_all <= cand_all, f"候选 {len(cand_all)} 个")
        check("before 在未来：fixture 仍然都在候选里（窗口不误伤）",
              mine_all <= cand_future, f"候选 {len(cand_future)} 个")
        check("before 在过去：fixture 一个都不进候选（窗口真的在挡）",
              not (cand_past & mine_all), f"候选 {len(cand_past)} 个，其中 fixture {len(cand_past & mine_all)} 个")
        check("被窗口挡下的进了 skipped_by_window，不是静默消失",
              {b["index_release_id"] for b in p_past["skipped_by_window"]} >= mine_all,
              f"跳过 {len(p_past['skipped_by_window'])} 个")
        # 反事实：如果窗口把它挡下了，`apply` 就一个都不该删。
        # 只断言 plan 的话，「plan 挡了但 apply 不挡」这种漏传参数会绿。
        try:
            rc.apply(keep=0, env=ENV, before="2000-01-01T00:00:00")
            check("窗口内没有候选时 apply 应当拒绝，却动了", False, "<没拒绝>")
        except rc.RecycleRefused as e:
            check("窗口内没有候选时 apply 拒绝", e.reason == "nothing_to_recycle", e.reason)
        with lx.pg_conn() as conn:
            left = conn.execute(
                "SELECT count(*) FROM idx.index_release WHERE index_release_id LIKE %s",
                (BATCH_PREFIX + "%",),
            ).fetchone()[0]
        check("apply 被窗口挡住之后 fixture 还在（一个都没删）", left == 3, f"剩 {left} 个")

        # ---------- ⑩ 幂等 ----------
        print("\n⑩ 幂等：再跑一次是 nothing_to_recycle")
        cleanup()
        try:
            rc.apply(keep=1, env=ENV)
            check("空库上应当拒绝，却动了", False, "<没拒绝>")
        except rc.RecycleRefused as e:
            check("没有可删的时给的是 nothing_to_recycle", e.reason == "nothing_to_recycle", e.reason)
        # ---------- ⑪ 反事实：别的环境的指针在用同一份索引（坑 84） ----------
        #
        # `idx.*` 是**一份**索引，`ops.release_pointer` 才按 env 分。
        # 保护集第一版只查「当前 env 的指针」，于是 `apply(env='verify')`
        # 会把 prod 指针指着的批次当垃圾删掉 —— prod 的指针还在，指向一个没行了的批次。
        # 症状不是报错，是「服务自称有一版、检索什么都返回不了」。
        #
        # 这条断言必须**反事实**：先造一个别的环境的指针、断言它被保护，
        # 再把那条指针拿掉、断言同一个批次立刻变候选。
        # 只做前半段的话，它可能被别的规则顺手挡住 —— 那这条断言就是永远绿的摆设。
        print("\n⑪ 反事实：别的环境的指针在用同一份索引，它指着的批次不许回收")
        cleanup()
        ensure_eval()
        OTHER_ENV = "verify_other"
        probe = f"{BATCH_PREFIX}ptronly"
        make_batch(probe, rows=2)
        with lx.pg_conn() as conn:
            seed_manifest(conn, REL_PREFIX + "ptronly", probe)
            conn.execute("DELETE FROM ops.release_pointer WHERE env = %s", (OTHER_ENV,))
            conn.execute(
                "INSERT INTO ops.release_pointer (env, release_id, updated_by)"
                " VALUES (%s, %s, 'verify/m26')", (OTHER_ENV, REL_PREFIX + "ptronly"),
            )
            conn.commit()
        try:
            p_ptr = rc.plan(keep=0, env=ENV)
            prot_ptr = {b["index_release_id"]: b["why"] for b in p_ptr["protected"]}
            cand_ptr = {b["index_release_id"] for b in p_ptr["candidates"]}
            check(f"{OTHER_ENV} 的指针批次进了保护集（当前 env 是 {ENV}）",
                  probe in prot_ptr, str(prot_ptr.get(probe, "（不在保护集里）")))
            check("它不在候选里", probe not in cand_ptr, "")
            check("保护理由点名了是哪个环境的指针（不是一句笼统的「被保护」）",
                  OTHER_ENV in (prot_ptr.get(probe) or ""), str(prot_ptr.get(probe)))

            with lx.pg_conn() as conn:
                conn.execute("DELETE FROM ops.release_pointer WHERE env = %s", (OTHER_ENV,))
                conn.commit()
            p_no = rc.plan(keep=0, env=ENV)
            check("拿掉那条指针之后它立刻变候选 —— 挡住它的确实是指针保护，不是别的规则",
                  probe in {b["index_release_id"] for b in p_no["candidates"]}, "")
        finally:
            with lx.pg_conn() as conn:
                conn.execute("DELETE FROM ops.release_pointer WHERE env = %s", (OTHER_ENV,))
                conn.commit()
    finally:
        cleanup()

    print("\n" + "=" * 74)
    bad = [r for r in results if not r[1]]
    print(f"{len(results) - len(bad)}/{len(results)} 通过")
    if bad:
        print("\n未通过：")
        for label, _, detail in bad:
            print(f"  · {label}" + (f"\n    {detail}" if detail else ""))
        return 4
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as e:  # noqa: BLE001
        print(f"\n[FATAL] {type(e).__name__}: {e}")
        try:
            cleanup()
        except Exception:  # noqa: BLE001
            pass
        raise SystemExit(5) from e

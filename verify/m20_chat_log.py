"""DoD：请求台账 + 坏例回捞（计划 C8 的取数源、C10 的落点）。

这一组验的不是「有张表」，是**台账能不能当证据用**。台账最容易做成的样子是
「写进去了」—— 而写进去和历史可查是两件事，差在三个地方，这一组就围着这三个：

  ① **快照里必须有当次检索到的块**，不是只有问句。
     只存问句的台账，"复现"能做到的极限是再跑一遍，而那证明不了当时是那个结果。
  ② **回放必须真的在比对**。这条用一条「会失败」的用例证明：
     手工把快照里的一个 chunk_id 改掉 → 回放必须报出差异。
     没有这条用例，一个永远返回 identical 的实现会全绿。
  ③ **捞取必须幂等且能分辨来源**。规则每天扫一遍，
     没有去重第二天表里就是十条同一个问题；而规则捞的和人报的混成一种，
     规则一改就会把「用户抱怨过」一起抹掉。

另外两条口径类断言，它们防的是「指标看起来正常但其实没意义」：

  · 覆盖率的分母是**全部请求**（含拒答），不是「成功的那些」——
    只算成功的覆盖率恒为 100%，而它恰恰是用户最不关心的那个数；
  · 成本在没给单价时必须是 `null` + `priced: false`，**不许编一个 0**。

退出码：
  0  全过
  3  环境没起来（PG 连不上 / 迁移没跑）
  4  有条目没通过
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

# 本脚本走 TestClient 打的是**真接口**，产生的行和线上流量长得一模一样。
# 不标来源的话，`origin='api'` 里会混进一堆 DoD 流量，而「线上 P95 / 覆盖率 / 成本」
# 就被测试拉偏了 —— 偏偏那三个数看起来完全正常，没人会怀疑。
# 所以：进这个脚本就先把来源钉死成 verify。
os.environ["CONTEXTA_RECORD_ORIGIN"] = "verify"

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

import psycopg  # noqa: E402

# 默认不碰外网：生成 mock、判定关掉、embedding 走夹具。
# 这里验的是埋点与台账结构。
# 想验真模型路径：`CONTEXTA_VERIFY_REAL_LLM=1 make verify-xxx`。
from _env import harden  # noqa: E402

harden()

from serve import badcase as bc  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import rag  # noqa: E402

results: list[tuple[str, bool, str]] = []
TAG = "v20_" + datetime.now(timezone.utc).strftime("%H%M%S")
# 有些入口的 trace_id 是服务自己生成的（/copilot/chat），前缀管不住它们。
# 测完要删，所以记在这里 —— 只按 TAG 前缀删是不够的。
EXTRA_TRACE_IDS: list[str] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def cleanup() -> None:
    """只删本组造的行。**按 tag 删，不按条件删** ——
    写错一个 WHERE 就会把真台账删掉，而台账是 append-only 的证据。"""
    with lx.pg_conn() as conn:
        conn.execute("DELETE FROM ops.bad_case WHERE trace_id LIKE %s", (f"{TAG}%",))
        conn.execute("DELETE FROM ops.chat_log WHERE trace_id LIKE %s", (f"{TAG}%",))
        for tid in EXTRA_TRACE_IDS:
            conn.execute("DELETE FROM ops.bad_case WHERE trace_id = %s", (tid,))
            conn.execute("DELETE FROM ops.chat_log WHERE trace_id = %s", (tid,))
        conn.commit()


def main() -> int:
    print("=" * 78)
    print("DoD · 请求台账 + 坏例回捞（C8 / C10）")
    print("=" * 78)

    try:
        with lx.pg_conn() as conn:
            conn.execute("SELECT 1 FROM ops.chat_log LIMIT 1")
    except psycopg.Error as e:
        print(f"环境没起来：{e}")
        return 3

    cleanup()

    # ── ① 表结构：约束真的在库里，不是只写在代码里 ────────────────────
    print("\n① 表结构与约束（CHECK 是数据的事，不能只靠调用方自觉）")
    with lx.pg_conn() as conn:
        n_chat = conn.execute(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_schema='ops' AND table_name='chat_log'"
        ).fetchone()[0]
        n_bad = conn.execute(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_schema='ops' AND table_name='bad_case'"
        ).fetchone()[0]
    check("ops.chat_log 存在且列齐（≥ 16 列）", n_chat >= 16, f"{n_chat} 列")
    check("ops.bad_case 存在且列齐（≥ 8 列）", n_bad >= 8, f"{n_bad} 列")

    # 拒答必须带理由：理由为空说明代码里有个分支忘了填，
    # 而那种分支在值班时表现为「它拒答了，但不知道为什么」。
    refused_no_reason = False
    try:
        with lx.pg_conn() as conn:
            conn.execute(
                "INSERT INTO ops.chat_log (trace_id, question, answer, refused, mode, release_id) "
                "VALUES (%s, 'q', 'a', true, 'hybrid', 'none')",
                (f"{TAG}_bad1",),
            )
            conn.commit()
    except psycopg.errors.CheckViolation:
        refused_no_reason = True
        with lx.pg_conn() as conn:
            conn.commit()
    check("拒答但不填理由 → 写不进去（CHECK 拦住）", refused_no_reason)

    bad_mode = False
    try:
        with lx.pg_conn() as conn:
            conn.execute(
                "INSERT INTO ops.chat_log (trace_id, question, answer, mode, release_id) "
                "VALUES (%s, 'q', 'a', 'magic', 'none')",
                (f"{TAG}_bad2",),
            )
            conn.commit()
    except psycopg.errors.CheckViolation:
        bad_mode = True
        with lx.pg_conn() as conn:
            conn.commit()
    check("未知 mode 写不进去", bad_mode)

    bad_origin = False
    try:
        with lx.pg_conn() as conn:
            conn.execute(
                "INSERT INTO ops.chat_log (trace_id, question, answer, mode, release_id, origin) "
                "VALUES (%s, 'q', 'a', 'hybrid', 'none', 'somewhere')",
                (f"{TAG}_bad3",),
            )
            conn.commit()
    except psycopg.errors.CheckViolation:
        bad_origin = True
        with lx.pg_conn() as conn:
            conn.commit()
    check("未知 origin 写不进去（口径必须能被枚举）", bad_origin)

    # ── ② 记账：一次问答一行，且快照带得住 ────────────────────────────
    print("\n② 记账：快照里必须有当次检索到的块")
    q_hit = "E-1042 是什么错误"
    r_hit = rag.answer(q_hit, top_k=5, trace_id=f"{TAG}_hit")
    bc.record(q_hit, r_hit, origin="verify", mode="hybrid", top_k=5)

    row = bc.get(f"{TAG}_hit")
    check("回答后能在 ops.chat_log 里查到", row is not None)
    if row:
        snap = row["retrieval"] or {}
        check("retrieval 里存了 top_k 与 mode（回放要用它，不能取现在的默认值）",
              snap.get("top_k") == 5 and snap.get("mode") == "hybrid",
              json.dumps({k: snap.get(k) for k in ("top_k", "mode", "strategy")}, ensure_ascii=False))
        hits = snap.get("hits") or []
        check(f"快照里真存了检索结果（{len(hits)} 条，与响应的引用数一致）",
              len(hits) == len(r_hit.citations),
              f"快照 {len(hits)} / 引用 {len(r_hit.citations)}")
        check("每条快照带 chunk_id + score（没有 chunk_id 就无法逐条比）",
              all(h.get("chunk_id") and h.get("score") is not None for h in hits),
              json.dumps(hits[0], ensure_ascii=False) if hits else "")
        check("快照**不存正文**（台账体积该由请求数决定，不是语料大小）",
              all("text" not in h for h in hits))
        check("cited_ids 与响应里的 evidence_ids 逐条一致",
              (row["cited_ids"] or []) == r_hit.evidence_ids)
        check("n_citations 与引用条数一致", row["n_citations"] == len(r_hit.citations))

    # 拒答那条也要有快照 —— 「当时一条都没召回」正是最该被复现的一类，
    # 而只存成功路径的话，它恰恰是唯一存不到的。
    q_miss = "玻利维亚的食蚁兽迁徙路线是什么"
    r_miss = rag.answer(q_miss, top_k=5, trace_id=f"{TAG}_miss")
    bc.record(q_miss, r_miss, origin="verify", mode="hybrid", top_k=5)
    row_miss = bc.get(f"{TAG}_miss")
    check("拒答也记账（refused=true 且理由非空）",
          row_miss is not None and row_miss["refused"] and row_miss["refusal_reason"],
          (row_miss or {}).get("refusal_reason", ""))
    check("拒答那条的快照是空列表（不是 NULL —— 「查过、没有」和「没查」要能分辨）",
          row_miss is not None and (row_miss["retrieval"] or {}).get("hits") == [])

    # 拒答时索引是好的，所以它也有批次号。这条断言说的是「拒答的日志里也要有批次号」——
    # 没有它，「为什么拒答」的第一反应「是不是索引还没建」就得去翻 PG 才能回答。
    check("拒答那条也记了批次号（不是空 —— 不然「是不是没建索引」要翻库才知道）",
          row_miss is not None and row_miss["release_id"].startswith("irx_"),
          (row_miss or {}).get("release_id", ""))

    # 真·空索引那种情况：构造一个 release_id 为空的结果，看落库是不是 "none"。
    # 不拿真索引去试 —— 把批次 state 改掉会污染别的用例，而这里要测的只是映射规则。
    fake = rag.AnswerResult(
        answer="（空）", citations=[], evidence_ids=[], release_id="",
        trace_id=f"{TAG}_empty", refused=True, refusal_reason="no_hits",
        retrieved=[],
    )
    bc.record("空索引时的问题", fake, origin="verify", mode="lexical", top_k=3)
    row_e = bc.get(f"{TAG}_empty")
    check("空 release_id 存成 'none' 而不是空串（空串在 GROUP BY 里会和真批次混成一类）",
          row_e is not None and row_e["release_id"] == "none",
          (row_e or {}).get("release_id", "<没查到>"))

    # ── ③ 幂等：同一个 trace 记两次只留第一份 ──────────────────────────
    print("\n③ 幂等：重复记账不覆盖事实")
    bc.record("被改过的问句", r_hit, origin="eval", mode="lexical", top_k=99)
    row2 = bc.get(f"{TAG}_hit")
    check("同 trace_id 再记一次，库里仍然只有 1 行",
          row2 is not None
          and (row2["question"] == q_hit and row2["origin"] == "verify"),
          f"question={row2['question']!r} origin={row2['origin']!r}")
    with lx.pg_conn() as conn:
        n = conn.execute(
            "SELECT count(*) FROM ops.chat_log WHERE trace_id = %s", (f"{TAG}_hit",)
        ).fetchone()[0]
    check("（行数也是 1，不是 2）", n == 1, f"{n} 行")

    # ── ④ 回放：真的在比，不是恒等 ────────────────────────────────────
    print("\n④ 回放：同批次同内容 → identical")
    rep = bc.replay(f"{TAG}_hit")
    check("verdict = identical（索引没变，检索就该逐条同序）",
          rep["verdict"] == "identical", rep["verdict"])
    check("旧快照与重跑的 chunk_id 序列完全相同",
          rep["old_ids"] == rep["now_ids"] and rep["old_ids"])
    check("old_strategy 也存下来了（否则「为什么命中」查不回来）",
          bool(rep["old_strategy"]), str(rep["old_strategy"]))

    # 这条是本组的**反作用力**：把快照改掉一个 id，回放必须报差异。
    # 没有它，一个永远 return identical 的实现会全绿 —— 而那种实现等于没有回放。
    print("\n④b 反作用力：快照被人为改坏，回放必须报出来")
    with lx.pg_conn() as conn:
        conn.execute(
            """
            UPDATE ops.chat_log
               SET retrieval = jsonb_set(
                     retrieval, '{hits,0,chunk_id}', '"chk_DEADBEEFDEADBEEF"'::jsonb)
             WHERE trace_id = %s
            """,
            (f"{TAG}_hit",),
        )
        conn.commit()
    rep2 = bc.replay(f"{TAG}_hit")
    check("verdict 不再是 identical", rep2["verdict"] != "identical", rep2["verdict"])
    check("missing_now 报出那个被改掉的 id",
          "chk_DEADBEEFDEADBEEF" in rep2["missing_now"], str(rep2["missing_now"]))
    check("new_now 报出真实存在、但快照里没有的那个 id",
          rep2["new_now"] and rep2["now_ids"][0] in rep2["new_now"], str(rep2["new_now"]))

    # 复原，后面的用例还要用干净的快照
    with lx.pg_conn() as conn:
        conn.execute(
            """
            UPDATE ops.chat_log
               SET retrieval = jsonb_set(retrieval, '{hits,0,chunk_id}', %s::jsonb)
             WHERE trace_id = %s
            """,
            (json.dumps(rep2["now_ids"][0]), f"{TAG}_hit"),
        )
        conn.commit()
    check("复原后回放重新变成 identical（证明上面那条差异是被改坏引起的）",
          bc.replay(f"{TAG}_hit")["verdict"] == "identical")

    print("\n④c 回放拒答那条")
    rep_miss = bc.replay(f"{TAG}_miss")
    check("当时拒答、现在也拒答 → both_empty（不是 identical —— 它俩的含义不同）",
          rep_miss["verdict"] == "both_empty", rep_miss["verdict"])

    # ── ⑤ 规则捞取 ────────────────────────────────────────────────────
    print("\n⑤ 规则捞取：拒答进待办，且重复扫不会长出新行")
    sw1 = bc.sweep(origin="verify")
    check(f"扫出 {sw1['total']} 条（拒答那条）", sw1["created"]["rule:refused"] >= 1,
          json.dumps(sw1, ensure_ascii=False))
    sw2 = bc.sweep(origin="verify")
    check("再扫一次：0 条新增（幂等靠 UNIQUE(trace_id, source)，不靠调用方小心）",
          sw2["total"] == 0, json.dumps(sw2, ensure_ascii=False))

    with lx.pg_conn() as conn:
        n_refused = conn.execute(
            "SELECT count(*) FROM ops.bad_case WHERE trace_id = %s AND source = 'rule:refused'",
            (f"{TAG}_miss",),
        ).fetchone()[0]
    check("拒答那条真的在待办里", n_refused == 1, f"{n_refused} 行")

    # 「规则是真的在筛」不能靠断言 True 来证明，要拿另一条不该被捞的行来对照。
    with lx.pg_conn() as conn:
        n_hit_case = conn.execute(
            "SELECT count(*) FROM ops.bad_case WHERE trace_id = %s", (f"{TAG}_hit",)
        ).fetchone()[0]
    check("对照：**答了且有引用**的那条待办 0 行（规则在筛，不是全捞）",
          n_hit_case == 0, f"{n_hit_case} 行")

    # origin 过滤：评测造的拒答是**预期的**，扫进生产待办只会把真待办淹掉。
    print("\n⑤b origin 过滤：评测造的坏例不混进线上待办")
    q_eval = "玻利维亚的食蚁兽迁徙路线是什么"   # 同一条，换个 trace 算评测流量
    r_eval = rag.answer(q_eval, top_k=5, trace_id=f"{TAG}_eval")
    bc.record(q_eval, r_eval, origin="eval", mode="hybrid", top_k=5)

    # 这一组不能让「对照组为空」蒙混过关。如果扫的那个 origin 一行都没有，
    # 「没捞到 eval 的」就是必然的 —— 恒真断言，等于没测。
    # 所以先往 verify 里放一条**新的**拒答，让这次扫有活可干；
    # 它被捞到，才证明扫描真的在跑；此时 eval 那条仍在外面，才证明是 origin 在筛。
    q_live = "马达加斯加的指猴夜间活动规律"
    r_live = rag.answer(q_live, top_k=5, trace_id=f"{TAG}_miss2")
    bc.record(q_live, r_live, origin="verify", mode="hybrid", top_k=5)

    sw_v = bc.sweep(origin="verify")
    with lx.pg_conn() as conn:
        n_eval_case = conn.execute(
            "SELECT count(*) FROM ops.bad_case WHERE trace_id = %s", (f"{TAG}_eval",)
        ).fetchone()[0]
        n_live_case = conn.execute(
            "SELECT count(*) FROM ops.bad_case WHERE trace_id = %s", (f"{TAG}_miss2",)
        ).fetchone()[0]
    check("verify 这次扫真的在干活（新造的拒答被捞进来）",
          n_live_case == 1 and sw_v["created"]["rule:refused"] >= 1,
          f"本次 verify 扫新增 {sw_v['total']}，miss2 那条待办 {n_live_case} 行")
    check("同一次扫里，origin='eval' 的拒答没被捞出来",
          n_eval_case == 0, f"eval 那条待办 {n_eval_case} 行")
    sw_eval = bc.sweep(origin="eval")
    with lx.pg_conn() as conn:
        n_eval_case2 = conn.execute(
            "SELECT count(*) FROM ops.bad_case WHERE trace_id = %s", (f"{TAG}_eval",)
        ).fetchone()[0]
    check("改成 origin='eval' 扫，它才被捞进来",
          n_eval_case2 == 1 and sw_eval["created"]["rule:refused"] >= 1)

    # ── ⑥ 人工差评 ────────────────────────────────────────────────────
    print("\n⑥ 人工差评：trace_id 是唯一入口")
    out = bc.capture(f"{TAG}_hit", source="human:thumbs_down", severity=3, note="答案答非所问")
    check("能捞上（created=True）", out["created"], str(out))
    out2 = bc.capture(f"{TAG}_hit", source="human:thumbs_down", severity=3, note="再说一遍")
    check("同一条同来源再捞 → created=False（不会长出第二条待办）",
          not out2["created"], str(out2))

    opened = bc.open_cases(limit=200)
    mine = [c for c in opened if c["trace_id"] == f"{TAG}_hit"]
    check("能在待办列表里看到，且带 severity=3", bool(mine) and mine[0]["severity"] == 3)
    check("待办里带得出 question（人是靠问句认出来的，不是靠 trace_id）",
          bool(mine) and mine[0]["question"] == q_hit)

    # 人报的比规则捞的优先：规则几百条、人报一条，而人报的往往最疼。
    order_ok = all(
        opened[i]["severity"] >= opened[i + 1]["severity"] for i in range(len(opened) - 1)
    )
    check("待办按 severity 降序排（人报的 3 分排在最前）", order_ok)

    check("不存在的 trace_id 捞不上（拒绝得明确，不是静默插入）",
          _raises(lambda: bc.capture(f"{TAG}_nope", "human:thumbs_down")))

    check("未知 severity 直接拒绝", _raises(lambda: bc.capture(f"{TAG}_hit", "human:thumbs_down", 9)))
    check("未知状态直接拒绝", _raises(lambda: bc.set_status("bc_xxx", "done")))

    bc_id = out["bad_case_id"]
    check("能改状态", bc.set_status(bc_id, "triaged") and
          bc.set_status(bc_id, "fixed"))
    opened2 = [c for c in bc.open_cases(limit=200) if c["bad_case_id"] == bc_id]
    check("改完就不在 open 列表里了（待办会收敛，不是越堆越多）", not opened2)

    # ── ⑦ 指标：分母写清楚 ────────────────────────────────────────────
    print("\n⑦ 三个新指标（C8）：分母必须说得清")
    lat = bc.p95_latency(origin="verify", window="1 hour")
    check("P95 算得出来", lat["p95_ms"] is not None, json.dumps(lat, ensure_ascii=False))
    check("P95 ≥ P50（不然说明分位数算反了）",
          lat["p50_ms"] is not None and lat["p95_ms"] >= lat["p50_ms"],
          f"p50={lat['p50_ms']} p95={lat['p95_ms']}")
    check("P95 ≤ 最慢那条", lat["worst_ms"] is not None and lat["p95_ms"] <= lat["worst_ms"])
    # 「分母是对的」不能靠一个魔法数字（这个数字会随用例增减而失效），
    # 要拿库里真有的行数来对。
    with lx.pg_conn() as conn:
        n_verify = conn.execute(
            "SELECT count(*) FROM ops.chat_log "
            "WHERE origin = 'verify' AND asked_at >= now() - interval '1 hour'"
        ).fetchone()[0]
    check("分母 = 这一窗口里该 origin 的全部行数（含拒答），不是「成功的那些」",
          lat["n"] == n_verify and lat["n"] >= 3, f"p95.n={lat['n']} 库里={n_verify}")

    cov = bc.coverage(origin="verify", window="1 hour")
    check("覆盖率的分母是全部请求，不是「成功的那些」",
          cov["n"] == lat["n"], f"coverage.n={cov['n']} latency.n={lat['n']}")
    check("拒答被计入分母（refused ≥ 1）", cov["refused"] >= 1, str(cov))
    # 容差要对齐被测函数自己声明的精度（它 round 到 4 位）。
    # 用 1e-9 去比一个 4 位小数的返回值，红的时候看起来像逻辑错了，其实只是精度不同。
    check("coverage_rate = answered / n（按实现声明的 4 位精度比）",
          abs(cov["coverage_rate"] - round(cov["answered"] / cov["n"], 4)) < 1e-12,
          f"{cov['answered']}/{cov['n']} = {cov['coverage_rate']}")

    cost = bc.cost_per_1k(origin="verify", window="1 hour")
    check("没给单价时 priced=false", cost["priced"] is False, str(cost))
    check("没给单价时 cost 是 None，**不是 0**（编一个 0 会让人以为免费）",
          cost["cost_per_1k_queries"] is None, str(cost["cost_per_1k_queries"]))
    check("token 数如实记 0（mock 不调远端，0 是真的 0）",
          cost["prompt_tokens"] == 0 and cost["completion_tokens"] == 0)
    cost2 = bc.cost_per_1k(origin="verify", window="1 hour", price_in=2.0, price_out=8.0)
    check("给了单价就算得出来（分母按每 1000 次请求折算）",
          cost2["priced"] is True and cost2["cost_per_1k_queries"] is not None, str(cost2))

    # ── ⑨ HTTP 层接线：接口真的在记账，不是只有 CLI 会记 ──────────────
    print("\n⑨ HTTP 层：/rag/answer 记账、/feedback 捞坏例、/copilot/chat 重放不重复记")
    from fastapi.testclient import TestClient  # noqa: PLC0415

    from serve.api import app as api_app  # noqa: PLC0415

    c = TestClient(api_app)
    tid_api = f"{TAG}_api"
    r = c.post("/rag/answer", json={"q": q_hit, "top_k": 5},
               headers={"x-request-id": tid_api})
    check("/rag/answer 返回 200 且带 X-Trace-Id",
          r.status_code == 200 and r.headers.get("x-trace-id") == tid_api)
    check("响应里**不含** retrieved（内部证据不出门）",
          "retrieved" not in r.json())
    row_api = bc.get(tid_api)
    check("接口层真的记了账，且 origin 跟着环境变量走（verify），不是写死 api",
          row_api is not None and row_api["origin"] == "verify",
          (row_api or {}).get("origin", "<没记>"))

    r2 = c.post("/feedback", json={"trace_id": tid_api, "helpful": False, "note": "答非所问"})
    check("差评落到待办（recorded=True）",
          r2.status_code == 200 and r2.json()["recorded"] is True, str(r2.json()))
    r3 = c.post("/feedback", json={"trace_id": tid_api, "helpful": True})
    check("好评不产生待办（待办的语义是有人要动手）",
          r3.status_code == 200 and r3.json()["recorded"] is False, str(r3.json()))
    r4 = c.post("/feedback", json={"trace_id": f"{TAG}_nope", "helpful": False})
    check("台账里没有的 trace → 404（不是 500：这是调用方拿错了 id）",
          r4.status_code == 404, str(r4.json())[:100])

    # 幂等重放不记账。这是「重放不是新请求」的落地证据：
    # execute() 不跑 → 就不会有第二行。
    #
    # **不能按 question 数行** —— 台账里可能有别的来源（手工 CLI、别的 DoD）问过同一句，
    # 那样数出来的 3 行里有一行跟本次无关。这正是坑 54 那一类（断言范围没说清自己是谁）。
    # 正确做法：拿本次这次 chat 的 trace_id，只数它。
    key = f"idem_{TAG}"
    rc1 = c.post("/copilot/chat", json={"message": q_hit, "idempotency_key": key})
    rc2 = c.post("/copilot/chat", json={"message": q_hit, "idempotency_key": key})
    tid_chat = rc1.json()["trace_id"]
    EXTRA_TRACE_IDS.append(tid_chat)
    check("重放返回同一个 trace_id（响应是缓存的那一份，不是重算的）",
          rc2.json()["trace_id"] == tid_chat, f"{tid_chat} vs {rc2.json()['trace_id']}")
    check("第二次响应的 replayed=true", rc2.json().get("replayed") is True)
    with lx.pg_conn() as conn:
        n_chat = conn.execute(
            "SELECT count(*) FROM ops.chat_log WHERE trace_id = %s", (tid_chat,)
        ).fetchone()[0]
    check("两次同 key 的 /copilot/chat 只记一次（重放没有产生新的观测事实）",
          n_chat == 1, f"{n_chat} 行")

    # ── ⑩ 权限：台账是最不该被下游读的一份 ────────────────────────────
    print("\n⑩ 权限：contexta_model 读不了台账")
    denied = _role_cannot_read("contexta_model", "ops.chat_log")
    check("contexta_model 读 ops.chat_log → 被拒（台账里全是用户问了什么）", denied)

    cleanup()
    with lx.pg_conn() as conn:
        left = conn.execute(
            "SELECT count(*) FROM ops.chat_log WHERE trace_id LIKE %s", (f"{TAG}%",)
        ).fetchone()[0]
    check("清理干净（本组造的行全部删掉，不留脏数据给下次）", left == 0, f"剩 {left} 行")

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


def _raises(fn) -> bool:
    try:
        fn()
    except ValueError:
        return True
    except Exception:  # noqa: BLE001
        return False
    return False


def _role_cannot_read(role: str, qualified: str) -> bool:
    """用受限角色真连一次。**不用 `has_table_privilege`** ——
    那函数查的是同一条权限，但它不会告诉你「连接本身能不能建」。
    真连一次的代价是几十毫秒，换来的是「这件事真的会发生」而不是「规则写着会」。"""
    import os

    try:
        with psycopg.connect(
            host=os.environ.get("PG_HOST", "localhost"),
            port=int(os.environ.get("PG_PORT", "5432")),
            user=role,
            password=os.environ.get("MODEL_DB_PASSWORD", "contexta_model_dev"),
            dbname=os.environ.get("PG_DATABASE", "contexta"),
            connect_timeout=5,
        ) as conn:
            conn.execute(f"SELECT 1 FROM {qualified} LIMIT 1")
            return False
    except psycopg.Error:
        return True


if __name__ == "__main__":
    raise SystemExit(main())

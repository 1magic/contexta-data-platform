"""DoD：埋点（计划 C9）—— 一次请求的三段 span + trace_id 全链路透传。

C9 的 DoD 是「一次请求能看到三段 span，trace_id 从入口贯穿到 LLM 调用」。
拆开是两件事，这一组各验一半：

  **结构**：span 的父子关系对不对、边界画在哪、拒答和降级路径长出什么形状。
  **透传**：同一个 trace_id 能不能在每一个 span 上都找到 ——
  「只在根上挂」也能通过「有 trace_id」这种模糊断言，但导出到后端之后
  按它检索只能查到一条，而这一层的全部意义正是「这一次请求的三段各自多久」。

还有三条不显眼但更容易出事的：

  · **setup 幂等** —— OTel 的全局 provider 只能设一次，重复设会静默失效
    （`set_tracer_provider` 第二次调用会被忽略，而不是报错）。
  · **没有 SDK 时必须退化成 no-op** —— 埋点跑在每次请求的热路径上，
    它的异常会变成 5xx。一条答不出问题的服务比一条没有埋点的服务坏得多。
  · **降级不是错误** —— 生成挂了但有证据，这是设计好的第二条路。
    把它标成 span ERROR 的后果是告警天天响，然后没人看告警。

退出码：
  0  全过
  3  环境没起来（PG / 索引）
  4  有条目没通过
"""

from __future__ import annotations

import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

# ⚠ 顺序有讲究：**必须在 import serve.api 之前** setup 带 InMemory exporter 的 provider。
# serve.api 在模块加载时会调一次 tracing.setup()（幂等），那次会把全局 provider 设成
# 「没有 exporter 的版本」——而 OTel 的全局 provider 只接受第一次设置。
# 所以这个 import 顺序不是风格问题，是能不能观测到的问题。
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter  # noqa: E402

from serve import tracing  # noqa: E402

EXPORTER = InMemorySpanExporter()
SETUP_OK = tracing.setup(exporter=EXPORTER)

import psycopg  # noqa: E402

from serve import lexical_index as lx  # noqa: E402
from serve import rag  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def spans() -> list:
    return list(EXPORTER.get_finished_spans())


def by_name(name: str) -> list:
    return [s for s in spans() if s.name == name]


def tree(ss: list) -> str:
    """把 span 列表压成一行 `name(parent)→…`，失败时能一眼看出形状不对。"""
    ids = {s.context.span_id: s.name for s in ss}
    return " ".join(
        f"{s.name}({ids.get(s.parent.span_id, '根') if s.parent else '根'})" for s in ss
    )


def main() -> int:
    print("=" * 78)
    print("DoD · 埋点（C9）")
    print("=" * 78)

    try:
        with lx.pg_conn() as conn:
            conn.execute("SELECT 1 FROM idx.index_release LIMIT 1")
    except psycopg.Error as e:
        print(f"环境没起来：{e}")
        return 3

    check("tracing.setup(exporter=...) 装上了（不是退化模式）", SETUP_OK)

    # ── ① setup 幂等 ────────────────────────────────────────────────
    print("\n① setup 幂等：OTel 的全局 provider 只能设一次，重复设是**静默失效**的")
    again = tracing.setup(exporter=InMemorySpanExporter())
    check("第二次 setup 返回 True，但不换掉已有的 provider", again is True)
    EXPORTER.clear()
    rag.answer("E-1042 是什么错误", top_k=2)
    check("**仍写进第一个 exporter** —— 说明第二个 exporter 没生效（没有叠加）",
          len(spans()) > 0, f"第一个 exporter 收到 {len(spans())} 条")

    # ── ② 结构：三段 span + 根 ──────────────────────────────────────
    print("\n② 一次正常应答：retrieve / validate / generate 三段都在，且挂在同一个根下")
    EXPORTER.clear()
    r = rag.answer("E-1042 是什么错误", top_k=3)
    ss = spans()
    names = [s.name for s in ss]
    check("三段齐（retrieve / validate / generate）",
          all(n in names for n in ("retrieve", "validate", "generate")), tree(ss))
    check("有根 span `rag.answer`", "rag.answer" in names)
    root = next((s for s in ss if s.name == "rag.answer"), None)
    check("根 span 没有父", root is not None and root.parent is None)
    kids = [s for s in ss if s.name != "rag.answer"]
    check("其余三段都是它的子 span（同一棵树，不是三条散记录）",
          all(s.parent is not None and s.parent.span_id == root.context.span_id for s in kids),
          tree(ss))

    # ── ③ 透传：业务 trace_id 要在每一个 span 上 ────────────────────
    print("\n③ 全链路透传：业务 trace_id 在**每一个** span 上，不只是根")
    tids = {s.name: s.attributes.get(tracing.TRACE_ID_ATTR) for s in ss}
    check("所有 span 上都挂着 trace_id", all(v == r.trace_id for v in tids.values()),
          str(tids))
    check("（第一版只有根有，症状是 attr_tid=None —— 而父子关系完全正确）",
          all(v is not None for v in tids.values()))
    otel_ids = {format(s.context.trace_id, "032x") for s in ss}
    check("OTel trace_id 全树一致（后端靠它关联）", len(otel_ids) == 1, str(otel_ids))
    check("业务 trace_id 是 16 位，OTel 的是 32 位 —— 两个都在，各干各的活",
          len(r.trace_id) == 16 and len(next(iter(otel_ids))) == 32,
          f"{r.trace_id} / {next(iter(otel_ids))[:16]}…")

    print("\n③b 属性带得住排查要用的信息")
    ret = by_name("retrieve")[0]
    check("retrieve 上有 hits 与 strategy",
          ret.attributes.get("retrieval.hits") == 3
          and ret.attributes.get("retrieval.strategy") == r.query_strategy,
          f"hits={ret.attributes.get('retrieval.hits')} strategy={ret.attributes.get('retrieval.strategy')}")
    val = by_name("validate")[0]
    check("validate 上有 kept / dropped",
          val.attributes.get("citations.kept") == len(r.citations)
          and val.attributes.get("citations.dropped") == len(r.dropped),
          f"kept={val.attributes.get('citations.kept')} dropped={val.attributes.get('citations.dropped')}")
    gen = by_name("generate")[0]
    check("generate 上有 provider 与证据条数",
          gen.attributes.get("llm.provider") == r.provider
          and gen.attributes.get("llm.evidence") == len(r.citations),
          f"provider={gen.attributes.get('llm.provider')} evidence={gen.attributes.get('llm.evidence')}")
    check("根 span 上有耗时（分段之外要有个总账，否则三段相加对不上总耗时没人知道）",
          isinstance(root.attributes.get("answer.elapsed_ms"), int))

    # ── ④ 拒答路径的**形状**才是证据 ─────────────────────────────────
    print("\n④ 拒答路径：没有 validate 和 generate —— 没证据就不该调模型")
    EXPORTER.clear()
    r2 = rag.answer("玻利维亚的食蚁兽迁徙路线是什么", top_k=3)
    names2 = [s.name for s in spans()]
    check("确实拒答了", r2.refused and r2.refusal_reason == "no_hits")
    check("只有 retrieve + rag.answer 两个 span",
          sorted(names2) == ["rag.answer", "retrieve"], str(names2))
    check("**没有 generate span** —— 这是「没证据不调模型」的结构性证据",
          "generate" not in names2)
    root2 = next(s for s in spans() if s.name == "rag.answer")
    check("根 span 上记了 refused 与理由",
          root2.attributes.get("answer.refused") is True
          and root2.attributes.get("answer.refusal_reason") == "no_hits")
    check("拒答**没有**被标成 ERROR（它是设计好的结果，不是故障）",
          root2.status.status_code.name != "ERROR", root2.status.status_code.name)

    # ── ⑤ 降级：不是错误 ────────────────────────────────────────────
    print("\n⑤ 降级路径：generate 上标 degraded，但**不是** ERROR")
    EXPORTER.clear()
    r3 = rag.answer("E-1042 是什么错误", top_k=3, provider_name="failing")
    gen3 = by_name("generate")
    check("降级了", r3.degraded is True)
    check("generate span 上有 llm.degraded=true", bool(gen3)
          and gen3[0].attributes.get("llm.degraded") is True, str(gen3[0].attributes.get("llm.degraded")) if gen3 else "")
    check("**status 不是 ERROR** —— 降级是第二条路，不是故障；标成 ERROR 会让告警天天响",
          bool(gen3) and gen3[0].status.status_code.name != "ERROR",
          gen3[0].status.status_code.name if gen3 else "")
    check("根 span 上记了 degraded（统计要用它，找问题不该靠猜）",
          any(s.name == "rag.answer" and s.attributes.get("answer.degraded") is True
              for s in spans()))

    # ── ⑥ 真故障要标 ERROR（不然前面那条「不标 ERROR」就成了「从不标」）──
    print("\n⑥ 对照：校验真的做不了时，validate 要标 ERROR")
    import serve.rag as rag_mod

    original = rag_mod.ct.validate
    rag_mod.ct.validate = _boom  # type: ignore[assignment]
    try:
        EXPORTER.clear()
        r4 = rag.answer("E-1042 是什么错误", top_k=3)
    finally:
        rag_mod.ct.validate = original  # type: ignore[assignment]
    val4 = by_name("validate")
    check("校验抛异常 → 拒答（fail-closed）", r4.refused and r4.refusal_reason == "anchor_check_unavailable")
    check("validate span 被标成 ERROR", bool(val4) and val4[0].status.status_code.name == "ERROR",
          val4[0].status.status_code.name if val4 else "没有 validate span")
    check("而且**没有 generate span**（校验没过就不该往下走）",
          "generate" not in [s.name for s in spans()])

    # ── ⑦ 退化：没有 SDK 时不能炸 ───────────────────────────────────
    print("\n⑦ 退化：SDK 不在 / 没 setup 时，span() 必须是 no-op 且不抛")
    saved = tracing._tracer
    try:
        tracing._tracer = None
        ok = True
        detail = ""
        try:
            with tracing.span("noop.test", **{"a": 1, tracing.TRACE_ID_ATTR: "tid_degraded"}) as sp:
                inside = tracing.current_trace()
            check("退化模式下 span() 不抛，yield 的是 None", sp is None)
            check("退化模式下业务 trace_id **仍然能往下传**（否则日志就对不上了）",
                  inside == "tid_degraded", inside)
        except Exception as e:  # noqa: BLE001
            ok = False
            detail = f"{type(e).__name__}: {e}"
        check("整段没有异常", ok, detail)
    finally:
        tracing._tracer = saved

    check("恢复之后 span 又能产生（证明上面那段是退化，不是永久关掉）",
          _works_after_restore())

    # ── ⑧ HTTP 层：中间件成为父 span ────────────────────────────────
    print("\n⑧ HTTP 层：http.request 在外层，rag.answer 是它的子")
    from fastapi.testclient import TestClient  # noqa: PLC0415

    from serve.api import app  # noqa: PLC0415

    EXPORTER.clear()
    c = TestClient(app)
    r5 = c.post("/rag/answer", json={"q": "E-1042 是什么错误", "top_k": 3})
    ss5 = spans()
    names5 = [s.name for s in ss5]
    check("/rag/answer 200", r5.status_code == 200)
    check("有 http.request span", "http.request" in names5, tree(ss5))
    http_s = next((s for s in ss5 if s.name == "http.request"), None)
    ans_s = next((s for s in ss5 if s.name == "rag.answer"), None)

    # 断言写成「http.request 是 rag.answer 的**祖先**」而不是「父」：
    # FastAPI/Starlette 自己也会产生 span（fastapi.endpoint 等），中间夹一层是正常的。
    # 断言「父」会在框架一升级就红，而红的理由和我们要验的东西无关 ——
    # 要验的是「能沿父链走回入口」。
    check("http.request 是 rag.answer 的祖先（沿父链能走回入口）",
          http_s is not None and ans_s is not None
          and _is_ancestor(http_s, ans_s, {s.context.span_id: s for s in ss5}),
          tree(ss5))
    check("http.request 上带 method / path / status_code",
          http_s is not None and http_s.attributes.get("http.method") == "POST"
          and http_s.attributes.get("http.path") == "/rag/answer"
          and http_s.attributes.get("http.status_code") == 200,
          str({k: v for k, v in (http_s.attributes or {}).items() if k.startswith("http.")}))
    check("业务 trace_id 在 http.request 上也是同一个（响应头里那个）",
          http_s is not None
          and http_s.attributes.get(tracing.TRACE_ID_ATTR) == r5.headers.get("x-trace-id"),
          f"{http_s.attributes.get(tracing.TRACE_ID_ATTR) if http_s else None} vs {r5.headers.get('x-trace-id')}")
    check("三段业务 span 与入口在同一个 trace 上（面包屑连得起来）",
          len({format(s.context.trace_id, "032x") for s in ss5}) == 1,
          str({format(s.context.trace_id, "032x") for s in ss5}))

    print("\n⑧b 不该进 agree 的端点也要有 span（/healthz 不走 answer）")
    EXPORTER.clear()
    c.get("/healthz")
    check("/healthz 产生 http.request span", "http.request" in [s.name for s in spans()])
    check("/healthz **没有** rag.answer span（结构跟着路径走，不是造出来的）",
          "rag.answer" not in [s.name for s in spans()])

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


def _is_ancestor(anc, desc, by_id: dict) -> bool:
    """沿 desc 的父链往上走，看能不能走到 anc。"""
    node = desc
    seen = 0
    while node is not None and node.parent is not None and seen < 64:
        parent = by_id.get(node.parent.span_id)
        if parent is None:
            return False
        if parent.context.span_id == anc.context.span_id:
            return True
        node = parent
        seen += 1
    return False


def _boom(hits):
    raise rag.ct.AnchorUnavailable("trino 不可达（DoD 造）")


def _works_after_restore() -> bool:
    EXPORTER.clear()
    rag.answer("E-1042 是什么错误", top_k=2)
    return len(spans()) > 0


if __name__ == "__main__":
    raise SystemExit(main())

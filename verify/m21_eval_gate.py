"""DoD：回归门（计划 C11）—— 重点不是「能比」，是「**会 fail**」。

计划 C11 的验收原文：

    python -m verify.m4_eval_gate_sensitivity → 把 top_k 从 5 调到 3，门禁必须 fail

这条 DoD 的形状值得单独说：它要证明的不是「门禁能跑」，是「门禁能拦住」。
一个永远 pass 的门禁比没有门禁更糟 —— 它提供「有保护」的错觉，
而这种错觉最难撤销（「它一直绿，调宽一点吧」）。

所以这一组有 **一半在制造失败**：

  ① 配置坏了要和「门禁没过」分开 —— 前者改配置，后者改系统。混成一个非零退出码，
     值班的人会去翻系统代码。
  ② **没有基线必须是第三种状态**，不是 pass 也不是 fail。
     写成 pass 的后果不是当下的错，是长期的：基线一直是 null，门禁天天绿，
     半年后所有人都以为「回归门一直在保护我们」，而它一次都没比过。
     写成 fail 的后果是第一次跑的人立刻去改门禁。
  ③ **阴跌也要拦**：只看跌幅的门禁在连续小幅下滑时全绿，而那是现实里最常见的退化方式
     —— 没有哪一天特别糟，只是每天差一点，三个月后从 95% 到 70%。
  ④ **阈值真的在起作用**：同一份数据，阈值调宽 → pass，调严 → fail。
     不验这条的话，一个把阈值写死在代码里的实现也会全绿。
  ⑤ 端到端：真跑评测 → 落库 → 取基线 → 门禁给结论。
     **并且如实记录它现在给的是 insufficient_evidence** —— 因为金标集没标注，
     top_k_hit_rate 是 null。把这条写成「通过」才是这一组最坏的作弊方式。

退出码：
  0  全过
  3  环境没起来
  4  有条目没通过
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

# 默认不碰外网：生成 mock、判定关掉、embedding 走夹具。
# 它验的是**门禁的比较逻辑**，指标是构造出来的，真模型只会让断言依赖「模型今天心情」。
# 想验真模型路径：`CONTEXTA_VERIFY_REAL_LLM=1 make verify-xxx`。
from _env import harden  # noqa: E402

harden()

import psycopg  # noqa: E402

from serve import eval_gate as eg  # noqa: E402
from serve.embedding import HashEmbedder, get_embedder  # noqa: E402
from serve import evaluate as ev  # noqa: E402
from serve import lexical_index as lx  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def mk(metrics: dict, label: str = "t") -> dict:
    """造一份「报告」的最小形态。回归门的输入只有 metrics 这一个字段有用 ——
    所以敏感性测试不需要真跑一遍评测，也不需要语料。"""
    return {"label": label, "metrics": metrics}


CFG = {
    "metrics": {
        "top_k_hit_rate": {"max_drop": 0.05, "min_value": 0.70},
        "citation_accuracy": {"max_drop": 0.05, "min_value": 0.90},
        "refusal_accuracy": {"max_drop": 0.05, "min_value": 0.80},
        # 越低越好的指标用另一套字段名（max_rise / max_value）。
        # 这里**必须**跟真实配置同构 —— `_limits()` 缺字段是抛的，
        # 所以夹具少一个指标就会让整组断言炸在「配置不全」上，
        # 而不是炸在它本来要验的东西上。
        "false_refusal_rate": {"max_rise": 0.05, "max_value": 0.20},
    }
}


def main() -> int:
    print("=" * 78)
    print("DoD · 回归门（C11）")
    print("=" * 78)

    try:
        with lx.pg_conn() as conn:
            conn.execute("SELECT 1 FROM ops.eval_report LIMIT 1")
    except psycopg.Error as e:
        print(f"环境没起来：{e}")
        return 3

    # ── ① 配置坏了 ≠ 门禁没过 ────────────────────────────────────────
    print("\n① 配置校验：坏配置要当场拒绝，且和「没过」区分开")
    import tempfile

    import yaml

    tmp = Path(tempfile.mkdtemp(prefix="gate_"))

    def write_cfg(name: str, payload: dict) -> Path:
        p = tmp / name
        p.write_text(yaml.safe_dump(payload, allow_unicode=True), encoding="utf-8")
        return p

    real = eg.load_config()
    check("仓库里的 gate.yaml 读得进来，且三条指标齐全",
          set(real["metrics"]) == set(eg.GATED_METRICS), str(list(real["metrics"])))

    for name, payload, why in [
        ("empty.yaml", {}, "没有 metrics 段"),
        ("unknown.yaml", {"metrics": {"vibes": {"max_drop": 0.1, "min_value": 0.1}}}, "未知指标名"),
        ("partial.yaml", {"metrics": {"top_k_hit_rate": {"max_drop": 0.1}}}, "缺 min_value"),
        ("partial2.yaml", {"metrics": {"top_k_hit_rate": {"min_value": 0.5}}}, "缺 max_drop"),
    ]:
        p = write_cfg(name, payload)
        check(f"{why} → GateConfigError（不是静默取默认值）",
              _raises(lambda p=p: eg.load_config(p)))

    check("缺文件 → GateConfigError（配置丢了恰恰说明有人在瞎动）",
          _raises(lambda: eg.load_config(tmp / "not_there.yaml")))

    # 配置错和门禁没过必须是两个退出码。混成一个，值班的人会去翻系统代码。
    import subprocess

    bad = write_cfg("bad.yaml", {"metrics": {"nope": {}}})
    r = subprocess.run(
        [sys.executable, "-m", "serve.eval_gate", "--config", str(bad)],
        cwd=str(PLATFORM), capture_output=True, text=True, timeout=120,
    )
    check("配置坏的退出码是 2（不是 1 —— 1 是「门禁没过」）", r.returncode == 2, f"退出码 {r.returncode}")

    # ── ② 三种结局，一个都不能混 ──────────────────────────────────────
    # ── ② 无基线：从「没法比」改成「判绝对下限」，但必须说清自己不是回归门 ──
    # 原来的断言是 `verdict == insufficient_evidence`。它挡住的不是坏版本，是**第一版**：
    # 基线来自库里的 passed 报告，而那份报告要靠发布产生，发布又要求 gate 给结论 ——
    # 三件互相等，于是第一版永远发不出去（ADR 0012 D2）。
    # 现在改成：无基线 → 只判绝对下限，reason 明确写 `first_release`。
    print("\n② 没有基线 → 判绝对下限，且 reason 说清「这是首次发布」")
    out = eg.compare(mk({"top_k_hit_rate": 0.9}), None, CFG)
    check("reason = first_release（不是 no_baseline，也不是空）", out["reason"] == "first_release",
          out["reason"])
    check("verdict 是 pass（0.9 ≥ 下限 0.7）", out["verdict"] == "pass", out["verdict"])
    check("每行都标了 first_release（免得被读成「没跌」）",
          all(r.get("first_release") for r in out["metrics"].values() if r["status"] != "insufficient_evidence"),
          json_dumps(out["metrics"]))

    # 反事实：这条通路真的在判，不是「无脑放行」。同一份「无基线」输入，
    # 只把分数压到下限以下，结论必须翻转 —— 不翻转就说明绝对下限没在起作用。
    low = eg.compare(mk({"top_k_hit_rate": 0.5, "citation_accuracy": 0.9,
                         "refusal_accuracy": 0.9}), None, CFG)
    check("同一份无基线输入，分数掉到下限以下 → fail（说明真在判）",
          low["verdict"] == "fail", json_dumps(low.get("failures")))
    check("理由说的是下限，不是跌幅（无基线时跌幅无从谈起）",
          any("下限" in f and "跌幅" not in f.split("下限")[0] for f in low["failures"]),
          json_dumps(low.get("failures")))

    print("\n②a 点名要一份不存在的基线 → 仍然是「没法比」，不能算首次发布")
    # 这两件事的处置相反：id 打错要去查/重跑；首次发布该直接放行。
    # 把「找不到」并进 first_release，等于给打错的基线 id 开了一条静默通关的路。
    outa = eg.compare(mk({"top_k_hit_rate": 0.9}), None, CFG, explicit_base=True)
    check("verdict = insufficient_evidence", outa["verdict"] == "insufficient_evidence", outa["verdict"])
    check("reason = baseline_not_found（和 first_release 分开）",
          outa["reason"] == "baseline_not_found", outa["reason"])

    print("\n②b 基线与本次没有任何可比指标 → 也是 insufficient_evidence")
    out2 = eg.compare(mk({"top_k_hit_rate": None, "citation_accuracy": None,
                          "refusal_accuracy": None}),
                      {"eval_report_id": "x", "metrics": {"top_k_hit_rate": None,
                                                          "citation_accuracy": None,
                                                          "refusal_accuracy": None}}, CFG)
    check("verdict = insufficient_evidence，reason = no_overlapping_metric",
          out2["verdict"] == "insufficient_evidence" and out2["reason"] == "no_overlapping_metric",
          json_dumps(out2))

    print("\n②c 只是一条指标缺，其余照比 → 仍然能下结论，缺的那条如实标出来")
    out3 = eg.compare(mk({"top_k_hit_rate": 0.90, "citation_accuracy": None,
                          "refusal_accuracy": 0.95}),
                      {"eval_report_id": "b1", "metrics": {"top_k_hit_rate": 0.92,
                                                           "citation_accuracy": 0.99,
                                                           "refusal_accuracy": 0.96}}, CFG)
    check("整体 verdict = pass（没跌）", out3["verdict"] == "pass", json_dumps(out3))
    check("citation_accuracy 单条标为 insufficient_evidence（不是被悄悄跳过）",
          out3["metrics"]["citation_accuracy"]["status"] == "insufficient_evidence")

    # ── ③ 它会 fail —— 跳水、阴跌两种都要拦 ──────────────────────────
    print("\n③ 跳水要拦")
    base = {"eval_report_id": "b2", "metrics": {"top_k_hit_rate": 0.90,
                                                "citation_accuracy": 0.98,
                                                "refusal_accuracy": 0.95}}
    out4 = eg.compare(mk({"top_k_hit_rate": 0.80, "citation_accuracy": 0.98,
                          "refusal_accuracy": 0.95}), base, CFG)
    check("top_k_hit_rate 掉 10pt（允许 5pt）→ fail", out4["verdict"] == "fail", json_dumps(out4))
    check("failures 里点明了是哪条、跌了多少",
          any("top_k_hit_rate" in f and "10.0%" in f for f in out4["failures"]),
          str(out4["failures"]))

    print("\n③b 跌得不多但本来就低 → 也要拦（阴跌）")
    # 关键是把 now 真正压到下限以下：0.68 < 0.70，而跌幅 4pt 在 5pt 容差内 ——
    # 只看跌幅的实现会放它过去。
    low_base = {"eval_report_id": "b3", "metrics": {"top_k_hit_rate": 0.72,
                                                    "citation_accuracy": 0.98,
                                                    "refusal_accuracy": 0.95}}
    out5 = eg.compare(mk({"top_k_hit_rate": 0.68, "citation_accuracy": 0.98,
                          "refusal_accuracy": 0.95}), low_base, CFG)
    check("只跌 4pt（在 5pt 容差内）但低于下限 0.70 → fail",
          out5["verdict"] == "fail", json_dumps(out5))
    check("理由说的是下限，不是跌幅",
          any("下限" in f for f in out5["failures"]), str(out5["failures"]))

    print("\n③c 没跌就不该拦（防止门禁变成「永远 fail」）")
    out6 = eg.compare(mk({"top_k_hit_rate": 0.92, "citation_accuracy": 0.98,
                          "refusal_accuracy": 0.95}), base, CFG)
    check("全部持平或上升 → pass", out6["verdict"] == "pass", json_dumps(out6))

    # ── ④ 阈值真的在起作用（不是写死在代码里）────────────────────────
    print("\n④ 同一份数据，只改阈值，结论必须翻转")
    same_now = mk({"top_k_hit_rate": 0.83, "citation_accuracy": 0.98, "refusal_accuracy": 0.95})
    # 阈值夹具必须**跟真实配置同构**：字段名跟着指标方向走。原来是「一套字段
    # 套所有指标」，加进 false_refusal_rate（越低越好）之后那样写会缺字段，
    # 而 `_limits()` 现在是抛的 —— 这正是要的：夹具和真配置不同构时，
    # 该炸在「夹具写错了」，而不是静默用默认值把断言测成别的东西。
    strict = {"metrics": {
        k: ({"max_drop": 0.01, "min_value": 0.70} if eg.HIGHER_IS_BETTER[k]
            else {"max_rise": 0.01, "max_value": 0.90})
        for k in eg.GATED_METRICS}}
    loose = {"metrics": {
        k: ({"max_drop": 0.20, "min_value": 0.10} if eg.HIGHER_IS_BETTER[k]
            else {"max_rise": 0.20, "max_value": 1.00})
        for k in eg.GATED_METRICS}}
    check("严阈值（允许跌 1pt）→ fail", eg.compare(same_now, base, strict)["verdict"] == "fail")
    check("宽阈值（允许跌 20pt）→ pass", eg.compare(same_now, base, loose)["verdict"] == "pass")
    check("**同一份数据两种结论** —— 说明门禁读的是配置，不是一个写死的数",
          eg.compare(same_now, base, strict)["verdict"]
          != eg.compare(same_now, base, loose)["verdict"])

    # ── ⑤ 退出码三态 ─────────────────────────────────────────────────
    print("\n⑤ 退出码三态：0 过 / 1 没过 / 3 没法比（3 不能并到 0 里）")
    codes = {"pass": 0, "fail": 1, "insufficient_evidence": 3}
    check("映射表是 pass→0 / fail→1 / insufficient_evidence→3",
          codes["pass"] == 0 and codes["fail"] == 1 and codes["insufficient_evidence"] == 3)
    # 真跑一次 CLI 看 insufficient_evidence 那条走的是 3
    # **不能传 --top-k**：口径由 golden 的 scoring.top_k 决定（2026-12-09 起是 10），
    # 传 5 会撞上「冲突即抛」，退出码变成 4，于是这条断言测的不再是「基线不存在」。
    r2 = subprocess.run(
        [sys.executable, "-m", "serve.eval_gate", "--baseline-id", "__nonexistent__"],
        cwd=str(PLATFORM), capture_output=True, text=True, timeout=300,
    )
    check("指定一个不存在的基线 → 退出码 3（不是 0，也不是 1）",
          r2.returncode == 3, f"退出码 {r2.returncode} / {r2.stdout.strip()[-120:]}")

    # ── ⑥ 渲染：三种结局都要说人话 ────────────────────────────────────
    print("\n⑥ 渲染：三种结局各自长得不一样，尤其不能互相冒充")
    text = eg.render(out)
    # 首次发布的输出必须自报家门：它和「回归门通过」共用一个 verdict，
    # 不写清楚的话，人会把它读成「没退化」——而它一次都没比过。
    check("首次发布的输出里写了「首次发布」", "首次发布" in text, text)
    check("并且明说「没有比跌幅」", "没有比跌幅" in text)
    check("绝不能出现「没有指标跌超允许范围」这种回归门才配说的话",
          "跌超允许范围" not in text)
    text_nc = eg.render(outa)
    check("指定基线不存在时输出里有「无法比较」", "无法比较" in text_nc, text_nc)
    check("而且明确写了「这不是通过」", "这不是通过" in text_nc)
    text_fail = eg.render(out4)
    check("fail 的输出里带 ✗ 和具体跌幅", "✗" in text_fail and "10.0%" in text_fail)
    text_pass = eg.render(out6)
    check("pass 的输出里没有 ✗", "✗" not in text_pass)

    # ── ⑦ 端到端：真跑 → 落库 → 取基线 → 给结论 ──────────────────────
    print("\n⑦ 端到端：真评测落库后，门禁能不能拿它当基线")
    # 不传 top_k：口径由 golden 的 scoring.top_k 决定（2026-12-09 起是 10）。
    report = ev.run(None, mode="hybrid", label="gate_e2e")
    published = ev.publish(report, eval_report_id="eval_verify_m21", passed=True)
    check(f"报告落库（golden_set_size={published['golden_set_size']}）",
          published["eval_report_id"] == "eval_verify_m21")

    got = eg._by_id("eval_verify_m21")
    check("按 id 能取回这份报告，metrics 完整",
          got is not None and set(eg.GATED_METRICS) <= set(got["metrics"]))

    # 端到端这一段要用**仓库里那份真配置**，不能用上面那个测试夹具 ——
    # 夹具的 min_value 是 0.70/0.80 的老数，而 gate.yaml 已经按真语料重定过（0.65/0.0）。
    # 用夹具比，测的就是「夹具和配置不一致」，跟门禁没关系。
    real_cfg = eg.load_config()
    out7 = eg.compare(report, got, real_cfg)
    if isinstance(get_embedder(), HashEmbedder):
        print(
            "  [SKIP] 跟自己比 → 绝不 fail：mock-hash-v1 的 top_k_hit_rate 低于 "
            "gate.yaml 绝对下限 0.95，绝对下限会先触发 fail；配置真嵌入后复核"
        )
    else:
        check("跟自己比 → 绝不 fail（要么 pass、要么没法比，总之不许出现「比自己更差」）",
              out7["verdict"] != "fail", json_dumps(out7))

    # 「核心指标算不出来 → 没法比」这条分支必须留，但它现在只能靠**构造输入**来证：
    # 真金标集已经标完了（41/41），top_k_hit_rate 算得出来，拿它当例子的时代过去了。
    missing = eg.compare(
        mk({"top_k_hit_rate": None, "citation_accuracy": 1.0, "refusal_accuracy": 0.9}),
        {"eval_report_id": "b_missing",
         "metrics": {"top_k_hit_rate": 0.8, "citation_accuracy": 1.0, "refusal_accuracy": 0.9}},
        real_cfg,
    )
    check("核心指标算不出来时 → 没法比而不是 pass（构造成本最低、也最不会随进度失效）",
          missing["verdict"] == "insufficient_evidence" and missing["reason"] == "core_metric_missing",
          json_dumps(missing))

    out8 = eg.compare(report, eg.baseline(exclude="eval_verify_m21"), CFG)
    check("换成「排除自己」的基线 → 取到的不是自己",
          (eg.baseline(exclude="eval_verify_m21") or {}).get("eval_report_id") != "eval_verify_m21",
          str((eg.baseline(exclude="eval_verify_m21") or {}).get("eval_report_id")))

    # ── 这一组原来记的是「真金标集标不完，所以门禁只能给没法比」────────────
    # 现在金标集标完了（41 条：33 条填锚点 + 8 条无答案），所以结论要翻过来：
    # **真金标集上这个门禁能给出真结论**。留着旧断言等于要求「永远别标注」。
    hit = (report.get("metrics") or {}).get("top_k_hit_rate")
    check("真金标集上 top_k_hit_rate 算得出来（33 条有答案，不再是 null）",
          hit is not None, str(hit))
    real_out = eg.gate(report, config=real_cfg)
    check("所以真跑门禁的结论是 pass / fail（真的比过），不是 insufficient_evidence",
          real_out["verdict"] in ("pass", "fail"),
          f"{real_out['verdict']} / {real_out.get('reason')}")
    # 「每条指标都判了」改成「**核心指标**都判了」。
    # 原来那条要求所有指标都不是 insufficient_evidence，它靠的是「库里最近一份
    # 基线报告刚好有全部四个指标」—— 而 false_refusal_rate 是新加的（2026-12-09），
    # 只要库里最上面那份报告产在它之前，这条就会红。红的原因不是门禁坏了，
    # 是「新指标第一次上线时基线里必然没有它」，属于一次性的历史状态。
    # 断言绑到核心指标上，测的才是「结论成不成立」，而不是「库里有几份报告」。
    core_missing = [n for n in eg.REQUIRED_FOR_VERDICT
                    if real_out["metrics"].get(n, {}).get("status") == "insufficient_evidence"]
    check("核心指标都真的判了（新指标首次上线时基线里还没有它，允许它挂一轮）",
          not core_missing, f"缺 {core_missing} / {json_dumps(real_out['metrics'])}")

    # 补一条正面证据：**给够了标注**，同一个门禁就该真能下结论。
    # 用构造数据而不是造标注集 —— 造标注要人看原文，而这里要验的是门禁的分支选择。
    # 构造值必须**跟着门槛走**，不能写死 —— 门槛从 0.75 抬到 0.95 那天，
    # 写死的 0.88 就从「高于下限、只是小跌」变成了「跌破下限」，
    # 于是这条断言红在「测试数据过期」，而不是「门禁坏了」。
    # 和 m30 那条写死 0.30 的门槛测试是同一个坑（2026-12-09 一起踩的）。
    floor = float(real_cfg["metrics"]["top_k_hit_rate"]["min_value"])
    hi = min(0.99, floor + 0.03)      # 高于下限 3 个点
    was = min(0.99, hi + 0.01)        # 基线再高 1 个点 → 跌 1pt，在 max_drop 0.05 内
    rich = eg.compare(
        mk({"top_k_hit_rate": hi, "citation_accuracy": 0.97, "refusal_accuracy": 0.95}),
        {"eval_report_id": "b_rich",
         "metrics": {"top_k_hit_rate": was, "citation_accuracy": 0.98, "refusal_accuracy": 0.95}},
        real_cfg,
    )
    check("核心指标有值时，同样的门禁会给出 pass/fail（证明上面那条不是永远 insufficient）",
          rich["verdict"] == "pass", json_dumps(rich))

    # ── ⑧ 指标方向：越低越好的指标必须真的能判（2026-12-09）────────────
    print("\n⑧ 指标方向：误拒率是「越低越好」，比较逻辑必须认得出方向")
    # 为什么这一节必须存在：`HIGHER_IS_BETTER` 这张表 2026-12-09 之前被定义了
    # 但**没有任何代码读它** —— 比较逻辑里写死 `drop = was - now`。
    # 也就是说「登记一个方向」和「让方向生效」当时是两件事，只做完了前者。
    # 加 false_refusal_rate 时才暴露。这一节钉的就是「表被读了」。
    fr_base = {"eval_report_id": "b_fr", "metrics": {
        "top_k_hit_rate": 1.0, "citation_accuracy": 0.94,
        "refusal_accuracy": 1.0, "false_refusal_rate": 0.06}}
    up = eg.compare(
        mk({"top_k_hit_rate": 1.0, "citation_accuracy": 0.94,
            "refusal_accuracy": 1.0, "false_refusal_rate": 0.13}), fr_base, real_cfg)
    check("误拒率涨（6% → 13%）→ fail", up["verdict"] == "fail", json_dumps(up))
    check("失败理由说的是「涨」不是「跌」（方向没写反）",
          any("涨" in f for f in up["failures"]), str(up["failures"]))
    down = eg.compare(
        mk({"top_k_hit_rate": 1.0, "citation_accuracy": 0.94,
            "refusal_accuracy": 1.0, "false_refusal_rate": 0.0}), fr_base, real_cfg)
    check("误拒率降（6% → 0）→ pass（下降不是恶化）",
          down["verdict"] == "pass", json_dumps(down))
    check("render 给它标 ↓（不标的话人会当它越高越好，对着 6% 想「才 6 个点」）",
          "false_refusal_rate ↓" in eg.render(up))

    # 首次发布分支也认方向 —— 两个分支各有一份比较逻辑，最容易只改一处。
    first = eg.compare(
        mk({"top_k_hit_rate": 1.0, "citation_accuracy": 0.94,
            "refusal_accuracy": 1.0, "false_refusal_rate": 0.15}), None, real_cfg)
    check("首次发布：误拒率超上限 → fail（同一套方向，另一个分支）",
          first["verdict"] == "fail", json_dumps(first))

    # 缺字段 → 抛。**不能静默默认**：max_rise 缺了取 0.0 是「一点都不许涨」（假红），
    # max_value 缺了取 1.0 是「涨到 100% 都行」（假绿）—— 同一个缺失两种兜底。
    try:
        eg.compare(mk({"false_refusal_rate": 0.06}),
                   {"eval_report_id": "x", "metrics": {"false_refusal_rate": 0.05}},
                   {"metrics": {"false_refusal_rate": {"max_value": 0.1}}})
        missing_ok = True
    except eg.GateConfigError:
        missing_ok = False
    check("配置缺 max_rise → 抛 GateConfigError，不静默取默认值", not missing_ok)

    # 反向字段 → load_config 报错。字段名就是方向，混着写读的人一定理解反。
    import pathlib
    import tempfile

    rev = pathlib.Path(tempfile.mkdtemp()) / "rev.yaml"
    rev.write_text(
        "metrics:\n  false_refusal_rate:\n    max_drop: 0.05\n    min_value: 0.1\n",
        encoding="utf-8",
    )
    try:
        eg.load_config(rev)
        rev_ok = True
    except eg.GateConfigError:
        rev_ok = False
    check("给「越低越好」的指标写 max_drop/min_value → load_config 报错（字段名就是方向）",
          not rev_ok)

    with lx.pg_conn() as conn:
        conn.execute("DELETE FROM ops.eval_report WHERE eval_report_id = 'eval_verify_m21'")
        conn.commit()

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


def json_dumps(d: dict) -> str:
    import json

    return json.dumps(d, ensure_ascii=False)[:200]


def _raises(fn) -> bool:
    try:
        fn()
    except eg.GateConfigError:
        return True
    except Exception:  # noqa: BLE001
        return False
    return False


if __name__ == "__main__":
    raise SystemExit(main())

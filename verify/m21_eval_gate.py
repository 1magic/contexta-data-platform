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

import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

import psycopg  # noqa: E402

from serve import eval_gate as eg  # noqa: E402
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
    print("\n② 没有基线 → insufficient_evidence（**既不是 pass 也不是 fail**）")
    out = eg.compare(mk({"top_k_hit_rate": 0.9}), None, CFG)
    check("verdict = insufficient_evidence", out["verdict"] == "insufficient_evidence", out["verdict"])
    check("reason = no_baseline", out["reason"] == "no_baseline")
    check("failures 是空的（它不是失败）", out["failures"] == [])
    check("但 verdict 也不是 pass（这是这一组最要紧的一条）", out["verdict"] != "pass")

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
    strict = {"metrics": {k: {"max_drop": 0.01, "min_value": 0.70} for k in eg.GATED_METRICS}}
    loose = {"metrics": {k: {"max_drop": 0.20, "min_value": 0.10} for k in eg.GATED_METRICS}}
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
    r2 = subprocess.run(
        [sys.executable, "-m", "serve.eval_gate", "--top-k", "5",
         "--baseline-id", "__nonexistent__"],
        cwd=str(PLATFORM), capture_output=True, text=True, timeout=300,
    )
    check("指定一个不存在的基线 → 退出码 3（不是 0，也不是 1）",
          r2.returncode == 3, f"退出码 {r2.returncode} / {r2.stdout.strip()[-120:]}")

    # ── ⑥ 渲染：三种结局都要说人话 ────────────────────────────────────
    print("\n⑥ 渲染：insufficient_evidence 的输出不能看起来像通过")
    text = eg.render(out)
    check("输出里有「无法比较」", "无法比较" in text)
    check("输出里明确写了「这不是通过」", "这不是通过" in text)
    text_fail = eg.render(out4)
    check("fail 的输出里带 ✗ 和具体跌幅", "✗" in text_fail and "10.0%" in text_fail)
    text_pass = eg.render(out6)
    check("pass 的输出里没有 ✗", "✗" not in text_pass)

    # ── ⑦ 端到端：真跑 → 落库 → 取基线 → 给结论 ──────────────────────
    print("\n⑦ 端到端：真评测落库后，门禁能不能拿它当基线")
    report = ev.run(None, mode="hybrid", top_k=5, label="gate_e2e")
    published = ev.publish(report, eval_report_id="eval_verify_m21", passed=True)
    check(f"报告落库（golden_set_size={published['golden_set_size']}）",
          published["eval_report_id"] == "eval_verify_m21")

    got = eg._by_id("eval_verify_m21")
    check("按 id 能取回这份报告，metrics 完整",
          got is not None and set(eg.GATED_METRICS) <= set(got["metrics"]))

    out7 = eg.compare(report, got, CFG)
    check("跟自己比 → 绝不 fail（要么 pass、要么没法比，总之不许出现「比自己更差」）",
          out7["verdict"] != "fail", json_dumps(out7))
    check("这一份里因为 top_k_hit_rate 是 null，所以它是没法比而不是 pass",
          out7["verdict"] == "insufficient_evidence" and out7["reason"] == "core_metric_missing",
          json_dumps(out7))

    out8 = eg.compare(report, eg.baseline(exclude="eval_verify_m21"), CFG)
    check("换成「排除自己」的基线 → 取到的不是自己",
          (eg.baseline(exclude="eval_verify_m21") or {}).get("eval_report_id") != "eval_verify_m21",
          str((eg.baseline(exclude="eval_verify_m21") or {}).get("eval_report_id")))

    # **如实记录**：现在的真金标集上，这个门禁给不出可比的结论。
    # 把这条写成 pass 才是这一组最坏的作弊方式。
    hit = (report.get("metrics") or {}).get("top_k_hit_rate")
    check("真金标集上 top_k_hit_rate 是 None（4/6 未标注，分母为 0）", hit is None, str(hit))
    real_cfg = eg.load_config()
    real_out = eg.gate(report, config=real_cfg)
    check("所以真跑门禁的结论是 insufficient_evidence / core_metric_missing —— "
          "不是「通过」，也不是「失败」",
          real_out["verdict"] == "insufficient_evidence"
          and real_out["reason"] == "core_metric_missing",
          f"{real_out['verdict']} / {real_out.get('reason')}")
    check("哪怕 refusal_accuracy 两边都是 1.0、确实比过且没跌，也不能因此给 pass",
          real_out["metrics"].get("refusal_accuracy", {}).get("status") == "ok",
          json_dumps(real_out["metrics"].get("refusal_accuracy", {})))

    # 补一条正面证据：**给够了标注**，同一个门禁就该真能下结论。
    # 用构造数据而不是造标注集 —— 造标注要人看原文，而这里要验的是门禁的分支选择。
    rich = eg.compare(
        mk({"top_k_hit_rate": 0.88, "citation_accuracy": 0.97, "refusal_accuracy": 0.95}),
        {"eval_report_id": "b_rich",
         "metrics": {"top_k_hit_rate": 0.90, "citation_accuracy": 0.98, "refusal_accuracy": 0.95}},
        real_cfg,
    )
    check("核心指标有值时，同样的门禁会给出 pass/fail（证明上面那条不是永远 insufficient）",
          rich["verdict"] == "pass", json_dumps(rich))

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

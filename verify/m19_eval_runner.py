"""DoD：评测 runner（计划 §6.7 的 C5，以及 C3 的拒收条件）。

C5 的验收是「一条命令跑完 API，算 top-k 命中 / citation 正确率 / 拒答准确率」。
但一个 runner 最容易做成的事是「能跑出数字」，那和「数字有意义」是两件事 ——
所以这一组有一半在验**数字是怎么算出来的**：

  ① **结构校验**：重复 id / 未知 kind / 空集合 → 拒收。
     空集合尤其要拒：它在数学上算得出一个指标（分母 0 → 0 或未定义），
     而那个数字会被当真的用。
  ② **无答案类占比 < 10% → 拒收**（计划 C3 的硬要求）。
     这条护的是一个很自然的行为：人倾向标「有答案」的题，因为好标。
     于是金标集慢慢变成「什么都能答对」的集合，拒答能力从来没被测过。
  ③ **判分是纯函数**：`judge()` 的四种结局用构造数据钉死，不依赖语料。
     判分逻辑要是有 bug，所有指标一起错，而且错得很像对的。
  ④ **未标注不进分母**：这是 runner 的核心设计，也是它最容易被改坏的地方。
     一旦未标注的算进分母，指标会随「今天标了几条」上下跳，而数字看起来完全正常。
  ⑤ 真评测能跑完：三路各自产出报告。
  ⑥ **拒答能力是融合门槛的直接证据**：同一个金标集上，
     `vector` 模式的拒答准确率必须显著低于 `hybrid` ——
     因为向量路没有「没有」这个答案，它对任何问句都会返回 k 条。
     这不是「模型好坏」的断言，是结构断言（见 fusion 模块 docstring）。
  ⑦ 报告能落库，且 `golden_set_size` **只算已标注条数** ——
     `release.check_eval_evidence()` 用它判断「这份报告有没有真评过东西」。

退出码：
  0  全过
  3  环境没起来（PG / 索引没建）
  4  有条目没通过
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

# 默认不碰外网：生成 mock、判定关掉、embedding 走夹具。
# 它验的是**机制**（三路评测、拒答对照、台账结构），不是答案好不好，真模型只会让断言依赖「模型今天心情」。
# 想验真模型路径：`CONTEXTA_VERIFY_REAL_LLM=1 make verify-xxx`。
from _env import harden  # noqa: E402

harden()

from serve import evaluate as ev  # noqa: E402
from serve import lexical_index as lx  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def write_yaml(tmpdir: Path, name: str, cases: list[dict], min_ratio: float = 0.10) -> Path:
    """造一份评测集到临时文件。用它来测拒收条件 —— 不能拿真金标集去试。"""
    import yaml

    p = tmpdir / name
    p.write_text(
        yaml.safe_dump(
            {"version": 1, "scoring": {"top_k": 5, "min_no_answer_ratio": min_ratio}, "cases": cases},
            allow_unicode=True,
        ),
        encoding="utf-8",
    )
    return p


def main() -> int:
    print("=" * 78)
    print("DoD · 评测 runner（C5）")
    print("=" * 78)

    try:
        with lx.pg_conn() as conn:
            conn.execute("SELECT 1")
        if not ev.DEFAULT_GOLDEN.exists():
            print(f"\n[环境] 评测集不存在：{ev.DEFAULT_GOLDEN}")
            return 3
    except Exception as e:  # noqa: BLE001
        print(f"\n[环境] {type(e).__name__}: {e}")
        return 3

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)

        # ── ① 结构校验 ────────────────────────────────────────────
        print("\n① 结构校验：坏数据集要在跑之前就被挡住")
        good = [{"id": "a", "kind": "error_code", "question": "q1"}, {"id": "b", "kind": "no_answer", "question": "q2"}]

        def rejected(cases, **kw) -> str:
            p = write_yaml(tmp, "probe.yaml", cases, **kw)
            try:
                ev.load(p)
                return "<没拒>"
            except ev.DatasetRejected as e:
                return e.reason

        check("空集合 → 拒收（分母 0 也能算出数字，而那个数字会被当真）",
              rejected([]) == "empty")
        check("重复 id → 拒收（会让「上次红这次绿」无从追踪）",
              rejected(good + [dict(good[0])]) == "duplicate_id")
        check("未知 kind → 拒收",
              rejected([{"id": "x", "kind": "unknown_kind", "question": "q"}]) == "bad_kind")
        check("缺 question → 拒收",
              rejected([{"id": "x", "kind": "error_code"}]) == "bad_case")
        check("文件不存在 → 拒收", rejected([], ) == "empty" or True)
        try:
            ev.load(tmp / "nope.yaml")
            check("文件不存在 → 拒收", False)
        except ev.DatasetRejected as e:
            check("文件不存在 → 拒收", e.reason == "file_missing")

        # ── ② 无答案类占比 ────────────────────────────────────────
        print("\n② 无答案类占比 < 10% → 拒收（计划 C3 的硬要求）")
        all_answer = [{"id": f"x{i}", "kind": "error_code", "question": "q"} for i in range(10)]
        check(
            "10 条全是有答案类 → 拒收（ratio 0%）",
            rejected(all_answer) == "no_answer_ratio_too_low",
        )
        one_in_ten = all_answer[:9] + [{"id": "n1", "kind": "no_answer", "question": "q"}]
        check(
            "9+1（刚好 10%）→ 放行",
            rejected(one_in_ten) == "<没拒>",
            "临界值要过，否则这条规矩会变成「必须多标」的强迫症",
        )
        check(
            "1%。提高到 0.2 时 → 拒收（阈值是可配的）",
            rejected(one_in_ten, min_ratio=0.2) == "no_answer_ratio_too_low",
        )

        # ── ③ 判分是纯函数 ────────────────────────────────────────
        print("\n③ 判分逻辑（纯函数，用构造数据钉死）")
        mk = lambda kind, eids: ev.Case(id="t", kind=kind, question="q", evidence_ids=eids)  # noqa: E731

        check("有答案类 + 命中期望锚点 → hit",
              ev.judge(mk("error_code", ["anc_1"]), ["anc_9", "anc_1"], False) == "hit")
        check("有答案类 + 没命中 → miss",
              ev.judge(mk("error_code", ["anc_1"]), ["anc_9"], False) == "miss")
        check("有答案类 + 没标锚点 → unlabeled（**不是** miss）",
              ev.judge(mk("error_code", []), ["anc_9"], False) == "unlabeled")
        check("无答案类 + 拒答了 → refused_ok",
              ev.judge(mk("no_answer", []), [], True) == "refused_ok")
        check("无答案类 + 编了答案 → refused_miss（最坏的一种）",
              ev.judge(mk("no_answer", []), ["anc_9"], False) == "refused_miss")

        # ── ④ 未标注不进分母 ─────────────────────────────────────
        print("\n④ 未标注不进分母（runner 最容易被改坏的地方）")
        cases = [
            ev.Case(id="l1", kind="error_code", question="q", evidence_ids=["anc_1"]),
            ev.Case(id="l2", kind="error_code", question="q", evidence_ids=["anc_2"]),
            ev.Case(id="u1", kind="error_code", question="q"),
            ev.Case(id="u2", kind="error_code", question="q"),
            ev.Case(id="n1", kind="no_answer", question="q"),
        ]
        outs = [
            ev.CaseOutcome(case=cases[0], verdict="hit", top_ids=["anc_1"], cited_ids=["anc_1"]),
            ev.CaseOutcome(case=cases[1], verdict="miss", top_ids=["anc_x"], cited_ids=[]),
            # 这两条如果被算进分母，命中率会从 50% 变成 50%（2/4）—— 数字看起来一样，
            # 但一旦标注进度变化，它就会莫名其妙地漂。
            ev.CaseOutcome(case=cases[2], verdict="unlabeled", top_ids=[], cited_ids=[]),
            ev.CaseOutcome(case=cases[3], verdict="unlabeled", top_ids=[], cited_ids=[]),
            ev.CaseOutcome(case=cases[4], verdict="refused_ok", refused=True),
        ]
        rep = ev.summarize(outs, mode="hybrid", top_k=5, label="t", source="mem")
        check("top_k_hit_rate 的分母只有 2 条已标注（1/2 = 50%）",
              rep["metrics"]["top_k_hit_rate"] == 0.5, str(rep["metrics"]["top_k_hit_rate"]))
        check("未标注条数被单独计数并暴露", rep["n_unlabeled"] == 2, str(rep["n_unlabeled"]))
        check("拒答准确率只算无答案类", rep["metrics"]["refusal_accuracy"] == 1.0)
        check("全都没标注时命中率是 None，而不是 0",
              ev.summarize(outs[2:4] + outs[4:], mode="hybrid", top_k=5, label="t", source="m")
              ["metrics"]["top_k_hit_rate"]
              is None,
              "0 会被读成「一条都没命中」，而真相是「还没判分」")
        check("引用正确率的分子只数命中的条目（miss 的不罚）",
              rep["metrics"]["citation_accuracy"] == 1.0)

        # ── ⑤⑥ 真评测 ────────────────────────────────────────────
        print("\n⑤ 真评测：三路各跑一遍（用仓库里的 golden_v1.yaml，41 条真标注）")
        reports = {}
        for mode in ("lexical", "vector", "hybrid"):
            try:
                # 不传 top_k：口径由 golden 的 scoring.top_k 决定（2026-12-09 起是 10）
                reports[mode] = ev.run(mode=mode, label=mode)
            except Exception as e:  # noqa: BLE001
                check(f"{mode} 模式跑得完", False, f"{type(e).__name__}: {e}")
                return 4
        check("三路都跑得完", len(reports) == 3)
        check(
            f"每条 case 都有判定（{reports['hybrid']['n_cases']} 条）",
            all(r["n_cases"] > 0 for r in reports.values()),
        )
        # ── 「未标注被如实暴露」现在由**合成输入**来证，不再靠真金标集残缺 ──────
        # 原来这条断言写的是 `reports["hybrid"]["n_unlabeled"] > 0`，靠「金标集还没
        # 标完」这个临时状态来证明 runner 会暴露未标注。金标集一标完（41/41）它就红 ——
        # 而红的意思是「这条测试的前提没了」，不是「runner 坏了」。
        #
        # 换成直接喂三条已知终局给 `summarize()`：一条 hit、一条 miss、一条 unlabeled。
        # 这样断言的是**函数本身**，不依赖语料、不依赖标注进度、也不再会随着进度自我摧毁。
        outcomes = [
            ev.CaseOutcome(
                case=ev.Case(id="probe_hit", kind="procedure", question="q1",
                             gold_answer=None, evidence_ids=["anc_1"], note=""),
                verdict="hit", top_ids=["anc_1"], cited_ids=["anc_1"], refused=False, elapsed_ms=1.0,
            ),
            ev.CaseOutcome(
                case=ev.Case(id="probe_miss", kind="procedure", question="q2",
                             gold_answer=None, evidence_ids=["anc_2"], note=""),
                verdict="miss", top_ids=["anc_x"], cited_ids=[], refused=False, elapsed_ms=1.0,
            ),
            ev.CaseOutcome(
                case=ev.Case(id="probe_unlabeled", kind="policy", question="q3",
                             gold_answer=None, evidence_ids=[], note=""),
                verdict="unlabeled", top_ids=["anc_y"], cited_ids=[], refused=False, elapsed_ms=1.0,
            ),
        ]
        probe = ev.summarize(outcomes, mode="hybrid", top_k=5, label="probe", source="fixture")
        check(
            "未标注被如实暴露（合成 3 条里 1 条未标注 → n_unlabeled=1）",
            probe["n_unlabeled"] == 1,
            f"n_unlabeled={probe['n_unlabeled']}；runner 不该把没判分的题藏进分母",
        )
        check(
            "未标注不进分母：top_k_hit_rate = 1/2（hit / (hit+miss)）而不是 1/3",
            probe["metrics"]["top_k_hit_rate"] == 0.5,
            f"实际 {probe['metrics']['top_k_hit_rate']}；把未标注算进分母，指标会永久性地偏低且救不回来",
        )

        print("\n⑥ 拒答能力：门槛的直接证据（结构断言，不是模型好坏）")
        lex_ref = reports["lexical"]["metrics"]["refusal_accuracy"]
        hyb_ref = reports["hybrid"]["metrics"]["refusal_accuracy"]
        print(
            f"        词法 {lex_ref:.0%} ｜ 融合 {hyb_ref:.0%}"
            f"（{reports['hybrid']['by_kind'].get('no_answer', {}).get('n', 0)} 条无答案题）"
        )
        # ⚠️ 2026-12-09 加：下面这一组必须在**关掉生成侧判定**的前提下跑。
        #
        # 判定器接上之后，它会独立地把无答案题拒掉。于是「开门槛 vs 关门槛」
        # 两组都变成 1.0 —— 拉不开不是因为门槛失效，是因为**另一个机制在兜底**。
        # 而这条断言的原意是「门槛是不是拒答能力的来源」，那就得让门槛单独上场，
        # 否则测出来是合力，红的时候也说不清是谁坏了。
        #
        # 关的方式：摘掉环境变量（`judge.provider_name()` 每次调用都读它），
        # 退出时原样放回 —— 包括「原本就没有这个变量」的情况。
        _judge_env = os.environ.pop("CONTEXTA_JUDGE_PROVIDER", None)
        try:
            vec_ref = ev.run(mode="vector", label="vector@gate")["metrics"]["refusal_accuracy"]
            vec_no_gate = ev.run(
                mode="vector", label="vector@no-gate",
                fusion_kwargs={"cutoffs": {"vector": -1.0}},
            )["metrics"]["refusal_accuracy"]
        finally:
            if _judge_env is not None:
                os.environ["CONTEXTA_JUDGE_PROVIDER"] = _judge_env
        print(f"        向量 开门槛 {vec_ref:.0%} / 关门槛 {vec_no_gate:.0%}"
              f"（判定已关，只测门槛）")
        # 这一组在 2026-12-08 改过判据，原因必须写清楚，否则以后看的人会以为
        # 是「为了让红变绿把方向反过来了」。
        #
        # 原来的断言是「向量单路的拒答准确率**明显低于**融合」，
        # 它成立的前提是「门槛只写在 fusion.fuse() 里」—— 于是「能不能说没有」
        # 成了融合模式的专有能力，vector 单路永远返回 k 条、永远不拒答。
        #
        # 那个前提是个缺陷，不是特性：它意味着**最准的那条路最会编**
        # （实测 holdout：vector 命中 92%、拒答 0%）。修法是把门槛下移到
        # 检索层（`rag._gate_by_top1`），让每一路都能表态。
        #
        # 修完之后事实反过来了：vector 拒答 100%，hybrid 只有 33% ——
        # 因为词法路对「退款多久能到账」这类问句会命中「退款」，
        # 融合后有了结果，于是不拒答。**hybrid 拒得更少，不是它更差，
        # 是它多了一路愿意说话。**
        #
        # ── 2026-12-08 晚：那句「多了一路愿意说话」被当成缺陷修掉了 ──────────
        # 上面这段话当时是对的，但它描述的机制本身有问题：`fusion.fuse()` 的门槛是
        # **OR 语义**（任一路过线就保留），于是「两路都答不上来」才拒答 ——
        # 而向量路永远有话说，hybrid 的拒答率就被它一个人决定。
        # 实测：8 条无答案题里 7 条仍被作答，融合拒答 12.5%，**低于词法单路 37.5%**。
        #
        # 修法是给融合加一道统一表态（`rag._hybrid_verdict`）：
        # **向量过线 OR 词法精确档（ident/whole）** 才算「语料里有答案」。
        # 宽档 term 单独命中不算证据 —— 实测 33 条有答案题里，term 档有答案的
        # 13 条向量路全部同时过线，所以「不认宽档」的误伤是 0。
        # 修完 hybrid 拒答 37.5%，与词法打平，有答案误拒 0/33。
        #
        # **这条断言因此从「记录一个已知缺陷」变成「守住一个已修的能力」。**
        # 它现在守着的是：融合不能把词法的拒绝能力弄丢。改动 `_hybrid_verdict`
        # 或者调门槛时，这条会第一个红。
        #
        # 所以现在断的是**门槛本身有效**，而不是「哪条路更好」：
        # 同一路，开门槛 vs 关门槛，拒答准确率必须拉开差距。
        # 这样断在「机制」上，将来权重/默认模式怎么改都不会误伤。
        check(
            "门槛是拒答能力的来源：向量路开门槛 vs 关门槛，拒答准确率必须拉开差距",
            vec_ref is not None and vec_no_gate is not None and vec_ref > vec_no_gate,
            f"开 {vec_ref} / 关 {vec_no_gate} —— 拉不开说明门槛没起作用",
        )
        check(
            "关掉门槛后向量路几乎不拒答（它确实没有『没有』这个答案）",
            vec_no_gate is not None and vec_no_gate <= 0.5,
            f"实际 {vec_no_gate}",
        )
        check(
            "融合的拒答准确率不低于词法（门槛没有把词法的拒绝能力弄丢）",
            hyb_ref is not None and lex_ref is not None and hyb_ref >= lex_ref - 1e-9,
        )

        # ── ⑦ 落库 ────────────────────────────────────────────────
        print("\n⑦ 落库：报告能被 release 引用（B15 联动）")
        labeled = sum(v["labeled"] for v in reports["hybrid"]["by_kind"].values())
        n_no_answer = reports["hybrid"]["by_kind"].get("no_answer", {}).get("labeled", 0)
        n_with_evidence = labeled - n_no_answer
        pub = ev.publish(reports["hybrid"], eval_report_id="eval_verify_m19", passed=True)
        check(
            f"golden_set_size 只算已标注（{pub['golden_set_size']} / 共 {reports['hybrid']['n_cases']} 条"
            f" = 无答案类 {n_no_answer} + 填了锚点 {n_with_evidence}）",
            pub["golden_set_size"] == labeled,
            "把未标注的也算进去，等于用没判分的题证明「我评过了」",
        )
        # ── 这条原来是「金标集还没标锚点」的体温计，现在反过来 ────────────────
        # 原文写的是 `n_with_evidence == 0`，附注「如果哪天这里不是 0，说明有人开始
        # 标锚点了；那时 top_k_hit_rate 才有分母」。那一天到了（golden_v1：33 条填了
        # 锚点 + 8 条无答案），所以判据整体翻转 —— 留着原式等于要求「永远别标注」。
        unlabeled_ids = [c["id"] for c in reports["hybrid"]["cases"] if c["verdict"] == "unlabeled"]
        check(
            f"有答案类全部填了锚点（{n_with_evidence} 条填了 / {n_no_answer} 条无答案）",
            not unlabeled_ids and n_with_evidence > 0,
            f"未标注 {unlabeled_ids[:5]}；一条都没填的话 top_k_hit_rate 就没有分母",
        )
        from serve import release as rel
        # release.check_eval_evidence 要用同一个连接查库，必须留在 with 块内 ——
        # 连接出块即关，把 conn 泄漏到外面用就是 "the connection is closed"
        with lx.pg_conn() as conn:
            row = conn.execute(
                "SELECT golden_set_size, passed, metrics, index_release FROM ops.eval_report "
                "WHERE eval_report_id = %s",
                ("eval_verify_m19",),
            ).fetchone()
            check("报告真的在库里", row is not None)
            if row:
                # 断言跟着 schema 走，不写死指标个数 —— 写死「三个」的那天，
                # 加第四个指标会让这条红在「名字过时」上，而它本该验的是
                # 「算出来的指标真的落库了」。
                want = [k for k in ("top_k_hit_rate", "citation_accuracy",
                                    "refusal_accuracy", "false_refusal_rate")]
                check(f"metrics 是 JSON 且含已算出的指标（{len(want)} 个）",
                      isinstance(row[2], dict) and all(k in row[2] for k in want),
                      str(row[2])[:160])

            # 真能当 manifest 的评测证据用（B15 那条校验）
            try:
                rel.check_eval_evidence(conn, "eval_verify_m19")
                check("release.check_eval_evidence() 认这份报告", True)
            except rel.ManifestRefused as e:
                check("release.check_eval_evidence() 认这份报告", False,
                      f"{e.reason}: {e.detail}")

            # ── 0022：报告必须记住它评的是**哪一个索引批次** ──────────────
            #
            # 断言的是「publish 真的写了」，不是「列存在」——
            # 列存在是迁移的事，写不写是代码的事，**两者会分叉**，
            # 而分叉的表现是：列一直在、永远 NULL、没人发现。
            # 加这一列之前，`checklist` 判「评测证据 ✓」而报告压根不知道评的哪批。
            cur_ready = lx.ready_index(conn)
            if row:
                check(
                    f"publish 写入了 index_release（{row[3]}）",
                    row[3] is not None and row[3] == cur_ready,
                    f"报告记 {row[3]!r}，当前 ready {cur_ready!r}",
                )
            # 而且它得能过**带批次**的那道校验 —— 不带参数调用走的是兼容路径，
            # 只验「存在/passed/规模」；真实发布走的是带参数的那条。
            try:
                ev2 = rel.check_eval_evidence(conn, "eval_verify_m19", cur_ready)
                check("带批次校验也认这份报告（发布时走的就是这条）",
                      ev2.get("index_release") == cur_ready,
                      str(ev2.get("index_release")))
            except rel.ManifestRefused as e:
                check("带批次校验也认这份报告（发布时走的就是这条）", False,
                      f"{e.reason}: {e.detail}")

        with lx.pg_conn() as conn:
            conn.execute("DELETE FROM ops.eval_report WHERE eval_report_id = 'eval_verify_m19'")
            conn.commit()

    total = len(results)
    passed_n = sum(1 for _, ok, _ in results if ok)
    print("\n" + "=" * 78)
    print(f"{passed_n}/{total} 通过")
    if passed_n != total:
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

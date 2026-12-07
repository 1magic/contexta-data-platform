"""评测 runner（计划 §6.7 的 C5）：一条命令跑完，算三个指标。

计划的 C5 原文：

    一条命令跑完 API，算 top-k 命中 / citation 正确率 / 拒答准确率，输出 eval_report.json
    一次完整评测 < 10 min；报告里六指标先落 3 个，其余字段留空但 schema 齐

这个模块做的就是那三个指标。第六个之外的三个（延迟、成本、覆盖）等有真实语料和
真模型之后再落 —— schema 已经留了位置（见 `_METRIC_SCHEMA`）。


────────────────────────────────────────────────────────────────────────
「未标注」不是「未命中」—— 这是这个 runner 最重要的一条
────────────────────────────────────────────────────────────────────────
金标集是一份**要人对着原文标**的数据（计划原话：「60 条认真标是 6–8 小时」），
所以它一定会长期处在「标了一半」的状态。

这时候如果拿「没标 evidence_ids 的条目」当「没命中」算进分母，
指标会随着「今天标了几条」上下跳 —— 标得越少、命中率越高（因为分母小且都是简单的），
而那个数字看起来完全正常，没人会怀疑它。

所以判分分三种结局，各走各的账：

    hit      命中了期望锚点            → 进 top-k 命中率的分母与分子
    miss     没命中                    → 进分母，不进分子
    unlabeled  没标 evidence_ids       → **不进任何分母**，单独计数并打印

报告里 `unlabeled` 那一列必须显眼 —— 它涨上去意味着「这份报告能说明的东西变少了」，
而指标本身不会告诉你这件事。


────────────────────────────────────────────────────────────────────────
无答案类占比不足要拒收（计划 C3 硬要求）
────────────────────────────────────────────────────────────────────────
计划 C3 的 DoD 是「无答案类占比 ≥ 10%，不足直接拒收（否则永远测不出拒答能力）」。

这条规矩针对的是一个很自然的行为：人倾向于标「有答案」的题，因为好标。
于是金标集慢慢变成一个「什么都能答对」的集合，拒答能力从来没被测过，
而它在真实使用里恰恰是最要紧的 —— 用户问一个库里没有的东西，
系统一本正经地编，比它说「没找到」糟糕得多。
"""

from __future__ import annotations

import json
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import yaml

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
for p in (str(PLATFORM), str(DATA_MODEL)):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import lexical_index as lx  # noqa: E402
from serve import rag  # noqa: E402

# 默认指 v1：v0 是「6 条、4 条未标注」的格式样本，它指向的语料是合成探针文档。
# 真实语料（seeds/corpus/ 的 15 篇手册）落地后，v0 里的 question/evidence_ids
# 已经对不上任何一段正文 —— 继续把它当默认，跑出来的报告会全是 unlabeled，
# 而 unlabeled 不进分母，于是「指标是 null」看起来像「还没评」，实际是「评了一份错的尺子」。
DEFAULT_GOLDEN = DATA_MODEL / "evals" / "golden_v1.yaml"

# `policy` 是后加的第四类（规则条文），和 `procedure`（有先后顺序的步骤）分开。
# 分开的理由落在判分之外：这两类的失败方式不同 —— 步骤类漏一步是「答不全」，
# 策略类答错一档是「答错」，而复盘时要找的人不同（前者查切片与召回，后者查语料）。
# 合成一类的代价不是分不清，是 by_kind 那张表看不出是哪一半在退化。
KINDS = ("error_code", "procedure", "policy", "multi_hop", "no_answer")

# 六个指标的位置。前三个现在填得出来，后三个等真模型 / 真实语料。
# **留空比编一个数好**：一个恒为 0 的延迟指标会让人以为「很快」。
_METRIC_SCHEMA = {
    "top_k_hit_rate": None,      # ← 现在能算
    "citation_accuracy": None,   # ← 现在能算
    "refusal_accuracy": None,    # ← 现在能算
    "p95_latency_ms": None,      # 等真实模型
    "cost_per_1k_queries": None,  # 等真实模型
    "coverage_rate": None,       # 等真实语料
}


class DatasetRejected(Exception):
    """评测集不合格，拒收。和 ManifestRefused 一样，这是**正常的返回值**。"""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


@dataclass
class Case:
    id: str
    kind: str
    question: str
    gold_answer: str | None = None
    evidence_ids: list[str] = field(default_factory=list)
    note: str = ""

    @property
    def labeled(self) -> bool:
        """标了期望锚点才算「可判分」。

        无答案类不需要 evidence_ids（它期望的是**没有**结果），它按 refusal 判。
        """
        return self.kind == "no_answer" or bool(self.evidence_ids)


@dataclass
class CaseOutcome:
    case: Case
    verdict: str                   # hit / miss / unlabeled / refused_ok / refused_miss
    top_ids: list[str] = field(default_factory=list)
    cited_ids: list[str] = field(default_factory=list)
    refused: bool = False
    elapsed_ms: float = 0.0
    note: str = ""


# ------------------------------------------------------------------ 读与校验


def load(path: str | Path | None = None) -> tuple[dict, list[Case]]:
    """读 YAML 并做结构校验。任何结构问题都抛 DatasetRejected。"""
    p = Path(path or DEFAULT_GOLDEN)
    if not p.exists():
        raise DatasetRejected("file_missing", str(p))
    raw = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict) or "cases" not in raw:
        raise DatasetRejected("bad_structure", "顶层要有 version / scoring / cases")

    cases: list[Case] = []
    seen: set[str] = set()
    for i, item in enumerate(raw["cases"] or []):
        if not isinstance(item, dict):
            raise DatasetRejected("bad_case", f"第 {i} 条不是对象")
        cid = str(item.get("id") or "").strip()
        if not cid:
            raise DatasetRejected("bad_case", f"第 {i} 条没有 id")
        if cid in seen:
            # 重复 id 不会让评测算错，但会让「这条上次是红的、这次绿了」无从追踪。
            raise DatasetRejected("duplicate_id", cid)
        seen.add(cid)
        kind = str(item.get("kind") or "").strip()
        if kind not in KINDS:
            raise DatasetRejected("bad_kind", f"{cid} 的 kind={kind!r}，可选 {KINDS}")
        q = str(item.get("question") or "").strip()
        if not q:
            raise DatasetRejected("bad_case", f"{cid} 没有 question")
        cases.append(
            Case(
                id=cid,
                kind=kind,
                question=q,
                gold_answer=item.get("gold_answer"),
                evidence_ids=[str(x) for x in (item.get("evidence_ids") or [])],
                note=str(item.get("note") or ""),
            )
        )

    if not cases:
        raise DatasetRejected("empty", "一条 case 都没有 —— 空集算出来的指标没有意义")

    # 计划 C3 的硬要求：无答案类占比 ≥ 10%，否则拒收。
    scoring = raw.get("scoring") or {}
    min_ratio = float(scoring.get("min_no_answer_ratio", 0.10))
    no_answer_n = sum(1 for c in cases if c.kind == "no_answer")
    ratio = no_answer_n / len(cases)
    if ratio < min_ratio:
        raise DatasetRejected(
            "no_answer_ratio_too_low",
            f"无答案类 {no_answer_n}/{len(cases)} = {ratio:.0%}，要求 ≥ {min_ratio:.0%}。"
            "不足就测不出拒答能力，而那正是 RAG 最该被验证的能力",
        )
    return raw, cases


# ------------------------------------------------------------------ 判分


def judge(case: Case, top_ids: list[str], refused: bool) -> str:
    """一条 case 的判定。**纯函数** —— 不碰数据库、不碰网络，所以能被单测钉死。

    四种结局：
      refused_ok    无答案类且确实拒答了
      refused_miss  无答案类但没拒答（编了答案，这是最坏的一种）
      hit           有答案类，top-k 里有期望锚点
      miss          有答案类，top-k 里没有
      unlabeled     有答案类但没标 evidence_ids
    """
    if case.kind == "no_answer":
        return "refused_ok" if refused else "refused_miss"
    if not case.evidence_ids:
        return "unlabeled"
    return "hit" if set(top_ids) & set(case.evidence_ids) else "miss"


def run(
    path: str | Path | None = None,
    mode: str = "hybrid",
    top_k: int = 5,
    label: str = "",
) -> dict:
    """跑完整评测，返回报告 dict。不落库（落库由 `publish()` 或 CLI 决定）。"""
    raw, cases = load(path)
    scoring = raw.get("scoring") or {}
    top_k = int(scoring.get("top_k", top_k))

    outcomes: list[CaseOutcome] = []
    for case in cases:
        r = rag.answer(case.question, top_k=top_k, mode=mode)
        d = r.as_dict()
        # `top_k_hit_rate` 量的必须是**检索**：top-k 的结果里有没有期望锚点。
        #
        # 这里原本取的是 `citations` —— 即「最终答案引用了哪几段」。那是另一个指标
        # （`citation_accuracy`）的输入，混用之后这个数就不再是它名字说的那个东西了。
        #
        # 后果很具体，而且指向错误的排查方向：检索把正确段捞到第 3 位、模型没引用它
        # → 判 miss → 报告说「top-k 命中率 42%」→ 人去查排序、查切片、查分词，
        # 而排序一直是对的。真实语料进来之前这个问题看不出来，因为探针文档只有一段，
        # 检索到的那段必然被引用 —— 两个口径恰好重合。**合成语料最贵的代价不是难看，
        # 是它让「两个不同的东西」看起来是同一个。**
        top_ids = [row.get("anchor_id") or "" for row in (r.retrieved or [])]
        verdict = judge(case, top_ids, bool(d.get("refused")))
        outcomes.append(
            CaseOutcome(
                case=case,
                verdict=verdict,
                top_ids=top_ids,
                cited_ids=[c.get("evidence_id", "") for c in d.get("citations") or []],
                refused=bool(d.get("refused")),
                elapsed_ms=float(d.get("elapsed_ms") or 0.0),
            )
        )

    return summarize(outcomes, mode=mode, top_k=top_k, label=label, source=str(path or DEFAULT_GOLDEN))


def summarize(
    outcomes: list[CaseOutcome], mode: str, top_k: int, label: str, source: str
) -> dict:
    answered = [o for o in outcomes if o.case.kind != "no_answer"]
    no_answer = [o for o in outcomes if o.case.kind == "no_answer"]

    labeled = [o for o in answered if o.case.evidence_ids]
    unlabeled = [o for o in answered if not o.case.evidence_ids]

    metrics = dict(_METRIC_SCHEMA)
    # **分母只用「已标注」的条目**。把未标注算进来会让指标随「今天标了几条」上下跳，
    # 而那个数字看起来完全正常（见模块 docstring）。
    if labeled:
        metrics["top_k_hit_rate"] = round(
            sum(1 for o in labeled if o.verdict == "hit") / len(labeled), 4
        )
        # citation 正确率：命中条目的引用里，**有一条落在期望锚点集合内**的比例。
        # 不看引用总数 —— 一条答案带 3 条引用、其中 1 条对，和带 1 条对的，
        # 在这套口径下是一样的。多给的引用由展示层去重，不在这里罚。
        hit_outs = [o for o in labeled if o.verdict == "hit"]
        metrics["citation_accuracy"] = (
            round(
                sum(1 for o in hit_outs if set(o.cited_ids) & set(o.case.evidence_ids))
                / len(hit_outs),
                4,
            )
            if hit_outs
            else None
        )
    if no_answer:
        metrics["refusal_accuracy"] = round(
            sum(1 for o in no_answer if o.verdict == "refused_ok") / len(no_answer), 4
        )

    by_kind: dict[str, dict] = {}
    for o in outcomes:
        slot = by_kind.setdefault(o.case.kind, {"n": 0, "labeled": 0, "answered": 0, "ok": 0})
        slot["n"] += 1
        if o.case.labeled:
            slot["labeled"] += 1
            if o.verdict in ("hit", "refused_ok"):
                slot["ok"] += 1

    return {
        "label": label or f"{mode}@{top_k}",
        "mode": mode,
        "top_k": top_k,
        "source": source,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "n_cases": len(outcomes),
        # 这一列要显眼：它涨上去意味着这份报告能说明的东西变少了，
        # 而指标本身不会告诉你这件事。
        "n_unlabeled": len(unlabeled),
        "metrics": metrics,
        "by_kind": by_kind,
        "cases": [
            {
                "id": o.case.id,
                "kind": o.case.kind,
                "verdict": o.verdict,
                "question": o.case.question,
                "refused": o.refused,
                "top_ids": o.top_ids,
            }
            for o in outcomes
        ],
    }


# ------------------------------------------------------------------ 落库


def publish(report: dict, eval_report_id: str | None = None, passed: bool | None = None) -> dict:
    """把报告写进 `ops.eval_report`，让 manifest 能引用它（B15）。

    `golden_set_size` 取的是**已标注条数**，不是总条数 —— 因为
    `release.check_eval_evidence()` 用它判断「这份报告有没有真评过东西」。
    把未标注的也算进去，等于用一堆没判分的题去证明「我评过了」。
    """
    labeled = sum(v["labeled"] for v in report["by_kind"].values())
    eid = eval_report_id or f"eval_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_{report['label']}"
    # 默认通过标准：三个指标都算得出来且 top-k 命中率非空。
    # **不设「必须 ≥ 某个数」—— 那个阈值要等有真实语料和真模型之后再定，
    # 现在拍一个数只会变成一个随缘的红绿灯。**
    if passed is None:
        passed = report["metrics"]["top_k_hit_rate"] is not None and labeled > 0

    with lx.pg_conn() as conn:
        conn.execute(
            """
            INSERT INTO ops.eval_report (eval_report_id, golden_set_size, metrics, passed, note)
            VALUES (%s, %s, %s::jsonb, %s, %s)
            ON CONFLICT (eval_report_id) DO UPDATE
               SET golden_set_size = EXCLUDED.golden_set_size,
                   metrics = EXCLUDED.metrics,
                   passed = EXCLUDED.passed,
                   note = EXCLUDED.note
            """,
            (
                eid,
                labeled,
                json.dumps(report["metrics"], ensure_ascii=False),
                passed,
                f"{report['label']} / {report['n_cases']} 条（已标注 {labeled}）",
            ),
        )
        conn.commit()
    return {"eval_report_id": eid, "golden_set_size": labeled, "passed": passed}


def main() -> int:  # pragma: no cover - CLI
    import argparse

    ap = argparse.ArgumentParser(description="评测 runner（C5）")
    ap.add_argument("--golden", default=None, help=f"评测集路径（默认 {DEFAULT_GOLDEN}）")
    ap.add_argument("--mode", default="hybrid", choices=("hybrid", "lexical", "vector"))
    ap.add_argument("--top-k", type=int, default=5)
    ap.add_argument("--out", default=None, help="把报告写到这个路径（JSON）")
    ap.add_argument("--label", default=None, help="报告里的标签（默认用 mode，compare 时必用）")
    ap.add_argument("--publish", action="store_true", help="同时写进 ops.eval_report")
    ap.add_argument("--compare", action="store_true", help="三路都跑，打印对比表")
    args = ap.parse_args()

    try:
        if args.compare:
            reports = {}
            for m in ("lexical", "vector", "hybrid"):
                reports[m] = run(args.golden, mode=m, top_k=args.top_k, label=m)
            print(f"{'模式':10s} {'top-k 命中':>10s} {'引用正确':>10s} {'拒答准确':>10s}  未标注")
            for m, r in reports.items():
                mt = r["metrics"]
                fmt = lambda v: "—" if v is None else f"{v:.0%}"  # noqa: E731
                print(
                    f"{m:10s} {fmt(mt['top_k_hit_rate']):>10s} {fmt(mt['citation_accuracy']):>10s}"
                    f" {fmt(mt['refusal_accuracy']):>10s}  {r['n_unlabeled']}/{r['n_cases']}"
                )
            if args.out:
                Path(args.out).write_text(
                    json.dumps(reports, ensure_ascii=False, indent=2), encoding="utf-8"
                )
            return 0

        report = run(args.golden, mode=args.mode, top_k=args.top_k,
                     label=args.label or args.mode)
        print(json.dumps({k: report[k] for k in ("label", "n_cases", "n_unlabeled", "metrics", "by_kind")},
                         ensure_ascii=False, indent=2))
        if args.out:
            Path(args.out).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
            print(f"报告已写入 {args.out}")
        if args.publish:
            print("落库：", publish(report))
        return 0
    except DatasetRejected as e:
        print(f"[拒收] {e.reason}：{e.detail}")
        return 4


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

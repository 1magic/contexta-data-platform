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


────────────────────────────────────────────────────────────────────────
dev / holdout：调参和出结论不能是同一批题
────────────────────────────────────────────────────────────────────────
41 条上量出「hybrid 比 vector 低 15.2pt」之后，一个很自然的下一步是调权重把它调上去。
**但那 41 条已经当过验收集了。** 在上面试 20 组参数、挑最好的那组，
挑出来的是「在这 41 条上最好看」，不是「融合变好了」——
差别不会出现在报告里，它会出现在三个月后「当时明明提升了，线上怎么没有」。

所以切一份 holdout（切法见 `golden_v1.yaml` 的 `split:` 块，写死 id 不随机）：

    dev      调参随便试，试多少次都不心疼
    holdout  只出结论，**只跑一次**

纪律怎么落地：`publish()` 把 `split` 写进 `ops.eval_report`，于是
「这份 holdout 被看过了几次」变成一个能 SELECT 出来的数，而不是一个要靠人记住的约定。
`holdout_runs()` 就是那个查询；跑第二次时 CLI 会明确警告。

`split='full'` 留着不并进 `dev`：以前那些 41 条的报告，正是在「验收集上试参数」
的证据（待办 36 记的就是这件事）。改写成 dev 会让这段历史消失。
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

from serve import fixture  # noqa: E402
from serve import judge as jg  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import llm  # noqa: E402
from serve import rag  # noqa: E402
from serve.embedding import get_embedder  # noqa: E402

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

# 三种切分。`full` 不是 `dev + holdout` 的别名 —— 它是 v1 时代「不切」的那份，
# 现在仍然可跑（用来对比「同一批题上，切之前和切之后的数是不是同一个」）。
SPLITS = ("full", "dev", "holdout")

# 指标的位置。前四个现在填得出来，后三个等真模型 / 真实语料。
# **留空比编一个数好**：一个恒为 0 的延迟指标会让人以为「很快」。
_METRIC_SCHEMA = {
    "top_k_hit_rate": None,      # ← 现在能算
    "citation_accuracy": None,   # ← 现在能算
    "refusal_accuracy": None,    # ← 现在能算
    "false_refusal_rate": None,  # ← 现在能算（越低越好，2026-12-09 加）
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
    # 答案是谁生成的（`mock` / `deepseek`）。逐条记而不是全局记一次，
    # 是因为「同一份报告里混了两种 provider」必须看得出来 —— 那意味着
    # 跑到一半配置变了，这份报告的 citation_accuracy 没有意义。
    provider: str = ""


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
    validate_split(raw, cases)
    return raw, cases


def holdout_ids(raw: dict) -> set[str]:
    """从 YAML 的 `split:` 块取 holdout 的 id 集合。没写就是空集（= 不切）。"""
    block = raw.get("split") or {}
    return {str(x) for x in (block.get("holdout") or [])}


def validate_split(raw: dict, cases: list[Case]) -> None:
    """切分必须自洽。**这是结构校验，不是模型评估** —— 它能拦住的错都很蠢，
    但每一个都蠢得足以让结论失效：

      · holdout 里的 id 在 cases 里不存在（改名了没同步）→ 切分静默变小
      · 两边都空的 kind（某个类全进了 holdout）→ 那一类在 dev 上无法调参
      · holdout 为空但写了 split 块 → 「以为切了，其实没切」，最坏的一种
      · holdout 覆盖全部 cases → dev 一条不剩，调参无从谈起
      · 无答案类在 holdout 里一条都没有 → 拒答指标在验收集上是 null，
        而 null 看起来像「还没评」，不会有人去修
    """
    block = raw.get("split") or {}
    if not block:
        return  # 没写就是没切，合法（v0 那种小集合）

    hold = holdout_ids(raw)
    all_ids = {c.id for c in cases}
    if not hold:
        raise DatasetRejected(
            "split_empty", "写了 split 块但 holdout 是空的 —— 那等于没切，而报告会显示 split=holdout"
        )
    unknown = hold - all_ids
    if unknown:
        raise DatasetRejected("split_unknown_id", f"holdout 里有不存在的 id：{sorted(unknown)[:5]}")
    if len(hold) >= len(cases):
        raise DatasetRejected("split_all_holdout", f"holdout 覆盖了全部 {len(cases)} 条，dev 一条不剩")

    by_kind: dict[str, list[str]] = {}
    for c in cases:
        by_kind.setdefault(c.kind, []).append(c.id)
    for kind, ids in by_kind.items():
        h = [i for i in ids if i in hold]
        if not h:
            raise DatasetRejected(
                "split_kind_missing",
                f"{kind} 这一类（{len(ids)} 条）全在 dev 上，holdout 里一条没有 —— "
                "这一类在验收集上测不出东西，而 by_kind 那张表只会少一行，不会红",
            )
        if len(h) == len(ids):
            raise DatasetRejected(
                "split_kind_all_holdout",
                f"{kind} 这一类全在 holdout 上，dev 里一条没有 —— 这一类无法参与调参",
            )


def cases_for(raw: dict, cases: list[Case], split: str) -> list[Case]:
    """按切分挑出要跑的那些条目。`full` 原样返回（不排序，保持 YAML 里的顺序）。"""
    if split not in SPLITS:
        raise ValueError(f"未知切分 {split!r}（可选：{', '.join(SPLITS)}）")
    if split == "full":
        return cases
    hold = holdout_ids(raw)
    if split == "holdout":
        return [c for c in cases if c.id in hold]
    return [c for c in cases if c.id not in hold]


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
    top_k: int | None = None,
    label: str = "",
    split: str = "full",
    fusion_kwargs: dict | None = None,
) -> dict:
    """跑完整评测，返回报告 dict。不落库（落库由 `publish()` 或 CLI 决定）。

    `top_k=None` = 用金标集里声明的 `scoring.top_k`（缺省 5）。
    显式传一个和声明不同的值 → **抛**，不静默采用其中一个。
    """
    if split == "holdout" and fusion_kwargs:
        # **这条是硬约束，不是提醒。** 「不拿 holdout 调参」写在任何地方都只是劝告，
        # 因为想调的人总能跑一遍、看一眼、再改回去 —— 而那一刻 holdout 已经
        # 参与了判断，报告上却什么都看不出来。
        #
        # 把它做成「带参数就拒绝」，代价是「我想在 holdout 上复现某组参数」做不到。
        # 那个代价可以接受：复现本来就该在 dev 上做，holdout 只回答
        # 「默认参数下，融合是不是还不如单路」这一个问题。
        raise DatasetRejected(
            "holdout_tuning_refused",
            "holdout 只能用默认参数跑。带 fusion_kwargs 跑一次，它就不再是 holdout 了 —— "
            "调参请用 split='dev'（serve.tune 就是干这个的）。",
        )
    raw, cases = load(path)
    scoring = raw.get("scoring") or {}
    declared = scoring.get("top_k")
    if declared is not None:
        declared = int(declared)
        if top_k is not None and int(top_k) != declared:
            # ── 这一条是踩出来的（2026-12-09）──────────────────────────
            # 原写法是 `top_k = int(scoring.get("top_k", top_k))`：**声明值无条件覆盖参数**。
            # 于是 `make eval K=10` 安静地跑成了 K=5 —— 命令接受、日志不报、
            # 报告的 label 还写着 `hybrid@10`。我拿它去验证「加大窗口能不能救回
            # 被判掉的多跳题」，看到两次数字一模一样，差点得出「加大窗口没用」的
            # 结论（实际是 top-10 能救回 2 条）。
            #
            # 「参数被接受但没生效」比「参数不支持」坏得多：后者当场报错，
            # 前者产出一个看起来正常的结论，而这个结论是错的。
            # 和坑 87/89/92 同一个模子 —— 所以这里的选择是**抛**，不是打日志。
            raise DatasetRejected(
                "top_k_conflict",
                f"金标集声明了 scoring.top_k={declared}，而调用方要求 top_k={top_k}。"
                "评测口径的 k 属于数据集的一部分（换 k 等于换了一把尺子），"
                "要改请改 golden 里的 scoring.top_k，不要用参数覆盖。",
            )
        top_k = declared
    elif top_k is None:
        top_k = 5
    top_k = int(top_k)
    cases = cases_for(raw, cases, split)
    if not cases:
        # 不抛异常是因为调用方可能是 `tune` 那种批量循环，抛了就要每处 try。
        # 但空报告会被 summarize 算成一堆 null —— 所以在这里就拦住，
        # 让「切分选错了」变成一句明确的话，而不是一份全是横线的报告。
        raise DatasetRejected("split_empty_run", f"split={split} 挑不出任何条目")

    outcomes: list[CaseOutcome] = []
    for case in cases:
        r = rag.answer(case.question, top_k=top_k, mode=mode, fusion_kwargs=fusion_kwargs)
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
                provider=str(d.get("provider") or ""),
            )
        )

    return summarize(
        outcomes, mode=mode, top_k=top_k, label=label,
        source=str(path or DEFAULT_GOLDEN), split=split,
    )


def summarize(
    outcomes: list[CaseOutcome], mode: str, top_k: int, label: str, source: str,
    split: str = "full",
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
        # ── 误拒率（坑 99，2026-12-09 加）────────────────────────────────
        # 分母：**有答案且检索命中了**的题。分母这样选是全部意义所在 ——
        #   没命中的题被拒是**对的**（证据确实没捞到），算进来就成了
        #   「检索越差、误拒率越低」，方向反了。
        #
        # 为什么必须有这条：在这之前，「命中 + 被判定器拒掉」这个状态在报告里
        # **不存在**。`refusal_accuracy` 的分母只有无答案题，`by_kind.ok` 只看
        # verdict，于是 m-101 / m-102（证据捞到了、却判 false 拒答）在报告上
        # 表现为「命中率 100% + 拒答准确率 100%」两个满分，而用户拿到的是
        # 「答不出来」。**两个满分掩盖两次误拒**，而且这盏灯坏着的时候，
        # 将来任何一次判定器变严都会静默发生。
        metrics["false_refusal_rate"] = (
            round(sum(1 for o in hit_outs if o.refused) / len(hit_outs), 4)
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
        # `answered` 从加进这个结构起就**没有任何地方自增**，所以它恒为 0 ——
        # 一份「每类题都答了 0 条」的报告摆在人眼前，没人会去看它，
        # 于是它也就永远错了。恒为 0 的字段和恒红的断言是同一类问题：
        # 它看起来像有信息，实际一个比特都没有。
        if not o.refused:
            slot["answered"] += 1
        if o.case.labeled:
            slot["labeled"] += 1
            # 「命中」不等于「答对」：命中后被判定器拒掉，用户看到的是「答不出来」。
            # 原来这里只判 `verdict in ("hit", "refused_ok")`，于是 by_kind 在
            # m-101 / m-102 上显示 multi_hop 6/6 全对，而实际有两条一个引用都没给出去。
            # **报告里不存在的状态，会被就近算进好的一格里** —— 坑 99 的另一半。
            if o.verdict == "refused_ok" or (o.verdict == "hit" and not o.refused):
                slot["ok"] += 1

    # ── 生成侧 provider（2026-12-09 加）────────────────────────────────
    # `citation_accuracy` 是**生成侧**的指标：mock 的答案由程序拼装，必然覆盖
    # 全部证据，引用正确率天生接近满分；真模型只引用它实际用到的那几条。
    # 同一个指标名在两种 provider 下不是同一个量，理由和 embedding_model /
    # judge_name 完全一样（0017 / 0018 / 0019 是同一个坑挖了三次）。
    #
    # 被拒答的条目不会构造 provider（拒答在生成之前），所以它们的 provider 是空串；
    # 只从非空的里面取，否则「全部拒答」会被记成一个叫 "" 的 provider。
    providers = {llm.report_name(o.provider) for o in outcomes if o.provider}
    if len(providers) > 1:
        # 混跑**不能**记成其中一个：记成 "deepseek" 会让一份半 mock 的报告
        # 冒充真模型基线，下次拿它比就会凭空「退步」或「进步」。
        llm_name: str | None = "mixed:" + "+".join(sorted(providers))
    elif providers:
        llm_name = next(iter(providers))
    else:
        llm_name = None

    return {
        "label": label or f"{mode}@{top_k}",
        "mode": mode,
        "top_k": top_k,
        "llm_name": llm_name,
        "source": source,
        # 切分必须进报告。否则「hybrid 41 条 0.697」和「hybrid 15 条 0.60」
        # 并排放在一起时，看不出分母不是同一批题 —— 而两张表的列头一模一样。
        "split": split,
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
    # **分数必须记住它是谁算的。** 换编码器之后，同一份金标集上的
    # refusal_accuracy 不是同一个量（mock 的 37.5% 和 bge-m3 的 12.5% 不可比），
    # 而 `eval_gate.baseline()` 拿最近一份 passed 报告当基线 —— 不记编码器的话，
    # 换模型这件事会被报成「退步」。理由和回填口径见 migrations/0017。
    try:
        # 编码器名字在这里**要**带模式后缀（`bge-m3-siliconflow:replay`），
        # 但 `embedder.name` 本身不能带 —— 它参与索引批次号计算，
        # 带了会建出重复批次。两个用途，两个名字，见 serve/embedding.py 的 FixtureEmbedder。
        emb_name: str | None = fixture.decorate(get_embedder().name)
    except Exception:  # noqa: BLE001
        # 取不到就写 NULL 而不是猜一个。这一列存在的意义就是「不猜」。
        emb_name = None
    # 判定开关同理（见 migrations/0018）：关着的时候 refusal 的上限就是检索层的
    # 37.5%，开着是 100%。两种配置下的同一个指标名**不是同一个量**，
    # 不记下来，门禁会把「额外保险没上班」报成「退步 62 个点」。
    judge_name = jg.identity()
    # 窗口大小同理（见 migrations/0019）：`top_k_hit_rate` 的定义里带着 k ——
    # 「锚点在 top-k 里算命中」。k=5 和 k=10 实测是 81.8% 和 100.0%，
    # 不是同一个量。不记下来，抬 k 的那天门禁会把「换了尺子」报成「涨了 18 点」。
    top_k = report.get("top_k")
    # 生成侧 provider 同理（见 migrations/0021）：`citation_accuracy` 是生成侧指标，
    # mock 自己拼答案、必然覆盖全部证据，真模型只引用它用到的几条。
    # **这一列不加，切真模型那天门禁会把「换了尺子」报成「引用准确率退步」。**
    llm_name = report.get("llm_name")
    # 默认通过标准：三个指标都算得出来且 top-k 命中率非空。
    # **不设「必须 ≥ 某个数」—— 那个阈值要等有真实语料和真模型之后再定，
    # 现在拍一个数只会变成一个随缘的红绿灯。**
    if passed is None:
        passed = report["metrics"]["top_k_hit_rate"] is not None and labeled > 0

    with lx.pg_conn() as conn:
        # 这份分数评的是**哪一个索引批次**（迁移 0022）。
        #
        # 前四列记的都是「用什么量」（编码器 / 判据 / 窗口 / 生成侧），
        # 这一列记的是「量的是什么」。失效方向相反：尺子没变，对象变了 ——
        # 2026-12-09 就是拿 `d4d4dacd` 上跑出的分数，去给 `f8a5b425` 的版本作证，
        # 而报告里没有任何一列看得出这件事。
        #
        # 在**同一个连接**里读 ready，不是另起一个 —— 体检（`rollback.state()`）
        # 和发布（`release.collect_components()`）都走 `lx.ready_index()`，
        # 三处必须是同一行。分两次读的话，中间被 `build()` 顶掉一批，
        # 就变成「报告记的是 A、manifest 钉的是 B」，而那正是这一列要防的东西。
        #
        # 取不到（没有 ready 批次）就写 NULL，不猜 —— 那时候压根没有批次可评。
        idx_release = lx.ready_index(conn)
        conn.execute(
            """
            INSERT INTO ops.eval_report
                (eval_report_id, golden_set_size, metrics, passed, note, split,
                 embedding_model, judge_name, top_k, llm_name, index_release)
            VALUES (%s, %s, %s::jsonb, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (eval_report_id) DO UPDATE
               SET golden_set_size = EXCLUDED.golden_set_size,
                   metrics = EXCLUDED.metrics,
                   passed = EXCLUDED.passed,
                   note = EXCLUDED.note,
                   split = EXCLUDED.split,
                   embedding_model = EXCLUDED.embedding_model,
                   judge_name = EXCLUDED.judge_name,
                   top_k = EXCLUDED.top_k,
                   llm_name = EXCLUDED.llm_name,
                   index_release = EXCLUDED.index_release
            """,
            (
                eid,
                labeled,
                json.dumps(report["metrics"], ensure_ascii=False),
                passed,
                f"{report['label']} / {report['n_cases']} 条（已标注 {labeled}）",
                report.get("split", "full"),
                emb_name,
                judge_name,
                top_k,
                llm_name,
                idx_release,
            ),
        )
        conn.commit()
    return {
        "eval_report_id": eid,
        "golden_set_size": labeled,
        "passed": passed,
        "split": report.get("split", "full"),
        "embedding_model": emb_name,
        "judge_name": judge_name,
        "top_k": top_k,
        "llm_name": llm_name,
    }


def holdout_runs(conn=None) -> list[dict]:
    """这个数据集上的 holdout 被跑过几次，按时间倒序。

    **这是纪律的物理载体，不是统计报表。** 「holdout 只用一次」这句话
    写在任何地方都只是一句劝告；写进库里之后，第二次跑就有一个数可以指着它。

    返回空列表 = 还没跑过（可以跑）。返回 1 条 = 跑过了（结论已经出了，
    再跑得到的是「另一个结论」，不是「更可靠的结论」）。
    """
    sql = """
        SELECT eval_report_id, split, golden_set_size, metrics, created_at
          FROM ops.eval_report
         WHERE split = 'holdout'
         ORDER BY created_at DESC
    """
    own = conn is None
    ctx = lx.pg_conn() if own else None
    c = ctx.__enter__() if own else conn
    try:
        rows = c.execute(sql).fetchall()
    finally:
        if own:
            ctx.__exit__(None, None, None)
    out = []
    for r in rows:
        m = r[3] or {}
        out.append({
            "eval_report_id": r[0],
            "split": r[1],
            "n": r[2],
            "top_k_hit_rate": m.get("top_k_hit_rate"),
            "refusal_accuracy": m.get("refusal_accuracy"),
            "created_at": r[4].isoformat() if r[4] else None,
        })
    return out


def main() -> int:  # pragma: no cover - CLI
    import argparse

    ap = argparse.ArgumentParser(description="评测 runner（C5）")
    ap.add_argument("--golden", default=None, help=f"评测集路径（默认 {DEFAULT_GOLDEN}）")
    ap.add_argument("--mode", default="hybrid", choices=("hybrid", "lexical", "vector"))
    # **默认 None，不是 5。** 评测口径的 k 属于数据集，`scoring.top_k` 是唯一真源；
    # 这里再写一个默认值，就等于给「声明值 vs 参数值」制造了一次无意义的冲突 ——
    # 2026-12-09 把 golden 抬到 10 的那天，默认 5 让 `make eval` 当场抛
    # top_k_conflict（这个抛是对的，错的是给它机会抛）。
    ap.add_argument("--top-k", type=int, default=None,
                    help="覆盖评测窗口；不给则用 golden 里的 scoring.top_k")
    ap.add_argument("--out", default=None, help="把报告写到这个路径（JSON）")
    ap.add_argument("--label", default=None, help="报告里的标签（默认用 mode，compare 时必用）")
    ap.add_argument("--publish", action="store_true", help="同时写进 ops.eval_report")
    ap.add_argument("--compare", action="store_true", help="三路都跑，打印对比表")
    ap.add_argument("--split", default="full", choices=SPLITS,
                    help="跑哪一部分：full=全量 / dev=调参 / holdout=出结论（只跑一次）")
    args = ap.parse_args()

    try:
        if args.compare:
            reports = {}
            for m in ("lexical", "vector", "hybrid"):
                reports[m] = run(args.golden, mode=m, top_k=args.top_k,
                                 label=f"{m}@{args.split}", split=args.split)
            print(f"切分 {args.split}：{reports['hybrid']['n_cases']} 条")
            print(
                f"{'模式':10s} {'top-k 命中':>10s} {'引用正确':>10s}"
                f" {'拒答准确':>10s} {'误拒率':>8s}  未标注"
            )
            for m, r in reports.items():
                mt = r["metrics"]
                fmt = lambda v: "—" if v is None else f"{v:.0%}"  # noqa: E731
                print(
                    f"{m:10s} {fmt(mt['top_k_hit_rate']):>10s} {fmt(mt['citation_accuracy']):>10s}"
                    f" {fmt(mt['refusal_accuracy']):>10s} {fmt(mt['false_refusal_rate']):>8s}"
                    f"  {r['n_unlabeled']}/{r['n_cases']}"
                )
            if args.out:
                Path(args.out).write_text(
                    json.dumps(reports, ensure_ascii=False, indent=2), encoding="utf-8"
                )
            if args.publish:
                for r in reports.values():
                    publish(r)
                print("三份报告都已落库（split=%s）" % args.split)
            return 0

        if args.split == "holdout":
            _warn_if_holdout_used()

        report = run(args.golden, mode=args.mode, top_k=args.top_k,
                     label=args.label or f"{args.mode}@{args.split}", split=args.split)
        print(json.dumps(
            {k: report[k] for k in ("label", "split", "n_cases", "n_unlabeled", "metrics", "by_kind")},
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


def _warn_if_holdout_used() -> None:
    """跑 holdout 之前先查它被跑过几次。

    写成「警告」而不是「拒绝」：拒绝会让人绕过它（换个 id 就跑了），
    而警告会让人在按回车前看见那个数字。**能让人停一下的设计，
    比能让人撞墙的设计活得久。**
    """
    try:
        prev = holdout_runs()
    except Exception as e:  # 库没起来不该挡住评测本身
        print(f"[提示] 查不到历史 holdout 次数（{type(e).__name__}: {e}）")
        return
    if not prev:
        print("[holdout] 第一次跑这份验收集。结论可以写，但只能写一次。")
        return
    print(f"[警告] 这份 holdout 已经跑过 {len(prev)} 次：")
    for r in prev:
        print(f"        {r['created_at']}  {r['eval_report_id']}  n={r['n']}  "
              f"top-k={r['top_k_hit_rate']}")
    print("       用第二次就不是 holdout 了 —— 它已经参与了你的判断。")
    print("       要继续请说明「这次是复现已有结论，不是选参数」。")


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

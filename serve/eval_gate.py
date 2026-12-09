"""回归门（计划 C11）：拿上一版的分数当基线，跌超阈值就 fail。

计划的 C11 原文：

    以上一个 release 的分数为基线，跌超阈值即 fail；阈值写进配置，不写进代码
    python -m verify.m4_eval_gate_sensitivity → 把 top_k 从 5 调到 3，门禁必须 fail

## 这个模块的全部价值在「它会 fail」

一个永远 pass 的门禁比没有门禁更糟 —— 它提供了一种「有保护」的错觉，
而项目管理里最难撤销的决定就是「这个门禁一直绿，我们把它调宽一点吧」。

所以这里的重点不是比较逻辑（三个指标各减一下而已），是**三种必须区分的结局**：

    pass                    跌在允许范围内，或者压根没跌
    fail                    某条指标跌超阈值，或跌破下限
    insufficient_evidence   **没法比** —— 基线里那条指标是 null，或者根本没有基线

第三种最容易被写成 pass。写成 pass 的后果不是当下的错，是**长期**的错：
基线一直是 null（比如一直没标注集），门禁天天绿，半年后所有人都认为
「我们的回归门一直在保护我们」，而它一次都没比较过。

写成 fail 也不对：第一次跑评测当然没有基线，把它判失败会让第一次跑的人第一件事
就是去改门禁。

所以它必须是一个**能被读到的第三种状态**，且退出码要能区分（见 main）。

## 阈值为什么在 YAML 里

写在代码里的阈值，改一次要走一次代码评审；而阈值本来就是**会随基线变化调整**的东西。
写进代码的实际后果是：没人改它。然后它就一直是一个不合适的数，
而每个不合适的门禁都会教人一个习惯 —— 忽略门禁。

配置文件：`data-model/evals/gate.yaml`（和金标集放在一起，它们是同一件事的两半：
一把尺子和它的容差）。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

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
from serve.embedding import get_embedder  # noqa: E402

DEFAULT_GATE = DATA_MODEL / "evals" / "gate.yaml"

# 四个现在算得出来的指标。另外三个（p95 / 成本 / 覆盖率）等真模型和真流量 ——
# 它们**不在门禁里**：一个分母都不稳定的指标进不了门禁，进去只会变成随机红绿灯。
GATED_METRICS = (
    "top_k_hit_rate", "citation_accuracy", "refusal_accuracy", "false_refusal_rate",
)

# 核心指标：它不可比时，整份结论就不能是 pass。
#
# 为什么要有这条：现在只比 `refusal_accuracy`（2 条无答案题）就能得出一个「pass」——
# 那个 pass 说的是「拒答能力没退化」，而它**一个字都没说检索质量**。
# 让人看见一行绿就很危险，因为大多数人只看颜色不看列名。
#
# 判据是「这个指标缺了，结论还成立吗」。top_k_hit_rate 缺了，结论不成立。
REQUIRED_FOR_VERDICT = ("top_k_hit_rate",)

# 「跌」的方向。将来如果有「越低越好」的指标（延迟就是），在这里登记，
# 而不是在比较函数里写 if metric == "..."。
#
# ⚠️ 这张表曾经是**装饰**：2026-12-09 之前它被定义了但没有任何代码读它，
# 比较逻辑里写死的是 `drop = was - now`（越高越好）。也就是说「登记一个方向」
# 和「让方向生效」当时是两件事，而只有前者被做完了 —— 表在、注释在、
# 行为没有。直到加 `false_refusal_rate`（越低越好）时才发现。
# **一张没人读的登记表比没有这张表更坏：它让人以为改方向只要加一行。**
HIGHER_IS_BETTER = {
    "top_k_hit_rate": True,
    "citation_accuracy": True,
    "refusal_accuracy": True,
    "false_refusal_rate": False,   # 越低越好：误拒是纯粹的损失
}

# 配置字段名跟着方向走。**字段名就是方向** —— `min_value` 出现在一个「越低越好」
# 的指标下面，读配置的人一定会把它当下限，而它其实是上限。错位一次，
# 后面就没人敢改那行配置了（改了不知道会往哪边动）。
LIMIT_KEYS = {
    name: (("max_drop", "min_value") if higher else ("max_rise", "max_value"))
    for name, higher in HIGHER_IS_BETTER.items()
}
_ALL_LIMIT_KEYS = ("max_drop", "min_value", "max_rise", "max_value")


class GateConfigError(Exception):
    """配置文件坏了。**和「门禁没过」是两件事** —— 前者要改配置，后者要改系统。"""


def load_config(path: str | Path | None = None) -> dict:
    """读阈值配置。缺文件时用一份内置默认值并**明确告知** ——
    不静默取默认：静默默认意味着「配置丢了也能过」，而配置丢了恰恰说明有人在瞎动。"""
    import yaml

    p = Path(path or DEFAULT_GATE)
    if not p.exists():
        raise GateConfigError(f"找不到阈值配置 {p}。回归门没有阈值就是块橡皮图章。")
    raw = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
    metrics = raw.get("metrics") or {}
    if not metrics:
        raise GateConfigError(f"{p} 里没有 metrics 段 —— 空的阈值集合等于没有门禁")
    for name, spec in metrics.items():
        if name not in GATED_METRICS:
            raise GateConfigError(f"{p}: 未知指标 {name!r}（可选：{', '.join(GATED_METRICS)}）")
        need = LIMIT_KEYS[name]
        for key in need:
            if key not in spec:
                raise GateConfigError(
                    f"{p}: {name} 缺 {key}。两个都要 —— 只看幅度会放过低分，只看阈值会放过跳水"
                )
        # 反向字段出现 → 报错，不静默忽略。
        # 具体场景：有人给 false_refusal_rate 写 `min_value: 0.10`（想表达「不超过 10%」），
        # 而 min_value 在越高越好的指标里是**下限**。静默忽略的后果是那行配置看起来
        # 设了阈值、实际一点作用都没有 —— 又一张装饰。
        wrong = [k for k in _ALL_LIMIT_KEYS if k in spec and k not in need]
        if wrong:
            raise GateConfigError(
                f"{p}: {name} 是{'越高越好' if HIGHER_IS_BETTER[name] else '越低越好'}，"
                f"该用 {need}，不该出现 {wrong}。字段名就是方向，混着写读的人一定会理解反。"
            )
    return raw


def baseline(
    exclude: str | None = None, name: str = "default", top_k: int | None = None
) -> dict | None:
    """取基线：最近一份**该指标非空**且 `passed` 的评测报告。

    为什么要求 `passed`：拿一份本来就没过的报告当基线，等于把及格线画在不及格上，
    下一次只要不比它更差就算通过 —— 那是「退步空间」而不是「基线」。

    为什么排除 `exclude`：拿自己做基线，永远是 pass。这种门禁在断掉的那天
    也不会发出任何声音（和坑 56「两边是同一个变量」同源）。

    **为什么必须同一个编码器（2026-12-08 加）：** 换掉 embedding 之后，
    同一份金标集上的分数**不是同一个量**。实测那一天：mock-hash-v1 →
    bge-m3-siliconflow，命中率 72.7% → 81.8%（真涨），拒答 37.5% → 12.5%
    （也真跌，但原因在融合机制不在编码器）。拿旧报告当基线，门禁报的是
    「refusal 跌 25%」，而真实事件是「尺子换了」—— 这句话字面没错，
    但它会让人去修一个没坏的东西，同时放过那个真坏了的。
    和 `release_id_for(..., embedding_model)` 同一个道理：模型名进哈希，
    换模型自动是新批次，不新旧混用。分数也该这样。

    **判定开关同理（2026-12-09 加）：** `judge_name` 不同就不可比。
    判定关着时 refusal_accuracy 的上限是检索层的 37.5%（区间重叠，无解），
    开着是 100%。拿关着的当基线去比开着的，报「涨 62 点」；
    反过来（判定服务挂了、退回关着）报「跌 62 点」——
    而真实事件只是「额外的保险没上班」，主链路一点没坏。

    **窗口大小同理（2026-12-09 加，第三个变量）：** `top_k_hit_rate` 的定义里
    带着 k ——「锚点在 top-k 里算命中」。同一份金标集，k=5 是 81.8%，k=10 是 100.0%。
    不按 k 过滤，抬窗口的那天门禁会报「涨 18 点」，而真实事件是「换了尺子」。

    `top_k=None` 时取**当前金标集声明的 k**（`scoring.top_k` 是这套系统里 k 的
    唯一真源），而不是「不过滤」—— 不过滤等于悄悄放弃这道保护，
    而这道保护存在的全部理由就是消灭「拿两把尺子比」。

    **生成侧 provider 同理（2026-12-09 加，第四个变量）：** `citation_accuracy`
    是生成侧的指标。mock 的答案是程序拼的，必然覆盖全部证据，那个数接近满分
    说明的是「程序没写错」；真模型只引用它实际用到的那几条。两种 provider 下
    同一个指标名不是同一个量 —— 切过去的那天门禁会报「引用准确率退步」，
    而真实事件是「换了把更严格的尺子」。
    """
    # 编码器名字带模式后缀（回放 vs 真实），理由同 judge_name / llm_name：
    # 回放报告不能成为真实报告的基线。`embedder.name` 本身不带后缀 ——
    # 它参与索引批次号计算，带了会建出重复批次。
    emb = fixture.decorate(get_embedder().name)
    judge_name = jg.identity()
    llm_name = llm.provider_name()
    if top_k is None:
        try:
            from serve import evaluate as _ev

            raw, _ = _ev.load()
            top_k = int((raw.get("scoring") or {}).get("top_k") or 5)
        except Exception:  # noqa: BLE001 — 读不到金标不该让门禁挂掉
            top_k = 5
    with lx.pg_conn() as conn:
        rows = conn.execute(
            """
            SELECT eval_report_id, golden_set_size, metrics, created_at, top_k
              FROM ops.eval_report
             WHERE passed
               AND (%s::text IS NULL OR eval_report_id <> %s)
               AND embedding_model IS NOT DISTINCT FROM %s
               AND judge_name IS NOT DISTINCT FROM %s
               AND top_k IS NOT DISTINCT FROM %s
               AND llm_name IS NOT DISTINCT FROM %s
             ORDER BY created_at DESC
             LIMIT 20
            """,
            (exclude, exclude, emb, judge_name, top_k, llm_name),
        ).fetchall()
    for rid, size, metrics, created, k in rows:
        if size and metrics and any(metrics.get(m) is not None for m in GATED_METRICS):
            return {"eval_report_id": rid, "golden_set_size": size,
                    "metrics": metrics, "created_at": str(created), "top_k": k}
    return None


def _min_value(name: str, spec: dict) -> float:
    """这条指标的下限。**判定开着和关着是两个数**，因为它们不是同一个量。

    `refusal_accuracy` 在判定关着时的天花板就是检索层的 0.375（8 条无答案题的
    向量分与有答案题区间重叠，不存在能同时满足两边的门槛 —— 见 serve/judge.py）。
    给它一个 0.80 的下限等于造一盏永远修不亮的红灯，而永远红的指标和没有指标
    是一回事，且前者更坏（它消耗注意力）。

    判定开着时天花板是 1.0，这时 0.80 才是「够格」的意思。

    配置写法（gate.yaml）：
        refusal_accuracy:
          min_value: 0.0            # 判定关
          min_value_judged: 0.80    # 判定开
    没配 `min_value_judged` 就退回 `min_value`，老配置照旧能用。
    """
    # 双值逻辑只属于 refusal_accuracy：它是唯一一个「天花板随判定开关变化」的指标。
    # 别的指标就算被误配了 `min_value_judged` 也不该跟着跳 —— 那会让
    # 「判定开/关」这个开关顺带改变检索类指标的及格线，两件事纠缠在一起。
    if name == "refusal_accuracy" and jg.provider_name():
        return float(spec.get("min_value_judged", spec["min_value"]))
    return float(spec["min_value"])


def _limits(name: str, spec: dict) -> tuple[float, float]:
    """返回 (允许恶化的幅度, 及格阈值)。**两个数的方向都跟着指标走。**

    higher-better：(max_drop, min_value) —— 跌超 max_drop 挂，跌破 min_value 也挂
    lower-better ：(max_rise, max_value) —— 涨超 max_rise 挂，涨过 max_value 也挂

    字段缺失时**抛**，不用 0.0 / 1.0 兜底。`load_config` 已经校验过一遍，但
    `compare()` 是公开函数：测试夹具、将来的调用方都能绕过它。静默默认的后果
    很具体 —— `max_rise` 缺了取 0.0 意味着「一点都不许涨」（红灯），
    `max_value` 缺了取 1.0 意味着「涨到 100% 都行」（绿灯）。
    **同一个缺失，两种兜底，一个假红一个假绿**，而配置看起来只是少了一行。
    """
    need = LIMIT_KEYS.get(name, ("max_drop", "min_value"))
    missing = [k for k in need if k not in spec]
    if missing:
        raise GateConfigError(f"{name} 的阈值缺 {missing}（该有 {list(need)}）")
    if HIGHER_IS_BETTER.get(name, True):
        return float(spec["max_drop"]), _min_value(name, spec)
    return float(spec["max_rise"]), float(spec["max_value"])


def compare(report: dict, base: dict | None, config: dict, *, explicit_base: bool = False) -> dict:
    """把「本次」和「基线」比一遍。

    `explicit_base=True` 表示**调用方点名要了某一份基线**（`--baseline-id`）。
    这时 `base is None` 的含义完全不同：不是「还没有基线」，是「你要的那份不存在」——
    一个打错的 id 必须报错，不能被当成首次发布放过去。
    """
    """逐指标比。返回结构化的结论，**不打印、不退出** —— 判据和展示分开，
    这样 DoD 能直接断言结论，而不用去解析打印出来的表格。"""
    metrics = report.get("metrics") or {}
    cfg = config.get("metrics") or {}

    if base is None and explicit_base:
        # 点名要的基线不存在 → 这是「没法比」，不是「第一次发布」。
        # 两者的处置完全相反：前者要去查 id 或重跑那份报告，后者该直接放行。
        # 把打错的 id 当成 first_release，等于给「基线找不到」开了一条静默通关的路。
        return {
            "verdict": "insufficient_evidence",
            "reason": "baseline_not_found",
            "detail": "指定的基线报告不在库里 —— 是 id 打错，还是那份报告被 purge 了？",
            "metrics": {},
            "failures": [],
        }

    if base is None:
        # ── 没有基线 ≠ 无法判定 ───────────────────────────────────────────
        # 原来这里直接返回 insufficient_evidence。它的问题不是保守，是**死锁**：
        # 基线要求「库里有一份 passed 的报告」，而那份报告要由发布产生，
        # 而发布要求 gate 给出结论 —— 于是**第一版永远发不出去**。
        #
        # 一个让首次发布永久不可能的闸门，挡的不是坏版本，是整条链路。
        # 症状也很好认：`make gate` 永远返回 3，`make release` 永远拒，
        # 而每一次「改点东西再试试」都不会改变结论。「设计如此」和「永远不动」
        # 在输出里长得一模一样 —— 这正是坑 65 那条教训的另一种形态。
        #
        # 所以无基线时改判**绝对下限**：没有历史可比，就不比跌幅，
        # 只看它够不够格当第一版。跌幅在第二版之后才有意义。
        first_rows: dict[str, dict] = {}
        first_failures: list[str] = []
        first_compared = 0
        for name in GATED_METRICS:
            now = metrics.get(name)
            spec = cfg.get(name) or {}
            if now is None:
                first_rows[name] = {"status": "insufficient_evidence", "now": None, "was": None}
                continue
            first_compared += 1
            higher = HIGHER_IS_BETTER.get(name, True)
            _allowed, limit = _limits(name, spec)
            # 首次发布只判绝对阈值。方向同样跟着指标走：
            # 越高越好的「跌破下限」挂，越低越好的「涨过上限」挂。
            bad = (now < limit - 1e-9) if higher else (now > limit + 1e-9)
            status = "fail" if bad else "ok"
            if bad:
                first_failures.append(
                    f"{name} = {now:.1%} {'<' if higher else '>'} "
                    f"{'下限' if higher else '上限'} {limit:.1%}（首次发布，无基线可比幅度）"
                )
            first_rows[name] = {
                "status": status, "now": now, "was": None,
                "limit": limit, "higher_is_better": higher, "first_release": True,
            }
        if first_compared == 0:
            return {
                "verdict": "insufficient_evidence",
                "reason": "no_metric",
                "detail": "这份报告一条指标都算不出来，连当第一版都不够格",
                "metrics": first_rows, "failures": [],
            }
        return {
            "verdict": "fail" if first_failures else "pass",
            "reason": "first_release",
            "detail": "库里没有基线：只判绝对下限，不比跌幅",
            "metrics": first_rows,
            "failures": first_failures,
        }

    base_metrics = base.get("metrics") or {}
    rows: dict[str, dict] = {}
    failures: list[str] = []
    compared = 0

    for name in GATED_METRICS:
        now = metrics.get(name)
        was = base_metrics.get(name)
        spec = cfg.get(name) or {}
        if now is None or was is None:
            # 单条指标算不出来不等于整份报告作废 —— 但要如实写进结论里。
            rows[name] = {"status": "insufficient_evidence", "now": now, "was": was}
            continue
        compared += 1
        higher = HIGHER_IS_BETTER.get(name, True)
        allowed, limit = _limits(name, spec)
        # 「恶化幅度」：越高越好的看跌，越低越好的看涨。
        # 这是 `HIGHER_IS_BETTER` 第一次真的被比较逻辑读 —— 之前它被定义、
        # 被注释、被信任，但没人读它（见那张表上方的注）。
        worsen = (was - now) if higher else (now - was)
        status = "ok"
        if worsen > allowed + 1e-9:
            status = "fail"
            failures.append(
                f"{name} {'跌' if higher else '涨'} {worsen:.1%} > 允许 {allowed:.1%}"
            )
        elif (now < limit - 1e-9) if higher else (now > limit + 1e-9):
            # 「恶化得不多但本来就不及格」也要拦。只看幅度的门禁在连续小幅下滑时全绿，
            # 而那正是最常见的退化方式 —— 没有哪一天特别糟，只是每天差一点。
            status = "fail"
            failures.append(
                f"{name} = {now:.1%} {'<' if higher else '>'} "
                f"{'下限' if higher else '上限'} {limit:.1%}"
            )
        rows[name] = {
            "status": status, "now": now, "was": was, "worsen": round(worsen, 4),
            "allowed": allowed, "limit": limit, "higher_is_better": higher,
        }

    if compared == 0:
        return {
            "verdict": "insufficient_evidence",
            "reason": "no_overlapping_metric",
            "detail": "基线与本次没有任何一条可比的指标（两边都是 null）",
            "metrics": rows, "failures": [],
        }

    # 核心指标不可比 → 结论只能是「没法比」，哪怕别的指标比过且没跌。
    # 只看 `refusal_accuracy` 得出的 pass，说的是「拒答能力没退化」，
    # 而它一个字都没说检索质量 —— 而大多数看门禁的人只看颜色，不看列名。
    missing_core = [m for m in REQUIRED_FOR_VERDICT
                    if rows.get(m, {}).get("status") == "insufficient_evidence"]
    if missing_core:
        return {
            "verdict": "insufficient_evidence",
            "reason": "core_metric_missing",
            "detail": f"核心指标 {', '.join(missing_core)} 两边至少一边是 null，"
                      f"其余 {compared} 条指标就算比过也不足以给出结论",
            "baseline": base.get("eval_report_id"),
            "metrics": rows, "failures": [],
        }

    return {
        "verdict": "fail" if failures else "pass",
        "reason": "",
        "detail": "",
        "baseline": base.get("eval_report_id"),
        "metrics": rows,
        "failures": failures,
    }


def _config_hint() -> str:
    """没有同口径基线时，把「为什么没有」说清楚。

    `first_release` 的措辞是「库里没有基线」。这句话**字面没错但会误导**：
    换编码器 / 换判定开关 / 抬窗口 / 切生成侧 的那一天，库里明明有二十份报告，
    只是没有一份跟当前口径相同。两者的处置完全不同 ——
    真正的首次发布该放行，换了尺子该去「先发一版建立新基线」并知道
    新旧分数不可比。混成一句话，读的人只会觉得「统计坏了」。

    四条口径维度（emb / judge / k / llm）都是「会改变指标数值」的东西，
    任何一个变了，旧报告的分数就不再是同一把尺子量出来的。
    """
    # 编码器名字带模式后缀（回放 vs 真实），理由同 judge_name / llm_name：
    # 回放报告不能成为真实报告的基线。`embedder.name` 本身不带后缀 ——
    # 它参与索引批次号计算，带了会建出重复批次。
    emb = fixture.decorate(get_embedder().name)
    judge_name = jg.identity()
    llm_name = llm.provider_name()
    with lx.pg_conn() as conn:
        rows = conn.execute(
            """
            SELECT eval_report_id, embedding_model, judge_name, top_k, llm_name
              FROM ops.eval_report WHERE passed
             ORDER BY created_at DESC LIMIT 3
            """
        ).fetchall()
    if not rows:
        return ""
    shown = "；".join(
        f"{r[0]}（emb={r[1]} judge={r[2] or '关'} k={r[3]} llm={r[4]}）" for r in rows
    )
    return (
        f"   当前口径：emb={emb} judge={judge_name or '关'} llm={llm_name}\n"
        f"   库里最近的 passed 报告：{shown}\n"
        "   → 上面至少有一项跟当前不同，所以**不是首次发布，是换了尺子**。\n"
        "   新旧分数不可比；先发一版建立新口径的基线，之后的比较才有意义。"
    )


def gate(report: dict, config: dict | None = None, exclude: str | None = None) -> dict:
    """一步到位：读配置 → 取基线 → 比。`report` 是 `evaluate.run()` 的返回值。"""
    cfg = config or load_config()
    base = baseline(exclude=exclude or report.get("eval_report_id"),
                    top_k=report.get("top_k"))
    out = compare(report, base, cfg)
    out["report"] = report.get("label") or report.get("eval_report_id") or "?"
    if base is None:
        # 只在「没有同口径基线」时查，正常比较一次库都不碰。
        out["config_hint"] = _config_hint()
    return out


def _label(name: str, row: dict) -> str:
    """指标名后面标方向箭头。越低越好的加 ↓ —— 不标的话人会默认所有指标
    都是越高越好，然后对着 6.1% 的误拒率想「才 6 个点，还行」。"""
    return name if row.get("higher_is_better", True) else f"{name} ↓"


def render(out: dict) -> str:
    """压成一张人能一眼看完的表。"""
    lines = []
    width = 78
    lines.append("=" * width)
    lines.append(f"回归门 · {out.get('report', '?')}")
    lines.append("=" * width)

    if out["verdict"] == "insufficient_evidence":
        lines.append(f"⚠  无法比较：{out['reason']}")
        lines.append(f"   {out['detail']}")
        if out.get("metrics"):
            lines.append("   各指标状态：")
            for name, row in out["metrics"].items():
                lines.append(f"     {name:20s} {row['status']}")
        lines.append("")
        lines.append("   **这不是通过。** 门禁这一次没有判断过任何东西 ——")
        lines.append("   把它当绿会让「一直绿」变成一种习惯，而它一次都没比过。")
        return "\n".join(lines)

    lines.append(f"基线：{out.get('baseline')}")
    lines.append("")
    # ── 首次发布要单独一张脸 ────────────────────────────────────────────
    # 它和回归门通过的共同点只有「verdict=pass」这一列。混在正常的表里会让人以为
    # 「没跌」被验过了 —— 其实什么都没比，只量了绝对高度。这两句话必须长得不一样，
    # 否则「首次发布通过」会成为之后所有讨论的默认前提。
    if out.get("reason") == "first_release":
        lines.append("   ⚠ 首次发布：库里没有基线可比，**只判了绝对下限，没有比跌幅**。")
        lines.append("   这张表要读成「够格当第一版」，不是「没有退化」。")
        if out.get("config_hint"):
            lines.append("")
            lines.append(out["config_hint"])
        lines.append("")
        lines.append(f"{'指标':22s} {'本次':>8s} {'阈值':>8s}  结论")
        for name, row in out["metrics"].items():
            if row["status"] == "insufficient_evidence":
                lines.append(f"{name:22s} {'—':>8s} {'—':>8s}  算不出来")
                continue
            mark = "  ✗" if row["status"] == "fail" else "  ✓"
            lines.append(
                f"{_label(name, row):22s} {row['now']:>8.1%} {row['limit']:>8.1%}{mark}"
            )
        lines.append("")
        if out["verdict"] == "pass":
            lines.append("够格当第一版：没有指标低于绝对下限。")
        else:
            lines.append("**未通过：**")
            for f in out["failures"]:
                lines.append(f"  · {f}")
        return "\n".join(lines)

    lines.append(f"{'指标':22s} {'本次':>8s} {'基线':>8s} {'恶化':>8s}  结论")
    for name, row in out["metrics"].items():
        if row["status"] == "insufficient_evidence":
            lines.append(f"{name:22s} {'—':>8s} {'—':>8s} {'—':>8s}  无数据")
            continue
        mark = "  ✗" if row["status"] == "fail" else "  ✓"
        # 「恶化」列统一成**正数 = 变差**，不再叫「变化」。原来那列是
        # `was - now`（跌了显示正数），只对「越高越好」的指标成立；
        # 混进一个越低越好的指标之后，同一个 +6.1% 会在一行表示「变差」、
        # 在另一行表示「变好」—— 一列两个方向，读的人只能靠猜。
        lines.append(
            f"{_label(name, row):22s} {row['now']:>8.1%} {row['was']:>8.1%}"
            f" {row['worsen']:>+8.1%}{mark}"
        )
    lines.append("")
    if out["verdict"] == "pass":
        lines.append("通过：没有指标跌超允许范围，也没有跌破下限。")
    else:
        lines.append("**未通过：**")
        for f in out["failures"]:
            lines.append(f"  · {f}")
    return "\n".join(lines)


def main() -> int:  # pragma: no cover - CLI
    import argparse

    from serve import evaluate as ev

    ap = argparse.ArgumentParser(description="回归门（C11）：拿上一版的分数当基线")
    ap.add_argument("--golden", default=None, help="评测集路径")
    ap.add_argument("--mode", default="hybrid", choices=("hybrid", "lexical", "vector"))
    # 同 evaluate.py：默认 None，让 golden 的 scoring.top_k 当唯一真源。
    ap.add_argument("--top-k", type=int, default=None,
                    help="覆盖评测窗口；不给则用 golden 里的 scoring.top_k")
    ap.add_argument("--config", default=None, help=f"阈值配置（默认 {DEFAULT_GATE}）")
    ap.add_argument("--baseline-id", default=None, help="指定基线报告（默认取最近一份）")
    ap.add_argument("--json", action="store_true", help="输出 JSON")
    args = ap.parse_args()

    try:
        cfg = load_config(args.config)
    except GateConfigError as e:
        print(f"[配置错] {e}")
        return 2

    # label 交给 summarize 生成（`hybrid@10`）—— 这里不能拼 `args.top_k`，
    # 它默认是 None，拼出来是 `hybrid@None`。
    report = ev.run(args.golden, mode=args.mode, top_k=args.top_k, label="")
    if args.baseline_id is None:
        base = baseline(exclude=None, top_k=report.get("top_k"))
    else:
        base = _by_id(args.baseline_id)
        # 点名基线的 k 和本次不同 → 提醒一句但不拦。拦的话「我想拿旧口径复现」
        # 就做不到了；不提醒的话「涨了 18 点」会被当成真的进步。
        if base is not None and base.get("top_k") != report.get("top_k"):
            print(f"[注意] 点名基线的 top_k={base.get('top_k')}，本次是 "
                  f"{report.get('top_k')} —— 这两个 top_k_hit_rate 不是同一个量。",
                  file=sys.stderr)
    out = compare(report, base, cfg, explicit_base=args.baseline_id is not None)
    out["report"] = report["label"]

    if args.json:
        print(json.dumps(out, ensure_ascii=False, indent=2))
    else:
        print(render(out))

    # 退出码要能区分三件事：过、没过、没法比。
    # 把「没法比」并到 0 里是这一层最容易犯的错（见模块 docstring）。
    return {"pass": 0, "fail": 1, "insufficient_evidence": 3}[out["verdict"]]


def _by_id(eval_report_id: str) -> dict | None:
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT eval_report_id, golden_set_size, metrics, created_at "
            "FROM ops.eval_report WHERE eval_report_id = %s",
            (eval_report_id,),
        ).fetchone()
    if not row:
        return None
    return {"eval_report_id": row[0], "golden_set_size": row[1],
            "metrics": row[2], "created_at": str(row[3])}


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

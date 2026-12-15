"""生成侧判定：材料到底有没有回答问题。

────────────────────────────────────────────────────────────────────────
为什么需要这一层（2026-12-08/09 实测）
────────────────────────────────────────────────────────────────────────
检索层的拒答能力到 37.5% 就到底了，而且**不是没调好**：

    8 条无答案题的向量 top1   0.6063 ~ 0.7359
    33 条有答案题的向量 top1  0.4994（靠词法救回）/ 0.6305 ~ 0.91
                              ↑ 两段区间重叠

也就是说：不存在任何门槛能同时做到「挡住那 5 条」和「不误伤有答案的」。
根因是「语义相关 ≠ 有答案」——「退款多久能到账」和「退款失败的处置」
在语义空间里确实很近，但一个问到账时间、一个讲失败后怎么办。
**这件事分数给不了答案，只能读材料。**

实测（11 条灰区题 × 3 次，temperature=0，思考关闭）：
    11/11 三次结果完全一致，无答案 5/5 全判对，有答案 5/6
    token 18,600 → 约 0.02 元

────────────────────────────────────────────────────────────────────────
三个设计决定，每个都有代价，都写在这里
────────────────────────────────────────────────────────────────────────

**① 只在灰区判（`vector_top1 < 0.75`）**
全量判会让每条查询都多一次 0.8 秒的调用，而 41 条金标里 22 条落在 ≥0.75，
那 22 条**全部**是有答案的。所以灰区（0.58~0.75）就是「分数说『也许』」的那一段，
判它才买得到信息。

代价：≥0.75 的查询永不判。如果哪天出现「高分但没答案」（比如「怎么重置密码」
撞上一篇《密码策略》），这道门抓不住。**这是已知缺口，不是没想到。**
它可测：`CONTEXTA_JUDGE_CEILING=1.0` 就是全量判，两个数一对比就知道这个缺口值多少钱。

**② 失败时放行（fail-open），不是拒答**
判定服务挂了 / 返回的不是 JSON / 预算用完 → **照常作答**，只记一条日志。
反过来（fail-closed）的后果是：判定服务一抖，整个问答系统全拒答 ——
一个「可选的额外保险」不该有让主链路全停的权力。

这条和 `citations.validate()` 的 fail-closed 是**相反**的，而且必须相反：
引用校验挂了说明「这批证据不可核实」，那确实不该答；
判定挂了只说明「多出来的那道检查今天不上班」，证据本身没变。

**③ 有调用预算**
`CONTEXTA_JUDGE_MAX_CALLS`（默认 200/进程）。超了就停止判定、照常作答。
它不是防滥用，是防「一个 for 循环把额度烧光」—— 这种事故不会报警，
只会在账单上出现。

────────────────────────────────────────────────────────────────────────
这个模块不做什么
────────────────────────────────────────────────────────────────────────
· 不生成答案（那是 `llm.build_prompt` + provider.generate）
· 不改检索（判定发生在引用校验之后，它只决定「答不答」，不决定「答什么」）
· 不缓存判定结果。缓存能让评测免费又确定，但也会让「判定是模型给的」
  退化成「判定是上次那个模型给的」—— 而 gate 要测的正是前者。
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from serve import fixture
from serve import llm

# 灰区上界。**量出来的，不是拍的**：41 条金标里 ≥0.75 的 22 条全部有答案，
# 8 条无答案题全部落在 0.6063~0.7359。0.75 就是这两段的缝。
DEFAULT_CEILING = 0.75

# 单进程判定调用上限。200 条覆盖一次全量评测（41 条）还有余量，
# 而它挡得住「循环里每行判一次」这种写法。
DEFAULT_MAX_CALLS = 200

_calls = 0


@dataclass(frozen=True)
class Verdict:
    """一次判定的结果。

    `skipped` 为空 = **真的判了**。这个区分是必须的：把「没判」记成「判过且可答」
    的后果是，一个月后所有人都在问「判定到底有没有在工作」，
    而日志里每一条都写着 answerable=True。空转和正常工作看起来一样，
    是这套代码里反复出现的失败模式（坑 87/89/92 同一个模子）。
    """

    answerable: bool
    reason: str = ""
    judge: str = ""
    skipped: str | None = None

    @property
    def ran(self) -> bool:
        return self.skipped is None

    def as_dict(self) -> dict:
        return {
            "answerable": self.answerable,
            "reason": self.reason,
            "judge": self.judge,
            "skipped": self.skipped,
        }


def reset_budget() -> None:
    """把预算计数归零。评测跑批时每批调用一次，让预算是「每批」而不是「每进程」。"""
    global _calls
    _calls = 0


def provider_name() -> str:
    """判定用哪个 provider。空串 = 关掉判定（默认）。"""
    return (os.environ.get("CONTEXTA_JUDGE_PROVIDER") or "").strip().lower()


# 判据版本。**改 `llm.build_judge_prompt` 就必须动这里。**
#
# 为什么版本号要进 `judge_name`（= 基线过滤的一个维度）：
# 判定结果由「模型 + 判据」共同决定，而 `judge_name` 原来只记模型。
# 2026-12-09 把判据从「明确包含」放宽到「包含 或 组合可推出」，
# 误拒率从 6.06% 掉到 3.03% —— 如果不改这个字符串，门禁会拿旧判据的报告
# 当基线，把「换了尺子」报成「判定器变好了」。方向虽然是好的，
# **因果记错了**；下次有人回滚判据，它还会把「换回原尺子」报成「退化」。
#
# 这是同一个坑的第五次（0017 编码器 / 0018 判定开关 / 0019 窗口 / 0021 生成侧）。
# 形态永远一样：**换了一个会改变数值的东西，而报告只记数值不记条件。**
JUDGE_PROMPT_VERSION = "combo"


def identity() -> str:
    """判定器的完整身份：`<provider>:<判据版本>`。空串 = 判定关着。

    `judge_name` 这一列存的应该是**这个**，不是 `provider_name()`：
    「deepseek」说的是用哪个模型，「deepseek:combo」说的是用哪个模型加哪套判据。
    两种判据下的 refusal_accuracy 不是同一个量，就像 k=5 和 k=10 下的命中率。

    回放模式下再拼一层 `:replay`（`deepseek:combo:replay`）。判定是**最会漂**的
    一环 —— 同一批题两轮能给不同答案 —— 所以回放报告尤其不能和真实报告混着比。
    """
    name = provider_name()
    if not name:
        return ""
    # 顺序是 `<provider>:<判据>:<模式>`，模式在**最外层** —— 它修饰的是
    # 「这次运行怎么拿到的响应」，不是模型或判据的一部分。
    return fixture.decorate(f"{name}:{JUDGE_PROMPT_VERSION}")


def ceiling() -> float:
    """灰区上界。`1.0` = 全量判（用于量「灰区之外还有多少错答案」）。"""
    raw = (os.environ.get("CONTEXTA_JUDGE_CEILING") or "").strip()
    try:
        return float(raw) if raw else DEFAULT_CEILING
    except ValueError:
        return DEFAULT_CEILING


def max_calls() -> int:
    raw = (os.environ.get("CONTEXTA_JUDGE_MAX_CALLS") or "").strip()
    try:
        return int(raw) if raw else DEFAULT_MAX_CALLS
    except ValueError:
        return DEFAULT_MAX_CALLS


def in_gray_zone(vector_top1: float | None) -> bool:
    """这条查询值不值得花一次调用。

    `vector_top1 is None`（词法单路 / 没有向量分）→ 判。
    理由：没有置信信号不等于「置信度低」，而漏判的代价（编答案）比多判一次大。
    """
    if vector_top1 is None:
        return True
    return float(vector_top1) < ceiling()


def judge_answerable(
    question: str,
    evidence: list,
    vector_top1: float | None = None,
) -> Verdict:
    """问一次模型：这些材料够不够回答问题。

    **任何异常都不外抛。** 调用方拿到的一定是一个 Verdict，
    拿不到的话「判定服务抖动」就会变成「问答接口 500」。
    """
    global _calls

    name = provider_name()
    if not name:
        return Verdict(True, "", "", skipped="off")
    if not evidence:
        # 没有材料就一定答不了，不必花一次调用（调用方通常也走不到这里）。
        return Verdict(False, "没有可用的材料", name, skipped=None)
    if not in_gray_zone(vector_top1):
        return Verdict(True, "", name, skipped="confident")

    if _calls >= max_calls():
        return Verdict(True, "", name, skipped="budget")

    try:
        provider = llm.get_provider(name)
    except llm.ProviderUnavailable as e:
        # 没配 key / provider 名写错 —— 都是配置问题，记下原因，放行。
        return Verdict(True, "", name, skipped=f"unavailable:{e.reason}")

    judge_fn = getattr(provider, "judge", None)
    if judge_fn is None:
        # mock / failing 没有判定能力。**记成 skipped 而不是 answerable=True 的「判定」**。
        return Verdict(True, "", name, skipped="unsupported")

    _calls += 1
    try:
        ok, reason = judge_fn(question, evidence)
    except llm.ProviderUnavailable as e:
        return Verdict(True, "", name, skipped=f"unavailable:{e.reason}")
    return Verdict(bool(ok), reason, name)

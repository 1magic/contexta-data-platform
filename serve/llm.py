"""LLM provider 抽象：P1 只跑 mock，但接口按「以后一定要换真模型」来定。

## 为什么 P1 不接真模型

这不是省 API 费。P1 的 G1 门要求的是「假数据也必须带引用」，而**引用不是模型给的**，
是检索层给的（见 `citations.py`）。先接真模型的后果是：答案不对时，分不清是检索没找到、
还是模型看错了、还是模型看懂了但没说 —— 三件事混在一个「答案看着不对劲」里。

mock 的行为刻意做成**抽取式**：它只会把 evidence 里已有的原文摆出来，不会自己造句。
这样 DoD 断言「citations 里的每一段都能在原文里找到」时，验的是引用机制本身，
而不是在验「模型今天爱不爱编」。

## 为什么要有 ProviderUnavailable 这个异常

计划 B7 的验收项有一条：**断网状态下返回结构化 fallback，不抛 500**。

把它写成异常而不是「返回 None」，是因为这两种情况必须分开处理：
  · 生成挂了，**但证据在** → 降级回答（把命中原文摆出来，标 degraded），引用照给；
  · 证据不可校验 → 拒答（见 citations.py）。
前者是「没话可说」，后者是「没证据」。混成一个 500 就全丢了。

## 为什么 mock 的注入点是环境变量而不是参数

DoD 要能造出「provider 挂了」这个状态。真拔网线不可测（CI 里没有网线），
所以留一个 `failing` provider 当注入点 —— 它不是玩具，它就是 B7 那条断网断言的载体。
"""

from __future__ import annotations

import os
from dataclasses import dataclass


class ProviderUnavailable(RuntimeError):
    """provider 不可用（未配置 / 网络不通 / 上游 5xx）。**调用方必须降级，不许上抛成 500。**"""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Evidence:
    """喂给 provider 的一段证据。字段刻意和检索结果同名，省掉一层映射。

    没有 `score`：**模型不该看见排序分数**。给了它就会在答案里复述「这条更相关」，
    而排序是检索层的结论，不是它该议论的东西。
    """

    n: int          # 引用编号，1-based，和 citations 里的 n 一一对应
    chunk_id: str
    object_uri: str
    text: str


def build_prompt(question: str, evidence: list[Evidence]) -> str:
    """拼提示词。真 provider 用，mock 也用它来保持「两边看到的是同一份材料」。

    分成「只能依据材料」和「必须标编号」两句约束，是因为它们对应两条可断言的契约：
    答案里出现的每个断言都该有编号跟着，没有编号的断言等于无证据断言。
    """

    blocks = [
        f"[{e.n}] {e.object_uri}\n{e.text}" for e in evidence
    ]
    return (
        "只依据下面标注编号的材料回答问题。\n"
        "每句结论后面必须跟 [编号]；材料里没有的内容，回答「材料中没有」。\n\n"
        f"{chr(10).join(blocks)}\n\n问题：{question}\n回答："
    )


class MockProvider:
    """确定性抽取式 provider。

    「确定性」是硬要求：同一份输入必须得到同一个答案字符串。
    否则 DoD 的「重建一次结果相同」就没法断言（同 lexical_index 的批次号不带 uuid 的理由）。
    """

    name = "mock"

    def generate(self, question: str, evidence: list[Evidence]) -> str:
        if not evidence:
            # 走到这里说明调用方没做前置检查。抛出来而不是返回空串：
            # 空串会变成一个「回答了个寂寞」的正常响应，比报错更难查。
            raise ProviderUnavailable("no_evidence")
        head = f"依据 {len(evidence)} 条材料回答「{question}」："

        # 按正文去重，但**编号一个都不丢**：同一段话出现在三份文档里时，
        # 答案里说三遍毫无信息量，而丢掉两个编号又等于抹掉「它在另外两处也出现过」这个事实。
        # 所以合并成 "- [1][2][3] 正文"。citations 那边仍然三条 —— 展示去重，证据不去重。
        groups: dict[str, list[int]] = {}
        for e in evidence:
            key = _first_sentence(e.text)
            groups.setdefault(key, []).append(e.n)

        body = "\n".join(
            f"- {''.join(f'[{n}]' for n in ns)} {text}" for text, ns in groups.items()
        )
        return f"{head}\n{body}"


class FailingProvider:
    """永远失败的 provider —— B7「断网」断言的注入点（见模块 docstring）。"""

    name = "failing"

    def generate(self, question: str, evidence: list[Evidence]) -> str:
        raise ProviderUnavailable("network_unreachable")


def get_provider(name: str | None = None):
    """按名字取 provider，缺省 mock。

    只认 mock / failing 两个。真模型（OpenAI 兼容 / 自建）留到这个接口被真正需要时再写 ——
    现在写一个用不上的 HTTP 客户端，只会让「哪条路径在被测」变模糊。
    """

    key = (name or os.environ.get("CONTEXTA_LLM_PROVIDER") or "mock").strip().lower()
    if key == "failing":
        return FailingProvider()
    if key != "mock":
        # 未知 provider **直接抛**，不静默退回 mock：
        # 静默退回会让「我明明配了真模型」变成「怎么一直是模板回答」，查起来毫无线索。
        raise ProviderUnavailable(f"unknown_provider:{key}")
    return MockProvider()


def _first_sentence(text: str, limit: int = 120) -> str:
    """取第一句（或前 limit 字）。只做截断，不改写 —— 抽取式的「抽」就体现在这里。"""

    s = " ".join((text or "").split())
    for sep in ("。", "！", "？", ". ", "\n"):
        idx = s.find(sep)
        if 0 <= idx < limit:
            return s[: idx + 1]
    return s[:limit] + ("…" if len(s) > limit else "")

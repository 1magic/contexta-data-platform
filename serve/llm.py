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

import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass

from serve import fixture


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


# ───────────────────────────────────────────── 真 provider（DeepSeek）──────


def build_judge_prompt(question: str, evidence: list[Evidence]) -> str:
    """判定用的提示词。**和 `build_prompt` 是两份东西，不要合并。**

    生成问的是「照着材料说」，判定问的是「材料够不够」。合成一份的后果是
    模型会顺手把「我觉得差不多」当成「够」—— 而这两件事恰恰是这套系统
    现在唯一分不开的地方（检索层已经证明分不开：无答案题 0.6063~0.7359
    与有答案题 0.4994~0.6305 重叠）。

    ── 判据从「明确包含」放宽到「包含 或 组合可推出」（2026-12-09）──────
    原来只有一条「材料中**明确包含**」。它漏掉了一类真问题：

        「因为回滚失败被叫去值班，要不要升级」
        材料里写着「哪些情形要升级」，也写着「回滚失败属于哪种情形」，
        **两块拼起来就是答案**，但没有哪一句是「这种情况要升级」。

    这类题被判 false 不是保守，是判据不完整 —— 它把「需要推理」当成了
    「材料没有」。所以加一条 (二)：几项事实组合起来足以推出答案。

    反例条款（问「多久」但材料没给时间）**原样保留**：它针对的是「缺具体信息」，
    跟「需要组合」是两回事。两条一起放宽就分不清是哪一条在起作用。

    实测（41 条金标，同一批证据，两份 prompt 各判一次，82 次调用）：
        现役：无答案误放 0/8，有答案误拒 3/33
        放宽：无答案误放 **0/8**，有答案误拒 **2/33**（救回 m-101）
    **没付出任何代价** —— 之前担心的「放宽会让 8 条无答案题掉下来」没有发生。
    但 n=8 很小，0/8 只能说「这次没掉」，不能说「永远不会掉」；
    所以 false_refusal_rate 的 max_value 保留，别当成已经解决。

    改这段判据必须同时改 `judge.JUDGE_PROMPT_VERSION` —— 否则门禁会拿
    旧判据的报告当基线，把「换了尺子」报成「进步」。
    """

    blocks = [f"[{e.n}] {e.object_uri}\n{e.text}" for e in evidence]
    return (
        "判断下面的材料能否回答用户的问题。\n\n"
        f"材料：\n{chr(10).join(blocks)}\n\n"
        f"问题：{question}\n\n"
        '只输出 JSON，不要任何解释：{"answerable": true 或 false, "reason": "一句话理由"}\n\n'
        "判 true 当且仅当满足下面**任一**条：\n"
        "（一）材料中**明确包含**回答该问题所需的信息；\n"
        "（二）材料中的几项事实**组合起来**足以推出答案（例如问题问「这种情况该不该升级」，"
        "而材料分别写明了「哪些情形要升级」和「当前属于哪种情形」）。\n\n"
        "如果材料只是话题相关、但缺少问题问的那个具体信息（比如问「多久」但材料没给任何时间），判 false。"
    )


class DeepSeekProvider:
    """DeepSeek 的 OpenAI 兼容接口。**生成与判定共用一个类，但分成两个方法。**

    ── 为什么是两个方法而不是两个类 ────────────────────────────────────
    它们走同一个端点、同一把 key、同一份限流，但**契约完全不同**：
    生成返回自然语言（每句要带 `[n]`，引用可校验），判定返回一个布尔
    （要能算准确率、要能进 gate）。拆成两个类会让「哪份配置在生效」
    多出一层；拆成两个方法，差别就只剩提示词和 max_tokens，一眼看得见。

    ── 默认开思考，这是个陷阱（2026-12-09 实测）────────────────────────
    `deepseek-flash` 不传 `thinking` 时**默认思考**。同一条「回复两个字：通了」：

        默认（思考开）      reasoning 61 tok，completion 63 tok
        thinking: disabled  reasoning  0 tok，completion  1 tok

    **输出 token 差 62 倍**，而判定要的是二分类，不是推理题。
    更阴的是它失败的方式：max_tokens 给小了，思考把预算吃光，`content` 为空、
    `finish_reason=length`，**而 HTTP 是 200** —— 不报错、不降级，
    只是「回答了个寂寞」。所以两个方法都显式关掉思考，并且都检查正文非空。

    ── 关思考会不会判不准 ──────────────────────────────────────────────
    实测过（11 条灰区题 × 3 次，temperature=0）：**11/11 三次完全一致**，
    无答案 5/5 全判对。稳定性比预期好，所以没有开思考的理由 ——
    开它只会让成本和延迟翻倍，去赌一个已经不需要赌的东西。
    """

    name = "deepseek"
    DEFAULT_BASE_URL = "https://api.deepseek.com"
    DEFAULT_MODEL = "deepseek-flash"

    # 生成：一句话材料约 200 字，10 条材料 + 编号 ≈ 800 tok 输入，输出给 800 足够。
    # 判定：输出就是一个 JSON，200 绰绰有余（实测 11~30 tok）。
    GEN_MAX_TOKENS = 800
    JUDGE_MAX_TOKENS = 200

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str | None = None,
        model: str | None = None,
        timeout: int = 90,
        retries: int = 4,
    ) -> None:
        key = (api_key or os.environ.get("DEEPSEEK_API_KEY") or "").strip()
        if not key:
            # 抛而不是静默退回 mock：静默退回会让「我明明配了真模型」变成
            # 「怎么一直是模板回答」，查起来毫无线索（同 get_provider 的理由）。
            raise ProviderUnavailable(
                "no_deepseek_key: DEEPSEEK_API_KEY 未设置。"
                "它在 data-platform/infra/.env 里，且 compose 必须显式透传。"
            )
        base = (base_url or os.environ.get("DEEPSEEK_BASE_URL") or self.DEFAULT_BASE_URL).rstrip("/")
        self._url = base + "/chat/completions"
        self._model = model or os.environ.get("DEEPSEEK_MODEL") or self.DEFAULT_MODEL
        self._key = key
        self._timeout = timeout
        self._retries = retries
        # 调用计数：judge 的预算门（见 serve/judge.py）靠它做最后一层兜底，
        # 免得一次误配把额度烧在一个 for 循环里。
        self.calls = 0
        # 夹具身份带上游模型名：`deepseek-flash` 和 `deepseek-reasoner` 的回答
        # 不是一回事，用类名当键会让两套响应共用一个文件。
        self.fixture_id = f"deepseek:{self._model}"

    # ── 两个对外方法 ────────────────────────────────────────────────────
    def generate(self, question: str, evidence: list[Evidence]) -> str:
        if not evidence:
            raise ProviderUnavailable("no_evidence")
        text = self._chat(build_prompt(question, evidence), self.GEN_MAX_TOKENS)
        # 空正文 = 预算被思考吃光 / 上游截断。**当失败处理**，走降级路径，
        # 而不是把空串当成一个「正常但没内容」的答案交出去。
        if not text.strip():
            raise ProviderUnavailable("empty_completion")
        return text

    def judge(self, question: str, evidence: list[Evidence]) -> tuple[bool, str]:
        """返回 (能不能回答, 一句话理由)。解析不了就抛 —— 调用方 fail-open。"""
        if not evidence:
            # 没材料就一定答不了，不必花一次调用。
            return False, "没有可用的材料"
        raw = self._chat(build_judge_prompt(question, evidence),
                         self.JUDGE_MAX_TOKENS, json_mode=True)
        try:
            data = json.loads(raw)
            ok = data["answerable"]
        except (ValueError, KeyError, TypeError) as e:
            # 模型没按格式吐 JSON。**不猜**：猜的后果是「看起来判了」，
            # 而实际结果取决于模型当天心情 —— 这种不确定性进不了 gate。
            raise ProviderUnavailable(f"judge_bad_json: {raw[:120]!r}") from e
        if not isinstance(ok, bool):
            raise ProviderUnavailable(f"judge_not_bool: {ok!r}")
        return ok, str(data.get("reason", ""))[:200]

    # ── HTTP ────────────────────────────────────────────────────────────
    def _chat(self, prompt: str, max_tokens: int, json_mode: bool = False) -> str:
        body: dict = {
            "model": self._model,
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": max_tokens,
            "temperature": 0,
            # 见类 docstring：不关掉思考，输出 token 会多 60 倍，
            # 而且 max_tokens 小的时候正文直接是空的。
            "thinking": {"type": "disabled"},
            "stream": False,
        }
        if json_mode:
            body["response_format"] = {"type": "json_object"}

        last = ""
        for attempt in range(self._retries):
            self.calls += 1
            req = urllib.request.Request(
                self._url,
                data=json.dumps(body, ensure_ascii=False).encode(),
                headers={"Content-Type": "application/json",
                         "Authorization": f"Bearer {self._key}"},
            )
            try:
                with urllib.request.urlopen(req, timeout=self._timeout) as r:
                    data = json.load(r)
                return (data["choices"][0]["message"].get("content") or "").strip()
            except urllib.error.HTTPError as e:
                detail = ""
                try:
                    detail = e.read().decode()[:300]
                except Exception:  # noqa: BLE001 — 读错误体失败不该盖住原错误
                    pass
                # 401/403 是配置错（key 错、没权限），重试只会重复失败并拖慢链路。
                if e.code in (401, 403):
                    raise ProviderUnavailable(f"auth_failed:{e.code} {detail}") from e
                # 429 / 5xx / 400 都重试：400 在本项目里实测是服务端偶发
                # （同一句单独调三次全成功），不是「你参数写错了」。
                if e.code in (400, 429) or e.code >= 500:
                    last = f"http_{e.code}: {detail}"
                else:
                    raise ProviderUnavailable(f"http_{e.code}: {detail}") from e
            except (urllib.error.URLError, TimeoutError, OSError) as e:
                last = f"network: {e}"
            if attempt < self._retries - 1:
                time.sleep(min(2 ** attempt, 8))
        raise ProviderUnavailable(f"deepseek_unavailable: {last}")


class FixtureProvider:
    """把生成 / 判定调用录进夹具，或者从夹具回放。契约与 `DeepSeekProvider` 相同。

    键是 **prompt 全文的哈希**，所以「什么时候必须重新录制」是机制决定的，
    不是靠人记：改了提示词模板、语料重建导致证据变、换了模型，键都会变，
    回放时直接 miss 报错。反过来，只改指标算法 / 门禁阈值 / 报告结构时键不变，
    一次调用都不用花。

    ── 两个不能改的行为 ──────────────────────────────────────────────
    ① **空证据不进夹具层**。`DeepSeekProvider.generate` 在 `evidence` 为空时
       直接抛 `ProviderUnavailable("no_evidence")`，调用方据此走降级。
       如果包装器先算 prompt 再查夹具，空证据会变成一个固定的键 ——
       录过就返回一个假的「答案」，没录过就抛 `FixtureMiss`（崩溃）。
       两种情况都比原来坏，所以这里原样转发给内层。
    ② **失败的调用不写盘**。判定解析失败抛 `ProviderUnavailable` 时，
       调用方 fail-open 放行。把失败冻进夹具会让这个失败变成永久的。
    """

    EXTERNAL = True

    def __init__(self, inner) -> None:
        self._inner = inner
        self._fid = getattr(inner, "fixture_id", type(inner).__name__)
        self._mode = fixture.mode()
        self._memo: dict[str, object] = {}
        self._refresh = (os.environ.get("CONTEXTA_FIXTURE_REFRESH") or "").strip() == "1"

    def __getattr__(self, item: str):
        """把 `name` / `calls` 这类元数据原样转发给内层。

        不转发的话，包装器就是个「看起来像 provider 但不是」的对象：
        `rag.answer()` 里读 `provider.name` 直接 AttributeError，
        而那行代码在埋点里，离夹具层很远 —— 排查会从「为什么 trace 报错」
        开始，而不是从「我加了个包装器」开始。
        """
        if item == "_inner":  # 构造未完成时避免无限递归
            raise AttributeError(item)
        return getattr(self._inner, item)

    # ── 两个对外方法 ────────────────────────────────────────────────────
    def generate(self, question: str, evidence: list[Evidence]) -> str:
        if not evidence:
            return self._inner.generate(question, evidence)  # 让内层抛 no_evidence
        prompt = build_prompt(question, evidence)
        k = fixture.key_of("generate", self._fid, prompt)
        hit = self._memo.get(k)
        if hit is not None:
            return str(hit)

        text = self._read_or_call(
            "generate", k, prompt,
            lambda: self._inner.generate(question, evidence),
            lambda v: v["text"],
            lambda v: {"text": v},
        )
        self._memo[k] = text
        return text

    def judge(self, question: str, evidence: list[Evidence]) -> tuple[bool, str]:
        if not evidence:
            return self._inner.judge(question, evidence)
        prompt = build_judge_prompt(question, evidence)
        k = fixture.key_of("judge", self._fid, prompt)
        hit = self._memo.get(k)
        if hit is not None:
            return hit  # type: ignore[return-value]

        def call() -> tuple[bool, str]:
            fn = getattr(self._inner, "judge", None)
            if fn is None:
                raise ProviderUnavailable("judge_unsupported")
            return fn(question, evidence)

        out = self._read_or_call(
            "judge", k, prompt, call,
            lambda v: (bool(v["answerable"]), str(v.get("reason", ""))),
            lambda v: {"answerable": bool(v[0]), "reason": str(v[1])},
        )
        self._memo[k] = out
        return out  # type: ignore[return-value]

    # ── 三模式的公共骨架 ────────────────────────────────────────────────
    def _read_or_call(self, kind, key, head, call, unpack, pack):
        if self._mode == "replay":
            # 缺了就抛 `FixtureMiss`，**绝不退回真调用**。
            return unpack(fixture.load(kind, self._fid, key, head)["response"])
        if not self._refresh and fixture.exists(kind, self._fid, key):
            return unpack(fixture.load(kind, self._fid, key, head)["response"])
        value = call()
        # 只有成功才写盘：抛出去的那些（no_evidence / judge_bad_json）不该被冻住，
        # 否则一次偶发失败会变成永久的失败。
        fixture.save(kind, self._fid, key, head, pack(value))
        return value


def report_name(base: str) -> str:
    """报告口径的 provider 名字：会打外网的带模式后缀，本地的原样返回。

    **落库和基线过滤必须走同一个函数。** 落库记 `mock`、过滤查 `mock:replay`
    的后果是门禁永远找不到同口径基线 —— 而它的表现是「首次发布，放行」，
    不是报错。一次静默通关。
    """
    b = (base or "").strip().lower()
    return fixture.decorate(b) if b in _EXTERNAL_PROVIDERS else b


def provider_name() -> str:
    """生成侧配的是哪个 provider（缺省 mock）。**只读环境变量，不构造实例。**

    为什么单独给一个函数：`get_provider("deepseek")` 在没有 key 时会抛
    `ProviderUnavailable`（那是故意的）。而门禁只是想知道「该按哪个名字找基线」，
    它不该因为「key 没传进容器」这件事被拦住 —— 那会把一个配置问题
    变成一次「门禁自己崩了」。同 `judge.provider_name()` 的形态。

    ── 回放时名字带 `:replay` ────────────────────────────────────────
    这个函数只服务于**报告口径**（`evaluate.publish` 落库、`eval_gate.baseline`
    找基线），所以在这里加后缀是安全的：落库和过滤会自动一致。
    构造 provider 的地方走 `get_provider()`，它直读环境变量，不受影响。

    带后缀的意义：回放报告和真实报告**永远不会互相成为基线**。
    这是前面几轮反复踩的同一个坑 —— 换了尺子却按旧口径比，把「换尺子」
    报成「涨了/跌了」。
    """
    return report_name(os.environ.get("CONTEXTA_LLM_PROVIDER") or "mock")


# 会打外网的 provider。只有它们经过夹具层，也只有它们的报告名字要带模式后缀。
# `mock` / `failing` 是本地确定性实现，包一层只会让读盘比直接算还慢。
_EXTERNAL_PROVIDERS = {"deepseek"}


def get_provider(name: str | None = None):
    """按名字取 provider，缺省 mock。

    认三个：`mock`（确定性抽取式）、`failing`（B7 断网注入点）、`deepseek`（真模型）。

    `deepseek` 的构造可能抛 `ProviderUnavailable`（没有 key）—— **这是有意的**：
    「配了真模型但 key 没传进容器」和「一切正常」不该走同一条路，
    前者必须响，否则表现是「怎么一直是模板回答」。坑 89/92 是同一个模子。
    """

    key = (name or os.environ.get("CONTEXTA_LLM_PROVIDER") or "mock").strip().lower()
    if key == "failing":
        return FailingProvider()
    if key == "deepseek":
        inst = DeepSeekProvider()
        # `live` 模式原样返回：生产路径的调用栈和没有夹具层时完全一样。
        return FixtureProvider(inst) if fixture.enabled() else inst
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

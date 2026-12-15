"""夹具层契约：回放缺了必须响、键跟着输入变、名字只在报告口径加后缀。

**零 API 调用**：全部用假 embedder / 假 provider，走临时目录。
这一组的意义是给 `serve/fixture.py` 的三条不变量上锁 —— 它们都是
「静默降级」的高危点，错了不会报错，只会悄悄花钱或者悄悄变绿：

  ① replay 缺夹具 → 必须抛 `FixtureMiss`，**不许退回真调用**
  ② record 已有夹具 → 必须复用，**不许覆盖**（覆盖会让指标重新开始抖）
  ③ 键覆盖全部输入 → 改一个字就是新键（陈旧检测靠它，不靠另记版本号）
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from _env import harden  # noqa: E402

harden()

from serve import fixture, llm  # noqa: E402
from serve.embedding import FixtureEmbedder  # noqa: E402

TAG = "m32"
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   [{detail}]" if detail and not ok else ""))


class _FakeExternalEmbedder:
    """会「打外网」的假编码器。`calls` 数一数真调了几次 —— 这是本组的核心观测点。"""

    name = "fake-ext"
    dim = 4
    EXTERNAL = True
    fixture_id = "fake-ext:v1"

    def __init__(self) -> None:
        self.calls = 0

    def encode(self, texts: list[str]) -> list[list[float]]:
        self.calls += 1
        return [[float(len(t)), float(i), 0.5, -0.5] for i, t in enumerate(texts)]

    def encode_one(self, text: str) -> list[float]:
        return self.encode([text])[0]


class _Env:
    """临时改环境变量，退出时原样恢复。"""

    def __init__(self, **kv: str) -> None:
        self._kv = kv
        self._old: dict[str, str | None] = {}

    def __enter__(self):
        for k, v in self._kv.items():
            self._old[k] = os.environ.get(k)
            os.environ[k] = v
        return self

    def __exit__(self, *exc):
        for k, old in self._old.items():
            if old is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = old
        return False


print(f"\n{TAG} 夹具层契约（零 API 调用）\n")

with tempfile.TemporaryDirectory() as tmp:
    # ── ① replay 缺夹具必须抛 ──────────────────────────────────────────
    print("① replay：缺夹具要响，不许静默真调")
    with _Env(CONTEXTA_LLM_MODE="replay", CONTEXTA_FIXTURE_DIR=tmp):
        inner = _FakeExternalEmbedder()
        e = FixtureEmbedder(inner)
        raised = None
        try:
            e.encode_one("从没录过的文本")
        except fixture.FixtureMiss as ex:
            raised = ex
        check("缺夹具抛 FixtureMiss", raised is not None)
        check("**没有**退回真调用（calls == 0）", inner.calls == 0, f"calls={inner.calls}")
        check("报错里带补救指令", raised is not None and "RECORD=1" in str(raised))
        check("报错里带输入开头（能认出是哪条）",
              raised is not None and "从没录过" in str(raised))

    # ── ② record 真调并落盘；再跑要复用 ────────────────────────────────
    print("\n② record：第一次真调，第二次复用")
    with _Env(CONTEXTA_LLM_MODE="record", CONTEXTA_FIXTURE_DIR=tmp):
        inner = _FakeExternalEmbedder()
        e = FixtureEmbedder(inner)
        v1 = e.encode_one("录制这段文本")
        check("首次真调了一次", inner.calls == 1, f"calls={inner.calls}")
        check("落盘了", fixture.stats().get("embed", 0) == 1, str(fixture.stats()))
        v2 = e.encode_one("录制这段文本")
        check("同进程第二次走 memo（不再调）", inner.calls == 1, f"calls={inner.calls}")
        check("memo 返回逐位相同", v1 == v2)

        # 新实例 = 模拟「下一次运行」，此时该读盘而不是再调
        inner2 = _FakeExternalEmbedder()
        e2 = FixtureEmbedder(inner2)
        v3 = e2.encode_one("录制这段文本")
        check("跨实例复用夹具（calls == 0）", inner2.calls == 0, f"calls={inner2.calls}")
        check("复用读回的向量和录制时一致", v1 == v3)

    # ── ③ 键覆盖全部输入 ───────────────────────────────────────────────
    print("\n③ 键：改一个字就是新键（陈旧检测靠它）")
    a = fixture.key_of("judge", "m", "判断材料能否回答")
    b = fixture.key_of("judge", "m", "判断材料能否回答。")
    check("改一个标点 → 键变", a != b)
    check("同输入 → 键稳定", a == fixture.key_of("judge", "m", "判断材料能否回答"))
    check("用途不同 → 键变（同一段文本做生成和判定不共用夹具）",
          a != fixture.key_of("generate", "m", "判断材料能否回答"))
    check("模型不同 → 键变", a != fixture.key_of("judge", "m2", "判断材料能否回答"))
    # 分隔符必须参与哈希，否则 ("ab","c") 和 ("a","bc") 撞车
    check("分隔符防撞车", fixture.key_of("x", "ab", "c") != fixture.key_of("x", "a", "bc"))

    # 改了 prompt 之后，replay 必须 miss 而不是命中旧夹具
    with _Env(CONTEXTA_LLM_MODE="replay", CONTEXTA_FIXTURE_DIR=tmp):
        e3 = FixtureEmbedder(_FakeExternalEmbedder())
        e3.encode_one("录制这段文本")  # 这条录过，能命中
        missed = False
        try:
            e3.encode_one("录制这段文本 ")  # 多一个空格
        except fixture.FixtureMiss:
            missed = True
        check("多一个空格 → replay miss（不是「差不多就复用」）", missed)

    # ── ④ 名字后缀只加在报告口径 ───────────────────────────────────────
    print("\n④ 名字：报告口径带后缀，索引批次号不带")
    with _Env(CONTEXTA_LLM_MODE="replay"):
        e4 = FixtureEmbedder(_FakeExternalEmbedder())
        check("embedder.name **不带**后缀（它参与批次号计算）",
              e4.name == "fake-ext", e4.name)
        check("报告口径带 :replay", fixture.decorate(e4.name) == "fake-ext:replay",
              fixture.decorate(e4.name))
        check("判定身份是 <provider>:<判据>:<模式>",
              fixture.decorate("deepseek:combo") == "deepseek:combo:replay")
        check("本地 mock 不加后缀（它不经过夹具层）",
              llm.report_name("mock") == "mock", llm.report_name("mock"))
        check("外部 provider 加后缀",
              llm.report_name("deepseek") == "deepseek:replay",
              llm.report_name("deepseek"))

    with _Env(CONTEXTA_LLM_MODE="live"):
        check("live 模式不加后缀（真实报告的名字和以前一致）",
              fixture.decorate("bge-m3-siliconflow") == "bge-m3-siliconflow")
        check("live 模式不启用夹具层", not fixture.enabled())

    # ── ⑤ 空证据转发给内层，不变成夹具崩溃 ─────────────────────────────
    print("\n⑤ 空证据：转发给内层抛 no_evidence，不变成 FixtureMiss")
    with _Env(CONTEXTA_LLM_MODE="replay", CONTEXTA_FIXTURE_DIR=tmp):
        p = llm.FixtureProvider(llm.MockProvider())
        # MockProvider.generate 在空证据时抛 ProviderUnavailable（走降级路径）
        err = None
        try:
            p.generate("问题", [])
        except llm.ProviderUnavailable as ex:
            err = ex
        except Exception as ex:  # noqa: BLE001
            err = ex
        check("空证据抛的是 ProviderUnavailable（降级路径），不是 FixtureMiss",
              isinstance(err, llm.ProviderUnavailable), type(err).__name__)

    # ── ⑥ 失败的调用不写盘 ─────────────────────────────────────────────
    print("\n⑥ 失败不冻进夹具（否则一次偶发失败变成永久失败）")
    with _Env(CONTEXTA_LLM_MODE="record", CONTEXTA_FIXTURE_DIR=tmp):
        before = fixture.stats().get("generate", 0)

        class _AlwaysFails:
            name = "boom"
            fixture_id = "boom:v1"

            def generate(self, q, ev):
                raise llm.ProviderUnavailable("boom")

        p2 = llm.FixtureProvider(_AlwaysFails())
        ev = [llm.Evidence(n=1, chunk_id="c1", object_uri="a.md", text="材料")]
        try:
            p2.generate("问题", ev)
        except llm.ProviderUnavailable:
            pass
        after = fixture.stats().get("generate", 0)
        check("抛错的调用没有落盘", after == before, f"{before} → {after}")

print()
ok = sum(1 for _, o, _ in results if o)
print(f"{ok}/{len(results)} 通过" + ("" if ok == len(results) else "  ← 有失败"))
sys.exit(0 if ok == len(results) else 1)

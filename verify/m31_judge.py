"""DoD：生成侧判定的机制（serve/judge.py）。

这个文件**一次 API 都不调**。它验的不是「判定准不准」（那个只能实测，
数据在 `serve/judge.py` 的 docstring 和 gate 的指标里），而是
**机制有没有被接对** —— 因为接错了不会报错：

  · 判定服务挂了却把查询全拒了 → 主链路停摆，而日志上每行都写着 refused=True，看着像「效果好」
  · 没判定能力的 provider 被记成「判过了」→ 一个月后没人说得清判定到底有没有在工作
  · 预算超了还在调 → 账单上出现，日志上不出现
  · 判定跑到引用校验之前 → 对着指不回原文的文本判「够不够」，结论无法复核
  · 判定说 false 却把 citations 一起返回 → 「我没有答案，这是证据」，自相矛盾

八组：

  ① 默认关：不配 provider 就**一点行为都不变**（judge 为空、不拒答）
  ② 灰区判据：只在 `vector_top1 < ceiling` 时判，边界值逐个钉
  ③ 没判定能力 ≠ 判过了：mock provider 必须记 `skipped="unsupported"`，`judge` 留空
  ④ 预算：超上限后停止判定并**放行**（不是拒答）
  ⑤ 判定 false → 拒答 `judge_unanswerable`，且**不带 citations**
  ⑥ 判定抛异常 → 放行（fail-open）。这条和 citations 的 fail-closed 故意相反
  ⑦ 判定 true → 正常作答，`judge` 留名、`judge_answerable=True`
  ⑧ 报告表有 `judge_name` 列（迁移 0018 真的跑过了）

退出码：0 全过 / 4 有失败
"""

from __future__ import annotations

import os
import sys
import traceback
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

# 默认不碰外网：生成 mock、判定关掉、embedding 走夹具。
# 这一组八项验的是「判定的结论怎么影响链路」（拒答 / 放行 / 预算 / fail-open），
# 判定器本身已经被换成 `_Patch` 里的假 provider —— 真模型只会让断言依赖
# 「模型今天怎么判」。但 `rag.answer()` 的**检索**那一段还是要编码问题文本，
# 不 harden 的话每次回归都真调一次 bge-m3，而它跟本组要验的东西无关。
# 想验真模型路径：`CONTEXTA_VERIFY_REAL_LLM=1 make verify-judge`。
from _env import harden  # noqa: E402

harden()

from serve import judge as jg  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import llm  # noqa: E402
from serve import rag  # noqa: E402
from serve.embedding import HashEmbedder, get_embedder  # noqa: E402

results: list[tuple[str, bool, str]] = []

# 一条能稳定过检索 + 引用校验的问句（m15/m16 一直在用它）。
# 用词法 ident 档能命中的问句：mock-hash-v1 下「重启网关…」会被 hybrid 0.58 门槛 gate 成 no_hits；
# 真嵌入环境下该问句同样命中（含精确错误码），不影响判定机制断言。
QUESTION = "E-1042 是什么错误"


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"   [{detail}]" if detail and not ok else ""))
    return bool(ok)


class FakeProvider:
    """既能生成又能判定的假 provider。

    用它而不是真模型，是为了让这组断言**确定性**且**免费**：
    真模型判两次可能不同，而这里要验的是「判定的结论怎么影响链路」，
    不是「模型判得对不对」。两件事混在一起时，红了分不清是哪一层。
    """

    name = "fake"

    def __init__(self, answerable: bool = True, explode: bool = False):
        self.answerable = answerable
        self.explode = explode
        self.judge_calls = 0

    def generate(self, question, evidence):
        if not evidence:
            raise llm.ProviderUnavailable("no_evidence")
        return "按材料，先摘流量再重启进程 [1]。"

    def judge(self, question, evidence):
        self.judge_calls += 1
        if self.explode:
            raise llm.ProviderUnavailable("judge_down")
        return self.answerable, "假判定的理由"


class _Patch:
    """临时改环境变量 + 替换 get_provider，退出时还原。"""

    def __init__(self, provider: FakeProvider | None = None, **env):
        self.provider = provider
        self.env = env
        self.saved_env: dict[str, str | None] = {}
        self.saved_get = None

    def __enter__(self):
        for k, v in self.env.items():
            self.saved_env[k] = os.environ.get(k)
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        if self.provider is not None:
            self.saved_get = llm.get_provider

            def fake_get(name=None):
                key = (name or os.environ.get("CONTEXTA_LLM_PROVIDER") or "mock").lower()
                if key == "fake":
                    return self.provider
                return self.saved_get(name)

            llm.get_provider = fake_get  # type: ignore[assignment]
        return self

    def __exit__(self, *exc):
        for k, v in self.saved_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        if self.saved_get is not None:
            llm.get_provider = self.saved_get  # type: ignore[assignment]
        return False


# ────────────────────────────────────────────────────────────── 八组


def group_default_off() -> None:
    print("\n① 默认关：不配 provider 就一点行为都不变")
    with _Patch(CONTEXTA_JUDGE_PROVIDER=None, CONTEXTA_LLM_PROVIDER=None):
        check("provider_name() 为空", jg.provider_name() == "", repr(jg.provider_name()))
        v = jg.judge_answerable(QUESTION, [llm.Evidence(1, "c", "u", "t")], 0.10)
        check("直接调用 → skipped='off'", v.skipped == "off", str(v.skipped))
        check("关着时**放行**（answerable=True）", v.answerable is True)
        check("ran 为 False（没判过）", v.ran is False)

        r = rag.answer(QUESTION, top_k=5)
        check("链路照常作答", r.refused is False, r.refusal_reason or "")
        check("judge 字段为空（没判定过）", r.judge == "", repr(r.judge))
        check("judge_answerable 为 None（不是 False）", r.judge_answerable is None,
              repr(r.judge_answerable))


def group_gray_zone() -> None:
    print("\n② 灰区判据：只在 vector_top1 < ceiling 时判")
    saved = os.environ.get("CONTEXTA_JUDGE_CEILING")
    try:
        os.environ.pop("CONTEXTA_JUDGE_CEILING", None)
        check(f"默认 ceiling = {jg.DEFAULT_CEILING}", jg.ceiling() == jg.DEFAULT_CEILING,
              str(jg.ceiling()))
        cut = jg.ceiling()
        cases = [
            (cut - 0.10, True, "灰区内"),
            (cut - 0.001, True, "刚进灰区"),
            (cut, False, "正好等于 ceiling → 不判"),
            (cut + 0.05, False, "高于 ceiling → 不判"),
            (None, True, "没有向量分（词法单路）→ 判"),
        ]
        for val, want, why in cases:
            got = jg.in_gray_zone(val)
            check(f"  top1={val if val is None else round(val, 4)} → {want}（{why}）",
                  got == want, f"得到 {got}")

        # ceiling 可配，且配错了要退回默认而不是抛（它跑在请求路径上）。
        os.environ["CONTEXTA_JUDGE_CEILING"] = "1.0"
        check("ceiling=1.0 时高分也判（全量判的开关）", jg.in_gray_zone(0.99) is True)
        os.environ["CONTEXTA_JUDGE_CEILING"] = "不是数字"
        check("ceiling 写错 → 退回默认值，不抛", jg.ceiling() == jg.DEFAULT_CEILING)
    finally:
        if saved is None:
            os.environ.pop("CONTEXTA_JUDGE_CEILING", None)
        else:
            os.environ["CONTEXTA_JUDGE_CEILING"] = saved

    # 真实链路上的同一条判据：`QUESTION` 的向量 top1 约 0.80，在默认灰区之外，
    # 所以**一次调用都不该花**。这条钉的是成本，不是正确性 ——
    # 灰区写错的后果不会报错，只会让每条查询都多一次 0.8 秒、一分钱的调用。
    jg.reset_budget()
    p = FakeProvider(answerable=False)
    mock_emb = isinstance(get_embedder(), HashEmbedder)
    # mock-hash-v1 的向量分最高约 0.4，永远低于真嵌入的默认 ceiling 0.75；
    # 用 0.05 做等价反事实（top1 仍高于 ceiling、不进灰区），真嵌入保持默认。
    ceiling = "0.05" if mock_emb else None
    with _Patch(provider=p, CONTEXTA_JUDGE_PROVIDER="fake",
                CONTEXTA_JUDGE_CEILING=ceiling, CONTEXTA_LLM_PROVIDER="fake"):
        r = rag.answer(QUESTION, top_k=5)
        calls = p.judge_calls
    check("灰区之外的查询不花调用（judge_calls=0）", calls == 0, f"{calls} 次")
    check("它照常作答，判定没参与", r.refused is False, str(r.refusal_reason))
    check("响应里 judge 为空（没判就不留名）", r.judge == "", repr(r.judge))


def group_unsupported_is_not_judged() -> None:
    print("\n③ 没判定能力 ≠ 判过了")
    with _Patch(CONTEXTA_JUDGE_PROVIDER="mock"):
        v = jg.judge_answerable(QUESTION, [llm.Evidence(1, "c", "u", "t")], 0.10)
        check("mock 没有 judge 方法 → skipped='unsupported'",
              v.skipped == "unsupported", str(v.skipped))
        check("它**放行**（不是拒答）", v.answerable is True)
        check("ran 为 False", v.ran is False)

        r = rag.answer(QUESTION, top_k=5)
        # 这一条是本次最值钱的一条：把「没判」记成「判过且可答」，
        # 一个月后没人分得清判定到底有没有在工作。
        check("响应里 judge 留空 —— 没判就不留名", r.judge == "", repr(r.judge))
        check("judge_answerable 为 None，不是 True", r.judge_answerable is None,
              repr(r.judge_answerable))


def group_budget() -> None:
    print("\n④ 预算：超上限后停止判定并放行")
    jg.reset_budget()
    p = FakeProvider(answerable=False)
    with _Patch(provider=p, CONTEXTA_JUDGE_PROVIDER="fake",
                CONTEXTA_JUDGE_MAX_CALLS="1", CONTEXTA_LLM_PROVIDER="fake"):
        jg.reset_budget()
        v1 = jg.judge_answerable(QUESTION, [llm.Evidence(1, "c", "u", "t")], 0.10)
        check("第 1 次真判（answerable=False）", v1.ran and v1.answerable is False, str(v1))
        v2 = jg.judge_answerable(QUESTION, [llm.Evidence(1, "c", "u", "t")], 0.10)
        check("第 2 次超预算 → skipped='budget'", v2.skipped == "budget", str(v2.skipped))
        check("超预算时**放行**（不是拒答）", v2.answerable is True)
        check("超预算时真的没再调 provider", p.judge_calls == 1, f"{p.judge_calls} 次")
    jg.reset_budget()


def group_judge_false_refuses() -> None:
    print("\n⑤ 判定 false → 拒答，且不带 citations")
    jg.reset_budget()
    p = FakeProvider(answerable=False)
    # 用 ceiling=1.0 强制进判定：`QUESTION` 的向量 top1 约 0.80，
    # 默认灰区（<0.75）会把它跳掉 —— 那是 ② 在验的行为，这里要验的是
    # 「判出 false 之后链路怎么走」，两件事不该互相干扰。
    with _Patch(provider=p, CONTEXTA_JUDGE_PROVIDER="fake",
                CONTEXTA_JUDGE_CEILING="1.0", CONTEXTA_LLM_PROVIDER="fake"):
        r = rag.answer(QUESTION, top_k=5)
    check("拒答了", r.refused is True)
    check("理由是 judge_unanswerable", r.refusal_reason == "judge_unanswerable",
          str(r.refusal_reason))
    # 这一条防止一种很自然的写法错误：拒答了却把证据一起返回。
    check("拒答时 citations 为空", len(r.citations) == 0, f"{len(r.citations)} 条")
    check("evidence_ids 为空", r.evidence_ids == [], str(r.evidence_ids))
    check("judge 留了名（确实判过）", r.judge == "fake", repr(r.judge))
    check("judge_answerable 为 False", r.judge_answerable is False, repr(r.judge_answerable))
    check("judge_reason 带回来了", bool(r.judge_reason), repr(r.judge_reason))
    check("答句是给用户看的理由，不是空串", bool(r.answer.strip()), repr(r.answer))


def group_judge_failure_fails_open() -> None:
    print("\n⑥ 判定抛异常 → 放行（fail-open）")
    jg.reset_budget()
    p = FakeProvider(explode=True)
    with _Patch(provider=p, CONTEXTA_JUDGE_PROVIDER="fake",
                CONTEXTA_JUDGE_CEILING="1.0", CONTEXTA_LLM_PROVIDER="fake"):
        try:
            r = rag.answer(QUESTION, top_k=5)
            raised = None
        except Exception as e:  # noqa: BLE001
            r, raised = None, e
        check("判定挂了不抛异常（否则问答接口 500）", raised is None, repr(raised))
        if r is not None:
            check("照常作答", r.refused is False, str(r.refusal_reason))
            check("citations 还在", len(r.citations) > 0, f"{len(r.citations)} 条")
            check("judge 留空（这次没判成）", r.judge == "", repr(r.judge))
        # 和 ③ 的区别：③ 是「这个 provider 不会判」，这里是「判了但失败了」。
        # 两者都放行，但原因不同 —— 日志里必须能分开，否则排障时不知道是配置还是故障。
        v = jg.judge_answerable(QUESTION, [llm.Evidence(1, "c", "u", "t")], 0.10)
        check("失败原因记成 unavailable:*，不是 unsupported",
              (v.skipped or "").startswith("unavailable:"), str(v.skipped))


def group_judge_true_answers() -> None:
    print("\n⑦ 判定 true → 正常作答")
    jg.reset_budget()
    p = FakeProvider(answerable=True)
    with _Patch(provider=p, CONTEXTA_JUDGE_PROVIDER="fake",
                CONTEXTA_JUDGE_CEILING="1.0", CONTEXTA_LLM_PROVIDER="fake"):
        r = rag.answer(QUESTION, top_k=5)
        calls = p.judge_calls
    check("作答了", r.refused is False, str(r.refusal_reason))
    check("citations 非空", len(r.citations) > 0, f"{len(r.citations)} 条")
    check("judge 留名", r.judge == "fake", repr(r.judge))
    check("judge_answerable 为 True", r.judge_answerable is True, repr(r.judge_answerable))
    check("provider 是 fake（生成也走了同一个）", r.provider == "fake", repr(r.provider))
    check("确实调了 1 次判定", calls == 1, f"{calls} 次")


def group_schema() -> None:
    print("\n⑧ 报告表有 judge_name 列（迁移 0018 跑过了）")
    with lx.pg_conn() as conn:
        rows = conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'ops' AND table_name = 'eval_report'"
        ).fetchall()
    cols = {r[0] for r in rows}
    check("ops.eval_report 有 judge_name", "judge_name" in cols, str(sorted(cols)))
    check("embedding_model 也还在（0017 没被覆盖）", "embedding_model" in cols)


def main() -> int:
    print("DoD m31：生成侧判定的机制")
    try:
        group_default_off()
        group_gray_zone()
        group_unsupported_is_not_judged()
        group_budget()
        group_judge_false_refuses()
        group_judge_failure_fails_open()
        group_judge_true_answers()
        group_schema()
    except Exception:
        traceback.print_exc()
        check("执行期间没有异常", False, "见上面的 traceback")
    finally:
        jg.reset_budget()

    failed = [r for r in results if not r[1]]
    print(f"\n{len(results) - len(failed)}/{len(results)} 通过")
    if failed:
        print("未通过：")
        for label, _ok, detail in failed:
            print(f"  · {label}   [{detail}]")
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

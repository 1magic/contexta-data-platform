"""DoD：上线清单的两层分离 —— 判定层必须是**纯函数**。

## 为什么要有这一项

待办 28 的原文：

    清单的每一项都连真库/真文件，所以它很难被「造输入」的 DoD 验 ——
    现在只能靠人跑一遍看输出合不合理。要真验，得把 `check_*` 拆成
    「取数」和「判定」两层，判定层可以纯函数化（像 `eval_gate.compare()` 那样）。

「人跑一遍看输出合不合理」不是判据，是**审阅**。审阅的问题是它一次只看得到一个
世界：库里此刻恰好长什么样。而清单要回答的是「换个状态它还判得对吗」——
那些状态大多数不会自己出现（索引落后于数据、指针悬空、权限给多了），
等它们真出现时，你希望这份清单早就被验过，而不是那时才第一次运行。

## 它验什么

① **结构**：五项都是「一对 collect/judge」，且登记在 `CHECKS` 里
② **纯函数**：把 `lx.pg_conn` / `psycopg.connect` / `rb.state` / `rb.targets`
   全打成「一调就抛」，再跑一遍判定层 —— 全过。有任何一个 judge 偷偷读了库，
   它当场炸。这一条是整项的核心：**「纯函数」不是写注释声明出来的，是打成炸不响才成立的。**
③ **每个分支**：五个 check 的 ok / warn / blocked 各自**构造**出来，逐一断言
④ **判据不随结论变**：同一个 check 在所有分支给出的 `criterion` 必须相同
⑤ **取数失败 ≠ 通过**：取数抛异常时必须兜成 blocked，不能是 warn
   （warn 是「判断不了」，这里的问题是「没跑起来」，处置完全不同）

## 它不验什么

不验「清单此刻的输出对不对」—— 那取决于库里的状态，而状态是会变的
（也正因为会变，才不能拿它当判据）。最后有一项冒烟，只断言「跑得完、项数对、
三态合法」，不断言具体结论。

## 退出码
  0  全过
  3  环境没起来
  4  有条目没通过
"""

from __future__ import annotations

import sys
from pathlib import Path
from unittest import mock

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import checklist as cl  # noqa: E402
from serve import rollback as rb  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, bool(ok), detail))
    mark = "PASS" if ok else "FAIL"
    print(f"  {mark}  {label}")
    if detail:
        print(f"        {detail}")
    return bool(ok)


# ------------------------------------------------------------------ 构造素材
#
# 每一份 facts 的形状必须和对应的 `collect_*()` 返回值**一模一样** ——
# 不然判定层测的和线上跑的不是同一种输入。`②` 里那条结构断言就在守这件事。

NOW = "7d12432e92" + "0" * 52
OLD = "be7abeb94a" + "0" * 52


def facts_reconcile(*, batch=True, declared=349, actual=349,
                    pinned=NOW, now=NOW, now_error=None) -> dict:
    return {
        "batch": {"release_id": "irx_probe", "pinned": pinned,
                  "declared": declared, "built_at": "2026-12-08T00:00:00"} if batch else None,
        "actual": actual if batch else None,
        "now": now,
        "now_error": now_error,
    }


def facts_eval(*, report=True, gate="pass", gate_error=None) -> dict:
    return {
        "report": {"eval_report_id": "eval_probe", "golden_set_size": 41,
                   "passed": True, "created_at": "2026-12-07T00:00:00"} if report else None,
        "gate": ({"verdict": gate, "reason": "probe"} if gate else None),
        "gate_error": gate_error,
    }


def facts_rollback(*, verdict=None, targets=(), data_lag=False) -> dict:
    # `rb.OK` 是 `"consistent"`，`cl.OK` 是 `"ok"` —— 同名不同义，两个模块各有一套三态。
    # 这里必须用 `rb.OK`（发布态），期望结论用 `cl.OK`（清单三态）。
    state = {"verdict": verdict or rb.OK, "pinned": "irx_probe",
             "detail": "构造", "parts": [], "data_lag": data_lag}
    return {"env": "prod", "state": state, "targets": list(targets)}


USABLE_TARGET = {"release_id": "rel_probe", "index_release": "irx_prev",
                 "blocked_by": None, "is_ready": False, "rows": 349}


def facts_perm(*, leaked=()) -> dict:
    return {"results": {t: (t not in leaked, f"{t}: 构造")
                        for t in cl.FORBIDDEN_FOR_MODEL}}


def facts_cost(*, requests=0, prompt=0, completion=0) -> dict:
    return {"requests": requests, "prompt_tokens": prompt, "completion_tokens": completion}


# ------------------------------------------------------------------ 判定层的全部用例
#
# 一张表：`(check key, judge, facts, 期望 verdict, 期望结论里必须出现的关键词)`
# 表驱动的好处是「漏了哪个分支」一眼看得出来 —— 而分支型判据最常犯的错就是漏分支。

CASES: list[tuple] = [
    # ---- ① 数据对账
    ("reconcile", cl.judge_reconcile, facts_reconcile(batch=False, actual=None),
     cl.BLOCKED, "没有 ready 批次"),
    ("reconcile", cl.judge_reconcile, facts_reconcile(declared=349, actual=348),
     cl.BLOCKED, "索引表被改过"),
    ("reconcile", cl.judge_reconcile, facts_reconcile(now_error="TimeoutError: 构造"),
     cl.WARN, "读不到 Nessie"),
    ("reconcile", cl.judge_reconcile, facts_reconcile(pinned=OLD, now=NOW),
     cl.BLOCKED, "索引落后于数据"),
    ("reconcile", cl.judge_reconcile, facts_reconcile(),
     cl.OK, ""),
    # ---- ② 评测证据
    ("eval", cl.judge_eval, facts_eval(report=False, gate=None),
     cl.BLOCKED, "一份报告都没有"),
    ("eval", cl.judge_eval, facts_eval(gate=None, gate_error="GateConfigError: 构造"),
     cl.WARN, "回归门算不出结论"),
    ("eval", cl.judge_eval, facts_eval(gate="fail"),
     cl.BLOCKED, "门禁=fail"),
    ("eval", cl.judge_eval, facts_eval(gate="insufficient_evidence"),
     cl.WARN, "门禁=insufficient_evidence"),
    ("eval", cl.judge_eval, facts_eval(gate="pass"),
     cl.OK, ""),
    # ---- ③ 回滚可用
    ("rollback", cl.judge_rollback, facts_rollback(verdict=rb.NO_POINTER),
     cl.WARN, "还没有发布过"),
    ("rollback", cl.judge_rollback, facts_rollback(verdict=rb.DANGLING),
     cl.BLOCKED, "指针悬空"),
    ("rollback", cl.judge_rollback, facts_rollback(verdict=rb.NO_INDEX),
     cl.BLOCKED, "没有 ready 索引批次"),
    ("rollback", cl.judge_rollback, facts_rollback(verdict=rb.DRIFTED),
     cl.BLOCKED, "回滚只改了一半"),
    ("rollback", cl.judge_rollback, facts_rollback(verdict="some_new_state_v2"),
     cl.WARN, "发布态读不懂"),
    ("rollback", cl.judge_rollback, {"env": "prod", "state": {}, "targets": []},
     cl.WARN, "发布态读不懂"),
    ("rollback", cl.judge_rollback, facts_rollback(targets=()),
     cl.WARN, "没有一个能回去的版本"),
    ("rollback", cl.judge_rollback, facts_rollback(targets=[USABLE_TARGET]),
     cl.OK, "可回目标 1 个"),
    ("rollback", cl.judge_rollback, facts_rollback(targets=[USABLE_TARGET], data_lag=True),
     cl.OK, "数据侧还在"),
    # ---- ④ 权限最小化
    ("perm", cl.judge_permissions, facts_perm(leaked=("ops.chat_log",)),
     cl.BLOCKED, "权限给多了"),
    ("perm", cl.judge_permissions, facts_perm(),
     cl.OK, ""),
    # ---- ⑤ 成本上限
    ("cost", cl.judge_cost, facts_cost(),
     cl.WARN, "还没有请求"),
    ("cost", cl.judge_cost, facts_cost(requests=5),
     cl.WARN, "算不出来"),
    ("cost", cl.judge_cost, facts_cost(requests=5, prompt=120, completion=40),
     cl.OK, ""),
]


def main() -> int:
    print("=" * 78)
    print("DoD · 上线清单：取数与判定分离（待办 28）")
    print("=" * 78)

    # ---------- ① 结构 ----------
    print("\n① 结构：五项都是一对 collect / judge，且登记在 CHECKS 里")
    keys_table = {k for k, _, _ in cl.CHECKS}
    check("CHECKS 里正好五项", len(cl.CHECKS) == 5, str(sorted(keys_table)))
    for name in ("CRITERIA", "TITLES", "EVIDENCE"):
        table = getattr(cl, name)
        check(f"{name} 的键和 CHECKS 一一对应",
              set(table) == keys_table,
              f"多出来的 {set(table) - keys_table} / 缺的 {keys_table - set(table)}")
    for key, collect, judge in cl.CHECKS:
        check(f"[{key}] collect={collect.__name__} / judge={judge.__name__} 成对且可调用",
              callable(collect) and callable(judge)
              and collect.__name__.startswith("collect_")
              and judge.__name__.startswith("judge_")
              and key in collect.__name__ and key in judge.__name__,
              f"{collect.__name__} / {judge.__name__}")
    names = [fn.__name__ for _, c, j in cl.CHECKS for fn in (c, j)]
    check("十个函数名互不相同（没有两个 check 共用同一个 judge —— 那样漏一项看不出来）",
          len(names) == len(set(names)) == 10, str(sorted(names)))
    check("五个 judge 都拿且只拿一个位置参数（facts）",
          all(
              list(__import__("inspect").signature(j).parameters) == ["f"]
              for _, _, j in cl.CHECKS
          ),
          str({j.__name__: list(__import__("inspect").signature(j).parameters)
               for _, _, j in cl.CHECKS}))

    # ---------- ② 纯函数：把库打成炸不响 ----------
    #
    # 这一条是整个 DoD 的核心。**「纯函数」不是注释里声明出来的** ——
    # 只要有一个 judge 顺手调了 lx.pg_conn（哪怕只是想补一个字段），
    # 它就会在「库不可用」的时刻变成清单整张空白，而那是它最该工作的时刻。
    print("\n② 纯函数：把 PG / Nessie / rollback 全打成一调就抛，判定层必须照常工作")

    def boom(*_a, **_k):
        raise AssertionError("判定层不该连任何东西")

    with mock.patch.object(cl.lx, "pg_conn", boom), \
         mock.patch.object(cl.psycopg, "connect", boom), \
         mock.patch.object(cl.rb, "state", boom), \
         mock.patch.object(cl.rb, "targets", boom), \
         mock.patch.object(cl.eg, "gate", boom), \
         mock.patch.object(cl.lx, "data_release", boom):
        failed = []
        for key, judge, facts, want, _ in CASES:
            try:
                got = judge(facts)
            except Exception as e:  # noqa: BLE001
                failed.append(f"{key}: {type(e).__name__}: {e}")
                continue
            if not isinstance(got, cl.Item):
                failed.append(f"{key}: 返回的不是 Item 而是 {type(got).__name__}")
        check(f"{len(CASES)} 个用例在「什么都连不上」的环境里全部判完（没有一个去连库）",
              not failed, "；".join(failed[:3]))

    # ---------- ③ 每个分支逐一构造 ----------
    print("\n③ 分支：ok / warn / blocked 各自构造出来，逐一断言（不依赖库里的现状）")
    for key, judge, facts, want, must in CASES:
        item = judge(facts)
        tail = f"→ {item.verdict}" + (f"：{item.note[:70]}" if item.note else "")
        if item.verdict != want:
            check(f"[{key}] 期望 {want}", False, tail)
            continue
        if must and must not in item.note:
            check(f"[{key}] 期望结论里点名「{must}」", False, tail)
            continue
        check(f"[{key}] {want}", True, item.note[:70] or "（无结论文字）")

    # ---------- ④ 判据不随结论变 ----------
    #
    # 原来同一个 check 在 ok 分支和 blocked 分支写的是两句略有差别的话，
    # 读者没法拿两行对照 —— 因为摆在他面前的两行说的不是同一件事。
    print("\n④ 判据不随结论变：同一个 check 的所有分支共用一句「在比什么」")
    by_key: dict[str, set[str]] = {}
    for key, judge, facts, _, _ in CASES:
        by_key.setdefault(key, set()).add(judge(facts).criterion)
    for key in sorted(by_key):
        check(f"[{key}] 所有分支的 criterion 是同一句，且等于 CRITERIA[{key}]",
              by_key[key] == {cl.CRITERIA[key]},
              f"{len(by_key[key])} 种写法：{by_key[key]}")

    # ---------- ⑤ 取数失败 ≠ 通过 ----------
    print("\n⑤ 取数失败：兜成 blocked，不是 warn，也不是 ok")

    def boom_collect():
        raise RuntimeError("构造：Trino 连不上")

    item = cl.run_one(boom_collect, cl.judge_cost)
    check("取数抛异常 → blocked", item.verdict == cl.BLOCKED, item.verdict)
    check("结论里点名了异常类型和消息（不是一句「失败了」）",
          "RuntimeError" in item.note and "Trino" in item.note, item.note[:70])
    check("**不是 warn** —— warn 是「判断不了」，这里是「没跑起来」，处置完全不同",
          item.verdict != cl.WARN, item.verdict)
    check("key / title 仍然能对上，清单不会出现一行「check_xxx」",
          item.key == "cost" and item.title == cl.TITLES["cost"],
          f"{item.key} / {item.title}")

    # ---------- ⑥ 同一个 facts 判两次结果一样 ----------
    print("\n⑥ 幂等：同一份 facts 判两次，结论与文字完全相同（判定层没有隐藏状态）")
    diffs = []
    for key, judge, facts, _, _ in CASES:
        a, b = judge(facts), judge(facts)
        if (a.verdict, a.note, a.criterion, a.evidence) != (b.verdict, b.note, b.criterion, b.evidence):
            diffs.append(key)
    check(f"{len(CASES)} 个用例判两次结果一致", not diffs, str(diffs[:3]))

    # ---------- ⑦ 冒烟：真跑一遍 ----------
    #
    # 只断言「跑得完、项数对、三态合法」。**不断言具体结论** ——
    # 那取决于库里此刻的状态，而拿状态当判据正是这一项要治的病。
    print("\n⑦ 冒烟：真跑一遍 run_all()，只验「跑得完」")
    try:
        items = cl.run_all()
        check("run_all() 返回五项", len(items) == 5, str([i.key for i in items]))
        bad = [i.key for i in items
               if i.verdict not in (cl.OK, cl.WARN, cl.BLOCKED)
               or not i.criterion or not i.evidence]
        check("每项都有合法结论 + 判据 + 证据（没有空白的行）", not bad, str(bad))
        check("每项的 key 都在 CHECKS 登记过（没有「检查自身抛异常」那种行）",
              {i.key for i in items} == keys_table, str(sorted({i.key for i in items})))
        print("        " + " / ".join(f"{i.title}={i.verdict}" for i in items))
    except Exception as e:  # noqa: BLE001
        check("run_all() 能跑完", False, f"{type(e).__name__}: {e}")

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


if __name__ == "__main__":
    raise SystemExit(main())

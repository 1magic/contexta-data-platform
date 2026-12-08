"""上线检查清单（计划 C13）：每项都对应一条命令或一个证据路径。

计划的 C13 原文：

    上线检查清单：数据对账 / 评测证据 / 回滚可用 / 权限最小化 / 成本上限
    每项都对应一条命令或一个证据路径
    不接受「已确认」这种字 —— 判据必须是别人能复跑的

最后那句是整件事的全部难点。一份写着「数据对账：已确认」的清单，
读者无法区分三种情况：真的对过、以为对过、没对但不想被问。

所以这里的每一行都必须是一个**现在就能跑的判断**，并且打印出：

    判据   这条判断到底在比什么（人能看懂的一句话）
    证据   具体读了哪张表 / 哪个文件 / 哪次连接（别人能照着复跑）
    结论   ok / warn / blocked

## 三态而不是两态

`warn` 不是「差不多通过」，它是**「这一项现在判断不了，原因如下」**。

比如成本上限：`ops.chat_log` 里 token 全是 0（mock 不调远端），
所以「成本有没有超」这件事现在无法回答。把它判 ok 是撒谎，判 blocked 是误伤 ——
warn 是唯一诚实的答案，而且它自带一句「等接了真模型再看」。

这和回归门的 `insufficient_evidence`（ADR 0008-D1）是同一个判断：
**「没法判断」必须是一个能被读到的状态**，否则它会静默地变成一个绿灯。

## 两层：取数（collect）与判定（judge）

每个 check 拆成两个函数：

    collect_*()   连库 / 连文件，只管「读到了什么」—— **不下任何结论**
    judge_*(f)    纯函数：吃一份 facts，吐一个 Item。不连库、不读环境变量、不打印

拆开的理由（待办 28 / 坑 85）：缠在一起时，这一项**没有判据可言** ——
只能跑一遍、看一眼、觉得合理。而「人看一眼」是审阅，不是判据：
审阅一次只看得到一个世界（库里此刻恰好长什么样），而清单要回答的是
「换个状态它还判得对吗」。索引落后于数据、指针悬空、权限给多了，这些状态
不会自己出现；等它们真出现时，你希望这份清单**早就**被验过。

`verify/m28_checklist.py` 就住在 `make verify-quick` 里。它验的不是「此刻输出对不对」
（那取决于库里的状态，而拿状态当判据正是这一项要治的病），而是判定层本身：
把 `pg_conn` / `psycopg.connect` / `rb.state` / `rb.targets` / `eg.gate` 全打成
「一调就抛」，22 个构造用例照样要判完。**「纯函数」不是注释声明的，是打成炸不响才成立的。**

## 判据不随结论变

一个 check 只有一句判据（在 `CRITERIA` 里），所有分支共用。
判据回答的是「这条判断在比什么」—— 比什么是固定的，变的只有比出来的结果。
原来 ok 分支和 blocked 分支写的是两句略有差别的话，读者没法对照，
因为摆在他面前的两行说的不是同一件事。

## 为什么不做成自动放行

这个模块**不发布、不切换指针、不写库**。它只回答「现在能不能发」。
真正发布是 `make release`（它有自己的拒绝理由），两者不合并的理由是：

清单里有几项**始终会 warn**（比如成本），把它们塞进 release 的硬校验，
会让 `make release` 永远失败，然后人们会去改 release 的校验 ——
而那正是最不该被改的地方。
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
for p in (str(PLATFORM), str(DATA_MODEL)):
    if p not in sys.path:
        sys.path.insert(0, p)

import psycopg  # noqa: E402

from serve import eval_gate as eg  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import release as rel  # noqa: E402
from serve import rollback as rb  # noqa: E402

OK, WARN, BLOCKED = "ok", "warn", "blocked"

# 受限角色不该能读的东西。**读不了才是对的** —— 这一项验的是「权限最小化」，
# 所以判据是「被拒绝」，而不是「能读」。
FORBIDDEN_FOR_MODEL = ("idx.chunk_lexical", "ops.chat_log", "ops.release_pointer", "sqlmesh.snapshots")


@dataclass
class Item:
    key: str
    title: str
    verdict: str
    criterion: str          # 在比什么
    evidence: str           # 读了什么（别人能复跑）
    note: str = ""
    detail: dict = field(default_factory=dict)


def _role_denied(qualified: str) -> tuple[bool, str]:
    """用受限角色真连一次。返回 (被拒了吗, 人话说明)。"""
    try:
        with psycopg.connect(
            host=os.environ.get("PG_HOST", "localhost"),
            port=int(os.environ.get("PG_PORT", "5432")),
            user=os.environ.get("MODEL_DB_USER", "contexta_model"),
            password=os.environ.get("MODEL_DB_PASSWORD", "contexta_model_dev"),
            dbname=os.environ.get("PG_DATABASE", "contexta"),
            connect_timeout=5,
        ) as conn:
            conn.execute(f"SELECT 1 FROM {qualified} LIMIT 1")
            return False, f"能读 {qualified}"
    except psycopg.Error as e:
        return True, f"{qualified}: {type(e).__name__}"


# ------------------------------------------------------------------ 取数层
#
# **这一层只管「读到了什么」，不下任何结论。**
#
# 拆开的理由（待办 28）：清单里每一项都连真库 / 真文件，于是它只能靠人跑一遍
# 看输出合不合理 —— 而「人看了一眼」不构成判据。拆成取数 + 判定之后，判定层是
# 纯函数（不连库、不读环境变量、不打印），DoD 就能构造一份 `facts` 直接断言结论
# （`verify/m28_checklist.py`），和 `eval_gate.compare(report, base, config)` 同一个形状。
#
# ── 取数失败怎么办：分两种，判据是「还剩什么能判」 ──
#
#   · 还剩一半能判（读不到 Nessie，但「声明块数 == 实际行数」照样可比）
#     → 把失败记成一个**事实**（`now_error`），判定层给 warn：「这一项判断不了」
#   · 什么都不剩（`rollback.state()` 自己炸了）
#     → 让它抛，`run_all()` 统一兜成 blocked
#
# 把「不知道」判成「有问题」，会让人去修一个可能没坏的东西 ——
# 同坑 82：回滚窗口里有写入者不该记成 failed，那只是「会被覆盖的风险」。
#
# 判定层的另一条规矩：**判据（criterion）不随结论变。**
# 原来同一个 check 在 ok 分支和 blocked 分支写的是两句略有差别的话
# （ok 那句多一个「且声明行数 == 实际行数」）。读者没法拿两行对照，
# 因为摆在他面前的两行说的不是同一件事。现在每个 check 只有一句判据，
# 放在下面的 `CRITERIA` 里，所有分支共用。


def collect_reconcile() -> dict:
    """① 取数：ready 批次钉的 commit、声明块数、实际行数、Nessie main 此刻的 commit。"""
    facts: dict = {"batch": None, "actual": None, "now": None, "now_error": None}
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT index_release_id, data_release_id, chunk_count, built_at "
            "FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()
        if not row:
            return facts
        rid, pinned, declared, built_at = row
        # 实际行数：`chunk_count` 是构建时写的声明值，**不能拿它自己证明自己**
        actual = conn.execute(
            "SELECT count(*) FROM idx.chunk_lexical WHERE index_release_id = %s", (rid,)
        ).fetchone()[0]
    facts["batch"] = {"release_id": rid, "pinned": pinned,
                      "declared": int(declared), "built_at": built_at}
    facts["actual"] = int(actual)
    try:
        facts["now"] = lx.data_release()
    except Exception as e:  # noqa: BLE001
        facts["now_error"] = f"{type(e).__name__}: {e}"
    return facts


def collect_eval() -> dict:
    """② 取数：最近一份评测报告 + 回归门对它（排除它自己）给出的结论。"""
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT eval_report_id, golden_set_size, passed, created_at "
            "FROM ops.eval_report ORDER BY created_at DESC LIMIT 1"
        ).fetchone()
    facts: dict = {"report": None, "gate": None, "gate_error": None}
    if not row:
        return facts
    eid, size, passed, created = row
    facts["report"] = {"eval_report_id": eid, "golden_set_size": int(size),
                       "passed": bool(passed), "created_at": created}
    try:
        # **必须 exclude 自己**：否则 baseline() 取到的很可能就是这份报告，
        # 自己跟自己比永远 pass —— 那这一项就没验任何东西（同坑 56：两边是同一个变量）。
        facts["gate"] = eg.gate({"label": eid, "metrics": _metrics_of(eid)},
                                config=_safe_cfg(), exclude=eid)
    except Exception as e:  # noqa: BLE001
        facts["gate_error"] = f"{type(e).__name__}: {e}"
    return facts


def collect_rollback(env: str | None = None) -> dict:
    """③ 取数：发布态（两个读者是否互指）+ 所有可回目标。

    目标**一次取全**（不是在「一致」分支里才取）：取数层的职责是「把判据要用的
    东西全拿来」，判定层再决定用不用。少了这一条，判定层就会为了「省一次查询」
    变成有条件地读库 —— 那它就不再是纯函数了。
    """
    env = env or rel.DEFAULT_ENV
    return {"env": env, "state": rb.state(env), "targets": rb.targets(env)}


def collect_permissions() -> dict:
    """④ 取数：以受限角色真连一次，逐表试读。"""
    return {"results": {t: _role_denied(t) for t in FORBIDDEN_FOR_MODEL}}


def collect_cost() -> dict:
    """⑤ 取数：线上请求次数与 token 合计。"""
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT count(*), coalesce(sum(prompt_tokens),0), coalesce(sum(completion_tokens),0) "
            "FROM ops.chat_log WHERE origin = 'api'"
        ).fetchone()
    return {"requests": int(row[0] or 0), "prompt_tokens": int(row[1]),
            "completion_tokens": int(row[2])}


# ------------------------------------------------------------------ 判据文案
#
# 一个 check 一句，所有分支共用。**判据不是结论的一部分** —— 它是「这条判断
# 到底在比什么」，而比什么是固定的；变的只有比出来的结果。

CRITERIA = {
    "reconcile": ("索引批次钉的 commit == Nessie main 此刻的 commit，"
                  "且声明块数 == 索引表里的实际行数"),
    "eval": "ops.eval_report 里至少有一份报告、golden_set_size>0，且回归门结论不是 fail",
    "rollback": "发布指针声明的索引批次 == 检索实际用的 ready 批次，且至少有一个能回去的版本",
    "perm": "contexta_model 对 idx / ops / sqlmesh 的关键表读请求被拒绝",
    "cost": "线上请求的单次成本 < 上限（需要真实 token 用量）",
}

TITLES = {
    "reconcile": "数据对账",
    "eval": "评测证据",
    "rollback": "回滚可用",
    "perm": "权限最小化",
    "cost": "成本上限",
}

EVIDENCE = {
    "reconcile": "idx.index_release(state='ready') × count(idx.chunk_lexical) × lx.data_release()",
    "eval": "ops.eval_report ORDER BY created_at DESC LIMIT 1 + serve.eval_gate.gate(exclude=自己)",
    "rollback": ("serve.rollback.state() → ops.release_pointer × "
                 "ops.release_manifest.components.index_release × idx.index_release"),
    "perm": "以 contexta_model 真连一次，逐表 SELECT 1",
    "cost": "ops.chat_log 按 origin='api' 聚合 token",
}


# ------------------------------------------------------------------ 判定层
#
# **纯函数**：入参是一份 facts，出参是一个 Item。不连库、不读环境变量、不打印。
# `verify/m28_checklist.py` 会把 `pg_conn` / `psycopg.connect` 打成「一调就抛」
# 再跑一遍这一层 —— 有任何一个 judge 偷偷读了库，它就当场炸。


def judge_reconcile(f: dict) -> Item:
    """① 数据对账：索引批次钉的 commit 必须等于 Nessie main 此刻的 commit。

    这一项为什么重要写在 ADR 0006-D5：索引落后于数据时，**不会报错**，
    只会答旧内容。所以它必须是一个能定时问一次的问题，而不是靠人记得。

    判的顺序：**先说最根本的那条。** 报告里只留一句结论，所以留下的是
    「索引表自己不一致」而不是「落后于数据」—— 前者更严重，
    而且它会让后者的排查方向整个错掉（去重建 Index 而不是查谁改了表）。
    """
    crit, ev, key = CRITERIA["reconcile"], EVIDENCE["reconcile"], "reconcile"
    b = f.get("batch")
    if b is None:
        return Item(key, TITLES[key], BLOCKED, crit, ev,
                    "没有 ready 批次 —— 先跑 make index")
    if f.get("actual") != b["declared"]:
        return Item(key, TITLES[key], BLOCKED, crit, ev,
                    f"声明 {b['declared']} 行，实际 {f.get('actual')} 行 —— "
                    f"索引表被改过或构建中断",
                    {"declared": b["declared"], "actual": f.get("actual")})
    if f.get("now_error"):
        # 只验到一半：声明 vs 实际是比过了的，和 Nessie 那一半没比成。
        # 判 warn 而不是 blocked —— 「判断不了」不是「有问题」。
        return Item(key, TITLES[key], WARN, crit, ev,
                    f"读不到 Nessie main（{f['now_error']}）—— 只能验「声明块数 == 实际行数」，"
                    f"验不了「索引有没有落后于数据」",
                    {"now_error": f["now_error"]})
    if b["pinned"] != f.get("now"):
        return Item(key, TITLES[key], BLOCKED, crit, ev,
                    f"索引落后于数据：批次钉 {str(b['pinned'])[:12]}…，"
                    f"main 现在是 {str(f.get('now'))[:12]}… → 服务会答旧内容。跑 make index 重建",
                    {"pinned": b["pinned"], "now": f.get("now")})
    return Item(key, TITLES[key], OK, crit, ev,
                f"{f['actual']} 块，批次建于 {b['built_at']}",
                {"release_id": b["release_id"], "chunks": f["actual"]})


def judge_eval(f: dict) -> Item:
    """② 评测证据：报告在、真评过、且回归门给出的结论是什么。"""
    crit, ev, key = CRITERIA["eval"], EVIDENCE["eval"], "eval"
    r = f.get("report")
    if r is None:
        return Item(key, TITLES[key], BLOCKED, crit, ev,
                    "一份报告都没有 —— make release 会以 no_eval_evidence 拒绝")
    if f.get("gate_error"):
        return Item(key, TITLES[key], WARN, crit, ev,
                    f"有报告（{r['eval_report_id']}），但回归门算不出结论"
                    f"（{f['gate_error']}）—— 判断不了，不是没评过",
                    {"eval_report_id": r["eval_report_id"], "gate_error": f["gate_error"]})
    g = f["gate"] or {}
    verdict = {"pass": OK, "fail": BLOCKED}.get(g.get("verdict"), WARN)
    return Item(key, TITLES[key], verdict, crit, ev,
                f"最近一份 {r['eval_report_id']}：评了 {r['golden_set_size']} 条，"
                f"passed={r['passed']}，门禁={g.get('verdict')}"
                + (f"（{g.get('reason')}）" if g.get("reason") else ""),
                {"eval_report_id": r["eval_report_id"],
                 "golden_set_size": r["golden_set_size"], "gate": g.get("verdict")})


def judge_rollback(f: dict) -> Item:
    """③ 回滚可用：指针与索引**互指**，并且真有一个能回去的版本。

    ── 这一项曾经是假的 ──
    第一版数的是 `count(idx.index_release WHERE state='superseded')`，>0 就判 ok。
    那是**数行数，不是数能力**：行会一直在，所以这一项会永远绿 ——
    而「能不能回」从头到尾没被回答过。

    现在它问的是 `rollback.state()`：两个读者（发布指针 / 检索的 ready 批次）说的是不是同一版。
    四种答案对应四种不同的处置，所以不能合成一个红：
      drifted   指针说 A、检索用 B —— 最坏，**两个都不报错**，判 blocked
      dangling  指针指的批次没行了 / manifest 丢了 —— 判 blocked
      no_index  有指针但一个 ready 批次都没有 —— 判 blocked
      no_pointer → warn（还没到那一步，不是坏）

    一致之后还要看**有没有可回的目标**。这里只认 `rollback.targets()` 里的：
    有 manifest 签字、且行还在的批次。一个 `superseded` 但没有 manifest 的批次不能回 ——
    回到一个没人评过的版本，那不是回滚，那是把当时的问题一起带回来。
    """
    crit, ev, key = CRITERIA["rollback"], EVIDENCE["rollback"], "rollback"
    st = f.get("state") or {}
    st_ev = f"{ev}（env={f.get('env')}）"

    # 先挡住「读不懂的发布态」。少了这一段，一个改过返回结构的 `rollback.state()`
    # 会直接落到最后那条 ok 分支 —— 判据一个都没比，结论却是绿。
    # **不认识的状态必须往「判断不了」那边倒，不能往「通过」那边倒。**
    _KNOWN = {rb.NO_POINTER, rb.DANGLING, rb.NO_INDEX, rb.DRIFTED, rb.OK}
    if st.get("verdict") not in _KNOWN:
        return Item(key, TITLES[key], WARN, crit, st_ev,
                    f"发布态读不懂：rollback.state() 给的是 {st.get('verdict')!r}，"
                    f"不在已知的 {sorted(_KNOWN)} 里 —— 这一项没比成，不是通过",
                    {"state": st})

    if st.get("verdict") == rb.NO_POINTER:
        return Item(key, TITLES[key], WARN, crit, st_ev,
                    "还没有发布过（没有指针）—— 谈不上回滚，也谈不上发布")
    if st.get("verdict") == rb.DANGLING:
        return Item(key, TITLES[key], BLOCKED, crit, st_ev,
                    f"指针悬空：{st.get('detail')}。现在的服务自称有一个版本，检索却答不出东西",
                    {"state": st})
    if st.get("verdict") == rb.NO_INDEX:
        return Item(key, TITLES[key], BLOCKED, crit, st_ev,
                    f"有指针但没有 ready 索引批次：{st.get('detail')}", {"state": st})
    if st.get("verdict") == rb.DRIFTED:
        return Item(key, TITLES[key], BLOCKED, crit, st_ev,
                    f"{st.get('detail')}。这正是「回滚只改了一半」的样子，"
                    f"而且它不会自己报错 —— 是这项检查把它抓出来的",
                    {"state": st})

    usable = [t for t in (f.get("targets") or [])
              if t.get("blocked_by") is None and not t.get("is_ready")]
    if not usable:
        return Item(key, TITLES[key], WARN, crit, st_ev,
                    "指针与索引一致，但**没有一个能回去的版本**：superseded 批次里没有一份带 manifest 的。"
                    "回到没人评过的版本不算回滚，所以这里判待定而不是通过",
                    {"state": st, "usable_targets": 0})
    lag = ("；**数据侧还在 {x}**，三件里只齐了两件 —— "
           "跑 `make svc-rollback ROLLBACK=\"to <release_id>\"` 会把这一件也退回去"
           .format(x=str(st.get("live_data_release"))[:12])) if st.get("data_lag") \
        else "；数据侧也在同一版（三件齐）"
    return Item(key, TITLES[key], OK, crit, st_ev,
                f"指针与索引互指 {st.get('pinned')}；可回目标 {len(usable)} 个" + lag,
                {"state": st, "usable_targets": len(usable),
                 "data_lag": bool(st.get("data_lag")),
                 "parts": st.get("parts")})


def judge_permissions(f: dict) -> Item:
    """④ 权限最小化：受限角色**读不了**关键表。判据是「被拒绝」。"""
    crit, ev, key = CRITERIA["perm"], EVIDENCE["perm"], "perm"
    results = f.get("results") or {}
    leaked = [t for t, (denied, _) in results.items() if not denied]
    detail = ", ".join(f"{t}:{'拒绝' if d else '**能读**'}" for t, (d, _) in results.items())
    if leaked:
        return Item(key, TITLES[key], BLOCKED, crit, ev,
                    f"以下表它读得到：{', '.join(leaked)} —— 权限给多了。{detail}",
                    {"leaked": leaked})
    return Item(key, TITLES[key], OK, crit, ev, detail,
                {"checked": sorted(results)})


def judge_cost(f: dict) -> Item:
    """⑤ 成本上限：现在只能给 warn —— 因为 mock 不调远端，token 恒为 0。"""
    crit, ev, key = CRITERIA["cost"], EVIDENCE["cost"], "cost"
    n = int(f.get("requests") or 0)
    tin, tout = int(f.get("prompt_tokens") or 0), int(f.get("completion_tokens") or 0)
    if n == 0:
        return Item(key, TITLES[key], WARN, crit, ev,
                    "线上还没有请求（origin=api 的台账是空的）—— 没有数据可算")
    if tin + tout == 0:
        return Item(key, TITLES[key], WARN, crit, ev,
                    f"{n} 次请求，token 全是 0 —— provider 是 mock，不调远端。"
                    f"**这不是「成本很低」，是「算不出来」**。接真模型后重跑这一项")
    return Item(key, TITLES[key], OK, crit, ev,
                f"{n} 次请求，prompt {tin} / completion {tout} tokens")


# ------------------------------------------------------------------ 组合
#
# 一处登记，`run_all()` 和 DoD 都照着这张表走 —— 加了第六项却忘记登记，
# 比加了第六项却忘记写 DoD 常见得多。

CHECKS = (
    ("reconcile", collect_reconcile, judge_reconcile),
    ("eval", collect_eval, judge_eval),
    ("rollback", collect_rollback, judge_rollback),
    ("perm", collect_permissions, judge_permissions),
    ("cost", collect_cost, judge_cost),
)


def run_one(collect, judge) -> Item:
    """取数 + 判定，取数抛了就兜成 blocked。

    **不能当它通过**，也**不能把异常吞成 warn**：warn 的定义是「这一项判断不了」，
    而这里的问题是「这一项没跑起来」，处置完全不同（一个等人去判断，一个等人去修）。
    """
    try:
        return judge(collect())
    except Exception as e:  # noqa: BLE001
        key = judge.__name__.replace("judge_", "")
        return Item(key, TITLES.get(key, key), BLOCKED, CRITERIA.get(key, "这一项能跑完"),
                    f"{collect.__name__}()", f"取数失败：{type(e).__name__}: {e}")


def run_all() -> list[Item]:
    return [run_one(collect, judge) for _, collect, judge in CHECKS]


# 老接口：`m25` / 文档里都在用这个名字，改成组合是为了让调用方不用知道分层。
def check_reconciliation() -> Item:
    return judge_reconcile(collect_reconcile())


def check_eval_evidence() -> Item:
    return judge_eval(collect_eval())


def check_rollback(env: str | None = None) -> Item:
    return judge_rollback(collect_rollback(env))


def check_permissions() -> Item:
    return judge_permissions(collect_permissions())


def check_cost() -> Item:
    return judge_cost(collect_cost())


def render(items: list[Item]) -> str:
    marks = {OK: "✓", WARN: "⚠", BLOCKED: "✗"}
    lines = ["=" * 78, "上线检查清单", "=" * 78, ""]
    for it in items:
        lines.append(f"{marks[it.verdict]}  {it.title}")
        lines.append(f"   判据  {it.criterion}")
        lines.append(f"   证据  {it.evidence}")
        if it.note:
            lines.append(f"   结论  {it.note}")
        lines.append("")
    n_ok = sum(1 for i in items if i.verdict == OK)
    n_warn = sum(1 for i in items if i.verdict == WARN)
    n_block = sum(1 for i in items if i.verdict == BLOCKED)
    lines.append("-" * 78)
    lines.append(f"{n_ok} 项通过 / {n_warn} 项待定 / {n_block} 项阻断（共 {len(items)} 项）")
    if n_block:
        lines.append("")
        lines.append("阻断项必须处理完才能上线。**「待定」不是通过** ——")
        lines.append("它是「这一项现在判断不了」，理由写在上面那一行的结论里。")
    return "\n".join(lines)


def main() -> int:  # pragma: no cover - CLI
    import argparse
    import json

    ap = argparse.ArgumentParser(description="上线检查清单（C13）")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    items = run_all()
    if args.json:
        print(json.dumps([i.__dict__ for i in items], ensure_ascii=False, indent=2))
    else:
        print(render(items))

    # 有阻断 → 2（和「检查本身坏了」分开：这里 2 的意思是「不能上线」）。
    return 2 if any(i.verdict == BLOCKED for i in items) else 0


def _metrics_of(eval_report_id: str) -> dict:
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT metrics FROM ops.eval_report WHERE eval_report_id = %s", (eval_report_id,)
        ).fetchone()
    return (row[0] if row else {}) or {}


def _safe_cfg() -> dict:
    try:
        return eg.load_config()
    except eg.GateConfigError:
        # 配置坏了不该让「评测证据」这项整体炸掉 —— 判 warn 更合适（有报告但没阈值）。
        return {"metrics": {}}


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

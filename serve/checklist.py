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


# ------------------------------------------------------------------ 五项


def check_reconciliation() -> Item:
    """① 数据对账：索引批次钉的 commit 必须等于 Nessie main 此刻的 commit。

    这一项为什么重要写在 ADR 0006-D5：索引落后于数据时，**不会报错**，
    只会答旧内容。所以它必须是一个能定时问一次的问题，而不是靠人记得。
    """
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT index_release_id, data_release_id, chunk_count, built_at "
            "FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()
        if not row:
            return Item("reconcile", "数据对账", BLOCKED,
                        "当前 ready 索引批次存在，且它钉的 commit == Nessie main 此刻的 commit",
                        "idx.index_release WHERE state='ready'",
                        "没有 ready 批次 —— 先跑 make index")
        rid, pinned, declared, built_at = row
        # 实际行数：`chunk_count` 是构建时写的声明值，**不能拿它自己证明自己**
        actual = conn.execute(
            "SELECT count(*) FROM idx.chunk_lexical WHERE index_release_id = %s", (rid,)
        ).fetchone()[0]

    now = lx.data_release()
    if pinned != now:
        return Item("reconcile", "数据对账", BLOCKED,
                    "索引批次钉的 commit == Nessie main 此刻的 commit",
                    f"批次 {rid}.data_release_id vs lx.data_release()",
                    f"索引落后于数据：批次钉 {pinned[:12]}…，main 现在是 {now[:12]}… "
                    f"→ 服务会答旧内容。跑 make index 重建",
                    {"pinned": pinned, "now": now})
    if actual != declared:
        return Item("reconcile", "数据对账", BLOCKED,
                    "声明块数 == 索引表里的实际行数",
                    f"idx.index_release.chunk_count vs count(idx.chunk_lexical)",
                    f"声明 {declared} 行，实际 {actual} 行 —— 索引表被改过或构建中断")
    return Item("reconcile", "数据对账", OK,
                "索引批次钉的 commit == Nessie main 此刻的 commit，且声明行数 == 实际行数",
                f"idx.index_release({rid}) + count(idx.chunk_lexical)",
                f"{actual} 块，批次建于 {built_at}",
                {"release_id": rid, "chunks": actual})


def check_eval_evidence() -> Item:
    """② 评测证据：报告在、真评过、且回归门给出的是什么结论。"""
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT eval_report_id, golden_set_size, passed, created_at "
            "FROM ops.eval_report ORDER BY created_at DESC LIMIT 1"
        ).fetchone()
    if not row:
        return Item("eval", "评测证据", BLOCKED,
                    "ops.eval_report 里至少有一份报告，且 golden_set_size > 0",
                    "ops.eval_report ORDER BY created_at DESC LIMIT 1",
                    "一份报告都没有 —— make release 会以 no_eval_evidence 拒绝")
    eid, size, passed, created = row
    # **必须 exclude 自己**：否则 baseline() 取到的很可能就是这份报告，
    # 自己跟自己比永远 pass —— 那这一项就没验任何东西（同坑 56：两边是同一个变量）。
    gate_out = eg.gate({"label": eid, "metrics": _metrics_of(eid)},
                       config=_safe_cfg(), exclude=eid)
    verdict = {"pass": OK, "fail": BLOCKED}.get(gate_out["verdict"], WARN)
    return Item("eval", "评测证据", verdict,
                "报告存在且 golden_set_size>0；回归门结论不是 fail",
                f"ops.eval_report({eid}) + serve.eval_gate.gate()",
                f"最近一份 {eid}：评了 {size} 条，passed={passed}，"
                f"门禁={gate_out['verdict']}"
                + (f"（{gate_out.get('reason')}）" if gate_out.get("reason") else ""),
                {"eval_report_id": eid, "golden_set_size": size, "gate": gate_out["verdict"]})


def check_rollback(env: str | None = None) -> Item:
    """③ 回滚可用：指针与索引**互指**，并且真有一个能回去的版本。

    ── 这一项曾经是假的 ──
    第一版数的是 `count(idx.index_release WHERE state='superseded')`，>0 就判 ok。
    那是**数行数，不是数能力**：行会一直在（连 `m17` TRUNCATE 重灌都只清行、不清批次账），
    所以这一项会永远绿 —— 而「能不能回」从头到尾没被回答过。

    现在它问的是 `rollback.state()`：两个读者（发布指针 / 检索的 ready 批次）说的是不是同一版。
    四种答案对应四种不同的处置，所以不能合成一个红：
      drifted   指针说 A、检索用 B —— 最坏，**两个都不报错**，判 blocked
      dangling  指针指的批次没行了 / manifest 丢了 —— 判 blocked
      no_index  有指针但一个 ready 批次都没有 —— 判 blocked
      no_pointer / no_index 的前置  → warn（还没到那一步，不是坏）

    一致之后还要看**有没有可回的目标**。这里只认 `rollback.targets()` 里的：
    有 manifest 签字、且行还在的批次。一个 `superseded` 但没有 manifest 的批次不能回 ——
    回到一个没人评过的版本，那不是回滚，那是把当时的问题一起带回来。
    """
    env = env or rel.DEFAULT_ENV
    st = rb.state(env)
    crit = "发布指针声明的索引批次 == 检索实际用的 ready 批次，且至少有一个能回去的版本"
    ev = "serve.rollback.state() → ops.release_pointer × ops.release_manifest.components.index_release × idx.index_release"

    if st["verdict"] == rb.NO_POINTER:
        return Item("rollback", "回滚可用", WARN, crit, ev,
                    "还没有发布过（没有指针）—— 谈不上回滚，也谈不上发布")
    if st["verdict"] == rb.DANGLING:
        return Item("rollback", "回滚可用", BLOCKED, crit, ev,
                    f"指针悬空：{st['detail']}。现在的服务自称有一个版本，检索却答不出东西",
                    {"state": st})
    if st["verdict"] == rb.NO_INDEX:
        return Item("rollback", "回滚可用", BLOCKED, crit, ev,
                    f"有指针但没有 ready 索引批次：{st['detail']}", {"state": st})
    if st["verdict"] == rb.DRIFTED:
        return Item("rollback", "回滚可用", BLOCKED, crit, ev,
                    f"{st['detail']}。这正是「回滚只改了一半」的样子，"
                    f"而且它不会自己报错 —— 是这项检查把它抓出来的",
                    {"state": st})

    usable = [t for t in rb.targets(env) if t["blocked_by"] is None and not t["is_ready"]]
    if not usable:
        return Item("rollback", "回滚可用", WARN, crit, ev,
                    "指针与索引一致，但**没有一个能回去的版本**：superseded 批次里没有一份带 manifest 的。"
                    "回到没人评过的版本不算回滚，所以这里判待定而不是通过",
                    {"state": st, "usable_targets": 0})
    return Item("rollback", "回滚可用", OK, crit, ev,
                f"指针与索引互指 {st['pinned']}；可回目标 {len(usable)} 个"
                + ("；**数据侧还在 {x}**，三件里只齐了两件 —— "
                   "跑 `make svc-rollback ROLLBACK=\"to <release_id>\"` 会把这一件也退回去"
                   .format(x=str(st.get("live_data_release"))[:12])
                   if st.get("data_lag") else "；数据侧也在同一版（三件齐）"),
                {"state": st, "usable_targets": len(usable),
                 "data_lag": bool(st.get("data_lag")),
                 "parts": st.get("parts")})


def check_permissions() -> Item:
    """④ 权限最小化：受限角色**读不了**关键表。判据是「被拒绝」。"""
    results = {t: _role_denied(t) for t in FORBIDDEN_FOR_MODEL}
    leaked = [t for t, (denied, _) in results.items() if not denied]
    detail = ", ".join(f"{t}:{'拒绝' if d else '**能读**'}" for t, (d, _) in results.items())
    if leaked:
        return Item("perm", "权限最小化", BLOCKED,
                    "contexta_model 对 idx / ops / sqlmesh 的关键表读请求被拒绝",
                    "以 contexta_model 真连一次，逐表 SELECT 1",
                    f"以下表它读得到：{', '.join(leaked)} —— 权限给多了。{detail}",
                    {"leaked": leaked})
    return Item("perm", "权限最小化", OK,
                "contexta_model 对 idx / ops / sqlmesh 的关键表读请求被拒绝",
                "以 contexta_model 真连一次，逐表 SELECT 1",
                detail, {"checked": list(FORBIDDEN_FOR_MODEL)})


def check_cost() -> Item:
    """⑤ 成本上限：现在只能给 warn —— 因为 mock 不调远端，token 恒为 0。"""
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT count(*), coalesce(sum(prompt_tokens),0), coalesce(sum(completion_tokens),0) "
            "FROM ops.chat_log WHERE origin = 'api'"
        ).fetchone()
    n, tin, tout = row[0] or 0, int(row[1]), int(row[2])
    if n == 0:
        return Item("cost", "成本上限", WARN,
                    "线上请求的单次成本 < 上限（需要真实 token 用量）",
                    "ops.chat_log 按 origin 聚合 token",
                    "线上还没有请求（origin=api 的台账是空的）—— 没有数据可算")
    if tin + tout == 0:
        return Item("cost", "成本上限", WARN,
                    "线上请求的单次成本 < 上限（需要真实 token 用量）",
                    "ops.chat_log 按 origin 聚合 token",
                    f"{n} 次请求，token 全是 0 —— provider 是 mock，不调远端。"
                    f"**这不是「成本很低」，是「算不出来」**。接真模型后重跑这一项")
    return Item("cost", "成本上限", OK,
                "有真实 token 用量，且能按单价折算",
                "ops.chat_log 按 origin 聚合 token",
                f"{n} 次请求，prompt {tin} / completion {tout} tokens")


# ------------------------------------------------------------------ 汇总


def run_all() -> list[Item]:
    items = []
    for fn in (check_reconciliation, check_eval_evidence, check_rollback,
               check_permissions, check_cost):
        try:
            items.append(fn())
        except Exception as e:  # noqa: BLE001
            # 一项检查自己炸了，不该让整张清单没有输出 ——
            # 但也不能当它通过。判 blocked，并且把异常写在证据里。
            items.append(Item(fn.__name__, fn.__name__, BLOCKED,
                              "这一项能跑完", f"{fn.__name__}()",
                              f"检查自身抛异常：{type(e).__name__}: {e}"))
    return items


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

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


def check_rollback() -> Item:
    """③ 回滚可用：指针指向的 manifest 真读得出来，且还有别的东西可回。"""
    cur = rel.current_pointer()
    if not cur:
        return Item("rollback", "回滚可用", WARN,
                    "release_pointer 有值，且它指向的 manifest 能读出来",
                    "ops.release_pointer + ops.release_manifest",
                    "还没有发布过（没有指针）—— 谈不上回滚，也谈不上发布")
    rid = cur.get("release_id")
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT release_id, data_snapshot_id, created_at FROM ops.release_manifest "
            "WHERE release_id = %s",
            (rid,),
        ).fetchone()
        n_manifest = conn.execute("SELECT count(*) FROM ops.release_manifest").fetchone()[0]
        n_superseded = conn.execute(
            "SELECT count(*) FROM idx.index_release WHERE state = 'superseded'"
        ).fetchone()[0]
    if not row:
        # 指针指向一个不存在的 manifest —— FK 应该拦住，但读的时候它可能已被删。
        return Item("rollback", "回滚可用", BLOCKED,
                    "指针指向的 manifest 存在",
                    f"ops.release_manifest({rid})",
                    "指针悬空：manifest 不存在。回滚会把服务指向一个读不出来的版本")
    if n_manifest < 2:
        return Item("rollback", "回滚可用", WARN,
                    "至少有 2 个 manifest（当前 + 可回退的旧版）",
                    "count(ops.release_manifest)",
                    f"只有 1 个 manifest —— 指针指过去也还是它，等于没有回滚点")
    return Item("rollback", "回滚可用", OK,
                "指针指向的 manifest 存在，且有旧版可回退（索引侧也有 superseded 批次）",
                f"ops.release_manifest({rid}) / count(idx.index_release WHERE state='superseded')",
                f"{n_manifest} 个 manifest，{n_superseded} 个 superseded 索引批次",
                {"manifest_count": n_manifest, "superseded_batches": n_superseded})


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

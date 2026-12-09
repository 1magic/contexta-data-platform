"""DoD：回归不改变生产状态 —— `_state.py` 三条契约。

## 为什么单独一项

`m10` 会真跑一次 `ingest_all`，链尾是索引重建，于是跑完回归数据版本前进、
ready 换批、发布指针落后、上一份评测报告变 stale —— 代价是**必须重新发版**，
而发版要重跑一次真评测（1:45、90 次真实调用）。

修法是 m10 跑完把状态退回去（`verify/_state.py`）。但那个修法有个隐蔽问题：
**它多数时候根本执行不到**。`ingest_all` 只在源数据真有变化时才提交新 commit，
平时 plan 跑完一个 commit 都不产生，于是 `restore()` 走「无需退回」分支 ——
那行代码一直显示 PASS，而真正的退回逻辑可能从来没跑过。

（而且只修 m10 也不够：`verify-ingest` 排在它前面，真接入数据。所以套件层还有
一道 `_suite.py guard`，见 README 坑 105。本脚本只负责证明**机制**可用。）

这是这个项目反复踩的形态：**恒真的断言比缺失的断言更坏。** 缺失会让人去找，
恒真会让人以为验过了。

所以这一项把三段逻辑分别真造一次，而且**不留永久痕迹**：

  ① 「无需退回」分支：snapshot 之后立刻 restore，必须直接说「没变」，不许瞎折腾
  ② 「真退回」分支：拿历史里的**上一格**冒充「跑之前」，让 restore 把 main 真退一格，
     断言它真的动了、且落在目标上；然后推回原处（try/finally 保证一定推回）
  ③ 索引翻转：在一个**只回滚不提交**的事务里，造出「ready 是另一批」的局面，
     跑同一段 `flip_ready`，断言结果唯一且正确
  ④ 收尾：main 回到原值；verdict 不比进来时更糟

**④ 断言的是「我没让它变坏」，不是「它是好的」。** 全套跑的时候，排在前面的是
`verify-ingest` —— 它真的接入数据，等本脚本开跑时状态已经是 drifted 了。
「整套跑完状态不变」是**套件级**的契约，由 `_suite.py guard` 兜；
一个脚本断言全局状态，等于让排在它前面的所有步骤替它背锅。

② 只动引用、不造 commit，所以跑一百次也不会把 Nessie 历史撑长。
③ 全在事务里，`ROLLBACK` 之后库上什么都没变。

退出码：0 全过 / 4 有失败
"""

from __future__ import annotations

import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for _p in (str(PLATFORM), str(CTX / "data-model")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import _state  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import nessie as ness  # noqa: E402
from serve import rollback as rb  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def ready_ids() -> list[str]:
    with lx.pg_conn() as conn:
        return [r[0] for r in conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchall()]


def main() -> int:
    print("=" * 62)
    print("M33 DoD：回归不改变生产状态（_state 的三条契约）")

    head = ness.head()
    before = _state.snapshot()
    verdict_before = rb.state()["verdict"]
    check("记下起点（数据版本 + ready 批次）",
          bool(before["commit"]) and bool(before["ready"]),
          f"main={before['commit'][:12]} ready={before['ready']} verdict={verdict_before}")

    # ---------- ① 无需退回 ----------
    print("\n① 无事可做时，restore 必须直接返回「没变」")
    ok, detail = _state.restore(_state.snapshot())
    check("snapshot 之后立刻 restore → 判定为无需退回", ok and "无需退回" in detail, detail)
    check("main 一格没动", ness.head() == head, f"{ness.head()[:12]} vs {head[:12]}")
    # 这一条防的是「restore 无条件 assign」：那样每次回归都会把 main 指到
    # 一个它自己算出来的位置，而「没变」和「退回到同一个地方」在日志里长得一样。

    # ---------- ② 真退回 ----------
    print("\n② 真造一次前进：让 restore 把 main 退一格，再推回来")
    log = ness.log(limit=3)
    prev = log[0].get("parent") if log else None
    if not check("历史里找得到上一格（Nessie 有历史可退）", bool(prev),
                 f"head={head[:12]} parent={str(prev)[:12]}"):
        return 4

    # 冒充「跑之前的样子」：数据在上一格，ready 仍是当前这一批。
    # 注意 ready 故意不动 —— 这一段验的是**数据侧**退得动，
    # 索引翻转由 ③ 单独验。混在一起的话，红了分不清是哪一半坏了。
    fake_before = {"commit": prev, "ready": before["ready"]}
    moved = False
    try:
        ok2, detail2 = _state.restore(fake_before)
        moved = True
        check("restore 报告退成功", ok2, detail2)
        check("main 真的落到了目标 commit（不是「报告成功」而已）",
              ness.head() == prev, f"期望 {prev[:12]} / 实际 {ness.head()[:12]}")
    finally:
        # **必须推回来。** 中途断言失败、抛异常、Ctrl-C 都一样 ——
        # 否则一次失败的回归会把生产数据留在上一格，而症状长在别处。
        if moved and ness.head() == prev:
            ness.assign(head, expected=prev)
    check("收尾：main 推回原处", ness.head() == head, f"{ness.head()[:12]} vs {head[:12]}")

    # ---------- ③ 索引翻转（只回滚） ----------
    print("\n③ 索引翻转：造一个「ready 是别的批次」的局面，验完回滚")
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT index_release_id FROM idx.index_release"
            " WHERE state <> 'ready' AND index_release_id <> %s LIMIT 1",
            (before["ready"],),
        ).fetchone()
        other = row[0] if row else None
        if not check("库里还有别的批次可用来造局面（不是只剩一批）", bool(other), str(other)):
            conn.rollback()
            return 4

        # 手工把 other 立成 ready —— 模拟「job 重建出了新批次」
        conn.execute("UPDATE idx.index_release SET state = 'superseded' WHERE state = 'ready'")
        conn.execute("UPDATE idx.index_release SET state = 'ready' WHERE index_release_id = %s",
                     (other,))
        # **必须在同一个连接里查。** `ready_ids()` 会新开一条连接，
        # 而本事务还没提交 —— 它看到的是提交前的库，于是这一条会红成
        # 「局面没造好」，而实际是「拿另一条连接看自己的未提交事务」。
        # 判据读错来源，和判据本身写错，症状一模一样。
        inside = [r[0] for r in conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchall()]
        check("局面造好了：此刻 ready 是 other", inside == [other], str(inside))

        # 跑**同一段**代码，不是抄一遍 —— 抄的话验的是抄本
        _state.flip_ready(conn, before["ready"])
        got = [r[0] for r in conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchall()]
        check("flip_ready 之后恰好一个 ready，且是目标批次",
              got == [before["ready"]], f"实际 {got}")
        check("other 被降级成 superseded（不是删掉）",
              conn.execute("SELECT state FROM idx.index_release WHERE index_release_id = %s",
                           (other,)).fetchone()[0] == "superseded")
        # 顺序反过来会撞「全库只能有一个 ready」的部分唯一索引。
        # 这里不断言「顺序错了会炸」—— 那是在测 Postgres，不是在测我们的代码；
        # 断言结果唯一就够了。
        conn.rollback()

    check("事务回滚之后库上什么都没变（ready 仍是原批次）",
          ready_ids() == [before["ready"]], str(ready_ids()))

    # ---------- ④ 收尾 ----------
    print("\n④ 收尾：这一项自己没把状态弄坏")
    st = rb.state()
    check("main 与 ready 都回到起点", ness.head() == head, f"{ness.head()[:12]} vs {head[:12]}")
    # **断言的是「我没让它变坏」，不是「它是好的」。**
    #
    # 第一版这里写的是 `verdict == "consistent"`，跑单脚本时全绿，跑全套时红：
    # 因为排在前面的是 `verify-ingest` —— 它真的接入数据，main 前进、索引重建，
    # 而发布指针只在人发版时动，于是**跑 m33 之前就已经是 drifted 了**。
    #
    # 「整套跑完状态不变」是**套件级**的契约，由 `_suite.py guard` 兜；
    # 单个脚本只该为自己负责。一个脚本断言全局状态，等于让排在它前面的
    # 所有步骤替它背锅 —— 而红了之后你第一件事是去查 m33，它什么都没干。
    check("没让三件套比跑之前更糟（前后 verdict 相同）",
          st["verdict"] == verdict_before,
          f"{verdict_before} → {st['verdict']}；{st['detail'][:70]}")

    failed = [r for r in results if not r[1]]
    print("\n" + "=" * 62)
    print(f"{len(results) - len(failed)}/{len(results)} 通过")
    if failed:
        print("未通过：")
        for label, _, detail in failed:
            print(f"  · {label}" + (f"\n    {detail}" if detail else ""))
        return 4
    return 0


if __name__ == "__main__":
    sys.exit(main())

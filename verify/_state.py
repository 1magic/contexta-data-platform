"""把生产状态「记下来 / 退回去」。给会真写数据的 verify 脚本用。

## 为什么需要它

`m10` 会真跑一次 `ingest_all`，而那个 job 的链尾就是索引重建。于是每跑一次回归：
Nessie main 前进一格 → ready 换一批 → 发布指针落后一格 → 上一份评测报告变 stale。
连锁的代价不是「多几条垃圾」，是**跑完回归必须重新发版**，而发版要重跑一次真评测
（1:45、90 次真实调用）。回归跑得越勤这笔钱花得越多，而这两件事本来无关。

**测试不该改变被测系统的状态。** 这不是洁癖：m10 要验的是「调度器会不会按时
把活派出去」，数据前进只是副作用，副作用不该留下来。

## 为什么单独一个模块

因为「退回」这件事必须**能被单独验证**。留在 `m10` 里的话，只有等某次
`ingest_all` 真的产生了新 commit 才有机会执行到 —— 而它多数时候不产生
（源数据没变，SQLMesh 不提交）。于是那行代码会一直显示 PASS，而它可能
从来没跑过。这是这个项目反复踩的形态：**恒真的断言比缺失的断言更坏。**

所以拆出来，由 `m33_isolation` 用「不留下痕迹的方式」逐段真造一次。

## 两个名字，两件事

  · `snapshot()` 记的是**数据版本 + ready 批次**，不是整张表的状态。
    ready 是全局唯一的（库上有唯一索引），所以一个 id 就够。
  · `restore()` 只做两件事：把 main 指回去、把 ready 换回去。**不碰发布指针** ——
    指针在 m10 里从来没动过，动了才需要退。
"""

from __future__ import annotations

import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for _p in (str(PLATFORM), str(CTX / "data-model")):
    if _p not in sys.path:
        sys.path.insert(0, _p)


def snapshot() -> dict:
    """记下此刻的数据版本和 ready 批次。"""
    from serve import lexical_index as lx

    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()
    return {"commit": lx.data_release(), "ready": row[0] if row else None}


def flip_ready(conn, target: str | None) -> None:
    """把 ready 换成 `target`。**不 commit**，由调用方决定事务边界。

    顺序不能反：库上有「全库只能有一个 ready」的部分唯一索引，
    先立新的再拆旧的会撞约束。所以先降级（除 target 外的所有 ready），再升 target。

    `target=None` 表示「跑之前就没有 ready 批次」，那就只降不升。
    """
    conn.execute(
        "UPDATE idx.index_release SET state = 'superseded'"
        " WHERE state = 'ready' AND index_release_id <> %s",
        (target,),
    )
    if target:
        conn.execute(
            "UPDATE idx.index_release SET state = 'ready' WHERE index_release_id = %s",
            (target,),
        )


def restore(before: dict) -> tuple[bool, str]:
    """把生产状态退回 `before`。**无论中间怎么退出都要跑。**

    ── 为什么不直接用 `rollback.data_rollback()` ──────────────────────
    它会给每次回滚打一个 `pre_rollback_*` 保护 tag —— 那是给人手回滚留的
    「回程票」。这里不需要：要退回的位置是我们自己刚记下来的，而且前进一步
    产生的那些 commit 本来就是测试的产物。每次回归多一个 tag 只会让
    `make refs` 的输出越来越难读。所以直接 `nessie.assign`。
    """
    from serve import lexical_index as lx
    from serve import nessie as ness

    now = lx.data_release()
    if now == before["commit"]:
        return True, "数据版本没变（job 没提交新 commit），无需退回"

    try:
        ness.assign(before["commit"], expected=now)
    except Exception as e:  # noqa: BLE001 - 退不回去必须说清楚，不能静默
        return False, f"数据侧退回失败：{type(e).__name__}: {e}"

    with lx.pg_conn() as conn:
        flip_ready(conn, before["ready"])
        conn.commit()

    return True, f"main 退回 {before['commit'][:12]}，ready 恢复 {before['ready']}"

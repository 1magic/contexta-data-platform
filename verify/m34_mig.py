"""DoD：mig 层两个 Spark 作业的产出**和对照物一致**。

## 为什么这一项比「作业跑绿了」重要得多

SQLMesh Spark 网关那次给了这个项目一条硬教训：**跑绿、有表、0 行**。
进度条全绿、退出码 0、表也建出来了，只是里头一个字节都没有
（`snapshots=0` / `files=0`，见 infra/ROADMAP.md §5.3）。

所以 Spark 作业的正确性证据不能是「成功退出」，只能是**和有独立来源的对照物逐行比**。
这张表里每一项都在做这件事，而且每一项的对照物都来自**另一套实现**：

  · `mig.doc_asset`        ↔ `bronze.doc_asset`（SQLMesh/Trino 算的同一份逻辑）
  · `mig.ticket_activity`  ↔ `raw.ticket_event`（事件侧原样搬，join 不该改变左侧）
                            ↔ `silver.ticket_current`（工单维度口径，Trino 独立算的）

如果两边用同一份代码再算一遍，比出来相等只说明「它和自己一样」——那不是证据。

## 为什么全部在 Trino 侧执行

时间列。实测：Iceberg 的 `timestamptz` 在 Spark 那边显示成会话时区
（Asia/Shanghai）的无时区 timestamp，Trino 那边显示 UTC —— **同一个时刻差 8 小时**。
往返本身是无损的（Spark 写入后 Trino 读回原值），但**比对必须在同一侧看**，
否则会看到「整体偏移 8 小时」从而误判成迁移写错了。

选 Trino 这一侧，是因为 `silver.ticket_current` 和 `bronze.doc_asset` 都在 Trino 侧，
对拍的两端落在同一个时钟上。

## 七项检查各自能发现什么

  ① 存在性 + 空壳判据 —— 表在、且 `$snapshots`/`$files` 都非 0。空壳表在这里
     就要拦下，别等到对拍才发现（对拍一张空表和一张真表，结果都可能是 0 差异）。

  ② `mig.doc_asset` ↔ `bronze.doc_asset` —— 去重作业逐行比，双向。

  ③ 事件侧双向 EXCEPT —— join 不该改变左侧任何一行、任何一列。
     双向比：单向只能发现「多出来的」，发现不了「丢掉的」。

  ④ 工单维度 DISTINCT 后比 —— 同一张工单的所有事件行上，那 9 列维度必须完全相同。
     如果它们在不同事件行上漂移（典型原因：维度侧 GROUP BY 漏了 tenant_id，
     于是跨租户的工单被当成一张），这里会比出「工单数变多」。

  ⑤ 派生列自洽 —— `event_seq` 必须是 1..N 连续、`is_latest_event` 每工单恰好 1 条。
     这两条不依赖任何外部对照物，是对 SQL 窗口逻辑本身的自检
     （排序键少一档 → 序号有洞；漏了 PARTITION BY → 全局只有一条 latest）。

  ⑥ join 基数 —— 输出行数必须等于左侧行数。放在最后单独一项是因为解释性最强：
     这一项红了，③④ 的红都只是它的副作用，不用分头查。

  ⑦ **判别力自检** —— 故意把 `event_count` 加 1，对拍必须报出差异。
     这一项防的不是数据错，是**这个脚本自己失效**：如果两边 SELECT 都因为
     某个条件返回空集，EXCEPT 两个空集恒等于 0，脚本会一直绿着但不工作。
     恒真的断言比缺失的断言更坏 —— 缺失会让人去找，恒真会让人以为验过了。

## 空壳判据（不是 COUNT(*)）

判断「这张表被真正写过」不能用 `COUNT(*) > 0`，要用 Iceberg 元数据：
`$snapshots` 和 `$files` 都非 0。空壳表（DDL 建出来、从没写过）两者都是 0，
而它 `COUNT(*)` 也是 0 —— 但「0 行但有 3 个 snapshot」是另一回事（写过空数据）。
只有 0/0 才确定是「一次都没写过」。

退出码：
  0  全过
  3  连不上 Trino
  4  mig 表不存在、或存在但从没被写过（空壳）
  5  对拍不一致
"""

from __future__ import annotations

import os
import sys

CATALOG = "iceberg"


class Trino:
    """薄封装。故意不复用 m13 的 trino_scalar：那个只返回单个标量，
    这里要一次拿 (检查名, 差异数) 两列，而且要在多处复用同一个连接。"""

    def __init__(self) -> None:
        from trino.dbapi import connect

        self._conn = connect(
            host=os.environ.get("TRINO_HOST", "localhost"),
            port=int(os.environ.get("TRINO_PORT", "8080")),
            user="contexta",
            catalog=CATALOG,
        )

    def rows(self, sql: str) -> list[tuple]:
        cur = self._conn.cursor()
        cur.execute(sql)
        return cur.fetchall()

    def scalar(self, sql: str) -> int:
        rows = self.rows(sql)
        return int(rows[0][0]) if rows else 0


def ok(label: str, good: bool, detail: str = "") -> bool:
    print(f"  {'PASS' if good else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return good


def _shell_count(t: Trino, schema: str, table: str, part: str) -> int:
    """Iceberg 元数据表计数（$snapshots / $files）。写错的表名会抛异常，这是期望的。"""
    return t.scalar(f'SELECT COUNT(*) FROM {CATALOG}."{schema}"."{table}${part}"')


def check_presence(t: Trino) -> bool:
    """① 表在不在、被真写过没有。空壳表在这里就要拦下，不要等到对拍才发现。"""
    print("\n① 存在性：表在 + 真被写过（0/0 才是空壳，COUNT(*)=0 不足以判断）")
    all_ok = True
    for schema, table in (("mig", "doc_asset"), ("mig", "ticket_activity")):
        try:
            n = t.scalar(f"SELECT COUNT(*) FROM {CATALOG}.{schema}.{table}")
            snaps = _shell_count(t, schema, table, "snapshots")
            files = _shell_count(t, schema, table, "files")
        except Exception as exc:  # noqa: BLE001 —— 表不存在时异常类型由驱动决定
            all_ok &= ok(f"{schema}.{table} 可读", False, f"{type(exc).__name__}: {exc}")
            continue
        all_ok &= ok(
            f"{schema}.{table}：{n} 行 / snapshots={snaps} / files={files}",
            n > 0 and snaps > 0 and files > 0,
            "" if (n > 0 and snaps > 0) else "空壳表：从没被写过，先跑对应作业",
        )
    return all_ok


def check_doc_asset(t: Trino) -> bool:
    """② mig.doc_asset ↔ bronze.doc_asset：同结构、同口径，双向 EXCEPT。"""
    print("\n② mig.doc_asset ↔ bronze.doc_asset（去重作业，逐行比）")
    cols = (
        "asset_id, schema_version, source_id, ingest_batch_id, object_uri, object_sha256, "
        "object_size_bytes, object_content_type, title, lang, pii, owner, ingested_at, source_updated_at"
    )
    a = t.scalar(f"SELECT COUNT(*) FROM (SELECT {cols} FROM {CATALOG}.mig.doc_asset "
                 f"EXCEPT SELECT {cols} FROM {CATALOG}.bronze.doc_asset)")
    b = t.scalar(f"SELECT COUNT(*) FROM (SELECT {cols} FROM {CATALOG}.bronze.doc_asset "
                 f"EXCEPT SELECT {cols} FROM {CATALOG}.mig.doc_asset)")
    good = a == 0 and b == 0
    return ok(
        f"双向差集 mig→bronze={a}、bronze→mig={b}",
        good,
        "" if good else "两边不一致。先确认 mig 作业的 PARTITION BY 是否带了 source_id",
    )


def check_join_left_side(t: Trino) -> bool:
    """③ 事件侧：join 不该改变左侧。前 13 列与 raw 双向比。"""
    print("\n③ mig.ticket_activity 事件侧 ↔ raw.ticket_event（join 不该动左侧）")
    cols = (
        "event_id, schema_version, source_id, ingest_batch_id, ticket_id, event_type, "
        "tenant_id, priority, payload, occurred_at, ingested_at, pii, owner"
    )
    a = t.scalar(f"SELECT COUNT(*) FROM (SELECT {cols} FROM {CATALOG}.mig.ticket_activity "
                 f"EXCEPT SELECT {cols} FROM {CATALOG}.raw.ticket_event)")
    b = t.scalar(f"SELECT COUNT(*) FROM (SELECT {cols} FROM {CATALOG}.raw.ticket_event "
                 f"EXCEPT SELECT {cols} FROM {CATALOG}.mig.ticket_activity)")
    good = a == 0 and b == 0
    return ok(
        f"双向差集 mig→raw={a}、raw→mig={b}",
        good,
        "" if good else "join 改变了事件本体。检查是否有列被 CAST 或别名覆盖",
    )


def check_ticket_dim(t: Trino) -> bool:
    """④ 工单维度：DISTINCT 后与 silver.ticket_current 双向比。

    取 DISTINCT 是这一项的关键：如果维度列在同一工单的事件行之间漂移，
    DISTINCT 出来的行数会比工单数多 —— 差异数不为 0 就直接暴露了。
    """
    print("\n④ mig.ticket_activity 工单维度 ↔ silver.ticket_current（聚合口径）")
    mig_cols = (
        "ticket_current_status, ticket_current_priority, ticket_current_assignee, "
        "ticket_created_at, ticket_closed_at, ticket_event_count, "
        "ticket_last_event_at, ticket_last_event_type, ticket_pii"
    )
    silver_cols = (
        "current_status, current_priority, current_assignee, created_at, closed_at, "
        "event_count, last_event_at, last_event_type, pii"
    )
    key = "source_id, tenant_id, ticket_id"
    a = t.scalar(
        f"SELECT COUNT(*) FROM (SELECT DISTINCT {key}, {mig_cols} FROM {CATALOG}.mig.ticket_activity "
        f"EXCEPT SELECT {key}, {silver_cols} FROM {CATALOG}.silver.ticket_current)"
    )
    b = t.scalar(
        f"SELECT COUNT(*) FROM (SELECT {key}, {silver_cols} FROM {CATALOG}.silver.ticket_current "
        f"EXCEPT SELECT DISTINCT {key}, {mig_cols} FROM {CATALOG}.mig.ticket_activity)"
    )
    good = a == 0 and b == 0
    detail = ""
    if not good:
        detail = (
            "聚合口径漂了。若「mig 侧多出工单行」→ 维度侧 GROUP BY 可能漏了 tenant_id/source_id；"
            "若 closed_at 不一致 → 检查终态判定（关闭后重开必须回到 NULL）"
        )
    return ok(f"双向差集 mig→silver={a}、silver→mig={b}", good, detail)


def check_derived(t: Trino) -> bool:
    """⑤ 派生列自洽：不依赖任何外部对照物，纯自检。

    这两条能抓到对照物抓不到的错误 —— 比如排序键漏一档（序号有洞）、
    漏了 PARTITION BY（全局只有一条 latest）。这类错误在「行数和内容」上
    可能完全正确，只有形状是坏的。
    """
    print("\n⑤ 派生列自洽（event_seq 连续 / is_latest_event 每工单恰好 1 条）")
    bad_seq = t.scalar(f"""
        SELECT COUNT(*) FROM (
          SELECT source_id, tenant_id, ticket_id
          FROM {CATALOG}.mig.ticket_activity
          GROUP BY 1, 2, 3
          HAVING MIN(event_seq) <> 1
              OR MAX(event_seq) <> COUNT(*)
              OR COUNT(DISTINCT event_seq) <> COUNT(*)
        )
    """)
    bad_latest = t.scalar(f"""
        SELECT COUNT(*) FROM (
          SELECT source_id, tenant_id, ticket_id
          FROM {CATALOG}.mig.ticket_activity
          GROUP BY 1, 2, 3
          HAVING SUM(CASE WHEN is_latest_event THEN 1 ELSE 0 END) <> 1
        )
    """)
    good = bad_seq == 0 and bad_latest == 0
    detail = ""
    if bad_seq:
        detail += f"{bad_seq} 张工单的 event_seq 不连续（排序键可能少一档）；"
    if bad_latest:
        detail += f"{bad_latest} 张工单的 is_latest_event 数量不是 1（PARTITION BY 可能漏列）；"
    return ok(f"序号违规 {bad_seq} 张 / latest 违规 {bad_latest} 张", good, detail)


def check_join_cardinality(t: Trino) -> bool:
    """⑥ 行数持平：join 作业最典型的静默事故。

    放在最后单独一项，是因为它解释性最强：如果这一项红了，
    上面 ③④ 的红都只是它的副作用，不用分头查。
    """
    print("\n⑥ join 基数：输出行数必须等于左侧行数（放大 = 维度侧 join 键不唯一）")
    raw = t.scalar(f"SELECT COUNT(*) FROM {CATALOG}.raw.ticket_event")
    out = t.scalar(f"SELECT COUNT(*) FROM {CATALOG}.mig.ticket_activity")
    good = raw == out and raw > 0
    return ok(
        f"raw {raw} 行 → 输出 {out} 行",
        good,
        "" if good else "行数被放大或缩小。查 ticket_dim / ticket_cur 的 GROUP BY 键是否与 join 键一致",
    )


def check_discrimination(t: Trino) -> bool:
    """⑦ 判别力自检：**故意造一处已知差异，对拍必须比得出来。**

    这一项防的不是数据错，是**这个脚本自己失效**。

    一个对拍脚本最坏的失败方式不是红，是绿着但不工作 —— 比如两边 SELECT
    都因为某个过滤条件返回空集，EXCEPT 两个空集恒等于 0，于是永远 PASS。
    这种「恒真断言」在这个项目里已经栽过（m33 的 docstring 记着）；它比缺失
    的断言更坏，因为缺失会让人去找，恒真会让人以为验过了。

    做法：把 `ticket_event_count` 加 1 再比一次。真实的计数不可能全部同时偏 1，
    所以差异数必须 > 0。如果它还是 0，说明 ④ 那条对拍是个恒真式，**④ 的 PASS 无效**。
    """
    print("\n⑦ 判别力自检：把 event_count 加 1 后，对拍必须报出差异")
    key = "source_id, tenant_id, ticket_id"
    silver_cols = (
        "current_status, current_priority, current_assignee, created_at, closed_at, "
        "event_count, last_event_at, last_event_type, pii"
    )
    tampered = (
        "ticket_current_status, ticket_current_priority, ticket_current_assignee, "
        "ticket_created_at, ticket_closed_at, ticket_event_count + 1, "
        "ticket_last_event_at, ticket_last_event_type, ticket_pii"
    )
    n = t.scalar(
        f"SELECT COUNT(*) FROM (SELECT DISTINCT {key}, {tampered} FROM {CATALOG}.mig.ticket_activity "
        f"EXCEPT SELECT {key}, {silver_cols} FROM {CATALOG}.silver.ticket_current)"
    )
    print(f"        篡改后比出的差异行数 = {n}（必须 > 0；等于 0 说明 ④ 是恒真式）")
    return ok("对拍有判别力（能发现人为注入的差异）", n > 0)


def main() -> int:
    print("=" * 72)
    print("mig 层 DoD：Spark 作业产出 vs 独立对照物")
    print("=" * 72)

    try:
        t = Trino()
        t.scalar("SELECT 1")
    except Exception as exc:  # noqa: BLE001
        print(f"  [FATAL] 连不上 Trino：{exc}")
        print("  先 make up")
        return 3

    if not check_presence(t):
        print("\n[结论] FAIL —— 表不可用或从没被写过，后面的对拍没有意义，先跑作业。")
        return 4

    results = [
        check_doc_asset(t),
        check_join_left_side(t),
        check_ticket_dim(t),
        check_derived(t),
        check_join_cardinality(t),
        # 放在最后：它验证的是上面那几项「有没有资格被信任」
        check_discrimination(t),
    ]

    print()
    if all(results):
        print(f"[结论] PASS —— {len(results)} 项对拍全部一致（{sum(results)}/{len(results)}）")
        return 0
    print(f"[结论] FAIL —— {results.count(False)} 项不一致")
    return 5


if __name__ == "__main__":
    sys.exit(main())

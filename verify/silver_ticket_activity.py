"""DoD：silver.ticket_activity 与对照物一致。

mig 层拆掉后，这张表由 SQLMesh 生成。本脚本替代原来的 m34_mig.py，
验证事件侧、工单维度、派生列、join 基数四项。
"""

from __future__ import annotations

import os
import sys

CATALOG = "iceberg"


class Trino:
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


def main() -> int:
    print("=" * 72)
    print("silver.ticket_activity DoD")
    print("=" * 72)

    try:
        t = Trino()
        t.scalar("SELECT 1")
    except Exception as exc:  # noqa: BLE001
        print(f"  [FATAL] 连不上 Trino：{exc}")
        return 3

    event_cols = (
        "event_id, schema_version, source_id, ingest_batch_id, ticket_id, "
        "event_type, tenant_id, priority, payload, occurred_at, ingested_at, pii, owner"
    )
    a = t.scalar(
        f"SELECT COUNT(*) FROM (SELECT {event_cols} FROM {CATALOG}.silver.ticket_activity "
        f"EXCEPT SELECT {event_cols} FROM {CATALOG}.bronze.ticket_event)"
    )
    b = t.scalar(
        f"SELECT COUNT(*) FROM (SELECT {event_cols} FROM {CATALOG}.bronze.ticket_event "
        f"EXCEPT SELECT {event_cols} FROM {CATALOG}.silver.ticket_activity)"
    )
    r1 = ok(f"事件侧双向 EXCEPT（silver→bronze={a}, bronze→silver={b}）", a == 0 and b == 0)

    key = "source_id, tenant_id, ticket_id"
    mig_dim = (
        "ticket_current_status, ticket_current_priority, ticket_current_assignee, "
        "ticket_created_at, ticket_closed_at, ticket_event_count, ticket_last_event_at, "
        "ticket_last_event_type, ticket_pii"
    )
    sil_dim = (
        "current_status, current_priority, current_assignee, created_at, closed_at, "
        "event_count, last_event_at, last_event_type, pii"
    )
    a = t.scalar(
        f"SELECT COUNT(*) FROM (SELECT DISTINCT {key}, {mig_dim} FROM {CATALOG}.silver.ticket_activity "
        f"EXCEPT SELECT {key}, {sil_dim} FROM {CATALOG}.silver.ticket_current)"
    )
    b = t.scalar(
        f"SELECT COUNT(*) FROM (SELECT {key}, {sil_dim} FROM {CATALOG}.silver.ticket_current "
        f"EXCEPT SELECT DISTINCT {key}, {mig_dim} FROM {CATALOG}.silver.ticket_activity)"
    )
    r2 = ok(f"工单维度双向 EXCEPT（silver→tc={a}, tc→silver={b}）", a == 0 and b == 0)

    bad_latest = t.scalar(
        f"SELECT COUNT(*) FROM ("
        f"  SELECT {key} FROM {CATALOG}.silver.ticket_activity GROUP BY 1, 2, 3 "
        f"  HAVING SUM(CASE WHEN is_latest_event THEN 1 ELSE 0 END) <> 1"
        f")"
    )
    bad_seq = t.scalar(
        f"SELECT COUNT(*) FROM ("
        f"  SELECT {key} FROM {CATALOG}.silver.ticket_activity GROUP BY 1, 2, 3 "
        f"  HAVING MIN(event_seq) <> 1 OR MAX(event_seq) <> COUNT(*) OR COUNT(DISTINCT event_seq) <> COUNT(*)"
        f")"
    )
    r3 = ok(f"派生列自洽（latest 违规 {bad_latest}，seq 违规 {bad_seq}）", bad_latest == 0 and bad_seq == 0)

    bronze_count = t.scalar(f"SELECT COUNT(*) FROM {CATALOG}.bronze.ticket_event")
    silver_count = t.scalar(f"SELECT COUNT(*) FROM {CATALOG}.silver.ticket_activity")
    r4 = ok(f"join 基数一致（bronze={bronze_count}, silver={silver_count}）", bronze_count == silver_count and bronze_count > 0)

    results = [r1, r2, r3, r4]
    print()
    if all(results):
        print(f"[结论] PASS —— {len(results)} 项全部一致")
        return 0
    print(f"[结论] FAIL —— {results.count(False)} 项不一致")
    return 5


if __name__ == "__main__":
    sys.exit(main())

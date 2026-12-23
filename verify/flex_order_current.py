"""DoD：flex 当前态（silver）与 raw change 表的最新态一致。

这不是与旧平台 change 表的等价对拍——测试库没有 binlog/change 表，当前只能做
**基表当前态 sanity**。它证明的是：

  ① 表被真写过：`$snapshots` / `$files` 都非 0，不是只看 `COUNT(*)`；
  ② `silver` 当前态 == `raw` change 表里每个 `(source_id, id)` 按 `change_seq` 取最新、排除 `op='d'` 与 `is_delete=0`；
  ③ 行数一致（不是「两边都空」的假绿）；
  ④ 判别力自检：把一个数值列 +1，对拍必须报差异。

列清单从 `information_schema` 取，不硬编码 57 个列名——加列时脚本不用改。

退出码：
  0  全过
  3  连不上 Trino
  4  表不存在 / 空壳
  5  对拍不一致
"""

from __future__ import annotations

import os
import sys

CATALOG = "iceberg"

# (silver 表, raw 表, 用来做判别力自检的数值列)
TABLES = (
    ("flex_order_current", "cm_flex_order_change", "is_terraces"),
    ("flex_order_renew_current", "cm_flex_order_renew_change", "is_finish"),
)


class Trino:
    def __init__(self) -> None:
        from trino.dbapi import connect

        self._conn = connect(
            host=os.environ.get("TRINO_HOST", "localhost"),
            port=int(os.environ.get("TRINO_PORT", "8080")),
            user=os.environ.get("TRINO_USER", "contexta"),
            catalog=CATALOG,
        )

    def rows(self, sql: str) -> list[tuple]:
        cur = self._conn.cursor()
        cur.execute(sql)
        return cur.fetchall()

    def scalar(self, sql: str) -> int:
        rows = self.rows(sql)
        return int(rows[0][0]) if rows else 0

    def one(self, sql: str):
        rows = self.rows(sql)
        return rows[0][0] if rows else None


def ok(label: str, good: bool, detail: str = "") -> bool:
    print(f"  {'PASS' if good else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return good


def columns(t: Trino, schema: str, table: str) -> str:
    value = t.one(f"""
        SELECT array_join(array_agg(column_name ORDER BY ordinal_position), ', ')
        FROM {CATALOG}.information_schema.columns
        WHERE table_schema = '{schema}' AND table_name = '{table}'
    """)
    if not value:
        raise RuntimeError(f"{schema}.{table} 不存在或没有列")
    return str(value)


def latest_sql(raw_table: str, cols: str) -> str:
    return f"""
        SELECT {cols}
        FROM (
          SELECT *, ROW_NUMBER() OVER (
            PARTITION BY source_id, id ORDER BY change_seq DESC
          ) AS rn
          FROM {CATALOG}.raw.{raw_table}
        ) t
        WHERE rn = 1 AND op <> 'd' AND COALESCE(is_delete, 0) = 0
    """


def check_table(t: Trino, silver_table: str, raw_table: str, tamper_col: str) -> bool:
    print(f"\n{silver_table} ↔ raw.{raw_table}")
    cols = columns(t, "silver", silver_table)

    # prod 下 silver.<model> 是 SQLMesh 的 view；物理表在 sqlmesh__silver 下，
    # 名字是 silver__<model>__<hash>。快照/文件数必须看物理表。
    physical = t.one(f"""
        SELECT table_name FROM {CATALOG}.information_schema.tables
        WHERE table_schema = 'sqlmesh__silver'
          AND table_name LIKE 'silver__{silver_table}__%'
        ORDER BY table_name DESC LIMIT 1
    """)
    if physical:
        snaps = t.scalar(
            f'SELECT COUNT(*) FROM {CATALOG}.sqlmesh__silver."{physical}$snapshots"'
        )
        files = t.scalar(
            f'SELECT COUNT(*) FROM {CATALOG}.sqlmesh__silver."{physical}$files"'
        )
    else:
        snaps = files = 0
    shell_ok = snaps > 0 and files > 0
    ok(f"被真写过（snapshots={snaps}, files={files}）", shell_ok)
    if not shell_ok:
        return False

    latest = latest_sql(raw_table, cols)
    silver_count = t.scalar(f"SELECT COUNT(*) FROM {CATALOG}.silver.{silver_table}")
    latest_count = t.scalar(f"SELECT COUNT(*) FROM ({latest})")
    counts_ok = silver_count == latest_count and silver_count > 0
    ok(f"行数一致（silver={silver_count}, raw 最新态={latest_count}）", counts_ok)

    silver_minus = t.scalar(
        f"SELECT COUNT(*) FROM (SELECT {cols} FROM {CATALOG}.silver.{silver_table} "
        f"EXCEPT {latest})"
    )
    raw_minus = t.scalar(
        f"SELECT COUNT(*) FROM ({latest} EXCEPT SELECT {cols} FROM {CATALOG}.silver.{silver_table})"
    )
    diff_ok = silver_minus == 0 and raw_minus == 0
    ok(f"双向 EXCEPT（silver→raw={silver_minus}, raw→silver={raw_minus}）", diff_ok)

    # 判别力自检：篡改一个数值列，必须比出差异。防「两边都空/都一个样」的假绿。
    # 测试数据里这些列可能全是 NULL，所以用 COALESCE(col, 0) + 1，确保一定有变化。
    tampered = ", ".join(
        f"COALESCE({c}, 0) + 1" if c == tamper_col else c for c in cols.split(", ")
    )
    tamper_diff = t.scalar(
        f"SELECT COUNT(*) FROM (SELECT {tampered} FROM {CATALOG}.silver.{silver_table} "
        f"EXCEPT {latest})"
    )
    ok(
        f"判别力自检（篡改 {tamper_col} 后差异={tamper_diff}，必须 > 0）",
        tamper_diff > 0,
    )

    return shell_ok and counts_ok and diff_ok and tamper_diff > 0


def main() -> int:
    print("=" * 72)
    print("flex 当前态 DoD：silver 产出 vs raw change 最新态")
    print("=" * 72)

    try:
        t = Trino()
        t.scalar("SELECT 1")
    except Exception as exc:  # noqa: BLE001
        print(f"  [FATAL] 连不上 Trino：{exc}")
        print("  先 make up")
        return 3

    results = []
    for silver_table, raw_table, tamper_col in TABLES:
        try:
            results.append(check_table(t, silver_table, raw_table, tamper_col))
        except Exception as exc:  # noqa: BLE001 - 表不存在/列取不到
            print(f"  [FATAL] {silver_table}: {type(exc).__name__}: {exc}")
            return 4

    print()
    if all(results):
        print(f"[结论] PASS —— {len(results)} 张表全部一致")
        return 0
    print(f"[结论] FAIL —— {results.count(False)} 张表不一致")
    return 5


if __name__ == "__main__":
    sys.exit(main())

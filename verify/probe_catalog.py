"""P0 探针：Trino × Nessie(REST catalog) 到底能不能用。

只验四件事，顺序不能换：
  1. CREATE SCHEMA        —— 元数据写得进去吗
  2. CREATE TABLE         —— 表能建吗
  3. CREATE VIEW          —— **这一步是重点**：nessie 类型的 catalog 不支持 view，
                             SQLMesh 靠 view 做环境隔离，所以这一条决定整个方案成不成立
  4. SELECT FROM view     —— 读得回来吗（顺便验 S3 通路）

退出码（脚本给 make 用的，别改成统一返回 0）：
  0  全过
  2  view 不支持 —— 必须当天改方案（换 hive_metastore，或 bronze 层手写物化），不许硬扛
  3  容器没起来 / 连不上 —— 先 make up，不是方案问题
  4  其它错误 —— 看原始输出

用法：
  python data-platform/verify/probe_catalog.py
  python data-platform/verify/probe_catalog.py --keep   # 保留探针建出来的表和视图
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "data-platform" / "infra" / "docker-compose.yml"

SCHEMA = "omni_probe"
TABLE = f"{SCHEMA}.probe_table"
VIEW = f"{SCHEMA}.probe_view"

STEPS = [
    ("① CREATE SCHEMA", f"CREATE SCHEMA IF NOT EXISTS iceberg.{SCHEMA}"),
    ("② CREATE TABLE", f"CREATE TABLE IF NOT EXISTS iceberg.{TABLE} (a bigint)"),
    ("③ CREATE VIEW", f"CREATE OR REPLACE VIEW iceberg.{VIEW} AS SELECT 1 AS x"),
    ("④ SELECT FROM VIEW", f"SELECT x FROM iceberg.{VIEW}"),
]

CLEANUP = [
    f"DROP VIEW IF EXISTS iceberg.{VIEW}",
    f"DROP TABLE IF EXISTS iceberg.{TABLE}",
    f"DROP SCHEMA IF EXISTS iceberg.{SCHEMA}",
]

INFRA_HINTS = re.compile(
    r"(Cannot connect|Connection refused|Name or service not known|"
    r"Container .* is not running|no such service|Is the docker daemon running)",
    re.I,
)
VIEW_HINTS = re.compile(
    r"(CREATE VIEW|view|VIEW).*(not support|unsupported|does not support|not allowed)",
    re.I | re.S,
)


def sh(args: list[str]) -> tuple[int, str]:
    proc = subprocess.run(args, capture_output=True, text=True)
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def trino(sql: str, timeout: int = 120) -> tuple[int, str]:
    return sh(
        [
            "docker", "compose", "-f", str(COMPOSE),
            "exec", "-T", "trino",
            "trino", "--execute", sql, "--output-format", "TSV",
        ]
    )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--keep", action="store_true", help="保留探针建出来的 schema/table/view")
    args = ap.parse_args()

    if not COMPOSE.exists():
        print(f"[FATAL] 找不到 compose 文件: {COMPOSE}")
        return 3

    code, _ = sh(["docker", "info", "--format", "{{.ServerVersion}}"])
    if code != 0:
        print("[FATAL] Docker daemon 没起来 —— 先打开 Docker Desktop")
        return 3

    print(f"探针目标: {COMPOSE.relative_to(ROOT)}\n")

    for label, sql in STEPS:
        print(f"{label}\n  SQL: {sql}")
        code, out = trino(sql)
        if code == 0:
            shown = out if out else "(ok, 无输出)"
            print(f"  → PASS  {shown}\n")
            continue

        print(f"  → FAIL\n  {out}\n")
        if INFRA_HINTS.search(out):
            print("结论：容器没起来或网络不通，不是方案问题。先 `make up` 再验。")
            return 3
        if VIEW_HINTS.search(out) or "VIEW" in sql.upper():
            print("结论：这个 catalog 建不了 view。")
            print("      当天做决定，二选一：")
            print("        A) 换 hive_metastore（保留 view，放弃 Nessie 的 branch/tag）")
            print("        B) 降级 bronze：Schema 不用 view，改手写物化 + 环境用命名空间隔离")
            print("      别硬扛——硬扛的代价是三周后重做建模层。")
            return 2
        return 4

    if not args.keep:
        for sql in CLEANUP:
            trino(sql)

    print("=" * 60)
    print("全过。地基成立：Trino 能连 Nessie，表能建，view 能建能读。")
    print("下一步：把这三条结论写进 ADR（catalog 选型定稿），再开 raw 表。")
    return 0


if __name__ == "__main__":
    sys.exit(main())

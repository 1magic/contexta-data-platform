"""P0 探针：Trino × Nessie(Iceberg REST catalog) 到底能不能用。

验的顺序不能换：
  0. 预检 Nessie 的 /iceberg/v1/config —— 能在跑任何 SQL 之前就告诉你 "warehouse 没配"，
     省掉 Trino 30 秒重试 + 一句没有任何信息量的 "Cannot obtain metadata"
  1. CREATE SCHEMA        —— 元数据写得进去吗
  2. CREATE TABLE         —— 表能建吗（会触发 Nessie 给 S3 签名）
  3. CREATE VIEW          —— **重点**：nessie 类型的 catalog 不支持 view，
                             SQLMesh 靠 view 做环境隔离，所以这一条决定整个方案成不成立
  4. SELECT FROM view     —— 读得回来吗（顺便验对象存储通路）

退出码（给 make 用的，别改成统一返回 0）：
  0  全过
  2  view 不支持 —— 当天改方案（换 hive_metastore，或 bronze 层手写物化），不许硬扛
  3  容器没起来 / 连不上 —— 先 make up，不是方案问题
  5  Nessie catalog 配置缺东西（warehouse / S3 凭据）—— 改 compose 的 env，不是方案问题
  4  其它 —— 看原始输出

用法：
  python data-platform/verify/probe_catalog.py
  python data-platform/verify/probe_catalog.py --keep   # 保留探针建出来的 schema/table/view
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "data-platform" / "infra" / "docker-compose.yml"
# 端口跟栈走（测试栈是 19121）。写死 19120 的后果：`make probe STACK=test` 探的是**生产**
# 的 catalog，然后报绿 —— 而它一点也没验到测试栈能不能建 view。
NESSIE_URL = f"http://localhost:{os.environ.get('NESSIE_PORT', '19120')}"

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
CATALOG_CFG_HINTS = re.compile(
    r"(No default-warehouse configured|"
    r"cannot be associated with any configured object storage location|"
    r"Missing access key and secret|"
    r"No warehouse configured|"
    r"Unknown catalog)",
    re.I,
)
VIEW_HINTS = re.compile(
    r"(view).*(not support|unsupported|does not support|not allowed|unknown|not implemented)",
    re.I | re.S,
)


def sh(args: list[str]) -> tuple[int, str]:
    proc = subprocess.run(args, capture_output=True, text=True)
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def trino(sql: str) -> tuple[int, str]:
    return sh(
        [
            "docker", "compose", "-f", str(COMPOSE),
            "exec", "-T", "trino",
            "trino", "--execute", sql, "--output-format", "TSV",
        ]
    )


def preflight_nessie() -> int:
    """跑 SQL 之前先看 Nessie 的 Iceberg REST 端点活没活、view 端点有没有。"""
    print("⓪ Nessie /iceberg/v1/config")
    try:
        with urllib.request.urlopen(f"{NESSIE_URL}/iceberg/v1/config", timeout=10) as resp:
            body = json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")
        print(f"  → FAIL http {e.code}\n  {detail[:400]}\n")
        if "default-warehouse" in detail:
            print("结论：Nessie 没配 default-warehouse，Trino 只会看到 Cannot obtain metadata。")
            print("      在 compose 的 nessie.environment 里补：")
            print("        NESSIE_CATALOG_DEFAULT_WAREHOUSE=warehouse")
            print("        NESSIE_CATALOG_WAREHOUSES_WAREHOUSE_LOCATION=s3://<bucket>/warehouse")
            print("        （>= 0.91.2 才有 default-options 这层前缀，更早的版本没有）")
        return 5
    except (urllib.error.URLError, TimeoutError, OSError):
        print("  → FAIL 连不上 Nessie")
        print("结论：容器没起来。先 `make up`，再看 `make health`。")
        return 3

    endpoints = body.get("endpoints", [])
    view_eps = [e for e in endpoints if "/views" in e]
    warehouse = body.get("defaults", {}).get("warehouse", "<未设置>")
    print(f"  → PASS  warehouse={warehouse}")
    print(f"          端点 {len(endpoints)} 个，其中 views 相关 {len(view_eps)} 个")
    if not view_eps:
        print("  ⚠ 端点表里没有 /views —— 这个 catalog 大概率建不了 view，③ 会失败。")
        print("    可以现在就决定换方案，不必等它跑完。")
    print()
    return 0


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

    rc = preflight_nessie()
    if rc != 0:
        return rc

    for label, sql in STEPS:
        print(f"{label}\n  SQL: {sql}")
        code, out = trino(sql)
        if code == 0:
            print(f"  → PASS  {out or '(ok, 无输出)'}\n")
            continue

        print(f"  → FAIL\n  {out}\n")
        if INFRA_HINTS.search(out):
            print("结论：容器没起来或网络不通，不是方案问题。先 `make up` 再验。")
            return 3
        if CATALOG_CFG_HINTS.search(out):
            print("结论：Nessie catalog 配置缺东西（不是方案问题）。常查两处：")
            print("  ① NESSIE_CATALOG_DEFAULT_WAREHOUSE / NESSIE_CATALOG_WAREHOUSES_<name>_LOCATION 没配")
            print("  ② S3 凭据没传进去：access-key 是嵌套结构，写 ACCESS_KEY_NAME=xxx 无效，")
            print("     要用 secret 间接引用：")
            print("       NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_ACCESS_KEY=urn:nessie-secret:quarkus:ctxs3")
            print("       CTXS3_NAME=... / CTXS3_SECRET=...")
            return 5
        if VIEW_HINTS.search(out) or "VIEW" in sql.upper():
            print("结论：这个 catalog 建不了 view。当天做决定，二选一：")
            print("  A) 换 hive_metastore（保留 view，放弃 Nessie 的 branch/tag）")
            print("  B) 降级 bronze（手写物化 + 环境用命名空间隔离）")
            print("别硬扛——硬扛的代价是三周后重做建模层。")
            return 2
        print("提示：真因通常在 trino 侧日志里：`make logs s=trino | grep -A5 'Caused by'`。")
        return 4

    if not args.keep:
        for sql in CLEANUP:
            trino(sql)

    print("=" * 60)
    print("全过。地基成立：Trino 能连 Nessie，表能建，view 能建能读。")
    print("下一步：把结论写进 ADR（catalog 选型定稿），再开 raw 表。")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""PG 侧结构迁移。**data-platform 独占 DDL**，data-model 不允许出现在这个目录。

设计上刻意做得比 alembic 简单，因为这一层要的只有三件事：
  1. 顺序执行、幂等；
  2. 谁跑过、什么时候跑的、跑的是哪一版文件（checksum）；
  3. **已应用的迁移文件被改动就报错** —— 否则别人的库和你的库会悄悄长得不一样。

第 3 条是这个脚本存在的真正理由。前两条 alembic 也有，但 alembic 允许你改历史迁移
而不报警，这在多人/多环境里是最常见的「在我机器上是对的」。

用法：
    python data-platform/infra/migrate.py            # 应用未应用的迁移
    python data-platform/infra/migrate.py --status   # 只看状态，不执行
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import sys
from pathlib import Path

import psycopg

HERE = Path(__file__).resolve().parent
MIGRATIONS_DIR = HERE / "migrations"

# 记账表放独立 schema，不占用 ops（ops 是业务结构，不是迁移工具的地盘）
BOOTSTRAP = """
CREATE SCHEMA IF NOT EXISTS mig;
CREATE TABLE IF NOT EXISTS mig.schema_migration (
    version    text        PRIMARY KEY,
    checksum   text        NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
);
"""

FILENAME_RE = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")


def db_params() -> dict[str, object]:
    return {
        "host": os.environ.get("PG_HOST", "localhost"),
        "port": int(os.environ.get("PG_PORT", "5432")),
        "user": os.environ.get("PG_USER", "contexta"),
        "password": os.environ.get("PG_PASSWORD", "contexta_dev"),
        "dbname": os.environ.get("PG_DATABASE", "contexta"),
    }


def collect() -> list[tuple[str, Path]]:
    """按文件名序号排序。序号重复直接失败——顺序错了比报错更难查。"""
    found: list[tuple[str, Path]] = []
    seen: dict[str, str] = {}
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        m = FILENAME_RE.match(path.name)
        if not m:
            raise SystemExit(f"[FATAL] 迁移文件名不合规（要 0001_xxx.sql）: {path.name}")
        seq = m.group(1)
        if seq in seen:
            raise SystemExit(f"[FATAL] 迁移序号重复: {seq} ← {seen[seq]} / {path.name}")
        seen[seq] = path.name
        found.append((path.stem, path))
    return found


def render(sql: str) -> str:
    """密码不在 SQL 文件里，避免明文进版本库。"""
    pwd = os.environ.get("MODEL_DB_PASSWORD", "contexta_model_dev")
    return sql.replace("__MODEL_PASSWORD__", pwd)


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--status", action="store_true", help="只打印状态，不执行")
    args = ap.parse_args()

    migrations = collect()
    if not migrations:
        print(f"[FATAL] {MIGRATIONS_DIR} 里没有迁移文件")
        return 1

    try:
        conn = psycopg.connect(**db_params(), autocommit=True)
    except psycopg.OperationalError as e:
        print(f"[FATAL] 连不上 PG：{str(e).strip()}")
        print("       先 `make up`，再看 `make health`。")
        return 3

    with conn:
        conn.execute(BOOTSTRAP)
        applied = {
            row[0]: (row[1], row[2])
            for row in conn.execute(
                "SELECT version, checksum, applied_at FROM mig.schema_migration"
            ).fetchall()
        }

        drift: list[str] = []
        pending: list[tuple[str, Path, str]] = []

        for version, path in migrations:
            body = render(path.read_text())
            digest = sha(body)
            if version in applied:
                old_digest, _ = applied[version]
                if old_digest != digest:
                    drift.append(
                        f"  {path.name}：已应用版本 {old_digest[:12]} ≠ 当前文件 {digest[:12]}"
                    )
            else:
                pending.append((version, path, body))

        if drift:
            print("[FATAL] 已应用的迁移被改动过 —— 别人的库和你的库已经不一样了。")
            print("\n".join(drift))
            print("\n正确做法：新增一个 000N_xxx.sql 写 ALTER，不要回头改历史迁移。")
            print("（确认是本地试验库、要强行覆盖：删掉 mig.schema_migration 里对应行再跑）")
            return 6

        if args.status:
            print(f"已应用 {len(applied)} 个 / 共 {len(migrations)} 个")
            for version, path in migrations:
                mark = "applied" if version in applied else "PENDING"
                print(f"  [{mark:8}] {path.name}")
            return 0

        if not pending:
            print(f"没有待应用的迁移（共 {len(applied)} 个已应用）。")
            return 0

        for version, path, body in pending:
            print(f"→ {path.name}")
            try:
                conn.execute(body)
            except psycopg.Error as e:
                print(f"  [FAIL] {str(e).strip()[:500]}")
                print("  （PSQL 会整段回滚这一条吗？不会——autocommit 下按语句生效。"
                      "所以迁移要写成可重入的：IF NOT EXISTS / OR REPLACE。）")
                return 4
            conn.execute(
                "INSERT INTO mig.schema_migration (version, checksum) VALUES (%s, %s)",
                (version, sha(body)),
            )
            print("  [OK]")

    print(f"\n完成，本次应用 {len(pending)} 个。")
    return 0


if __name__ == "__main__":
    sys.exit(main())

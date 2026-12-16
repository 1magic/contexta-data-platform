"""PG 侧结构迁移。**data-platform 独占 DDL**，data-model 不允许出现在这个目录。

设计上刻意做得比 alembic 简单，因为这一层要的只有三件事：
  1. 顺序执行、幂等；
  2. 谁跑过、什么时候跑的、跑的是哪一版文件（checksum）；
  3. **已应用的迁移文件被改动就报错** —— 否则别人的库和你的库会悄悄长得不一样。

第 3 条是这个脚本存在的真正理由。前两条 alembic 也有，但 alembic 允许你改历史迁移
而不报警，这在多人/多环境里是最常见的「在我机器上是对的」。

checksum 算在**模板原文**上，不算渲染后的 SQL（见 `digest()`）。含密码会让「轮换密码」
伪装成「有人改了历史迁移」—— 这个坑真踩过，别再退回去。

用法：
    python data-platform/infra/migrate.py            # 应用未应用的迁移
    python data-platform/infra/migrate.py --status   # 只看状态，不执行
    python data-platform/infra/migrate.py --digest   # 只打模板哈希（不连库，用于手工重记旧口径记录）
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

# 迁移文件里的密码占位符。写成常量而不是散在字符串里 —— 它同时决定「哪些字节算进 checksum」，
# 漏改一处就会出现「有的迁移按模板算、有的按渲染算」，比不改更糟。
PASSWORD_PLACEHOLDER = "__MODEL_PASSWORD__"
OBSERVER_PASSWORD_PLACEHOLDER = "__OBSERVER_PASSWORD__"
QUERY_PASSWORD_PLACEHOLDER = "__QUERY_PASSWORD__"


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
    """密码不在 SQL 文件里，避免明文进版本库。

    ⚠️ 渲染结果**只用来执行，不用来算 checksum**。见 `digest()`。
    """
    pwd = os.environ.get("MODEL_DB_PASSWORD", "contexta_model_dev")
    obs_pwd = os.environ.get("OBSERVER_DB_PASSWORD", "contexta_observer_dev")
    query_pwd = os.environ.get("QUERY_DB_PASSWORD", "contexta_query_dev")
    return (
        sql.replace(PASSWORD_PLACEHOLDER, pwd)
        .replace(OBSERVER_PASSWORD_PLACEHOLDER, obs_pwd)
        .replace(QUERY_PASSWORD_PLACEHOLDER, query_pwd)
    )


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def digest(raw: str) -> str:
    """对**模板原文**算 checksum，不对渲染后的 SQL 算。

    为什么必须这样（这是踩过的坑）：渲染会把密码拌进正文，而密码来自环境变量。
    口径一旦含密码，**轮换 MODEL_DB_PASSWORD 就等于宣布「所有已应用迁移都被改过」** ——
    报错文案（「谁动了历史迁移」）和真实原因（什么都没动，只换了个密码）完全对不上，
    排查方向一开始就是错的。

    checksum 要回答的问题只有一个：**产出这份 DDL 的文件，还是当初那份吗？**
    密码是编译期输入，不是文件的一部分，不该进这个哈希。

    代价说清楚：模板口径**看不出**「换了密码后新库与老库的角色密码不同」。但那本来就
    不是这个脚本的职责 —— 密码漂移该由 `ALTER ROLE` 迁移显式表达，不该靠 checksum 撞出来。
    """
    return sha(raw)


def legacy_digest(raw: str) -> str:
    """旧口径（含当前密码的渲染结果）的哈希，只用于**认领历史记录**。

    历史记录是旧口径写下的，升级口径时必须能证明「文件没改过」才敢重写那行。
    能证明的情形：`旧记录 == sha(render(raw, 当前密码))`。
    不能证明的情形：密码在应用之后轮换过 —— 那种情况只能报 drift 并让人判断（见 drift 提示）。
    """
    return sha(render(raw))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--status", action="store_true", help="只打印状态，不执行")
    ap.add_argument(
        "--digest",
        action="store_true",
        help="只打印每个迁移文件的模板哈希（不连库，用于人工重记旧口径记录）",
    )
    args = ap.parse_args()

    migrations = collect()
    if not migrations:
        print(f"[FATAL] {MIGRATIONS_DIR} 里没有迁移文件")
        return 1

    if args.digest:
        # 不连库：这个分支的用途是「库里的记录是旧口径、需要人工重写」，
        # 那种时候往往正是不想动库的时候。给个能直接复制的值，比让人自己拼命令可靠。
        for version, path in migrations:
            print(f"{digest(path.read_text())}  {path.name}")
        return 0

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
        upgraded: list[str] = []

        for version, path in migrations:
            raw = path.read_text()
            current = digest(raw)
            if version in applied:
                old_digest, _ = applied[version]
                if old_digest == current:
                    continue
                # 旧口径记录（含密码的渲染结果）：能证明文件没改，就顺手重写成模板口径。
                # 「能证明」= 老哈希正好等于当前密码渲染出来的哈希；差一个字节都不认。
                if old_digest == legacy_digest(raw):
                    conn.execute(
                        "UPDATE mig.schema_migration SET checksum = %s WHERE version = %s",
                        (current, version),
                    )
                    upgraded.append(f"  {path.name}：{old_digest[:12]} → {current[:12]}（口径升级）")
                    continue
                drift.append(
                    f"  {path.name}：已应用版本 {old_digest[:12]} ≠ 当前文件 {current[:12]}"
                )
            else:
                pending.append((version, path, raw))

        if upgraded:
            print(f"[UPGRADE] {len(upgraded)} 个历史记录的 checksum 从「渲染后」改成「模板原文」口径：")
            print("\n".join(upgraded))
            print("          文件内容未变动（老哈希 == 当前密码渲染结果），只是换了计算口径。\n")

        if drift:
            print("[FATAL] 已应用的迁移被改动过 —— 别人的库和你的库已经不一样了。")
            print("\n".join(drift))
            print("\n正确做法：新增一个 000N_xxx.sql 写 ALTER，不要回头改历史迁移。")
            print("（确认是本地试验库、要强行覆盖：删掉 mig.schema_migration 里对应行再跑）")
            print("\n另一种可能：这些行是**旧口径**（含密码的渲染结果）写下的，而密码在那之后轮换过 ——")
            print("那种情况文件其实没改，只是无法自证。核对 git status 干净后，用下面的值重记：")
            print("  python data-platform/infra/migrate.py --digest     # 打出每个文件的模板哈希")
            print("  UPDATE mig.schema_migration SET checksum = '<上面那个值>' WHERE version = '<版本>';")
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

        for version, path, raw in pending:
            print(f"→ {path.name}")
            # 记账用模板哈希（口径见 digest()），执行用渲染结果 —— 两者**故意**分开：
            # 同一个文件，环境不同则执行内容不同，但记忆必须是同一个。
            body = render(raw)
            try:
                conn.execute(body)
            except psycopg.Error as e:
                print(f"  [FAIL] {str(e).strip()[:500]}")
                print("  （PSQL 会整段回滚这一条吗？不会——autocommit 下按语句生效。"
                      "所以迁移要写成可重入的：IF NOT EXISTS / OR REPLACE。）")
                return 4
            conn.execute(
                "INSERT INTO mig.schema_migration (version, checksum) VALUES (%s, %s)",
                (version, digest(raw)),
            )
            print("  [OK]")

    print(f"\n完成，本次应用 {len(pending)} 个。")
    return 0


if __name__ == "__main__":
    sys.exit(main())

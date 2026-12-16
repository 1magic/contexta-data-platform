"""P0：共享测试湖仓下 SQLMesh 环境沙箱隔离验证（ADR 0014 D5）。

要回答的问题：在同一个 catalog/state 上，对 `dev_p0` 环境做一次 restate，
会不会改写 `prod` 环境读者看到的数据？

步骤：
  1. 确保 prod 环境已 apply，并读取 `iceberg.bronze.doc_asset` 的完整内容快照；
  2. 对 `dev_p0` 环境做 `--restate-model bronze.doc_asset` 的 plan apply；
  3. 再读一次 prod 视图，内容必须逐行不变。

退出码：0 通过（隔离成立）/ 3 环境没起 / 4 隔离失败 / 5 SQLMesh 失败。
"""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
import tempfile
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = Path(os.environ.get("CONTEXTA_MODEL_REPO", CTX / "data-model")).resolve()
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

from runtime.sqlmesh.compose import compose_project  # noqa: E402
from runtime.sqlmesh.spark_env import DEFAULT_JARS  # noqa: E402,F401

WRAPPER = PLATFORM / "runtime" / "sqlmesh" / "sqlmesh_patched.py"
TABLE = "iceberg.bronze.doc_asset"


def connect():
    import trino

    return trino.dbapi.connect(
        host=os.environ.get("CONTEXTA_TRINO_HOST", os.environ.get("TRINO_HOST", "localhost")),
        port=int(os.environ.get("CONTEXTA_TRINO_PORT", os.environ.get("TRINO_PORT", "8080"))),
        user=os.environ.get("CONTEXTA_TRINO_USER", "contexta"),
        catalog=os.environ.get("CONTEXTA_TRINO_CATALOG", "iceberg"),
    )


def query(sql: str) -> list[tuple]:
    with connect() as conn:
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall()


def table_snapshot(sql: str) -> tuple[int, str]:
    rows = [tuple(repr(v) for v in row) for row in query(f"SELECT * FROM {sql}")]
    rows.sort()
    digest = hashlib.sha256("\n".join("|".join(r) for r in rows).encode()).hexdigest()
    return len(rows), digest


def plan(project: Path, *args: str) -> tuple[int, str]:
    cmd = [sys.executable, str(WRAPPER), "plan", *args]
    print("$ " + " ".join(cmd), flush=True)
    proc = subprocess.run(cmd, cwd=str(project), capture_output=True, text=True, timeout=1200)
    out = (proc.stdout or "") + (proc.stderr or "")
    print(out[-3000:])
    return proc.returncode, out


def main() -> int:
    if not DATA_MODEL.is_dir():
        print(f"[FATAL] 找不到模型仓：{DATA_MODEL}")
        return 3
    try:
        if query("SELECT 1")[0][0] != 1:
            print("[FATAL] Trino 连不上")
            return 3
    except Exception as exc:  # noqa: BLE001
        print(f"[FATAL] Trino 连不上：{type(exc).__name__}: {exc}")
        return 3

    project = Path(tempfile.mkdtemp(prefix="contexta-p0-"))
    try:
        compose_project(DATA_MODEL, project)
        # 1) prod baseline：只回填 bronze.doc_asset（避开 Spark 模型执行）
        rc, out = plan(
            project,
            "prod",
            "--auto-apply",
            "--no-prompts",
            "--backfill-model",
            "bronze.doc_asset",
        )
        if rc != 0:
            print("[FATAL] prod baseline plan 失败")
            return 5
        try:
            n_before, h_before = table_snapshot(TABLE)
        except Exception as exc:  # noqa: BLE001
            print(f"[FATAL] 读 prod 视图失败：{type(exc).__name__}: {exc}")
            return 3
        print(f"prod baseline: {TABLE} rows={n_before} sha={h_before}")
        if n_before == 0:
            print("[FATAL] prod 表是空的，P0 无法证明隔离（先保证测试数据已接入）")
            return 4

        # 2) 沙箱环境 restate
        rc, out = plan(
            project,
            "dev_p0",
            "--auto-apply",
            "--no-prompts",
            "--restate-model",
            "bronze.doc_asset",
        )
        if rc != 0:
            print("[FATAL] dev_p0 restate 失败")
            return 5

        # 3) prod 视图必须一字不变
        n_after, h_after = table_snapshot(TABLE)
        print(f"prod after dev restate: rows={n_after} sha={h_after}")
        if (n_before, h_before) != (n_after, h_after):
            print("[FAIL] 沙箱 restate 改变了 prod 视图内容 —— SQLMesh 环境隔离不成立")
            return 4

        try:
            schemas = query(
                "SELECT table_schema, table_name, table_type FROM iceberg.information_schema.tables "
                "WHERE table_schema LIKE '%dev_p0%' OR table_name LIKE '%dev_p0%' ORDER BY 1, 2"
            )
            print("dev_p0 objects:", schemas[:20])
        except Exception as exc:  # noqa: BLE001
            print(f"（检查 dev 对象时出错，忽略：{exc}）")

        print("PASS: dev_p0 restate 未改变 prod 视图（SQLMesh 环境隔离成立）")
        return 0
    finally:
        import shutil

        shutil.rmtree(project, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

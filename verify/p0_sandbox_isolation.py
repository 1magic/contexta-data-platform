"""P0：共享测试湖仓下 SQLMesh 环境沙箱隔离验证（ADR 0014 D5）。

要回答的问题：在同一个 catalog/state 上，对 `dev_p0` 环境做一次 restate，
会不会改写 `prod` 环境读者看到的数据？

为了让 P0 只测「SQLMesh 环境语义 + 平台配置」，不牵扯完整模型包的 Spark 模型，
脚本会合成一个最小 SQLMesh 工程（单模型 `bronze.p0_sandbox_asset`，读
`iceberg.raw.doc_asset`），走平台同一份 config_template：

  1. prod 环境 apply，读取 `iceberg.bronze.p0_sandbox_asset` 的完整内容快照；
  2. 对 `dev_p0` 环境做 `--restate-model bronze.p0_sandbox_asset` 的 plan apply；
  3. 再读一次 prod 视图，内容必须逐行不变。

退出码：0 通过（隔离成立）/ 3 环境没起 / 4 隔离失败 / 5 SQLMesh 失败。
"""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

PLATFORM = Path(__file__).resolve().parents[1]
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

from runtime.sqlmesh.compose import compose_project  # noqa: E402

WRAPPER = PLATFORM / "runtime" / "sqlmesh" / "sqlmesh_patched.py"
MODEL_NAME = "bronze.p0_sandbox_asset"
TABLE = f"iceberg.{MODEL_NAME}"

MODEL_SQL = f"""MODEL (
  name {MODEL_NAME},
  kind FULL,
  description 'P0 沙箱隔离探针模型（临时工程内生成，不进版本库）'
);

SELECT
  asset_id,
  title,
  lang,
  source_id
FROM iceberg.raw.doc_asset
"""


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


def build_mini_repo(repo: Path) -> None:
    model_path = repo / "sqlmesh" / "models" / "bronze" / "p0_sandbox_asset.sql"
    model_path.parent.mkdir(parents=True, exist_ok=True)
    model_path.write_text(MODEL_SQL, encoding="utf-8")
    manifest = {
        "schema_version": 1,
        "package": "p0-sandbox",
        "version": "0.0.1",
        "inputs": ["raw.doc_asset"],
        "outputs": [{"name": MODEL_NAME}],
    }
    (repo / "manifest.yaml").write_text(
        yaml.safe_dump(manifest, allow_unicode=True, sort_keys=False), encoding="utf-8"
    )


def main() -> int:
    try:
        if query("SELECT 1")[0][0] != 1:
            print("[FATAL] Trino 连不上")
            return 3
    except Exception as exc:  # noqa: BLE001
        print(f"[FATAL] Trino 连不上：{type(exc).__name__}: {exc}")
        return 3

    tmp = Path(tempfile.mkdtemp(prefix="contexta-p0-"))
    try:
        mini_repo = tmp / "mini-repo"
        build_mini_repo(mini_repo)
        project = tmp / "project"
        compose_project(mini_repo, project)

        # 1) prod baseline
        rc, _ = plan(project, "prod", "--auto-apply", "--no-prompts")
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

        # 2) 创建 dev_p0 环境（从 prod）
        rc, _ = plan(project, "dev_p0", "--auto-apply", "--no-prompts", "--include-unmodified")
        if rc != 0:
            print("[FATAL] dev_p0 环境创建失败")
            return 5

        # 3) 在 dev 环境改模型（LIMIT 5）→ 产生独立版本与新物理表
        model_file = project / "sqlmesh" / "models" / "bronze" / "p0_sandbox_asset.sql"
        model_file.write_text(
            MODEL_SQL.replace(
                "FROM iceberg.raw.doc_asset",
                "FROM iceberg.raw.doc_asset\nORDER BY asset_id\nLIMIT 5",
            ),
            encoding="utf-8",
        )
        rc, _ = plan(project, "dev_p0", "--auto-apply", "--no-prompts")
        if rc != 0:
            print("[FATAL] dev_p0 改模型 plan 失败")
            return 5

        n_mid, h_mid = table_snapshot(TABLE)
        print(f"prod after dev change: rows={n_mid} sha={h_mid}")
        if (n_before, h_before) != (n_mid, h_mid):
            print("[FAIL] dev 环境改模型改变了 prod 视图 —— 隔离不成立")
            return 4
        dev_count = query("SELECT count(*) FROM iceberg.bronze__dev_p0.p0_sandbox_asset")[0][0]
        print(f"dev_p0 view rows={dev_count} (prod rows={n_before})")
        if dev_count == n_before:
            print("[WARN] dev_p0 视图与 prod 行数相同，可能没有真正隔离/生效")

        # 4) 对 dev 新版本做 restate，prod 视图仍必须不变
        rc, out = plan(
            project,
            "dev_p0",
            "--auto-apply",
            "--no-prompts",
            "--restate-model",
            MODEL_NAME,
        )
        if rc != 0:
            print("[FATAL] dev_p0 restate 失败")
            return 5
        if "Cannot restate model" in out:
            print("[FAIL] SQLMesh 拒绝了 dev restate（与预期不符）")
            return 5

        n_after, h_after = table_snapshot(TABLE)
        print(f"prod after dev restate: rows={n_after} sha={h_after}")
        if (n_before, h_before) != (n_after, h_after):
            print("[FAIL] 沙箱 restate 改变了 prod 视图内容 —— SQLMesh 环境隔离不成立")
            return 4

        try:
            schemas = query(
                "SELECT table_schema, table_name, table_type FROM iceberg.information_schema.tables "
                "WHERE table_schema LIKE '%dev_p0%' OR table_name LIKE '%dev_p0%' "
                "OR table_name LIKE '%p0_sandbox_asset%' ORDER BY 1, 2"
            )
            print("p0 objects:", schemas[:30])
        except Exception as exc:  # noqa: BLE001
            print(f"（检查 dev 对象时出错，忽略：{exc}）")

        print("PASS: dev_p0 restate 未改变 prod 视图（SQLMesh 环境隔离成立）")
        return 0
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

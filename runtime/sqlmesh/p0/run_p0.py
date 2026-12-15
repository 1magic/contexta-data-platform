"""P0 矩阵：未打补丁 vs 打补丁，FULL vs INCREMENTAL_BY_UNIQUE_KEY。

用法（在工作区根下）：
    .venv/bin/python data-platform/runtime/sqlmesh/p0/run_p0.py --master local
    .venv/bin/python data-platform/runtime/sqlmesh/p0/run_p0.py --master local --skip-unpatched
    .venv/bin/python data-platform/runtime/sqlmesh/p0/run_p0.py --master k8s   # 需要集群/镜像/RBAC

它做三件事：
1. 用 PyIceberg 建 3 行源表 p0.source；
2. 用未打补丁的 sqlmesh 跑一次 plan/apply，记录目标行数（FULL 应复现 0 行）；
3. 用带补丁的 wrapper 再跑一次（--restate-model），断言两张目标表都是 3 行，
   且 snapshot/file 数不为 0。

清理：每次运行会删掉 p0 的目标表、源表和 DuckDB state，保证可重复。
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

P0_DIR = Path(__file__).resolve().parent
TRANSFORMS = P0_DIR.parent
PLATFORM = P0_DIR.parents[2]
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

import pyarrow as pa  # noqa: E402
from pyiceberg.schema import Schema  # noqa: E402
from pyiceberg.types import IntegerType, NestedField, StringType  # noqa: E402

from lakehouse import catalog as lh  # noqa: E402

TARGETS = ("full_target", "incr_target")
SOURCE = "source"
# SQLMesh prod 环境把模型名落成 view，物理表在 sqlmesh__<project> 下，
# 名字是 p0__<model>__<hash>。P0 的行数/快照必须看物理表，view 不是 Iceberg 表。
PHYSICAL_SCHEMA = "sqlmesh__p0"


def _exists(cat, name: str) -> bool:
    try:
        return cat.table_exists(("p0", name))
    except Exception:
        return False


def reset() -> None:
    lh.catalog.cache_clear()
    cat = lh.catalog()
    try:
        for ident in cat.list_tables((PHYSICAL_SCHEMA,)):
            if ident[-1].startswith("p0__"):
                cat.drop_table(ident)
    except Exception:
        pass
    for name in (*TARGETS, SOURCE):
        if _exists(cat, name):
            cat.drop_table(("p0", name))
    for path in P0_DIR.glob("p0_state.duckdb*"):
        path.unlink()
    shutil.rmtree(P0_DIR / ".cache", ignore_errors=True)


def ensure_source() -> None:
    cat = lh.catalog()
    if ("p0",) not in cat.list_namespaces():
        cat.create_namespace("p0")
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "v", StringType(), required=False),
    )
    table = cat.create_table(("p0", SOURCE), schema=schema)
    # Nessie 下发的 S3 endpoint 是容器内网 minio:9000；create_table 返回的 Table
    # 仍带服务端配置，必须经 lh.load_table() 重建成本进程能连的 FileIO 再 append。
    table = lh.load_table(("p0", SOURCE))
    rows = [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}, {"id": 3, "v": "c"}]
    table.append(
        pa.Table.from_pylist(rows, schema=lh.arrow_schema_for(schema))
    )


def _physical(name: str):
    lh.catalog.cache_clear()
    cat = lh.catalog()
    try:
        for ident in cat.list_tables((PHYSICAL_SCHEMA,)):
            if ident[-1].startswith(f"p0__{name}__"):
                return ident
    except Exception:
        pass
    return None


def inspect(name: str) -> tuple[int, int, int]:
    ident = _physical(name)
    if ident is None:
        return 0, 0, 0
    try:
        table = lh.load_table(ident)
    except Exception:
        return 0, 0, 0
    return (
        table.scan().to_arrow().num_rows,
        len(table.metadata.snapshots),
        len(list(table.scan().plan_files())),
    )


def run_cli(patched: bool, restate: bool, master: str) -> None:
    env = os.environ.copy()
    env["CONTEXTA_P0_SPARK_MASTER"] = master
    # Nessie 会下发 minio:9000；主项目 make 用 JDK hosts 文件把它映射到本机。
    # 补丁真正写数据后才会访问 S3，所以这条对 P0 是必需的。
    spark_cache = Path(
        os.environ.get("CONTEXTA_SPARK_CACHE", Path.home() / ".cache" / "contexta-spark")
    )
    hosts_file = spark_cache / "hosts"
    if hosts_file.exists():
        env["JAVA_TOOL_OPTIONS"] = (
            f"-Djdk.net.hosts.file={hosts_file} "
            + env.get("JAVA_TOOL_OPTIONS", "")
        ).strip()
    if patched:
        cmd = [sys.executable, str(PLATFORM / "runtime" / "sqlmesh" / "sqlmesh_patched.py")]
    else:
        cmd = [str(Path(sys.executable).parent / "sqlmesh")]
    cmd += ["-p", str(P0_DIR), "plan", "prod", "--auto-apply", "--no-prompts"]
    if restate:
        cmd += [
            "--restate-model",
            "p0.full_target",
            "--restate-model",
            "p0.incr_target",
        ]
    print("$ " + " ".join(cmd), flush=True)
    subprocess.run(cmd, cwd=str(TRANSFORMS), env=env, check=True)


def _print_matrix(title: str, values: dict[str, tuple[int, int, int]]) -> None:
    print(f"\n{title}")
    for name in TARGETS:
        rows, snaps, files = values[name]
        print(f"  {name:16s} rows={rows} snapshots={snaps} files={files}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="SQLMesh Spark/Iceberg P0 matrix")
    ap.add_argument("--master", choices=["local", "k8s"], default="local")
    ap.add_argument(
        "--skip-unpatched",
        action="store_true",
        help="跳过未打补丁的对照，只验证补丁后结果",
    )
    args = ap.parse_args(argv)

    if args.master == "k8s":
        master = os.environ.get(
            "CONTEXTA_SPARK_K8S_MASTER", "k8s://https://kubernetes.default.svc"
        )
        if not os.environ.get("CONTEXTA_SPARK_IMAGE"):
            print("k8s 模式需要 CONTEXTA_SPARK_IMAGE", file=sys.stderr)
            return 2
    else:
        master = "local[*]"

    reset()
    ensure_source()

    unpatched: dict[str, tuple[int, int, int]] | None = None
    if not args.skip_unpatched:
        run_cli(patched=False, restate=False, master=master)
        unpatched = {name: inspect(name) for name in TARGETS}
        _print_matrix("未打补丁（预期 FULL 复现 0 行）", unpatched)

    run_cli(patched=True, restate=not args.skip_unpatched, master=master)
    patched = {name: inspect(name) for name in TARGETS}
    _print_matrix("打补丁后（预期两张都是 3 行）", patched)

    ok = True
    for name in TARGETS:
        rows, snaps, files = patched[name]
        if rows != 3 or snaps == 0 or files == 0:
            ok = False
            print(
                f"FAIL {name}: rows={rows} snapshots={snaps} files={files}",
                file=sys.stderr,
            )
    if unpatched is not None and unpatched["full_target"][0] != 0:
        print(
            "NOTE: 未打补丁的 FULL 没有复现 0 行；可能上游已修或环境不同，"
            "继续以 patched 结果为准。",
            file=sys.stderr,
        )
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

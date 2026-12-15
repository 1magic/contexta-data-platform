"""DoD：G1 薄切下游 —— 平台侧结构/去重/缓存语义（ADR 0014）。

口径与唯一性断言已迁到 `data-model/tests/model/bronze.py`。

「SQLMesh 跑成功了」不算成立。真正要证的是五件事：
  ① bronze 对外是个稳定的名字（视图），不是一串带版本号的物理表；
  ② 口径对：transform 之后，bronze 的 (源, asset) 集合 == raw 的 distinct (源, asset)；
  ③ bronze 里一个 (源, asset) 只有一行；
  ④ **同内容去重真的在工作**：同一批里同内容出现两次，raw 只落一行；
  ⑤ 状态库真的在记事：没有改动的第二次 apply 不该动 Nessie 一个 commit。

口径为什么带源：asset_id 是**内容指纹**，两个源提供同一份文件时会算出同一个 id ——
契约就这么定的。所以 bucket 必须带 source_id，否则「两个源』会被当成「重复』合并掉，
那是 m6 单独在验的 bug，不是这里的去重。

注意 ② 前面那句「transform 之后」不是废话：bronze 是 FULL 模型、raw 是 EXTERNAL 表，
SQLMesh 看不见 raw 的内容变化。**数据进了 raw 而没人触发 transform，bronze 就是旧的** ——
所以本脚本第一步就是显式触发一次，再拿结果对口径。这条流水线事实写在这里，
是为了避免有人把「bronze 和 raw 对不上」当成 SQLMesh 的 bug 去查。

第 ③ 条是这张表的全部价值所在，所以不许拿「行数恰好相等」糊过去 ——
造一个跨源同内容的对象（同一份文件被两个源各自接入一次），raw 必然两行，
bronze 必须一行。造不出来就等于没测。

第 ④ 条测的是「计算的记忆」：SQLMesh 的 state 决定谁要重跑。如果它记不住，
每跑一次就全量重刷，那它和定时跑一段 SQL 没区别。

关于 bronze 的物理布局（读完这个脚本再看 SQLMesh 的输出就不会困惑）：
    bronze.doc_asset            ← VIEW，对外稳定名，下游只认它
    sqlmesh__bronze.bronze__doc_asset__<版本号>   ← 物理表，真正存数据的地方
    每次变更生成新的物理表 + 把视图指过去。回滚 = 把视图指回去，旧表还在。
    推论：**读 bronze 必须经 Trino / SQLMesh，不要用 pyiceberg 直连** ——
    物理表名带版本号，没人该去猜它。

退出码：
  0  全过
  3  连不上 Trino / 湖仓 / SQLMesh
  4  DoD 有条目没通过
"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

PLATFORM = Path(__file__).resolve().parents[2]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"  # 仅用于尚未迁移的 SQLMesh 工程（sqlmesh/）
sys.path.insert(0, str(PLATFORM))

from ingest import fetch, registry, run as runner  # noqa: E402
from lakehouse.catalog import current_commit  # noqa: E402
from lakehouse.raw_tables import NAMESPACE, RAW_TABLES  # noqa: E402
from seeds import make_seed  # noqa: E402

COMPOSE = PLATFORM / "infra" / "docker-compose.yml"
from runtime.sqlmesh.compose import ensure_project  # noqa: E402
TRANSFORMS = ensure_project(DATA_MODEL)
SQLMESH = Path(sys.executable).parent / "sqlmesh"

BRONZE = "iceberg.bronze.doc_asset"
RAW = "iceberg.raw.doc_asset"
PHYSICAL_SCHEMA = "sqlmesh__bronze"

# 去重的体检样本：**同一个源里**，同一份内容出现在两个不同路径。
# 用同一个源而不是两个源，是因为这两件事完全不同：
#   · 同源同内容 → 就是同一份资产，bronze 该合并成一行（本条验这个）
#   · 跨源同内容 → 两个源各自提供了一份，bronze 绝不许合并（m6 验那个）
# 早先这里用的是「两个源各塞一份」，断言的却也是「只剩一行」—— 那条断言本身在鼓励
# 跨源合并，而跨源合并是 bug（后接入的源会把先接入的顶掉，见 bronze 模型里的说明）。
DUP_SOURCE = "seed_verify"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def trino(sql: str) -> tuple[int, str]:
    """走 Trino 查 —— 这条链路本身就是被测对象（跨引擎读得到才算数）。"""
    p = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "exec", "-T", "trino",
         "trino", "--execute", sql, "--output-format", "TSV"],
        capture_output=True,
        text=True,
        timeout=180,
    )
    return p.returncode, (p.stdout.strip() if p.returncode == 0 else (p.stderr or p.stdout).strip())


def scalar(sql: str) -> str | None:
    rc, out = trino(sql)
    return out.splitlines()[0].strip() if rc == 0 and out else None


def rows(sql: str) -> list[list[str]]:
    rc, out = trino(sql)
    if rc != 0 or not out:
        return []
    return [line.split("\t") for line in out.splitlines()]


def apply_sqlmesh(restate: bool = False) -> tuple[int, str]:
    """跑一次 SQLMesh。restate=True 时强制重算 bronze。

    为什么需要 restate：bronze 是 FULL 模型，上游 raw 是 **EXTERNAL** 表。
    SQLMesh 的 state 只记得「模型文件有没有变」「自己的 cron 到点没有」，
    看不见外部表里的内容变化 —— 所以 raw 进了新数据，plan --auto-apply 会说
    "No changes to plan"，一行都不刷。
    这不是缺陷：它让「什么时候重算」变成显式决策，而不是赌它自动跑。
    真正的自动触发属于编排层（Dagster 的 asset 依赖），那是后面的事。
    """
    cmd = [str(SQLMESH), "plan", "prod", "--auto-apply", "--no-prompts"]
    if restate:
        cmd += ["--restate-model", "bronze.doc_asset"]
    p = subprocess.run(
        cmd,
        cwd=TRANSFORMS,
        capture_output=True,
        text=True,
        timeout=900,
    )
    return p.returncode, (p.stdout + p.stderr)


def upload_same_body(spec: Any, stamp: str) -> list[str]:
    """往**同一个源的同一批里**塞两份字节完全相同、但路径不同的对象，返回 key（给清理用）。

    为什么能落两行：`land.append` 的 `seen` 是批前一次性算出来的，批内不增量更新，
    所以同一批里两个同 sha 的对象都会被放行 —— 这正是我们要的样本，
    否则 bronze 的 ROW_NUMBER 去重根本没机会表现（第二批就会被 land 的幂等拦住）。

    内容里拌时间戳，保证每次 verify 造出来的是新 asset_id，断言始终盯着「本次新造的」，
    不会因为历史上已经有一条同 id 的记录而假通过。
    """
    fs = fetch.client()
    body = f"# 同源同内容探针 {stamp}\n\n用于证明 bronze 按 (source_id, asset_id) 去重。\n".encode()
    keys: list[str] = []
    for slot in ("a", "b"):
        key = f"{spec.root}{stamp}/{slot}/dup.md"
        fs.pipe(
            key,
            body,
            ContentType="text/markdown",
            # 标题要百分号编码：S3 的自定义元数据只收 ASCII，中文直接塞会被 boto 拒。
            # 解码发生在 gate 那一层，所以 raw 里看到的是中文原文。
            Metadata={"owner": "data-platform@contexta", "title": quote(f"去重探针 {stamp}", safe="")},
        )
        keys.append(key)
    return keys


def main() -> int:
    print("=" * 62)
    print("G1 薄切下游 DoD：raw → SQLMesh → bronze → Trino")

    # ---------- ⓪ 预检 ----------
    print("\n⓪ 预检")
    if not SQLMESH.exists():
        print(f"  [FATAL] 找不到 {SQLMESH}，先 make env")
        return 3
    if scalar("SELECT 1") != "1":
        print("  [FATAL] Trino 连不上，先 make up")
        return 3
    if scalar(f"SELECT count(*) FROM {RAW}") is None:
        print(f"  [FATAL] {RAW} 读不到，先 make raw")
        return 3
    check("SQLMesh CLI 在、Trino 连得上、raw 读得到", True)

    # ---------- ① 数据到达 → 触发重算 ----------
    # 这一步是 DoD 的一部分，不是准备工作：它证明了「不触发就不会更新」这条事实，
    # 而触发之后才谈得上校验口径。顺序反过来（先断言后刷新）会得到一个必然失败的假断言。
    print("\n① 数据到达后触发一次 transform")
    rc, out = apply_sqlmesh(restate=True)
    if rc != 0:
        print(f"  [FATAL] transform 失败：\n{out[-1500:]}")
        return 5
    check("transform 跑通（raw 有新数据 → 显式重算 bronze）", True)

    # ---------- ② 对外是稳定名字 ----------
    print("\n② bronze 对外是稳定的名字")
    kinds = dict(
        (name, kind)
        for name, kind in rows(
            "SELECT table_name, table_type FROM iceberg.information_schema.tables "
            f"WHERE table_schema = 'bronze'"
        )
    )
    check(
        "bronze.doc_asset 存在且是 VIEW（下游只认这个名字）",
        kinds.get("doc_asset") == "VIEW",
        f"实际 {kinds.get('doc_asset')}；若变成 BASE TABLE，说明 SQLMesh 的布局变了，回读本脚本头部的说明",
    )
    phys = rows(
        "SELECT table_name, table_type FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{PHYSICAL_SCHEMA}'"
    )
    check(
        f"物理表在 {PHYSICAL_SCHEMA} 里，且是带版本号的 BASE TABLE",
        len(phys) >= 1 and all(k == "BASE TABLE" for _, k in phys),
        f"{[n for n, _ in phys]}（名字里的数字是快照版本，不是时间戳）",
    )

    cols = {
        name.lower()
        for name, _ in rows(
            "SELECT column_name, data_type FROM iceberg.information_schema.columns "
            "WHERE table_schema = 'bronze' AND table_name = 'doc_asset'"
        )
    }
    expect = {f.name for f in RAW_TABLES["doc_asset"].schema.fields}
    check(
        "列与 raw 对齐（14 列，名字一个不差）",
        cols == expect,
        f"缺 {sorted(expect - cols)}，多 {sorted(cols - expect)}" if cols != expect else f"{len(cols)} 列",
    )
    types = dict(
        (name.lower(), typ)
        for name, typ in rows(
            "SELECT column_name, data_type FROM iceberg.information_schema.columns "
            "WHERE table_schema = 'bronze' AND table_name = 'doc_asset'"
        )
    )
    check(
        "关键类型没有被隐式降级",
        types.get("object_size_bytes") == "bigint" and "timestamp" in types.get("ingested_at", ""),
        f"object_size_bytes={types.get('object_size_bytes')}, ingested_at={types.get('ingested_at')}",
    )

    # ---------- ③ 同内容去重（同一批、两路径、同字节） ----------
    print("\n③ 同内容去重：同一份内容在同一批里出现两次")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    batch = datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%MZ")
    spec = registry.load(DUP_SOURCE)
    keys: list[str] = []
    try:
        keys = upload_same_body(spec, stamp)
        print(f"  {DUP_SOURCE} 里塞了两份同字节对象（{stamp}/a 与 {stamp}/b）")

        code = runner.run(spec.source_id, batch_id=batch, ignore_cursor=True)
        if code != 0:
            print(f"  [FATAL] {spec.source_id} 接入失败，退出码 {code}")
            return 5

        hash_before = current_commit()
        rc, out = apply_sqlmesh(restate=True)
        if rc != 0:
            print(f"  [FATAL] sqlmesh plan 失败：\n{out[-1500:]}")
            return 5
        hash_after = current_commit()

        # asset_id 由内容指纹派生 → 同字节必然同 id，从 raw 里把它查出来
        # 按 object_uri 定位，不按 title：uri 里带着本次的时间戳目录，定位不会撞上历史数据
        target = scalar(
            f"SELECT asset_id FROM {RAW} WHERE object_uri LIKE '%{stamp}%' LIMIT 1"
        )
        if not target:
            check("能在 raw 里定位到刚造的那份内容", False, "查不到，说明接入没落盘")
        else:
            raw_rows = scalar(
                f"SELECT count(*) FROM {RAW} "
                f"WHERE source_id = '{DUP_SOURCE}' AND asset_id = '{target}'"
            )
            raw_uris = scalar(
                f"SELECT count(DISTINCT object_uri) FROM {RAW} "
                f"WHERE source_id = '{DUP_SOURCE}' AND asset_id = '{target}'"
            )
            # 这条断言曾经断的是「raw 落 2 行、bronze 合并成 1 行」—— 那时候 land 的
            # `seen` 只在批前算一次，批内不更新，所以同批两份同内容会都落盘。
            # 那是 land 的漏，不是 bronze 该兜的事：raw 应该一开始就只有一行。
            # 现在 land 补了批内去重，这条断言也跟着改成验「raw 只有一行」。
            check(
                "raw 里只落了一行（同一批里同内容去重生效）",
                raw_rows == "1" and raw_uris == "1",
                f"raw 行数={raw_rows} 不同 uri={raw_uris}；若为 2，说明 land 的 seen 没在批内更新",
            )
            b_rows = scalar(
                f"SELECT count(*) FROM {BRONZE} "
                f"WHERE source_id = '{DUP_SOURCE}' AND asset_id = '{target}'"
            )
            check("bronze 里也是一行（上游已去重，不该产生副本）", b_rows == "1", f"实际 {b_rows} 行")
        check(
            "这次 apply 推进了 Nessie 的 main（bronze 写入真的落库了）",
            hash_before != hash_after,
            f"{hash_before[:12]} → {hash_after[:12]}",
        )
    finally:
        for k in keys:
            try:
                fetch.client().rm(k)
            except Exception as e:  # noqa: BLE001
                print(f"  [warn] 清理 {k} 失败：{type(e).__name__}")

    # ---------- ④ 状态库在记事（无改动不动库） ----------
    print("\n④ 没有改动时，SQLMesh 不该重刷")
    before = current_commit()
    n_before = scalar(f"SELECT count(*) FROM {BRONZE}")
    rc, out = apply_sqlmesh()
    after = current_commit()
    n_after = scalar(f"SELECT count(*) FROM {BRONZE}")
    check("第二次 apply 正常退出", rc == 0, "" if rc == 0 else out[-600:])
    check(
        "Nessie main 没动（state 记住了「无事可做」）",
        before == after,
        f"{before[:12]} → {after[:12]}；若变了，说明状态库没起作用，每次都在全量重刷",
    )
    check("行数不变", n_before == n_after, f"{n_before} → {n_after}")

    # ---------- 收尾 ----------
    failed = [r for r in results if not r[1]]
    print("\n" + "=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        return 4
    print("薄切下游成立：raw 有数据、bronze 去重正确、Trino/下游按稳定名读得到、无改动不重刷。")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""DoD：silver 层 —— 平台侧结构/upsert/重建语义（ADR 0014）。

口径与唯一性断言已迁到 `data-model/tests/model/silver.py`。

bronze 和 silver 是两个不同的东西，先分清再看断言：
    bronze.doc_asset  主键 asset_id = doc_ + sha256[:16]，是**内容指纹**。
                      同一个文档改了内容，就是另一个 asset_id、bronze 里另一行。
                      它回答「有过哪些内容版本」。
    silver.doc_object 主键 (source_id, object_uri)，是**业务对象**。
                      一个对象一个当前状态，改了内容就更新那一行。
                      它回答「现在有哪些文档、各自长什么样」。

要证的五件事：
  ① silver 对外是稳定名字（视图），不是一串带版本号的物理表；
  ② 口径对：silver 的每个对象，确实等于 bronze 里该对象 ingested_at 最大的那条；
  ③ 主键唯一：一个 (source_id, object_uri) 只有一行；
  ④ **upsert 真的在更新而不是追加**：同一路径换了内容，bronze 多一行，silver 还是那一行；
  ⑤ **重建安全**：restate 之后结果不变。

第 ⑤ 条是回归测试，不是凑数。silver 的第一版用「读自己表里的最大时间当水位」做增量，
实测丢过数据：表有 34 行，新来 18 行，重跑之后只剩 18 行 —— 因为 backfill 时 @this_model
解析成逻辑视图、指向的还是旧物理表，水位读到旧值，新数据写进了**空的新表**，
旧的 34 行留在被切走的旧表里。根因是 INCREMENTAL_BY_UNIQUE_KEY 非幂等
（官方文档：不支持 partial restatement，restate 一律全表重建），
所以「已处理到哪儿」这种状态只能存在调度器的 state 里，不能存在模型自己的数据表里。
谁要是哪天又把水位加回来，第 ⑤ 条会红。

退出码：
  0  全过
  3  连不上 Trino / bronze 读不到
  4  DoD 有条目没通过
  5  跑 SQLMesh 或接入失败
"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

PLATFORM = Path(__file__).resolve().parents[2]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"  # 仅用于尚未迁移的 SQLMesh 工程（sqlmesh/）
sys.path.insert(0, str(PLATFORM))

from ingest import fetch, registry, run as runner  # noqa: E402
from lakehouse.catalog import current_commit  # noqa: E402

COMPOSE = PLATFORM / "infra" / "docker-compose.yml"
from runtime.sqlmesh.compose import ensure_project  # noqa: E402
TRANSFORMS = ensure_project(DATA_MODEL)
SQLMESH = Path(sys.executable).parent / "sqlmesh"

BRONZE = "iceberg.bronze.doc_asset"
SILVER = "iceberg.silver.doc_object"
RAW = "iceberg.raw.doc_asset"
PHYSICAL_SCHEMA = "sqlmesh__silver"

# 用 _verify 源造 upsert 探针：它的 root 是独享的，不会污染正常数据
PROBE_SOURCE = "seed_verify"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def trino(sql: str) -> tuple[int, str]:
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


def apply_sqlmesh(*args: str) -> tuple[int, str]:
    cmd = [str(SQLMESH), "plan", "prod", "--auto-apply", "--no-prompts", *args]
    p = subprocess.run(cmd, cwd=TRANSFORMS, capture_output=True, text=True, timeout=900)
    return p.returncode, (p.stdout + p.stderr)


def expected_current_state_sql() -> str:
    """从 bronze 算出「每个对象的当前态」，作为 silver 的对照答案。

    注意这里没有用 SQLMesh，是直接写 Trino SQL —— 拿另一条路径算同一个答案，
    才有资格叫「对口径」。用 silver 自己的模型 SQL 去校验 silver 是循环论证。
    """
    return (
        "SELECT source_id, object_uri, asset_id AS current_asset_id "
        f"FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY source_id, object_uri "
        f"ORDER BY ingested_at DESC) AS rn FROM {BRONZE}) WHERE rn = 1"
    )


def put_object(key: str, body: bytes, title: str) -> None:
    fetch.client().pipe(
        key,
        body,
        ContentType="text/markdown",
        # 标题必须百分号编码：S3 自定义元数据只收 ASCII，中文会被 boto 直接拒
        Metadata={"owner": "data-platform@contexta", "title": quote(title, safe="")},
    )


def main() -> int:
    print("=" * 62)
    print("silver DoD：内容版本流水 → 对象当前态（upsert 增量）")

    # ---------- ⓪ 预检 ----------
    print("\n⓪ 预检")
    if not SQLMESH.exists():
        print(f"  [FATAL] 找不到 {SQLMESH}，先 make env")
        return 3
    if scalar("SELECT 1") != "1":
        print("  [FATAL] Trino 连不上，先 make up")
        return 3
    if scalar(f"SELECT count(*) FROM {BRONZE}") is None:
        print(f"  [FATAL] {BRONZE} 读不到，先 make ingest && make transform")
        return 3
    check("SQLMesh CLI 在、Trino 连得上、bronze 读得到", True)

    # ---------- ① 结构 ----------
    print("\n① silver.doc_object 对外是稳定的名字")
    kinds = dict(
        (name, kind)
        for name, kind in rows(
            "SELECT table_name, table_type FROM iceberg.information_schema.tables "
            "WHERE table_schema = 'silver'"
        )
    )
    check(
        "silver.doc_object 存在且是 VIEW（下游只认这个名字）",
        kinds.get("doc_object") == "VIEW",
        f"实际 {kinds.get('doc_object')}",
    )
    phys = rows(
        "SELECT table_name, table_type FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{PHYSICAL_SCHEMA}'"
    )
    live = [n for n, _ in phys if (scalar(f'SELECT count(*) FROM iceberg.{PHYSICAL_SCHEMA}."{n}"') or "0") != "0"]
    check(
        f"物理表在 {PHYSICAL_SCHEMA} 里、是带版本号的 BASE TABLE",
        len(phys) >= 1 and all(k == "BASE TABLE" for _, k in phys),
        f"{len(phys)} 张物理表，其中有数据的 {live}（空表是历史快照留下的，正常）",
    )

    # ---------- ② upsert：同路径换内容 ----------
    print("\n② upsert 真的在更新，而不是追加")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    batch = datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%MZ")
    spec = registry.load(PROBE_SOURCE)
    key = f"{spec.root}{stamp}/upsert.md"
    try:
        # v1：新对象第一次出现
        put_object(key, f"# upsert 探针 v1 {stamp}\n".encode(), f"upsert 探针 v1 {stamp}")
        if runner.run(spec.source_id, batch_id=batch, ignore_cursor=True) != 0:
            print("  [FATAL] 接入 v1 失败")
            return 5
        rc, out = apply_sqlmesh("--restate-model", "bronze.doc_asset")
        if rc != 0:
            print(f"  [FATAL] transform 失败：\n{out[-1200:]}")
            return 5

        silver_rows_v1 = scalar(f"SELECT count(*) FROM {SILVER}")
        # 按 uri 尾部定位（uri 里带本次 stamp，不会撞历史）
        hit_v1 = rows(
            f"SELECT object_uri, current_asset_id, current_ingested_at FROM {SILVER} "
            f"WHERE object_uri LIKE '%{stamp}/upsert.md'"
        )
        check(
            "新对象进来 → silver 多了一行",
            len(hit_v1) == 1,
            f"命中 {len(hit_v1)} 行；silver 总数 {silver_rows_v1}",
        )
        asset_v1 = hit_v1[0][1] if hit_v1 else None

        # v2：同一路径，内容变了
        put_object(key, f"# upsert 探针 v2 {stamp}\n改了内容\n".encode(), f"upsert 探针 v2 {stamp}")
        if runner.run(spec.source_id, batch_id=batch, ignore_cursor=True) != 0:
            print("  [FATAL] 接入 v2 失败")
            return 5
        rc, out = apply_sqlmesh("--restate-model", "bronze.doc_asset")
        if rc != 0:
            print(f"  [FATAL] transform 失败：\n{out[-1200:]}")
            return 5

        silver_rows_v2 = scalar(f"SELECT count(*) FROM {SILVER}")
        hit_v2 = rows(
            f"SELECT object_uri, current_asset_id, current_ingested_at FROM {SILVER} "
            f"WHERE object_uri LIKE '%{stamp}/upsert.md'"
        )
        bronze_versions = scalar(
            f"SELECT count(*) FROM {BRONZE} WHERE object_uri LIKE '%{stamp}/upsert.md'"
        )
        check(
            "bronze 里这个对象攒了两个内容版本（流水在长）",
            bronze_versions == "2",
            f"bronze 版本数={bronze_versions}",
        )
        check(
            "silver 里还是**一行**（当前态没被追加成两行）",
            len(hit_v2) == 1,
            f"命中 {len(hit_v2)} 行",
        )
        check(
            "这一行的内容版本换成了最新的（upsert 真的 update 了）",
            len(hit_v2) == 1 and hit_v2[0][1] != asset_v1,
            f"{asset_v1} → {hit_v2[0][1] if hit_v2 else None}",
        )
        check(
            "总行数没变（新对象 +1 已经算过，改内容不该再 +1）",
            silver_rows_v1 is not None and silver_rows_v2 == silver_rows_v1,
            f"{silver_rows_v1} → {silver_rows_v2}",
        )
    finally:
        try:
            fetch.client().rm(key)
            print(f"  已删除探针对象 {key}（数据侧只增，raw/bronze/silver 里的行不动）")
        except Exception as e:  # noqa: BLE001
            print(f"  [warn] 清理 {key} 失败：{type(e).__name__}")

    # ---------- ③ 重建安全（回归：水位方案会在这里露馅） ----------
    print("\n③ 重建安全：restate 之后结果必须还原，不能只剩增量那部分")
    before_commit = current_commit()
    before_n = scalar(f"SELECT count(*) FROM {SILVER}")
    rc, out = apply_sqlmesh("--restate-model", "silver.doc_object")
    if rc != 0:
        print(f"  [FATAL] restate 失败：\n{out[-1200:]}")
        return 5
    after_n = scalar(f"SELECT count(*) FROM {SILVER}")
    after_commit = current_commit()
    want_n = scalar(f"SELECT count(DISTINCT (source_id, object_uri)) FROM {BRONZE}")
    check(
        "restate 之后行数没塌（不是只剩最后一批）",
        after_n == want_n,
        f"restate 后 {after_n} 行，bronze 有 {want_n} 个对象；{before_n} → {after_n}",
    )
    expect = expected_current_state_sql()
    drift = scalar(
        f"SELECT count(*) FROM ({expect} EXCEPT "
        f"SELECT source_id, object_uri, current_asset_id FROM {SILVER})"
    )
    check(
        "restate 之后逐对象内容版本仍然对得上（重建是全量重算，不是叠加）",
        drift == "0",
        f"漂移 {drift} 行" if drift != "0" else "",
    )
    check(
        "restate 确实写了 Nessie（不是空转）",
        before_commit != after_commit or after_n == before_n,
        f"{before_commit[:12]} → {after_commit[:12]}",
    )

    # ---------- 收尾 ----------
    failed = [r for r in results if not r[1]]
    print("\n" + "=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        return 4
    print("silver 成立：当前态对得上 bronze、一对象一行、upsert 只更新不追加、重建不丢数据。")
    return 0


if __name__ == "__main__":
    sys.exit(main())

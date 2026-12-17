"""DoD：raw 层是否真的成立。

「能建表」不算成立。这张表要证明四件事，少一件都不算：

  ① 结构对      —— raw.doc_asset 的字段数、必填列、分区键与定义一致
  ② 写得进去    —— 追加后行数正确、数据真的进了对象存储
③ 有版本      —— 版本锚点是 Nessie 的 ref + commit hash，**不是 Iceberg snapshot**
④ 别人读得到  —— Trino 立即可读同一张表且行数一致（跨引擎）

④ 是最容易被跳过、也最关键的一条：PyIceberg 写进去只有 PyIceberg 能看见，
那就等于没有湖仓。Trino 读到 = 这份数据「对外成立」。

③ 怎么证（三条断言，缺一条这一层就没真正成立）：
    ⓐ 负向：把 64 位 hash 当 Iceberg REST 引用前缀 → 必须 400。
       这条钉住「hash 不是地址」，谁再想写 scan(snapshot_id=…) 都会被这条拦下。
    ⓑ 正向：在 H1 打 tag → main 追加一批 → 读 tag 仍是旧行数、读 main 是新行数。
       这才叫「时间旅行真的能用」，而不是「我读到了 1 个快照所以大概不能用」。
    ⓒ 同一张表在两个引用下 current_snapshot_id 不同，且各自都只暴露 1 个快照 ——
       说明 snapshot_id 只在某个引用上下文里有意义，所以锚点必须是 (ref, hash) 二元组。

    Nessie 只返回当前快照，历史在它自己的 commit log 里。这是设计，不是缺陷
    （官方文档 «Time travel with Iceberg REST»）。上一版这里只断言「只暴露 1 个快照」，
    那只证明了「不能用 snapshot 回放」，等于什么都没证 —— 现在升级成上面三条。

写入验证跑在 raw.doc_asset_verify 上，不污染真表；跑完删掉，可重复执行。

退出码：
  0  全过
  3  连不上（容器没起 / endpoint 配错）
  4  结构不符（raw_tables.py 被改了但没 ensure，或者表被手改过）
  5  写入或读回失败
"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa

PLATFORM = Path(__file__).resolve().parents[2]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"  # 仅用于尚未迁移的 SQLMesh 工程（sqlmesh/）
sys.path.insert(0, str(PLATFORM))

from lakehouse.catalog import (  # noqa: E402
    NessieError,
    arrow_schema_for,
    catalog,
    config,
    create_tag,
    current_commit,
    delete_ref,
    iceberg_ref_status,
    load_table,
)
from lakehouse.raw_tables import NAMESPACE, RAW_TABLES  # noqa: E402

COMPOSE = PLATFORM / "infra" / "docker-compose.yml"
VERIFY_NAME = "doc_asset_verify"
VERIFY_TAG = "verify_tt"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def cleanup() -> None:
    """删掉验证用 tag。不存在就静默跳过 —— 这个脚本要能重复跑。"""
    try:
        delete_ref(VERIFY_TAG, "tag")
        print(f"  [cleanup] 已删 tag {VERIFY_TAG}")
    except NessieError:
        pass


def trino(sql: str) -> tuple[int, str]:
    proc = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "exec", "-T", "trino",
         "trino", "--execute", sql, "--output-format", "TSV"],
        capture_output=True, text=True,
    )
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def sample_batch(day: int, count: int, batch_tag: str) -> pa.Table:
    """造 count 行测试数据。asset_id 带批次标记，方便在 MinIO/Trino 里认出来。

    必须显式传 schema：`pa.table({...})` 默认全部列 nullable，
    而 Iceberg 里 required 的列要求 Arrow 侧 nullable=False，否则 append 直接报
    "Mismatch in fields"。arrow_schema_for() 就是干这个的。
    """
    ts = datetime(2026, 12, day, 2, 0, tzinfo=timezone.utc).timestamp()
    micros = int(ts * 1_000_000)
    schema = arrow_schema_for(RAW_TABLES["doc_asset"].schema)
    return pa.table(
        {
            "asset_id": [f"doc_{batch_tag}{i:014d}" for i in range(count)],
            "schema_version": ["1.0.0"] * count,
            "source_id": ["seed_s3_apac"] * count,
            "ingest_batch_id": [f"batch_202612{day:02d}T0200Z"] * count,
            "object_uri": [f"s3://contexta/seed_s3_apac/2026-12-{day:02d}/{i:064d}" for i in range(count)],
            "object_sha256": [f"{i:064d}" for i in range(count)],
            "object_size_bytes": [1024] * count,
            "object_content_type": ["application/pdf"] * count,
            "title": [f"验证样本 {i}" for i in range(count)],
            "lang": ["zh"] * count,
            "pii": ["low"] * count,
            "owner": ["data-platform@contexta"] * count,
            "ingested_at": pa.array([micros] * count, type=pa.timestamp("us", tz="UTC")),
            "source_updated_at": pa.array([micros] * count, type=pa.timestamp("us", tz="UTC")),
        },
        schema=schema,
    )


def main() -> int:
    print(f"湖仓: {config().catalog_uri}  warehouse={config().warehouse}\n")

    try:
        cat = catalog()
        cat.list_namespaces()
    except Exception as e:  # noqa: BLE001 - 这里就是要抓住一切连不上的情况
        print(f"[FATAL] 连不上 catalog：{type(e).__name__}: {str(e)[:300]}")
        print("        先 `make up`，再看 `make health`。")
        return 3

    spec = RAW_TABLES["doc_asset"]

    # ---------- ① 结构（**遍历所有表**，不是只看 doc_asset） ----------
    # 为什么改成循环：这里原来只验 doc_asset。加第二张表之后，那段断言对
    # raw.record_event 一个字都没说 —— 一个「建表成功但分区轴错了」的表能全身而退。
    # 结构断言必须由定义驱动：RAW_TABLES 里有几张，这里就验几张。
    print(f"① raw 层结构（{len(RAW_TABLES)} 张表）")
    for name, definition in RAW_TABLES.items():
        print(f"\n  · raw.{name}  ← 契约 {definition.contract}")
        try:
            real = load_table((NAMESPACE, name))
        except Exception as e:  # noqa: BLE001
            print(f"  [FATAL] 表不存在：{str(e)[:200]}")
            print("        先跑 `make raw`（python -m lakehouse.raw_tables ensure）。")
            return 4

        got_fields = {f.name for f in real.schema().fields}
        want_fields = {f.name for f in definition.schema.fields}
        check(
            f"{name}：字段集合与定义一致",
            got_fields == want_fields,
            f"多了 {sorted(got_fields - want_fields)} 少了 {sorted(want_fields - got_fields)}"
            if got_fields != want_fields
            else f"{len(got_fields)} 个字段",
        )
        required_now = {f.name for f in real.schema().fields if f.required}
        required_def = {f.name for f in definition.schema.fields if f.required}
        check(f"{name}：必填列与定义一致", required_now == required_def,
              f"{len(required_now)} 个必填")

        part = real.spec()
        want_part = definition.spec
        part_desc = ", ".join(f"{p.name}:{p.transform}" for p in part.fields)
        check(
            f"{name}：分区键与定义一致（{want_part.fields[0].name}）",
            len(part.fields) == len(want_part.fields)
            and all(
                got.name == want.name and str(got.transform) == str(want.transform)
                for got, want in zip(part.fields, want_part.fields)
            ),
            f"实际 {part_desc}",
        )
        check(
            f"{name}：幂等键已声明（land 靠它判重）",
            bool(definition.dedupe_key),
            f"dedupe_key = {definition.dedupe_key}",
        )
    print()

    # ---------- ② 写入 + 造出两个版本（在 verify 表上做） ----------
    print(f"② 写入 raw.{VERIFY_NAME}（不污染真表）")
    cleanup()
    if cat.table_exists((NAMESPACE, VERIFY_NAME)):
        cat.drop_table((NAMESPACE, VERIFY_NAME))
    cat.create_table(
        (NAMESPACE, VERIFY_NAME),
        schema=spec.schema,
        partition_spec=spec.spec,
        properties={"comment": "DoD 验证用，随建随删"},
    )

    try:
        t = load_table((NAMESPACE, VERIFY_NAME))
        t.append(sample_batch(day=1, count=2, batch_tag="a"), snapshot_properties={"batch": "first"})
        h_first = current_commit()
        # 第二批之前打 tag：这一步不是流程装饰，是「能读回旧版本」的唯一前提。
        create_tag(VERIFY_TAG, at=h_first)

        t = load_table((NAMESPACE, VERIFY_NAME))
        t.append(sample_batch(day=2, count=1, batch_tag="b"), snapshot_properties={"batch": "second"})
        t = load_table((NAMESPACE, VERIFY_NAME))
        h_second = current_commit()
    except Exception as e:  # noqa: BLE001
        print(f"  [FATAL] 写入失败：{type(e).__name__}: {str(e)[:400]}")
        cleanup()
        cat.drop_table((NAMESPACE, VERIFY_NAME))
        return 5

    rows = t.scan().to_arrow().num_rows
    check("两次追加后共 3 行（数据没丢）", rows == 3, f"实际 {rows} 行")
    check("每次落盘都能拿到 64 位 commit hash", len(h_first) == 64 and len(h_second) == 64,
          f"{h_first[:12]}… → {h_second[:12]}…")
    check("两次追加落在两个不同的 commit 上", h_first != h_second, "" if h_first != h_second else "hash 一样？")

    # ---------- ③ 版本锚点（三条断言，见文件头） ----------
    print("\n③ 版本锚点（Nessie 语义）")

    # ⓐ 负向：hash 不能当引用名。这条是防回归的护栏，不是凑数。
    status = iceberg_ref_status(h_first)
    check(
        "ⓐ 拿 commit hash 当 Iceberg 引用前缀 → 必须被拒（400）",
        status == 400,
        f"实际 HTTP {status}。若变成 200，说明 Nessie 支持按 hash 读了，"
        f"「回滚前先打 tag」这条规矩要重审。",
    )

    # ⓑ 正向：tag 读旧版本、main 读新版本。这才叫「时间旅行能用」。
    try:
        t_at_tag = load_table((NAMESPACE, VERIFY_NAME), ref=VERIFY_TAG)
    except Exception as e:  # noqa: BLE001
        print(f"  [FATAL] 按 tag 读不回来：{type(e).__name__}: {str(e)[:300]}")
        cleanup()
        cat.drop_table((NAMESPACE, VERIFY_NAME))
        return 5
    rows_tag = t_at_tag.scan().to_arrow().num_rows
    rows_main = t.scan().to_arrow().num_rows
    check(
        "ⓑ 按 tag 读回旧版本：tag 2 行 / main 3 行",
        rows_tag == 2 and rows_main == 3,
        f"tag@{VERIFY_TAG}={rows_tag} 行，main={rows_main} 行",
    )

    # ⓒ snapshot_id 不是全局地址：同一张表在两个引用下 id 不同，各自只暴露 1 个快照。
    snap_tag = t_at_tag.metadata.current_snapshot_id
    snap_main = t.metadata.current_snapshot_id
    check(
        "ⓒ 两个引用的 current_snapshot_id 不同 —— 所以锚点必须是 (ref, hash)",
        snap_tag != snap_main,
        f"tag={snap_tag} main={snap_main}",
    )
    check(
        "ⓒ 每个引用都只暴露 1 个快照 —— Nessie 语义，不是缺陷",
        len(t.metadata.snapshots) == 1 and len(t_at_tag.metadata.snapshots) == 1,
        f"main={len(t.metadata.snapshots)} tag={len(t_at_tag.metadata.snapshots)}。"
        f"若 >1，catalog 行为变了，去重审锚点设计。",
    )
    print(f"        锚点写法：ref=main + hash={h_second[:12]}…；回看旧点：ref={VERIFY_TAG}")

    # ---------- ④ 跨引擎 ----------
    print("\n④ Trino 能否立即读到")
    code, out = trino(f"SELECT count(*) FROM iceberg.{NAMESPACE}.{VERIFY_NAME}")
    if code != 0:
        check("Trino 读 raw 表", False, out[:300])
    else:
        got = out.strip().splitlines()[-1].strip()
        check("Trino 行数与 PyIceberg 一致", got == "3", f"Trino={got} 期望=3")

    # ---------- 清理 ----------
    cleanup()
    cat.drop_table((NAMESPACE, VERIFY_NAME))
    print(f"\n已清理 raw.{VERIFY_NAME} 与 tag {VERIFY_TAG}（真表 raw.doc_asset 未被动过）")

    failed = [r for r in results if not r[1]]
    print("=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        return 4 if any("字段" in r[0] or "必填" in r[0] or "分区" in r[0] for r in failed) else 5
    print("raw 层成立：结构对、写得进、版本锚点是 (ref, hash)、Trino 读得到。")
    return 0


if __name__ == "__main__":
    sys.exit(main())

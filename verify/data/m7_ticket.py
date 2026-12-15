"""M7 DoD：**「加一张表」到底要动什么，动了之后有没有把旧表带崩。**

这张表（raw.ticket_event / bronze.ticket_event）存在的全部意义，是把两件事分开：

    加一个源  → 只改 YAML（m6 验的就是这个，两个 doc 源共用一套代码）
    加一张表  → 契约 + raw 表定义 + 报文翻译器 + 模型 + 源 YAML（本脚本验这个）

所以这里要证的不是「ticket_event 能跑」，而是六件会被证伪的事：

  ① 结构对     —— raw.ticket_event 的字段、必填列、分区轴与 raw_tables 定义一致
  ② 门禁真拦   —— 3 类坏事件各自被拦在正确的字段上（缺 tenant / 非法 event_type / 正文不是 JSON）
  ③ 首次接入   —— 5 条好事件落盘，tag 打上，5 个 event_id 都能查回来
  ④ **幂等键是业务键，不是文件指纹** —— 上游重导出同一批事件（字节变、事件没变）→ 落 0 行
  ⑤ bronze 对齐 —— bronze.ticket_event 一 event 一行，且集合等于 raw 的 distinct 集合
  ⑥ 旧表没事   —— raw.doc_asset / bronze.doc_asset 行数一行没动（加表不许动老表）

第 ④ 条是核心。**事件表和文档表在这一点上是相反的**：
    文档：同一份文件重复接入 → 字节相同 → sha 相同 → 判重成立
    事件：同一事件重新导出 → 字节不同 → sha 不同 → 只能靠 event_id 判重
如果哪天有人把 ticket_event 的 dedupe_key 改成 ("source_id","payload") 之类，
第 ④ 条立刻红 —— 那正是要拦的「拿内容指纹当事件身份」。

第 ⑥ 条同样重要、也同样容易被忽略：加表最典型的翻车方式不是新表错，而是
改 land/gate 的时候顺手把文档表写坏了（这次 land 从 80 行硬编码改成契约驱动，
就是在这条保护下改的）。

退出码：
  0  全过
  3  连不上湖仓 / PG / Trino / SQLMesh
  4  DoD 有条目没通过
"""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[2]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"  # 仅用于尚未迁移的 SQLMesh 工程（sqlmesh/）
sys.path.insert(0, str(PLATFORM))

from ingest import db, fetch, gate, registry, run as runner  # noqa: E402
from ingest.land import existing_keys  # noqa: E402
from lakehouse.catalog import config, load_table  # noqa: E402
from lakehouse.raw_tables import NAMESPACE, RAW_TABLES  # noqa: E402
from seeds import make_seed  # noqa: E402

COMPOSE = PLATFORM / "infra" / "docker-compose.yml"
from runtime.sqlmesh.compose import ensure_project  # noqa: E402
TRANSFORMS = ensure_project(DATA_MODEL)
SQLMESH = Path(sys.executable).parent / "sqlmesh"

SOURCE = "seed_ticket_apac"
TABLE = "ticket_event"
RESULTS: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    RESULTS.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def trino(sql: str) -> tuple[int, str]:
    proc = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "exec", "-T", "trino",
         "trino", "--execute", sql, "--output-format", "TSV"],
        capture_output=True, text=True, timeout=180,
    )
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def scalar(sql: str) -> str | None:
    rc, out = trino(sql)
    return out.splitlines()[0].strip() if rc == 0 and out else None


def plan(restate: bool = False) -> tuple[int, str]:
    cmd = [str(SQLMESH), "plan", "prod", "--auto-apply", "--no-prompts"]
    if restate:
        cmd += ["--restate-model", f"bronze.{TABLE}"]
    proc = subprocess.run(cmd, cwd=str(TRANSFORMS), capture_output=True, text=True, timeout=300)
    return proc.returncode, (proc.stdout or "") + (proc.stderr or "")


def objects_on_source(spec) -> dict[str, tuple[str, str]]:
    """源上每个好对象 → (sha256, event_id)。坏样本跳过。

    event_id 用 gate 里**同一个函数**算 —— 测试不能自己再写一套派生逻辑，
    否则「测试通过」只证明两份实现写得一样，不证明生产那条路是对的。
    """
    out: dict[str, tuple[str, str]] = {}
    for obj in fetch.discover(spec):
        if "bad_" in obj.key:
            continue
        body = json.loads(fetch.read_bytes(obj))
        out[obj.key] = (
            obj.sha256,
            gate.event_id_of(body.get("ticket_id"), body.get("event_type"), body.get("occurred_at")),
        )
    return out


def main() -> int:
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%M%S")
    batch1 = f"batch_{now:%Y%m%dT%H%MZ}"
    batch2 = f"batch_{(now + timedelta(minutes=1)):%Y%m%dT%H%MZ}"
    spec = registry.load(SOURCE)

    print(f"源 {SOURCE}（{spec.contract}）  批次 {batch1} / {batch2}")
    print(f"湖仓 {config().catalog_uri}\n")

    try:
        cat_table = load_table((NAMESPACE, TABLE))
        load_table((NAMESPACE, "doc_asset"))
    except Exception as e:  # noqa: BLE001
        print(f"[FATAL] 读不到 raw 表：{type(e).__name__}: {str(e)[:200]}")
        print("        先 `make raw`（python -m lakehouse.raw_tables ensure）。")
        return 3

    # ---------- ① 结构 ----------
    print("① raw.ticket_event 结构")
    want = RAW_TABLES[TABLE]
    got_fields = {f.name for f in cat_table.schema().fields}
    want_fields = {f.name for f in want.schema.fields}
    check("字段集合与 raw_tables 定义一致", got_fields == want_fields,
          f"多了 {sorted(got_fields - want_fields)} 少了 {sorted(want_fields - got_fields)}"
          if got_fields != want_fields else f"{len(got_fields)} 个字段")
    check(
        "必填列与定义一致",
        {f.name for f in cat_table.schema().fields if f.required}
        == {f.name for f in want.schema.fields if f.required},
        f"{len([f for f in want.schema.fields if f.required])} 个必填",
    )
    part = cat_table.spec()
    check(
        "分区轴 = days(occurred_at)（事件时间，不是接入时间）",
        len(part.fields) == 1 and part.fields[0].name == "occurred_day"
        and str(part.fields[0].transform) == "day",
        ", ".join(f"{p.name}:{p.transform}" for p in part.fields),
    )
    check(
        "幂等键声明为 (source_id, event_id) —— 业务键，不是内容指纹",
        want.dedupe_key == ("source_id", "event_id"),
        f"实际 {want.dedupe_key}",
    )

    # ---------- 造数据 ----------
    # 清空本源历史对象：「fetch 取到 8 个」「落 5 行」这类断言的前提是目录里只有本批对象。
    # 规矩同上：测试自己负责干净的前置状态。
    fs = fetch.client()
    if fs.exists(spec.root):
        fs.rm(spec.root, recursive=True)
        print(f"  清掉历史残留：{spec.root}")

    legacy_raw_before = load_table((NAMESPACE, "doc_asset")).scan().to_arrow().num_rows
    legacy_bronze_before = scalar("SELECT count(*) FROM iceberg.bronze.doc_asset")

    keys = make_seed.upload(spec, good=5, tag=stamp)
    before = objects_on_source(spec)
    print(f"\n造数：{len(keys)} 个对象（5 好 + 3 坏），本次 5 条事件")
    check("源上 5 条好事件、事件 id 互不相同", len(before) == 5 and len({v[1] for v in before.values()}) == 5,
          f"{sorted(before.values())}")

    # ---------- ③ 首次接入 ----------
    print("\n② 首次接入：5 条落盘、3 条被拦、tag 打上")
    code = runner.run(SOURCE, batch_id=batch1, ignore_cursor=True, quiet=True)
    check("接入退出码 0", code == 0, f"实际 {code}")

    expected_ids = {v[1] for v in before.values()}
    keys_now = existing_keys(want, SOURCE)
    # 幂等键是 (source_id, event_id)，按列名取，不按位置猜 —— 位置会随 dedupe_key 变。
    ev_at = want.dedupe_key.index("event_id")
    landed_ids = {k[ev_at] for k in keys_now}
    check("5 个 event_id 全部落进 raw（按幂等键核对，不看行数）",
          expected_ids <= landed_ids, f"缺 {sorted(expected_ids - landed_ids)}")

    with db.connection() as conn:
        rows = conn.execute(
            """SELECT stage, status, rows_landed, rows_rejected, detail
                 FROM ops.run_evidence WHERE source_id = %s AND batch_id = %s
                ORDER BY started_at""",
            (SOURCE, batch1),
        ).fetchall()
        bad_refs = [f"s3://{k}" for k in keys if "bad_" in k]
        bad = conn.execute(
            # 按 asset_ref 精确核对「本次这 3 个坏对象」，不按 batch_id 数行：
            # batch_id 只精确到分钟，同一分钟里跑第二遍（重试/验证）会累加，
            # 于是断言从「3 条」变成「6 条」—— 这条断言曾经这么红过两次。
            """SELECT failed_field, count(DISTINCT asset_ref) FROM gov.contract_violation
                WHERE asset_ref = ANY(%s) AND batch_id = %s GROUP BY failed_field""",
            (bad_refs, batch1),
        ).fetchall()
    by_stage = {r[0]: r for r in rows}
    check("证据链四段齐全（fetch/gate/land/record）",
          set(by_stage) == {"fetch", "gate", "land", "record"}, f"实际 {sorted(by_stage)}")
    check("land 报落 5 行", (by_stage.get("land") or (None, None, 0))[2] == 5,
          f"实际 {by_stage.get('land')}")
    check("gate 报拒 3 条", (by_stage.get("gate") or (None, None, None, 0))[3] == 3,
          f"实际 {by_stage.get('gate')}")

    failed_fields = dict(bad)
    check(
        "3 类坏事件各自拦在正确的字段上（tenant_id / event_type / object）",
        set(failed_fields) == {"tenant_id", "event_type", "object"} and sum(failed_fields.values()) == 3,
        f"实际 {failed_fields}",
    )

    land_detail = (by_stage.get("land") or (None,) * 5)[4]
    tag = (land_detail or {}).get("tag") if isinstance(land_detail, dict) else None
    check(
        "落盘后打了 tag（回看这一批的唯一入口）",
        bool(tag) and tag.startswith(f"{SOURCE}.{batch1}."),
        f"tag = {tag}",
    )

    # ---------- ④ 重导出：字节变、事件没变 ----------
    print("\n③ 上游重导出同一批事件（缩进 + 多一个信封字段）→ 必须落 0 行")
    make_seed.upload_events(spec, good=5, tag=stamp, reexport=True)
    after = objects_on_source(spec)

    sha_changed = {k: before[k][0] != after[k][0] for k in before}
    check(
        "重导出确实改了字节（sha256 全变）",
        all(sha_changed.values()),
        f"{sum(sha_changed.values())}/{len(sha_changed)} 个对象的 sha 变了",
    )
    check(
        "事件身份没变（event_id 集合完全相同）",
        {v[1] for v in before.values()} == {v[1] for v in after.values()},
        "若这里变了，说明 event_id 混进了字节/信封字段 —— 那它就不是业务键了",
    )

    # 行数必须**从盘上重读**：脚本开头那个 cat_table 是几秒前的快照，
    # 拿它当「重跑前」就等于拿旧数据比新数据，必然得出「多了一倍」的假结论
    # （第一次写这条断言就是这么翻的：5 → 10，看着像幂等失效，其实是自己拿错了基线）。
    rows_before_retry = load_table((NAMESPACE, TABLE)).scan().to_arrow().num_rows
    code2 = runner.run(SOURCE, batch_id=batch2, ignore_cursor=True, quiet=True)
    check("重导出后接入退出码 0", code2 == 0, f"实际 {code2}")

    cat_table = load_table((NAMESPACE, TABLE))
    rows_after_retry = cat_table.scan().to_arrow().num_rows
    check(
        "落 0 行、表总行数不变 —— 幂等键按 business key 生效",
        rows_after_retry == rows_before_retry,
        f"重跑前 {rows_before_retry} 行 → 重跑后 {rows_after_retry} 行",
    )
    with db.connection() as conn:
        retry_land = conn.execute(
            """SELECT rows_landed, detail FROM ops.run_evidence
                WHERE source_id = %s AND batch_id = %s AND stage = 'land'""",
            (SOURCE, batch2),
        ).fetchone()
    landed_n = retry_land[0] if retry_land else None
    dup_n = (retry_land[1] or {}).get("duplicated") if retry_land else None
    check("本次 land 落 0 行、重复跳过 5 行", landed_n == 0 and dup_n == 5,
          f"落 {landed_n} 行 / 重复 {dup_n} 行")

    # ---------- ⑤ bronze 对齐 ----------
    print("\n④ bronze.ticket_event：一 event 一行，集合等于 raw")
    code3, out = plan(restate=True)
    if code3 != 0:
        check("SQLMesh 物化 bronze.ticket_event", False, out[-600:])
        return 3
    raw_distinct = scalar(
        f"SELECT count(DISTINCT event_id) FROM iceberg.raw.ticket_event WHERE source_id = '{SOURCE}'"
    )
    bronze_rows = scalar(f"SELECT count(*) FROM iceberg.bronze.ticket_event WHERE source_id = '{SOURCE}'")
    check(
        "bronze 一 event 一行（行数 == raw 的 distinct event_id 数）",
        raw_distinct is not None and raw_distinct == bronze_rows,
        f"raw distinct={raw_distinct} / bronze={bronze_rows}",
    )
    check(
        "bronze 里能查到本批这 5 条事件",
        scalar(
            "SELECT count(*) FROM iceberg.bronze.ticket_event WHERE event_id IN ("
            + ",".join(f"'{e}'" for e in sorted(expected_ids))
            + ")"
        ) == "5",
        f"期望 5 条：{sorted(expected_ids)}",
    )

    # ---------- ⑥ 旧表不受影响 ----------
    print("\n⑤ 旧表（doc_asset 一侧）一行没动")
    legacy_raw_after = load_table((NAMESPACE, "doc_asset")).scan().to_arrow().num_rows
    legacy_bronze_after = scalar("SELECT count(*) FROM iceberg.bronze.doc_asset")
    check(
        "raw.doc_asset 行数不变",
        legacy_raw_after == legacy_raw_before,
        f"{legacy_raw_before} → {legacy_raw_after}",
    )
    check(
        "bronze.doc_asset 行数不变（加表没有触发别人的全量重算）",
        legacy_bronze_before == legacy_bronze_after,
        f"{legacy_bronze_before} → {legacy_bronze_after}",
    )

    # ---------- ⑦ 跨引擎 ----------
    print("\n⑥ Trino 读得到（跨引擎）")
    check(
        "Trino 能查 raw.ticket_event 且按事件时间分区可见",
        int(scalar(f"SELECT count(*) FROM iceberg.raw.ticket_event WHERE source_id = '{SOURCE}'") or 0) >= 5,
        f"实际 {scalar(f'SELECT count(*) FROM iceberg.raw.ticket_event')}",
    )

    failed = [r for r in RESULTS if not r[1]]
    print("=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        return 4
    print("加一张表成立：结构对、门禁拦得住、幂等键是业务键、bronze 对齐、旧表没动。")
    return 0


if __name__ == "__main__":
    sys.exit(main())

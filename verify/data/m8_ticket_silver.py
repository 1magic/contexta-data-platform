"""M8 DoD：**工单事实表**（平台 fixture + 生命周期/迟到/重开/跨租户，ADR 0014）。

稳定视图 / 口径 / 唯一性断言已迁到 `data-model/tests/model/ticket_current.py`；
原编号 ①/⑦/⑧ 不在本脚本中，②-⑥/⑨ 保留原编号便于对照。

bronze.ticket_event 是 append-only 事件流：一张工单会有 created / updated /
comment_added / closed 多条。silver.ticket_current 回答的是另一件事：
**这张工单现在是什么状态**。两者关系与 doc_asset → doc_object 同构。

要证的九件事，按执行顺序排（前半段造数据，后半段在最终状态上做全局对账）：

  ① 结构对     —— silver.ticket_current 是对外的稳定 VIEW，物理表在 sqlmesh__silver
  ② 造探针     —— 往独享源 seed_ticket_emea/probe/ 写一组固定时间戳的生命周期事件，接入 + restate
  ③ 生命周期   —— 5 条事件收成 1 行：状态/创建时间/关闭时间/事件数都对
  ④ **迟到事件** —— 补录一条更早的 created：created_at 前移、event_count +1，
                   **当前态一格都不许改**（这才是「按 occurred_at 取最新」的意义）
  ⑤ 重开       —— closed 之后来一条 open：closed_at 自动回到 NULL（不是永远留着关闭时间）
  ⑥ **跨租户不合并** —— 同一 ticket_id 在 apac / emea 两个租户下必须是两行
  ⑦ 口径对     —— 全表逐行：current_event_id == bronze 里该工单 occurred_at 最大的那条（双向 EXCEPT）
  ⑧ 主键唯一   —— 无重复 (source_id, tenant_id, ticket_id)
  ⑨ 重建安全   —— restate 之后整张表的指纹不变；顺带老表 silver.doc_object 一行没动

第 ④ 和第 ⑥ 是这次的核心，理由各不相同：

  ④ 是这个模型**唯一不能靠「只读新行」的增量实现**的地方。迟到事件按到达顺序看是新的，
     按业务时间看是旧的：只看新行会拿旧状态覆盖当前态，而且完全静默（表里永远有值）。
     必须整组重算才对。

  ⑥ 是契约里「跨租户串数是这个项目最贵的一类事故」那句的落地。租户不进键的模型看起来
     一切正常 —— 只是把两家的工单合成了一张，而且合并后事件数还翻倍，像「数据更全了」。

退出码：
  0  全过
  3  连不上 Trino / bronze 读不到
  4  DoD 有条目没通过
  5  接入或 SQLMesh 失败
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[2]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"  # 仅用于尚未迁移的 SQLMesh 工程（sqlmesh/）
sys.path.insert(0, str(PLATFORM))

from ingest import fetch, registry, run as runner  # noqa: E402
from seeds import make_seed  # noqa: E402

COMPOSE = PLATFORM / "infra" / "docker-compose.yml"
from runtime.sqlmesh.compose import ensure_project  # noqa: E402
TRANSFORMS = ensure_project(DATA_MODEL)
SQLMESH = Path(sys.executable).parent / "sqlmesh"

SILVER = "iceberg.silver.ticket_current"
BRONZE = "iceberg.bronze.ticket_event"
PHYSICAL_SCHEMA = "sqlmesh__silver"

# 探针源：root 独享（seed_ticket_emea/），往里写东西不会污染正常数据。
# 选它不是随便挑的 —— 这个源本身就是「第二个工单源」，⑥ 直接用它。
PROBE_SOURCE = "seed_ticket_emea"

# 探针工单号**每轮换一个**，不落在造数的 TCK-10427x 那一批里。
# 两个理由叠在一起：
#   · ③ 断言的是精确条数，混进历史事件就永远对不齐；
#   · 事件是 append-only 的，上一轮写进去的 7 条事件删不掉。用固定号会让「第二轮跑到
#     ③ 时已经是 7 条事件、状态还被 ⑤ 改过」——第一版就是这么红的。
# 所以按 m5 的老办法：每轮用一块新地（m5 每轮换对象路径，这里换工单号）。
# 号段 TCK-900000–TCK-999999，取 epoch 秒的后 5 位 —— 两次撞上要隔 27.8 小时。
def fresh_probe_ticket() -> str:
    return f"TCK-{900000 + int(time.time()) % 100000:06d}"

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


def fmt(ts: str) -> str:
    """时间列统一格式化成分钟精度再比 —— 免得被 `UTC` 后缀或微秒位数绊住。"""
    return f"format_datetime({ts}, 'yyyy-MM-dd HH:mm:ss')"


def probe_row(ticket: str) -> list[str]:
    """把探针工单当前态的几列取成一行字符串，逐格比对。"""
    sql = (
        "SELECT current_status, coalesce(current_priority, '-'), coalesce(current_assignee, '-'), "
        f"coalesce({fmt('created_at')}, 'NULL'), coalesce({fmt('closed_at')}, 'NULL'), "
        f"{fmt('last_event_at')}, last_event_type, CAST(event_count AS VARCHAR) "
        f"FROM {SILVER} WHERE ticket_id = '{ticket}' AND source_id = '{PROBE_SOURCE}'"
    )
    got = rows(sql)
    return got[0] if len(got) == 1 else []


def put_event(key: str, *, ticket: str, event_type: str, occurred_at: str,
              status: str, priority: str, assignee: str, note: str) -> None:
    """写一条事件对象到 landing 桶。

    正文里**只放契约认的字段**：gate 的翻译器会把多余键丢掉，所以这里写什么额外的
    东西都进不了湖仓 —— 反过来说，这里也不能靠额外字段传递测试意图，只能靠对象键。
    """
    spec = registry.load(PROBE_SOURCE)
    body = {
        "ticket_id": ticket,
        "event_type": event_type,
        "tenant_id": spec.defaults["tenant"],
        "priority": priority,
        "payload": {"status": status, "assignee": assignee, "note": note},
        "occurred_at": occurred_at,
    }
    fetch.client().pipe(
        f"{spec.root}probe/{key}",
        json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode(),
        ContentType="application/json",
        Metadata={"owner": "support-platform@contexta"},
    )


def ingest_and_restate(batch: str) -> bool:
    """接入一次 + 重算 bronze（连带 silver）。返回是否都成功。

    必须 restate：raw 是 EXTERNAL 表，SQLMesh 看不见它内容变了（见 infra/README 第三节）。
    """
    code = runner.run(PROBE_SOURCE, batch_id=batch, ignore_cursor=True, quiet=True)
    if code != 0:
        print(f"  [FATAL] 接入失败（批次 {batch}），退出码 {code}")
        return False
    rc, out = apply_sqlmesh("--restate-model", "bronze.ticket_event")
    if rc != 0:
        print(f"  [FATAL] restate 失败：\n{out[-1200:]}")
        return False
    return True


def fingerprint() -> str | None:
    """整张表的指纹：行数 + 按主键排序后的逐行内容哈希。

    用来证「restate 之后结果不变」。只对行数是不够的 —— 行数一样、内容被换掉是最坏的情况。

    拼串而不是 `CAST(Row(...) AS VARCHAR)`：Trino **不支持** 行类型转字符串
    （`Cannot cast row(varchar, ...) to varchar`），第一版就是这么红的。
    每一格都套 coalesce 占位：Trino 的 `concat` 只要有一个参数是 NULL 整串就是 NULL，
    而 `concat_ws` 更糟 —— 它直接跳过 NULL，把列错位吃掉。
    """
    raw_cols = [
        "source_id", "tenant_id", "ticket_id",
        "current_status", "current_priority", "current_assignee",
        "CAST(created_at AS VARCHAR)", "CAST(closed_at AS VARCHAR)",
        "CAST(last_event_at AS VARCHAR)", "last_event_type", "current_event_id",
        "CAST(event_count AS VARCHAR)", "pii",
    ]
    cols = ", '|', ".join(f"coalesce({c}, '~')" for c in raw_cols)
    # 三个方言坑，一次踩齐（都在这台 Trino 475 上实测过）：
    #   · 没有 string_agg → 用 array_agg(... ORDER BY ...) + array_join
    #   · md5 只收 varbinary → 先 to_utf8 转过去
    #   · md5 返回 varbinary → 再 to_hex 才可比
    sql = (
        "SELECT CAST(count(*) AS VARCHAR) || '/' || coalesce(to_hex(md5(to_utf8("
        f"array_join(array_agg(concat({cols}) ORDER BY source_id, tenant_id, ticket_id), '#')))), "
        "'empty') "
        f"FROM {SILVER}"
    )
    return scalar(sql)


def main() -> int:
    print("=" * 62)
    print("M8 DoD：事件流 → 工单当前态（一工单一行）")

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
    doc_before = scalar("SELECT count(*) FROM iceberg.silver.doc_object")
    check("SQLMesh CLI 在、Trino 连得上、bronze 读得到", True,
          f"顺手记下老表 baseline：silver.doc_object = {doc_before} 行")

    # ---------- ② 造探针：一个工单的完整生命周期 ----------
    print("\n② 造一个工单的完整生命周期（5 条事件，时间戳写死）")
    ticket = fresh_probe_ticket()
    # 时间戳写死是关键：event_id 由 (ticket_id, event_type, occurred_at) 派生，
    # 写死 → 每次跑 DoD 都是同一批事件 → 落 0 行 → ③ 的精确条数可以反复断言。
    lifecycle = [
        ("created.json", "ticket_created", "2026-11-20T09:00:00Z", "new", "p2", "E99001", "建单"),
        ("updated1.json", "ticket_updated", "2026-11-20T09:10:00Z", "open", "p3", "E99002", "改分类"),
        ("comment.json", "comment_added", "2026-11-20T09:20:00Z", "pending", "p3", "E99003", "等客户回复"),
        ("updated2.json", "ticket_updated", "2026-11-20T09:30:00Z", "open", "p4", "E99004", "客户回复"),
        ("closed.json", "ticket_closed", "2026-11-20T09:40:00Z", "closed", "p1", "E99005", "关闭"),
    ]
    for key, etype, ts, status, prio, assignee, note in lifecycle:
        put_event(key, ticket=ticket, event_type=etype, occurred_at=ts,
                  status=status, priority=prio, assignee=assignee, note=note)
    if not ingest_and_restate("batch_20261120T0950Z"):
        return 5
    check(f"5 条事件已接入并重算到下表层（本轮探针工单 {ticket}）", True)

    # ---------- ③ 生命周期收成一行 ----------
    print("\n③ 5 条事件 → 1 行，当前态取自 occurred_at 最大的那条")
    got = probe_row(ticket)
    want = ["closed", "p1", "E99005", "2026-11-20 09:00:00", "2026-11-20 09:40:00",
            "2026-11-20 09:40:00", "ticket_closed", "5"]
    cols = ["状态", "优先级", "处理人", "创建时间", "关闭时间", "最后事件时间", "最后事件类型", "事件数"]
    if not got:
        check("探针工单在 silver 里有且只有一行", False, "行数不是 1 —— 后面几格没法比")
    else:
        check("探针工单在 silver 里有且只有一行", True)
        bad = [f"{c}: {g}（期望 {w}）" for c, g, w in zip(cols, got, want) if g != w]
        check("状态/优先级/处理人取自最后一条事件，创建取最早 created，关闭取关闭那条",
              not bad, "；".join(bad) if bad else "；".join(f"{c}={g}" for c, g in zip(cols, got)))

    # ---------- ④ 迟到事件 ----------
    print("\n④ 补录一条更早的 created：创建时间前移，但当前态一格都不许动")
    put_event("late_created.json", ticket=ticket, event_type="ticket_created",
              occurred_at="2026-11-20T08:00:00Z", status="new", priority="p2",
              assignee="E99000", note="补录：上游漏传的建单事件")
    if not ingest_and_restate("batch_20261120T0951Z"):
        return 5
    late = probe_row(ticket)
    check(
        "created_at 前移到补录那条（08:00），不是保持原来的 09:00",
        len(late) > 3 and late[3] == "2026-11-20 08:00:00",
        f"实际 {late[3] if len(late) > 3 else '(没查到)'}",
    )
    check(
        "event_count +1（补录事件进了流水计数）",
        len(late) > 7 and late[7] == "6",
        f"实际 {late[7] if len(late) > 7 else '(没查到)'}",
    )
    check(
        "**当前态没被改**：状态/优先级/处理人/最后事件时间/关闭时间仍是 09:40 那条",
        late[:3] == ["closed", "p1", "E99005"]
        and late[4] == "2026-11-20 09:40:00"
        and late[5] == "2026-11-20 09:40:00"
        and late[6] == "ticket_closed",
        f"实际 {late[:7]}",
    )

    # ---------- ⑤ 重开 ----------
    print("\n⑤ 关闭之后又来了新事件：closed_at 必须回到 NULL")
    put_event("reopen.json", ticket=ticket, event_type="ticket_updated",
              occurred_at="2026-11-20T10:00:00Z", status="open", priority="p4",
              assignee="E99006", note="客户说没解决，重开")
    if not ingest_and_restate("batch_20261120T0952Z"):
        return 5
    reopened = probe_row(ticket)
    check(
        "当前状态变回 open、last_event_type 是 ticket_updated",
        len(reopened) > 6 and reopened[0] == "open" and reopened[6] == "ticket_updated",
        f"实际 {reopened[:7]}",
    )
    check(
        "closed_at 回到 NULL（不是把关闭时间一直留着）",
        len(reopened) > 4 and reopened[4] == "NULL",
        f"实际 {reopened[4] if len(reopened) > 4 else '(没查到)'}",
    )
    check(
        "created_at 仍是补录后的 08:00（重开不影响创建时间）",
        len(reopened) > 3 and reopened[3] == "2026-11-20 08:00:00",
        f"实际 {reopened[3] if len(reopened) > 3 else '(没查到)'}",
    )

    # ---------- ⑥ 跨租户不合并 ----------
    print("\n⑥ 同号工单在两个租户下必须是两行")
    emea_spec = registry.load(PROBE_SOURCE)
    make_seed.upload(emea_spec, good=5, tag="")
    if runner.run(PROBE_SOURCE, batch_id="batch_20261120T0953Z", ignore_cursor=True, quiet=True) != 0:
        print("  [FATAL] 接入 emea 标准批次失败")
        return 5
    rc, out = apply_sqlmesh("--restate-model", "bronze.ticket_event")
    if rc != 0:
        print(f"  [FATAL] restate 失败：\n{out[-1200:]}")
        return 5

    per_tenant = rows(
        f"SELECT tenant_id, count(*) FROM {SILVER} WHERE ticket_id = 'TCK-104271' "
        "GROUP BY 1 ORDER BY 1"
    )
    got_map = {t: int(n) for t, n in per_tenant}
    check(
        "TCK-104271 在 apac 与 emea 各有一行（跨租户没有被合并成一行）",
        got_map.get("apac") == 1 and got_map.get("emea") == 1,
        f"实际 {got_map}",
    )
    check(
        "两行的 source_id 也不同（跨源不合并，与 bronze 的同一条原则）",
        scalar(
            f"SELECT count(DISTINCT source_id) FROM {SILVER} WHERE ticket_id = 'TCK-104271'"
        ) == "2",
        "",
    )

    # ---------- ⑨ 重建安全 + 老表不动 ----------
    print("\n⑨ restate 之后结果不变；老表一行没动")
    before = fingerprint()
    rc, out = apply_sqlmesh("--restate-model", "silver.ticket_current")
    if rc != 0:
        print(f"  [FATAL] restate silver 失败：\n{out[-1200:]}")
        return 5
    after = fingerprint()
    check(
        "重建后整表指纹不变（INCREMENTAL_BY_UNIQUE_KEY 重建必须幂等）",
        before is not None and before == after,
        f"{before} → {after}",
    )
    doc_after = scalar("SELECT count(*) FROM iceberg.silver.doc_object")
    check(
        "silver.doc_object 行数不变（加表没有触发别人的重算）",
        doc_before == doc_after,
        f"{doc_before} → {doc_after}",
    )

    failed = [r for r in results if not r[1]]
    print("\n" + "=" * 62)
    print(f"{len(results) - len(failed)}/{len(results)} 通过")
    if failed:
        print("未通过：")
        for label, _, detail in failed:
            print(f"  · {label}" + (f"\n    {detail}" if detail else ""))
        return 4
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""DoD：接入作业是不是真的成立。

「跑通了」不算成立 —— 一个能跑但会重复写、会丢批、回滚不了、门禁漏拦的作业，
跑通一百次也还是错的。所以这里只验会被证伪的东西：

  ① 门禁       —— 3 份好的进 raw，2 份坏的进 gov.contract_violation，且失败字段路径对
  ② 幂等       —— 同一批再跑一次：落 0 行，raw 一行不多
  ③ 锚点       —— 落盘后 run_evidence 里有 (ref, hash)，且用那个 tag 能把这一批读回来
  ④ 提交式推进 —— 在 record 前人为炸掉：水位不动、失败计数 +1
  ⑤ 失败可见   —— 连炸三次，consecutive_failures 逐次递增；恢复成功后归零
  ⑥ 跨引擎     —— Trino 能查到这批数据，行数对得上

自己造自己的数据：每次往 `s3://contexta-landing/_verify/<时间戳>/` 塞
3 份内容唯一的好对象 + 2 份坏对象，跑完删掉对象。因为内容里拌了时间戳，
sha256 每次都不同，断言始终有「本次新落盘」的东西可看，不依赖历史状态。

raw 里的行**不删**（数据侧没有 DELETE 权限，这是刻意的）：按 source_id=seed_verify
隔离，不参与任何业务。想看就 `SELECT ... WHERE source_id='seed_verify'`。

退出码：
  0  全过
  3  连不上湖仓 / PG / Trino
  4  DoD 有条目没通过
"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[2]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"  # 仅用于尚未迁移的 SQLMesh 工程（sqlmesh/）
sys.path.insert(0, str(PLATFORM))

from ingest import db, fetch, registry, run as runner  # noqa: E402
from ingest.land import existing_sha256  # noqa: E402
from lakehouse.catalog import config, current_commit, load_table  # noqa: E402
from lakehouse.raw_tables import NAMESPACE  # noqa: E402
from seeds import make_seed  # noqa: E402

COMPOSE = PLATFORM / "infra" / "docker-compose.yml"
SOURCE = "seed_verify"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def raw_count(source_id: str | None = None, ref: str = "main") -> int:
    arrow = load_table((NAMESPACE, "doc_asset"), ref=ref).scan().to_arrow()
    if source_id is None:
        return arrow.num_rows
    return sum(1 for s in arrow.column("source_id").to_pylist() if s == source_id)


def trino(sql: str) -> tuple[int, str]:
    proc = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "exec", "-T", "trino",
         "trino", "--execute", sql, "--output-format", "TSV"],
        capture_output=True, text=True,
    )
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def state(conn) -> dict:
    return db.load_state(conn, SOURCE) or {}


def main() -> int:
    spec = registry.load(SOURCE)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    batch = f"batch_{datetime.now(timezone.utc):%Y%m%dT%H%MZ}"
    print(f"源 {SOURCE}（{spec.contract}）批次 {batch}")
    print(f"湖仓 {config().catalog_uri}\n")

    try:
        base_total = raw_count()
        base_source = raw_count(SOURCE)
    except Exception as e:  # noqa: BLE001
        print(f"[FATAL] 读不到 raw.doc_asset：{type(e).__name__}: {str(e)[:200]}")
        print("        先 `make raw`，再看 `make health`。")
        return 3

    # ---------- 造数据 ----------
    # 先清空本源的历史残留。下面「fetch 取到 5 个对象」这类断言，前提是目录里
    # **只有本批对象**；上一轮要是中途崩了没删干净，这次就会平白多出几个。
    # 实测踩过：另一个 DoD 抛异常留下的 4 个对象，让这里从 5 变成 9，三条断言一起红，
    # 而报告里完全看不出是"别人留下的脏数据"。
    # 规矩：**测试自己负责准备干净的前置状态**，别指望上一轮善后。
    fs = fetch.client()
    if fs.exists(spec.root):
        fs.rm(spec.root, recursive=True)
        print(f"  清掉历史残留：{spec.root}")

    print(f"① 造一批唯一对象（_verify/{stamp}/）")
    keys = make_seed.upload(spec, good=3, tag=stamp)
    print(f"  上传 {len(keys)} 个对象（3 好 + 2 坏）")

    # 先把"本批应该长什么样"算出来：asset_id 由内容指纹派生，所以这里算出的是标准答案。
    # 后面所有断言都对着这个集合查，而不是对着「行数」查 —— 行数会被同批历史污染
    # （同一个 batch_id 在一分钟内跑两次是合法的，行数就变成 6 了）。
    objs = fetch.discover(spec)
    expect_ids = {f"doc_{o.sha256[:16]}" for o in objs if "bad_" not in o.key}
    check("本批应有 3 条资产（从内容指纹算出）", len(expect_ids) == 3, f"实际 {len(expect_ids)}")

    try:
        with db.connection() as conn:
            before_state = state(conn)

            # ---------- 正常跑一次 ----------
            print("\n② 跑一次接入")
            code = runner.run(SOURCE, batch_id=batch, ignore_cursor=True, quiet=True)
            check("作业退出码 = 0", code == 0, f"实际 {code}")

            ev = evidence_of(conn, batch)
            check(
                "fetch 取到 5 个对象",
                ev.get("fetch", {}).get("rows_read") == 5,
                f"实际 {ev.get('fetch', {}).get('rows_read')}",
            )
            check(
                "门禁：3 条过、2 条拒",
                ev.get("gate", {}).get("rows_read") == 5 and ev.get("gate", {}).get("rows_rejected") == 2,
                f"过 {ev.get('gate', {}).get('rows_read')} / 拒 {ev.get('gate', {}).get('rows_rejected')}",
            )
            check(
                "land：落 3 行",
                ev.get("land", {}).get("rows_landed") == 3,
                f"实际 {ev.get('land', {}).get('rows_landed')}",
            )

            landed_delta = raw_count() - base_total
            check("raw 总行数正好 +3", landed_delta == 3, f"实际 +{landed_delta}")
            check("该源在 raw 里 3 行", raw_count(SOURCE) - base_source == 3,
                  f"实际 +{raw_count(SOURCE) - base_source}")

            # ---------- 门禁细节 ----------
            print("\n③ 门禁：坏数据落到哪了")
            # 只认本次上传的坏对象：contract_violation 是 append-only 的工单表，
            # 同批次的历史遗留也会在里面，按 batch 查会把上一轮的结果算进来。
            # upload() 返回的 key 带着桶名（s3fs 的路径形式），拼 uri 前要先剥掉，
            # 否则会拼出 s3://bucket/bucket/... —— 这种错看着像"查不到数据"，其实是拼错了。
            bad_refs = [f"s3://{k}" for k in keys if "bad_" in k]
            rows = conn.execute(
                """SELECT failed_field FROM gov.contract_violation
                    WHERE source_id = %s AND asset_ref = ANY(%s) ORDER BY failed_field""",
                (SOURCE, bad_refs),
            ).fetchall()
            fields = [r[0] for r in rows]
            check("本次 2 个坏对象各有 1 条违规记录", len(fields) == 2, f"实际 {fields}")
            check(
                "失败字段路径 = object.content_type / owner",
                fields == ["object.content_type", "owner"],
                f"实际 {fields}",
            )

            # ---------- 幂等 ----------
            print("\n④ 幂等：同一批再跑一次（忽略游标，强制重新取全量）")
            code = runner.run(SOURCE, batch_id=batch, ignore_cursor=True, quiet=True)
            ev2 = evidence_of(conn, batch)
            check("再跑一次退出码 = 0", code == 0, f"实际 {code}")
            check(
                "第二次落 0 行（指纹去重生效）",
                ev2.get("land", {}).get("rows_landed") == 0,
                f"实际 {ev2.get('land', {}).get('rows_landed')}；"
                f"detail={ev2.get('land', {}).get('detail')}",
            )
            check("raw 行数没变（幂等）", raw_count() == base_total + 3,
                  f"实际 {raw_count()}，期望 {base_total + 3}")

            # ---------- 锚点 ----------
            print("\n⑤ 锚点：这批能不能按 (ref, hash) 读回来")
            # 取「真正落过盘」的那条 land 证据：幂等重跑那条是 skipped，没有 tag。
            row = conn.execute(
                """SELECT nessie_ref, nessie_commit_hash, detail FROM ops.run_evidence
                    WHERE source_id = %s AND batch_id = %s AND stage = 'land' AND rows_landed > 0
                    ORDER BY started_at DESC LIMIT 1""",
                (SOURCE, batch),
            ).fetchone()
            land_row = {"nessie_ref": row[0], "nessie_commit_hash": row[1], "detail": row[2]} if row else {}
            ref, commit = land_row.get("nessie_ref"), land_row.get("nessie_commit_hash")
            check("land 证据里 ref / hash 都有值", bool(ref) and bool(commit) and len(commit) == 64,
                  f"ref={ref} hash={(commit or '')[:16]}…")
            check("hash 与 main 当前一致（没有任何写入漂移）", commit == current_commit(),
                  f"证据 {(commit or '')[:12]} vs 当前 {current_commit()[:12]}")

            tag = (land_row.get("detail") or {}).get("tag")
            check(
                "证据里记了 tag 名（回看必须用它，不是自己拼）",
                bool(tag) and tag.startswith(f"{SOURCE}.{batch}."),
                f"实际 {tag}",
            )
            at_tag = load_table((NAMESPACE, "doc_asset"), ref=tag).scan().to_arrow()
            tag_ids = {
                a for src, a in zip(at_tag.column("source_id").to_pylist(),
                                    at_tag.column("asset_id").to_pylist())
                if src == SOURCE
            }
            missing = sorted(expect_ids - tag_ids)
            check(
                f"按 ref={tag} 能读回本批的 3 条资产",
                not missing,
                f"缺 {missing}" if missing else "三条资产全在（按内容指纹核对，不按行数）",
            )

            # ---------- 提交式推进 ----------
            print("\n⑥ 提交式推进：在 record 前炸掉，水位必须不动")
            before_hash = state(conn).get("last_commit_hash")
            before_success = state(conn).get("last_success_at")
            before_fail = state(conn).get("consecutive_failures") or 0
            since_ts = datetime.now(timezone.utc) - timedelta(seconds=1)
            for i in range(3):
                code = runner.run(SOURCE, batch_id=batch, ignore_cursor=True,
                                  inject_failure="record", quiet=True)
                now_fail = state(conn).get("consecutive_failures") or 0
                check(
                    f"第 {i + 1} 次注入失败：退出码 6，失败计数 → {before_fail + i + 1}",
                    code == 6 and now_fail == before_fail + i + 1,
                    f"code={code} failures={now_fail}",
                )
            st = state(conn)
            check("水位没推进（last_success_at 未变）", st.get("last_success_at") == before_success,
                  f"{before_success} → {st.get('last_success_at')}")
            check("锚点没漂移（last_commit_hash 未变）", st.get("last_commit_hash") == before_hash,
                  f"{(before_hash or '')[:12]} → {(st.get('last_commit_hash') or '')[:12]}")

            failed_rows = conn.execute(
                """SELECT count(*) FROM ops.run_evidence
                    WHERE source_id = %s AND batch_id = %s AND stage = 'record'
                      AND status = 'failed' AND started_at >= %s""",
                (SOURCE, batch, since_ts),
            ).fetchone()[0]
            check("3 次失败都留下了 failed 证据", failed_rows == 3, f"实际 {failed_rows} 条")

            # ---------- 恢复 ----------
            print("\n⑦ 恢复：正常跑一次")
            code = runner.run(SOURCE, batch_id=batch, ignore_cursor=True, quiet=True)
            st = state(conn)
            check("退出码 0 且失败计数归零", code == 0 and (st.get("consecutive_failures") or 0) == 0,
                  f"code={code} failures={st.get('consecutive_failures')}")
            check("水位已推进（last_success_at 晚于失败前）", st.get("last_success_at") != before_success,
                  f"{before_success} → {st.get('last_success_at')}")

            # ---------- 跨引擎 ----------
            print("\n⑧ 跨引擎：Trino 能不能看到这批")
            rc, out = trino(
                f"SELECT count(*) FROM iceberg.{NAMESPACE}.doc_asset WHERE source_id = '{SOURCE}'"
            )
            if rc != 0:
                check("Trino 读 raw", False, out[:300])
            else:
                got = out.strip().splitlines()[-1].strip()
                expect = raw_count(SOURCE)
                check("Trino 行数与 PyIceberg 一致", got == str(expect), f"Trino={got} 期望={expect}")

            # ---------- 指纹一致 ----------
            check("land 的指纹集合与 raw 里这个源一致",
                  len(existing_sha256(SOURCE)) == raw_count(SOURCE),
                  f"指纹 {len(existing_sha256(SOURCE))} / 行 {raw_count(SOURCE)}")

    finally:
        make_seed.delete(spec, keys)
        print(f"\n已删除 {len(keys)} 个测试对象（raw 里的行保留，按 source_id={SOURCE} 隔离）")

    failed = [r for r in results if not r[1]]
    print("=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        return 4
    print("接入作业成立：门禁拦得住、重跑不重复、锚点读得回、失败不丢批、Trino 看得见。")
    return 0


def evidence_of(conn, batch: str) -> dict[str, dict]:
    """取本批每个阶段**最新**的一条证据。"""
    rows = conn.execute(
        """SELECT DISTINCT ON (stage) stage, status, rows_read, rows_landed, rows_rejected,
                  nessie_ref, nessie_commit_hash, detail
             FROM ops.run_evidence
            WHERE source_id = %s AND batch_id = %s
            ORDER BY stage, started_at DESC""",
        (SOURCE, batch),
    ).fetchall()
    keys = ("status", "rows_read", "rows_landed", "rows_rejected", "nessie_ref",
            "nessie_commit_hash", "detail")
    return {r[0]: dict(zip(keys, r[1:])) for r in rows}


if __name__ == "__main__":
    sys.exit(main())

"""接入作业：四段串起来跑一次。

    fetch  →  gate  →  land  →  record
    取清单   过契约   落湖仓   写证据+推水位

两条纪律（顺序错了就是灾难）：

  ① **先落盘、后推水位**。record 在 land 成功之后才更新 `ops.ingest_state`。
     反过来（先推水位再落盘）的后果是：进程一被杀，这批数据永远不会再来，
     而系统坚信自己跑过了 —— 这种错误不会报错，只会静默少数据。

  ② **每次运行都有证据**。四个阶段各写一条 `ops.run_evidence`：开始写 started，
     结束改成 succeeded / skipped / failed。半路 kill 留下的那条 started 就是线索。

用法：
    python -m ingest.run --source seed_s3_apac
    python -m ingest.run --source seed_s3_apac --batch-id batch_20261203T0540Z --ignore-cursor
    python -m ingest.run --source seed_s3_apac --inject-failure record   # 测试用

退出码：
    0  正常（含"没有新对象"）
    3  源不可达 / 路径不存在
    4  注册表写错了
    5  写湖仓或写 PG 失败
    6  人为注入的失败（--inject-failure，只在验证里用）
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Iterator

from ingest import db, fetch, gate, land, registry


class InjectedFailure(RuntimeError):
    """验证用：在某个阶段人为炸一下，检查「失败时水位真的没动」。"""


def default_batch_id() -> str:
    return f"batch_{datetime.now(timezone.utc):%Y%m%dT%H%MZ}"


@contextmanager
def _stage(conn, source_id: str, batch_id: str, name: str) -> Iterator[str]:
    """一个阶段的证据壳：进来记 started，正常走出去由调用方改状态，出错这里标 failed。

    故意不给「自动标 succeeded」的默认行为 —— 每个阶段成功时要填的计数不一样，
    强制调用方显式写，是因为漏填的时候该被看见，不该被默认值盖住。
    """
    run_id = db.new_run_id(name)
    db.evidence_start(conn, run_id, source_id, batch_id, name)
    try:
        yield run_id
    except Exception as e:  # noqa: BLE001 - 任何异常都必须留下 failed 证据
        db.evidence_finish(conn, run_id, "failed", detail={"error": f"{type(e).__name__}: {e}"[:400]})
        raise


def run(
    source_id: str,
    *,
    batch_id: str | None = None,
    ignore_cursor: bool = False,
    inject_failure: str | None = None,
    quiet: bool = False,
) -> int:
    from serve import logging_json, tracing

    tracing.setup()
    trace_id = os.environ.get("CONTEXTA_TRACE_ID") or uuid.uuid4().hex[:16]
    started = time.perf_counter()
    with tracing.span("ingest.run", **{
        tracing.TRACE_ID_ATTR: trace_id,
        "ingest.source": source_id,
        "ingest.ignore_cursor": bool(ignore_cursor),
    }) as sp:
        rc = _run_impl(
            source_id,
            batch_id=batch_id,
            ignore_cursor=ignore_cursor,
            inject_failure=inject_failure,
            quiet=quiet,
            trace_id=trace_id,
        )
        if rc != 0:
            tracing.mark_error(sp, f"ingest_exit_{rc}")
        return rc


def _run_impl(
    source_id: str,
    *,
    batch_id: str | None = None,
    ignore_cursor: bool = False,
    inject_failure: str | None = None,
    quiet: bool = False,
    trace_id: str = "",
) -> int:
    from serve import logging_json

    started = time.perf_counter()

    def say(msg: str) -> None:
        if not quiet:
            print(msg)

    def event(name: str, **fields) -> None:
        if not quiet:
            logging_json.log_event(
                name,
                service="contexta-ingest",
                component="ingest.run",
                trace_id=trace_id,
                **fields,
            )

    try:
        spec = registry.load(source_id)
    except registry.SourceSpecError as e:
        print(f"[FATAL] {e}")
        return 4

    bid = batch_id or default_batch_id()
    say(f"源 {spec.source_id}（{spec.contract}）  批次 {bid}")
    say(f"根 {spec.location}")

    with db.connection() as conn:
        state = db.load_state(conn, spec.source_id)
        since = None if ignore_cursor else (state or {}).get("cursor_updated_at")
        say(f"游标 {since.isoformat() if since else '（无，按全量取）'}"
            f"{' [ignore-cursor]' if ignore_cursor else ''}\n")

        try:
            # ---------------- ① fetch ----------------
            with _stage(conn, spec.source_id, bid, "fetch") as run_id:
                objects = fetch.discover(spec, since)
                db.evidence_finish(
                    conn, run_id,
                    "succeeded" if objects else "skipped",
                    rows_read=len(objects),
                    detail={"since": since.isoformat() if since else None,
                            "ignore_cursor": ignore_cursor},
                )
            say(f"① fetch   {len(objects)} 个对象")

            if not objects:
                say("   没有新对象，正常结束（水位不动 —— 没东西可推）")
                event("ingest.completed", source=spec.source_id, contract=spec.contract,
                      batch_id=bid, rows_read=0, rows_accepted=0, rows_rejected=0,
                      rows_landed=0, rows_duplicated=0, status="noop")
                return 0

            # ---------------- ② gate ----------------
            with _stage(conn, spec.source_id, bid, "gate") as run_id:
                outcome = gate.decide(objects, spec, bid)
                for v in outcome.rejected:
                    db.record_violation(
                        conn,
                        source_id=spec.source_id,
                        batch_id=bid,
                        asset_ref=v.asset_ref,
                        contract=spec.contract,
                        failed_field=v.failed_field,
                        message=v.message,
                    )
                db.evidence_finish(
                    conn, run_id, "succeeded",
                    rows_read=len(objects),
                    rows_rejected=len(outcome.rejected),
                    detail={"rejected": [f"{v.failed_field}: {v.message}"[:160] for v in outcome.rejected]},
                )
            say(f"② gate    过 {len(outcome.accepted)} 条，拒 {len(outcome.rejected)} 条"
                + (f"（{', '.join(v.failed_field for v in outcome.rejected)}）" if outcome.rejected else ""))

            # ---------------- ③ land ----------------
            with _stage(conn, spec.source_id, bid, "land") as run_id:
                if inject_failure == "land":
                    raise InjectedFailure("land")
                result = land.append(outcome.accepted, spec, bid)
                db.evidence_finish(
                    conn, run_id,
                    "succeeded" if result.rows_landed else "skipped",
                    rows_landed=result.rows_landed,
                    ref="main",
                    commit=result.commit_hash,
                    detail={"duplicated": result.rows_duplicated,
                            **({"tag": result.tag} if result.tag else {})},
                )
            say(f"③ land    落 {result.rows_landed} 行，重复跳过 {result.rows_duplicated} 行")
            say(f"          commit {result.commit_hash[:16]}…  tag {result.tag or '（未创建）'}")

            # ---------------- ④ record ----------------
            with _stage(conn, spec.source_id, bid, "record") as run_id:
                if inject_failure == "record":
                    raise InjectedFailure("record")
                newest = max(objects, key=lambda o: (o.last_modified, o.key))
                db.save_success(
                    conn,
                    source_id=spec.source_id,
                    cursor_at=newest.last_modified,
                    cursor_id=newest.key,
                    batch_id=bid,
                    ref="main",
                    commit=result.commit_hash,
                )
                db.evidence_finish(
                    conn, run_id, "succeeded",
                    ref="main", commit=result.commit_hash,
                    detail={"cursor_id": newest.key, "cursor_at": newest.last_modified.isoformat()},
                )
            say(f"④ record  水位推到 {newest.last_modified.isoformat()}（{newest.key}）")

            say(f"\n完成：{len(objects)} 取 → {len(outcome.accepted)} 过 → "
                f"{result.rows_landed} 落，{len(outcome.rejected)} 拒")
            event(
                "ingest.completed",
                source=spec.source_id,
                contract=spec.contract,
                batch_id=bid,
                rows_read=len(objects),
                rows_accepted=len(outcome.accepted),
                rows_rejected=len(outcome.rejected),
                rows_landed=result.rows_landed,
                rows_duplicated=result.rows_duplicated,
                commit=result.commit_hash,
                status="ok",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
            )
            return 0

        except InjectedFailure as e:
            failures = db.bump_failure(conn, spec.source_id)
            say(f"\n[INJECTED] 在 {e} 阶段人为失败。连续失败 {failures} 次；"
                f"水位没有推进（这是对的）。")
            event("ingest.failed", level="ERROR", source=spec.source_id, batch_id=bid,
                  error_type="InjectedFailure", stage=str(e), consecutive_failures=failures,
                  exit_code=6)
            return 6
        except Exception as e:  # noqa: BLE001
            failures = db.bump_failure(conn, spec.source_id)
            say(f"\n[FAIL] {type(e).__name__}: {str(e)[:300]}")
            say(f"       连续失败 {failures} 次；水位没有推进。")
            event("ingest.failed", level="ERROR", source=spec.source_id, batch_id=bid,
                  error_type=type(e).__name__, error=str(e)[:300],
                  consecutive_failures=failures, exit_code=5)
            return 5


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingest.run", description="接入作业")
    ap.add_argument("--source", required=True, help="源 id（对应 sources/<id>.yaml）")
    ap.add_argument("--batch-id", default=None, help="指定批次号；默认按当前 UTC 分钟生成")
    ap.add_argument("--ignore-cursor", action="store_true",
                    help="忽略水位全量取（幂等演练/验证用）")
    ap.add_argument("--inject-failure", choices=["land", "record"], default=None,
                    help="测试钩子：在指定阶段人为失败")
    args = ap.parse_args(argv[1:])

    try:
        return run(
            args.source,
            batch_id=args.batch_id,
            ignore_cursor=args.ignore_cursor,
            inject_failure=args.inject_failure,
        )
    except Exception as e:  # 连不上 PG 之类，连证据都写不进去
        print(f"[FATAL] {type(e).__name__}: {e}")
        return 5


if __name__ == "__main__":
    sys.exit(main(sys.argv))

"""平台侧 Spark 作业运行器（ADR 0014）。

模型仓的 Spark 作业只暴露 `run(sess, dry_run=False) -> dict`：
- SparkSession 由平台创建（local / k8s 都由这里进入）；
- 目标表 ensure 由平台负责（mig_tables）；
- 参数解析、--json-out、退出码也由平台统一处理。

用法：
    python -m runtime.spark.job_runner --repo <model-repo> --job spark.clean_doc_asset \
        [--dry-run] [--json-out PATH]
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import sys
import time
import uuid
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[2]
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))


def _exit_for(exc: Exception) -> tuple[int, str]:
    msg = str(exc)
    if isinstance(exc, ImportError):
        return 3, "runtime"
    if "是空的" in msg:
        return 2, "input"
    if "join 后行数异常" in msg:
        return 4, "join"
    if "行数异常" in msg:
        return 4, "clean"
    if "写完回读对不上" in msg:
        return 5, "write"
    return 4, "clean"


def main(argv: list[str] | None = None) -> int:
    from serve import logging_json, tracing

    tracing.setup()
    trace_id = os.environ.get("CONTEXTA_TRACE_ID") or uuid.uuid4().hex[:16]
    parser = argparse.ArgumentParser(description="Contexta Spark 作业运行器")
    parser.add_argument("--repo", required=True, help="模型仓根目录")
    parser.add_argument("--job", required=True, help="作业模块，例如 spark.clean_doc_asset")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--json-out", default=None)
    args = parser.parse_args(argv)

    repo = Path(args.repo).resolve()
    if str(repo) not in sys.path:
        sys.path.insert(0, str(repo))

    payload: dict
    stats: dict | None = None
    code = 0
    sess = None
    started = time.perf_counter()
    logging_json.log_event(
        "spark.job.started",
        service="contexta-spark",
        component="job_runner",
        job=args.job,
        repo=str(repo),
        dry_run=bool(args.dry_run),
        trace_id=trace_id,
    )
    with tracing.span("spark.job", **{
        tracing.TRACE_ID_ATTR: trace_id,
        "spark.job": args.job,
        "spark.dry_run": bool(args.dry_run),
    }) as sp:
        try:
            module = importlib.import_module(args.job)
            from lakehouse import mig_tables

            mig_tables.ensure_all()
            from runtime.spark.session import session

            sess = session(app_name="contexta-" + args.job.replace(".", "-"))
            stats = module.run(sess, dry_run=args.dry_run)
            payload = {"ok": True, **stats}
        except Exception as exc:  # noqa: BLE001
            code, stage = _exit_for(exc)
            print(f"作业失败：{exc}", file=sys.stderr)
            payload = {"ok": False, "stage": stage, "error": str(exc)}
            logging_json.log_event(
                "spark.job.failed",
                level="ERROR",
                service="contexta-spark",
                component="job_runner",
                job=args.job,
                exit_code=code,
                stage=stage,
                error_type=type(exc).__name__,
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                trace_id=trace_id,
            )
            tracing.mark_error(sp, f"{type(exc).__name__}: {exc}")
        finally:
            if sess is not None:
                try:
                    sess.stop()
                except Exception:  # noqa: BLE001
                    pass
    if code == 0:
        logging_json.log_event(
            "spark.job.completed",
            service="contexta-spark",
            component="job_runner",
            job=args.job,
            table=(stats or {}).get("table") if stats else None,
            rows_written=(stats or {}).get("rows_written") if stats else None,
            elapsed_ms=(stats or {}).get("elapsed_ms") if stats else None,
            duration_ms=round((time.perf_counter() - started) * 1000, 2),
            trace_id=trace_id,
        )

    if args.json_out:
        Path(args.json_out).write_text(
            json.dumps(payload, ensure_ascii=False), encoding="utf-8"
        )
    if code != 0:
        return code
    assert stats is not None
    print(f"目标表        {stats.get('table')}")
    for key, label in (
        ("raw_rows", "raw 行数"),
        ("cleaned_rows", "输出行数"),
        ("rows_written", "已写入"),
    ):
        if stats.get(key) is not None:
            print(f"{label}    {stats[key]}")
    if args.dry_run:
        print("模式          dry-run（未写表）")
    print(f"耗时          {stats.get('elapsed_ms')} ms")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

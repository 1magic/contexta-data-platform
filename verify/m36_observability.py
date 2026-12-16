"""DoD：可观测性基础（ADR 0015 阶段 A）。

验四件事：
  ① API `/metrics` 可被 Prometheus 文本解析，暴露 HTTP/RAG/业务 gauge；
  ② 业务指标能读 PG（collector_pg_ok=1），且没有 trace_id / 问题文本等敏感高基数 label；
  ③ 结构化日志脱敏（password / q），带 trace_id；
  ④ 失败告警带 owner / severity / runbook（可按运维责任路由）。

退出码：0 全过 / 3 环境没起（PG 连不上）/ 4 有条目没过。
"""

from __future__ import annotations

import contextlib
import io
import json
import re
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

import psycopg  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from orchestration import alerts  # noqa: E402
from serve import api, logging_json, metrics  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return bool(ok)


def main() -> int:
    print("=" * 70)
    print("DoD · 可观测性基础（ADR 0015 阶段 A）")
    try:
        with psycopg.connect(
            host=__import__("os").environ.get("PG_HOST", "localhost"),
            port=int(__import__("os").environ.get("PG_PORT", "5432")),
            user=__import__("os").environ.get("PG_USER", "contexta"),
            password=__import__("os").environ.get("PG_PASSWORD", "contexta_dev"),
            dbname=__import__("os").environ.get("PG_DATABASE", "contexta"),
            connect_timeout=2,
        ) as conn:
            conn.execute("SELECT 1")
    except Exception as e:  # noqa: BLE001
        print(f"  [FATAL] PG 连不上：{type(e).__name__}: {e}")
        return 3

    metrics.reset_business_cache()
    client = TestClient(api.app)

    print("\n① /metrics 文本暴露")
    resp = client.get("/metrics")
    check("GET /metrics 返回 200", resp.status_code == 200, f"http={resp.status_code}")
    check("Content-Type 是 Prometheus 文本", resp.headers.get("content-type", "").startswith("text/plain"))
    body = resp.text
    for name in (
        "contexta_http_requests_total",
        "contexta_http_request_duration_seconds",
        "contexta_rag_requests_total",
        "contexta_rag_elapsed_seconds",
        "contexta_rag_citations_total",
        "contexta_metrics_collector_pg_ok",
    ):
        check(f"暴露 {name}", name in body)

    print("\n② 业务 gauge 与高基数/隐私边界")
    m_ok = re.search(r"^contexta_metrics_collector_pg_ok\{[^}]*\}\s+1\s*$", body, re.M)
    check("业务指标 PG 采集成功（collector_pg_ok=1）", bool(m_ok),
          "未找到 collector_pg_ok=1" if not m_ok else "")
    business_expected = [
        "contexta_index_ready_info",
        "contexta_release_pointer_info",
        "contexta_model_deployment_info",
        "contexta_ingest_failures",
        "contexta_run_evidence_last_success_timestamp_seconds",
    ]
    # 这些指标在对应表有数据时才出现，属于正常；只检查文本不崩坏
    print("        " + ", ".join(f"{n}={'有' if n in body else '无数据'}" for n in business_expected))
    check("指标里不含 trace_id / 问题原文 label",
          "trace_id" not in body and 'q="' not in body and "question=" not in body)

    metrics.record_http("GET", "/obs-probe", 200, 0.02)
    check("record_http 能被 render 暴露", 'route="/obs-probe"' in metrics.render())

    print("\n③ 结构化日志（脱敏 + trace_id）")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        logging_json.log_event(
            "test.event", service="contexta-api", component="unit",
            password="s3cret", q="用户问题原文", trace_id="0123456789abcdef",
        )
    line = buf.getvalue().strip().splitlines()[-1]
    obj = json.loads(line)
    check("password 被脱敏", obj.get("password") == "***", str(obj.get("password")))
    check("问题原文被脱敏", obj.get("q") == "<redacted>", str(obj.get("q")))
    check("带 trace_id", obj.get("trace_id") == "0123456789abcdef")
    check("带 service/component", obj.get("service") == "contexta-api" and obj.get("component") == "unit")

    print("\n④ 只读观测角色权限边界")
    import os as _os

    def _connect_role(user_env: str, pwd_env: str, default_user: str, default_pwd: str):
        return psycopg.connect(
            host=_os.environ.get("PG_HOST", "localhost"),
            port=int(_os.environ.get("PG_PORT", "5432")),
            user=_os.environ.get(user_env, default_user),
            password=_os.environ.get(pwd_env, default_pwd),
            dbname=_os.environ.get("PG_DATABASE", "contexta"),
            autocommit=True,
            connect_timeout=2,
        )

    try:
        obs = _connect_role(
            "OBSERVER_DB_USER", "OBSERVER_DB_PASSWORD",
            "contexta_observer", "contexta_observer_dev",
        )
    except Exception as e:  # noqa: BLE001
        obs = None
        check("观测角色能连上业务库", False, f"{type(e).__name__}: {e}")
    if obs is not None:
        def _ok(sql: str) -> bool:
            try:
                obs.execute(sql)
                return True
            except psycopg.Error:
                return False

        def _denied(sql: str) -> bool:
            try:
                obs.execute(sql)
                return False
            except psycopg.Error as e:
                return "permission denied" in str(e).lower()

        check("能读 ops.ingest_state", _ok("SELECT count(*) FROM ops.ingest_state"))
        check("能读 ops.run_evidence", _ok("SELECT count(*) FROM ops.run_evidence"))
        check("能读 gov.contract_violation", _ok("SELECT count(*) FROM gov.contract_violation"))
        check("能读 idx.index_release", _ok("SELECT count(*) FROM idx.index_release"))
        check("不能写 ops.ingest_state",
              _denied("INSERT INTO ops.ingest_state (source_id) VALUES ('obs-probe')"))
        check("不能 DELETE ops.run_evidence",
              _denied("DELETE FROM ops.run_evidence WHERE run_id='x'"))
        check("不能 DDL（ops schema）",
              _denied("CREATE TABLE ops.obs_probe (id int)"))
        check("看不见 mig 迁移账本",
              _denied("SELECT count(*) FROM mig.schema_migration"))
        obs.close()

    print("\n⑤ 失败告警可按责任路由")
    a = alerts.FailureAlert(run_id="obs-probe", job_name="probe")
    d = a.to_dict()
    check("告警带 owner / severity / runbook",
          bool(d.get("owner")) and bool(d.get("severity")) and bool(d.get("runbook")),
          str({k: d.get(k) for k in ("owner", "severity", "runbook")}))
    check("文本摘要里也带 runbook 指引", "runbook：" in a.summary())

    total = len(results)
    passed = sum(1 for _, ok, _ in results if ok)
    print("\n" + "=" * 70)
    print(f"{passed}/{total} 通过")
    if passed != total:
        print("\n未通过：")
        for label, ok, detail in results:
            if not ok:
                print(f"  ✗ {label}" + (f"\n    {detail}" if detail else ""))
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

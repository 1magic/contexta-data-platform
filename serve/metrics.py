"""轻量 Prometheus 指标与业务状态采集（ADR 0015 阶段 A）。

不引入 prometheus_client：手写 counter/gauge/histogram 的文本暴露格式足够当前使用，
也避免把观测依赖带进业务服务。所有记录函数都不抛异常 —— 观测坏掉不能把请求打挂。

暴露：
  · `render()` —— Prometheus 文本格式（进程内指标 + 从 PG/Nessie 缓存的业务 gauge）
  · `record_http(...)` / `record_rag_answer(...)` —— 业务埋点
"""

from __future__ import annotations

import json
import math
import os
import threading
import time
from typing import Iterable

ENV = (
    os.environ.get("CONTEXTA_ENV")
    or os.environ.get("CONTEXTA_DEPLOY_ENV")
    or "local"
).strip() or "local"


def _escape(value: object) -> str:
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace("\n", "\\n")
        .replace('"', '\\"')
    )


def _fmt_labels(names: tuple[str, ...], values: tuple[str, ...]) -> str:
    if not names:
        return ""
    pairs = ",".join(f'{n}="{_escape(v)}"' for n, v in zip(names, values))
    return "{" + pairs + "}"


def _num(value: float) -> str:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "0"
    if float(value).is_integer():
        return str(int(value))
    return f"{value:.6g}"


def _key(names: tuple[str, ...], labels: dict | None) -> tuple[str, ...]:
    labels = labels or {}
    values = []
    for name in names:
        if name == "env" and name not in labels:
            values.append(ENV)
        else:
            values.append(str(labels.get(name, "")))
    return tuple(values)


class Counter:
    def __init__(self, name: str, help_text: str, labelnames: Iterable[str] = ()):
        self.name = name
        self.help = help_text
        self.labelnames = tuple(labelnames)
        self._values: dict[tuple[str, ...], float] = {}
        self._lock = threading.Lock()

    def inc(self, labels: dict | None = None, amount: float = 1.0) -> None:
        try:
            k = _key(self.labelnames, labels)
            with self._lock:
                self._values[k] = self._values.get(k, 0.0) + float(amount)
        except Exception:  # noqa: BLE001
            pass

    def render(self) -> list[str]:
        lines = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} counter"]
        with self._lock:
            items = sorted(self._values.items())
        for k, v in items:
            lines.append(f"{self.name}{_fmt_labels(self.labelnames, k)} {_num(v)}")
        return lines


class Gauge:
    def __init__(self, name: str, help_text: str, labelnames: Iterable[str] = ()):
        self.name = name
        self.help = help_text
        self.labelnames = tuple(labelnames)
        self._values: dict[tuple[str, ...], float] = {}
        self._lock = threading.Lock()

    def set(self, labels: dict | None = None, value: float = 0.0) -> None:
        try:
            k = _key(self.labelnames, labels)
            with self._lock:
                self._values[k] = float(value)
        except Exception:  # noqa: BLE001
            pass

    def render(self) -> list[str]:
        lines = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} gauge"]
        with self._lock:
            items = sorted(self._values.items())
        for k, v in items:
            lines.append(f"{self.name}{_fmt_labels(self.labelnames, k)} {_num(v)}")
        return lines


class Histogram:
    DEFAULT_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)

    def __init__(
        self,
        name: str,
        help_text: str,
        labelnames: Iterable[str] = (),
        buckets: Iterable[float] = DEFAULT_BUCKETS,
    ):
        self.name = name
        self.help = help_text
        self.labelnames = tuple(labelnames)
        self.buckets = tuple(sorted(float(b) for b in buckets))
        self._data: dict[tuple[str, ...], list] = {}
        self._lock = threading.Lock()

    def observe(self, labels: dict | None = None, value: float = 0.0) -> None:
        try:
            v = float(value)
            k = _key(self.labelnames, labels)
            with self._lock:
                entry = self._data.get(k)
                if entry is None:
                    entry = [[0 for _ in self.buckets], 0.0, 0]
                    self._data[k] = entry
                counts, total, count = entry
                for i, b in enumerate(self.buckets):
                    if v <= b:
                        counts[i] += 1
                entry[1] = total + v
                entry[2] = count + 1
        except Exception:  # noqa: BLE001
            pass

    def render(self) -> list[str]:
        lines = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} histogram"]
        with self._lock:
            items = sorted(self._data.items())
        for k, (counts, total, count) in items:
            label_pairs = list(zip(self.labelnames, k))
            for b, cumulative in zip(self.buckets, counts):
                labels = dict(label_pairs)
                labels["le"] = _num(b)
                names = tuple(self.labelnames) + ("le",)
                vals = k + (_num(b),)
                lines.append(f"{self.name}_bucket{_fmt_labels(names, vals)} {cumulative}")
            bucket_inf = count
            names = tuple(self.labelnames) + ("le",)
            vals = k + ("+Inf",)
            lines.append(f"{self.name}_bucket{_fmt_labels(names, vals)} {bucket_inf}")
            lines.append(f"{self.name}_sum{_fmt_labels(self.labelnames, k)} {_num(total)}")
            lines.append(f"{self.name}_count{_fmt_labels(self.labelnames, k)} {count}")
        return lines


HTTP_REQUESTS = Counter(
    "contexta_http_requests_total",
    "HTTP requests handled by Contexta API",
    ("env", "method", "route", "status"),
)
HTTP_DURATION = Histogram(
    "contexta_http_request_duration_seconds",
    "HTTP request latency in seconds",
    ("env", "method", "route"),
)
RAG_REQUESTS = Counter(
    "contexta_rag_requests_total",
    "RAG answer requests by retrieval outcome",
    ("env", "mode", "strategy", "refused", "degraded"),
)
RAG_DURATION = Histogram(
    "contexta_rag_elapsed_seconds",
    "RAG answer elapsed time in seconds",
    ("env", "mode", "refused"),
)
RAG_CITATIONS = Counter(
    "contexta_rag_citations_total",
    "Citations emitted/dropped/unknown in RAG answers",
    ("env", "kind"),
)
RAG_TOP_SCORE = Histogram(
    "contexta_rag_top_score",
    "Top retrieval score per RAG answer (when hits exist)",
    ("env", "mode"),
    buckets=(0.0, 0.05, 0.1, 0.2, 0.3, 0.45, 0.58, 0.7, 0.85, 1.0),
)
RAG_STAGE_DURATION = Histogram(
    "contexta_rag_stage_duration_seconds",
    "RAG stage latency (retrieve/validate/judge/generate)",
    ("env", "stage"),
)

_METRICS = (
    HTTP_REQUESTS,
    HTTP_DURATION,
    RAG_REQUESTS,
    RAG_DURATION,
    RAG_CITATIONS,
    RAG_TOP_SCORE,
    RAG_STAGE_DURATION,
)


def record_http(method: str, route: str, status: int, duration_seconds: float) -> None:
    try:
        route = route or "unknown"
        HTTP_REQUESTS.inc(
            {"method": method, "route": route, "status": str(status)},
            1,
        )
        HTTP_DURATION.observe({"method": method, "route": route}, duration_seconds)
    except Exception:  # noqa: BLE001
        pass


def record_rag_answer(
    *,
    mode: str,
    strategy: str,
    refused: bool,
    degraded: bool,
    elapsed_ms: int | float,
    citations: int = 0,
    dropped: int = 0,
    unknown: int = 0,
    top_score: float | None = None,
) -> None:
    try:
        mode = str(mode or "default")
        strategy = str(strategy or "none")
        refused_s = "true" if refused else "false"
        degraded_s = "true" if degraded else "false"
        RAG_REQUESTS.inc(
            {
                "mode": mode,
                "strategy": strategy,
                "refused": refused_s,
                "degraded": degraded_s,
            },
            1,
        )
        RAG_DURATION.observe(
            {"mode": mode, "refused": refused_s},
            max(0.0, float(elapsed_ms) / 1000.0),
        )
        if citations:
            RAG_CITATIONS.inc({"kind": "emitted"}, citations)
        if dropped:
            RAG_CITATIONS.inc({"kind": "dropped"}, dropped)
        if unknown:
            RAG_CITATIONS.inc({"kind": "unknown"}, unknown)
        if top_score is not None:
            RAG_TOP_SCORE.observe({"mode": mode}, float(top_score))
    except Exception:  # noqa: BLE001
        pass


def record_rag_stage(stage: str, duration_seconds: float) -> None:
    try:
        RAG_STAGE_DURATION.observe({"stage": str(stage)}, max(0.0, float(duration_seconds)))
    except Exception:  # noqa: BLE001
        pass


# ── 业务 gauge（从 PG / Nessie 读；默认不做 per-scrape 并发查询） ────────────

_BUSINESS_TTL = float(os.environ.get("CONTEXTA_METRICS_CACHE_SECONDS", "10"))
_business_lock = threading.Lock()
_business_cache: dict[str, object] = {"at": 0.0, "text": ""}


def _pg_conn():
    import psycopg

    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=os.environ.get("PG_USER", "contexta"),
        password=os.environ.get("PG_PASSWORD", "contexta_dev"),
        dbname=os.environ.get("PG_DATABASE", "contexta"),
        connect_timeout=2,
        autocommit=True,
    )


def _gauge(name: str, labels: dict[str, object] | None, value: object) -> str:
    labels = {k: str(v) for k, v in (labels or {"env": ENV}).items()}
    names = tuple(labels.keys())
    vals = tuple(labels.values())
    return f"{name}{_fmt_labels(names, vals)} {_num(float(value))}"


def _try_query(conn, sql: str):
    try:
        return conn.execute(sql).fetchall()
    except Exception:  # noqa: BLE001
        return None


def _query_business() -> str:
    lines: list[str] = []
    pg_ok = 1
    ready_rows = None
    try:
        with _pg_conn() as conn:
            ready = _try_query(
                conn,
                "SELECT index_release_id, data_release_id, embedding_model, chunk_count "
                "FROM idx.index_release WHERE state = 'ready'",
            )
            if ready is not None:
                ready_rows = ready
                for rid, drid, model, chunks in ready:
                    lines.append(_gauge(
                        "contexta_index_ready_info",
                        {"env": ENV, "release_id": rid, "data_release_id": drid or "",
                         "embedding_model": model or ""},
                        1,
                    ))
                    lines.append(_gauge(
                        "contexta_index_chunks",
                        {"env": ENV, "release_id": rid},
                        chunks or 0,
                    ))
                if ready:
                    try:
                        from serve import nessie

                        head = nessie.head()
                        drid = ready[0][1] or ""
                        lines.append(_gauge(
                            "contexta_index_data_pairing_ok",
                            {"env": ENV},
                            1 if drid == head else 0,
                        ))
                    except Exception:  # noqa: BLE001
                        pass

            ptr = _try_query(
                conn,
                "SELECT p.env, p.release_id, m.digest FROM ops.release_pointer p "
                "LEFT JOIN ops.release_manifest m ON m.release_id = p.release_id",
            )
            if ptr is not None:
                for env_name, rid, digest in ptr:
                    lines.append(_gauge(
                        "contexta_release_pointer_info",
                        {"env": env_name, "release_id": rid, "digest": digest or ""},
                        1,
                    ))

            deps = _try_query(
                conn,
                "SELECT DISTINCT ON (environment) environment, model_sha, status, approved, "
                "EXTRACT(EPOCH FROM created_at) FROM ops.model_deployment "
                "ORDER BY environment, created_at DESC",
            )
            if deps is not None:
                for env_name, sha, status, approved, ts in deps:
                    lines.append(_gauge(
                        "contexta_model_deployment_info",
                        {"env": env_name, "model_sha": sha or "", "status": status or "",
                         "approved": str(bool(approved)).lower()},
                        1,
                    ))
                    if ts is not None:
                        lines.append(_gauge(
                            "contexta_model_deployment_last_timestamp_seconds",
                            {"env": env_name},
                            ts,
                        ))
            dep_ok = _try_query(
                conn,
                "SELECT environment, EXTRACT(EPOCH FROM max(created_at)) "
                "FROM ops.model_deployment WHERE status = 'ok' GROUP BY environment",
            )
            if dep_ok is not None:
                for env_name, ts in dep_ok:
                    lines.append(_gauge(
                        "contexta_model_deployment_last_success_timestamp_seconds",
                        {"env": env_name},
                        ts or 0,
                    ))

            ingest = _try_query(
                conn,
                "SELECT source_id, EXTRACT(EPOCH FROM max(last_success_at)), "
                "COALESCE(SUM(consecutive_failures), 0) "
                "FROM ops.ingest_state GROUP BY source_id",
            )
            if ingest is not None:
                for source_id, ts, failures in ingest:
                    if ts is not None:
                        lines.append(_gauge(
                            "contexta_ingest_last_success_timestamp_seconds",
                            {"env": ENV, "source": source_id},
                            ts,
                        ))
                    lines.append(_gauge(
                        "contexta_ingest_failures",
                        {"env": ENV, "source": source_id},
                        failures or 0,
                    ))

            violations = _try_query(
                conn,
                "SELECT source_id, count(*) FROM gov.contract_violation GROUP BY source_id",
            )
            if violations is not None:
                for source_id, count in violations:
                    lines.append(_gauge(
                        "contexta_contract_violations_rows",
                        {"env": ENV, "source": source_id},
                        count,
                    ))

            ev = _try_query(
                conn,
                "SELECT eval_report_id, passed, EXTRACT(EPOCH FROM created_at), metrics "
                "FROM ops.eval_report ORDER BY created_at DESC LIMIT 1",
            )
            if ev is not None and ev:
                eid, passed, ts, eval_metrics = ev[0]
                lines.append(_gauge(
                    "contexta_eval_report_latest_info",
                    {"env": ENV, "eval_report_id": eid, "passed": str(bool(passed)).lower()},
                    1,
                ))
                if ts is not None:
                    lines.append(_gauge(
                        "contexta_eval_report_last_timestamp_seconds",
                        {"env": ENV},
                        ts,
                    ))
                if eval_metrics:
                    try:
                        m = json.loads(eval_metrics) if isinstance(eval_metrics, str) else eval_metrics
                        if isinstance(m, dict):
                            for metric_name, value in sorted(m.items()):
                                if isinstance(value, (int, float)) and not isinstance(value, bool):
                                    lines.append(_gauge(
                                        "contexta_eval_metric",
                                        {"env": ENV, "metric": metric_name,
                                         "eval_report_id": eid or ""},
                                        value,
                                    ))
                    except Exception:  # noqa: BLE001
                        pass

            bad = _try_query(
                conn,
                "SELECT count(*) FILTER (WHERE status IN ('open', 'triaged')), "
                "count(*) FILTER (WHERE status IN ('open', 'triaged') AND severity = 3) "
                "FROM ops.bad_case",
            )
            if bad is not None and bad:
                lines.append(_gauge(
                    "contexta_bad_cases_open",
                    {"env": ENV},
                    bad[0][0] or 0,
                ))
                lines.append(_gauge(
                    "contexta_bad_cases_high_severity_open",
                    {"env": ENV},
                    bad[0][1] or 0,
                ))

            evidence = _try_query(
                conn,
                "SELECT source_id, stage, EXTRACT(EPOCH FROM max(finished_at)) "
                "FROM ops.run_evidence WHERE status = 'succeeded' "
                "GROUP BY source_id, stage",
            )
            if evidence is not None:
                for source_id, stage, ts in evidence:
                    if ts is not None:
                        lines.append(_gauge(
                            "contexta_run_evidence_last_success_timestamp_seconds",
                            {"env": ENV, "source": source_id, "stage": stage},
                            ts,
                        ))
    except Exception:  # noqa: BLE001
        pg_ok = 0

    lines.append("# HELP contexta_metrics_collector_pg_ok Whether business metric PG queries succeeded")
    lines.append("# TYPE contexta_metrics_collector_pg_ok gauge")
    lines.append(_gauge("contexta_metrics_collector_pg_ok", {"env": ENV}, pg_ok))
    lines.append("# HELP contexta_metrics_business_refresh_timestamp_seconds Last successful business metric refresh")
    lines.append("# TYPE contexta_metrics_business_refresh_timestamp_seconds gauge")
    lines.append(_gauge("contexta_metrics_business_refresh_timestamp_seconds", {"env": ENV}, time.time()))
    return "\n".join(lines)


def business_metrics() -> str:
    now = time.monotonic()
    with _business_lock:
        if now - float(_business_cache["at"]) < _BUSINESS_TTL:
            return str(_business_cache["text"])
    try:
        text = _query_business()
    except Exception as exc:  # noqa: BLE001
        text = (
            "# HELP contexta_metrics_collector_pg_ok Whether business metric PG queries succeeded\n"
            "# TYPE contexta_metrics_collector_pg_ok gauge\n"
            f'{_gauge("contexta_metrics_collector_pg_ok", {"env": ENV}, 0)}\n'
        )
        print(f"[warn] business metrics failed: {type(exc).__name__}: {exc}", flush=True)
    with _business_lock:
        _business_cache["at"] = now
        _business_cache["text"] = text
    return text


def reset_business_cache() -> None:
    with _business_lock:
        _business_cache["at"] = 0.0
        _business_cache["text"] = ""


def render() -> str:
    parts: list[str] = []
    for metric in _METRICS:
        try:
            parts.extend(metric.render())
        except Exception:  # noqa: BLE001
            continue
    parts.append(business_metrics())
    return "\n".join(parts).rstrip() + "\n"

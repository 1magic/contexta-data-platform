from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

from starlette.responses import Response

from serve import api, logging_json, metrics


def test_metrics_render_exposes_http_and_rag_series(monkeypatch):
    monkeypatch.setattr(metrics, "business_metrics", lambda: "# business stub\ncontexta_business_stub 1")
    metrics.record_http("GET", "/rag/test-route", 200, 0.012)
    metrics.record_rag_answer(
        mode="hybrid",
        strategy="ident",
        refused=False,
        degraded=False,
        elapsed_ms=42,
        citations=3,
        dropped=1,
        unknown=0,
        top_score=0.8,
    )
    metrics.record_rag_stage("retrieve", 0.012)
    text = metrics.render()
    assert "contexta_http_requests_total" in text
    assert 'route="/rag/test-route"' in text
    assert "contexta_http_request_duration_seconds_bucket" in text
    assert "contexta_rag_requests_total" in text
    assert 'strategy="ident"' in text
    assert "contexta_rag_citations_total" in text
    assert "contexta_rag_top_score_bucket" in text
    assert "contexta_rag_stage_duration_seconds_bucket" in text
    assert 'stage="retrieve"' in text
    assert "contexta_business_stub 1" in text
    # 高基数/敏感字段不能出现在指标 label 里
    assert "trace_id" not in text.lower()


def test_metrics_label_escaping():
    metrics.record_http("GET", '/bad"route', 500, 0.001)
    text = metrics.render()
    assert 'route="/bad\\"route"' in text


def test_metrics_endpoint_plain_text(monkeypatch):
    monkeypatch.setattr(metrics, "render", lambda: "contexta_test_metric 1\n")
    client = api.test_client() if hasattr(api, "test_client") else None
    if client is None:
        from fastapi.testclient import TestClient

        client = TestClient(api.app)
    resp = client.get("/metrics")
    assert resp.status_code == 200
    assert resp.text == "contexta_test_metric 1\n"
    assert resp.headers["content-type"].startswith("text/plain")


def test_trace_middleware_records_http_metric(monkeypatch):
    monkeypatch.setattr(metrics, "business_metrics", lambda: "# stub")
    req = SimpleNamespace(
        headers={},
        method="GET",
        url=SimpleNamespace(path="/observability-probe"),
        state=SimpleNamespace(),
        scope={"route": SimpleNamespace(path="/observability-probe")},
    )

    async def call_next(_req):
        return Response(status_code=204)

    response = asyncio.run(api._trace_middleware(req, call_next))
    assert response.status_code == 204
    assert response.headers.get("X-Trace-Id")
    text = metrics.render()
    assert 'route="/observability-probe"' in text
    assert 'status="204"' in text


def test_logging_json_redacts_sensitive_fields(capsys):
    logging_json.log_event(
        "test.event",
        service="contexta-api",
        password="p@ss",
        q="机密问题",
        component="unit",
        trace_id="abcdef0123456789",
    )
    line = capsys.readouterr().out.strip().splitlines()[-1]
    data = json.loads(line)
    assert data["event"] == "test.event"
    assert data["password"] == "***"
    assert data["q"] == "<redacted>"
    assert data["trace_id"] == "abcdef0123456789"
    assert data["service"] == "contexta-api"


def test_business_metrics_pg_failure_is_reported_not_raised(monkeypatch):
    monkeypatch.setattr(metrics, "_pg_conn", lambda: (_ for _ in ()).throw(RuntimeError("pg down")))
    metrics.reset_business_cache()
    text = metrics.business_metrics()
    assert "contexta_metrics_collector_pg_ok" in text
    assert 'contexta_metrics_collector_pg_ok{env="' in text
    assert " 0" in text

from __future__ import annotations

import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_alert_rules_have_owner_severity_runbook_and_files():
    cfg = yaml.safe_load((ROOT / "observability/prometheus/alerts.yml").read_text(encoding="utf-8"))
    alerts = [rule for group in cfg.get("groups", []) for rule in group.get("rules", [])]
    assert alerts, "alerts.yml must contain rules"
    for rule in alerts:
        labels = rule.get("labels") or {}
        annotations = rule.get("annotations") or {}
        assert labels.get("owner") in {"platform", "data-ops", "model"}, rule.get("alert")
        assert labels.get("severity") in {"P1", "P2", "P3"}, rule.get("alert")
        runbook = annotations.get("runbook")
        assert runbook, rule.get("alert")
        assert (ROOT / runbook).exists(), f"missing runbook {runbook}"


def test_prometheus_and_grafana_configs_parse():
    prom = yaml.safe_load((ROOT / "observability/prometheus/prometheus.yml").read_text(encoding="utf-8"))
    assert prom["scrape_configs"]
    assert any("alerts.yml" in str(p) for p in prom.get("rule_files", []))
    dash = json.loads((ROOT / "observability/grafana/dashboards/platform-overview.json").read_text(encoding="utf-8"))
    assert dash.get("uid") and dash.get("panels")
    ds = yaml.safe_load(
        (ROOT / "observability/grafana/provisioning/datasources/datasources.yml").read_text(encoding="utf-8")
    )
    assert any(d.get("uid") == "prometheus" for d in ds.get("datasources", []))


def test_all_grafana_dashboards_parse_with_panels():
    files = sorted((ROOT / "observability/grafana/dashboards").glob("*.json"))
    uids = {json.loads(p.read_text(encoding="utf-8")).get("uid") for p in files}
    assert uids >= {
        "contexta-platform-overview",
        "contexta-data-pipelines",
        "contexta-model-release",
        "contexta-rag-service",
        "contexta-eval-quality",
        "contexta-logs",
        "contexta-ops-home",
        "contexta-data-ops-home",
    }
    for p in files:
        doc = json.loads(p.read_text(encoding="utf-8"))
        assert doc.get("panels"), p.name
        for panel in doc["panels"]:
            if panel.get("type") in ("text", "row"):
                continue
            assert panel.get("targets"), f"{p.name}:{panel.get('title')} missing targets"

    home = json.loads((ROOT / "observability/grafana/dashboards/ops-home.json").read_text(encoding="utf-8"))
    assert home.get("links"), "ops-home must expose component UI links"
    text = json.dumps(home, ensure_ascii=False)
    for needle in ("localhost:8000/docs", "localhost:8080", "localhost:9001", "localhost:19120",
                   "Alertmanager", "contexta-data-ops-home"):
        assert needle in text, needle
    data = json.loads((ROOT / "observability/grafana/dashboards/data-ops-home.json").read_text(encoding="utf-8"))
    assert data.get("links"), "data-ops-home must expose operational links"
    dtext = json.dumps(data, ensure_ascii=False)
    for needle in ("localhost:3000", "localhost:8080", "contexta-logs", "runbooks/data-ops",
                   "table-catalog", "sources"):
        assert needle in dtext, needle


def test_observability_compose_declares_owner_services():
    text = (ROOT / "observability/compose.yml").read_text(encoding="utf-8")
    for svc in ("otel-collector", "tempo", "prometheus", "alertmanager", "grafana"):
        assert svc in text

"""业务库行 → ticket_event 对象的映射（不连真库）。"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from ingest.connectors.base import FetchError
from ingest.connectors.sql import SqlConnector, as_utc


class Dummy(SqlConnector):
    name = "dummy"

    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows
        self.params: dict | None = None

    def rows(self, creds, cfg, query, params):  # noqa: ANN001
        self.params = params
        return self._rows


def _spec(**connector: object) -> SimpleNamespace:
    return SimpleNamespace(
        source_id="biz",
        connector={
            "query": "select 1",
            "fields": {"id": "event_id", "updated_at": "updated_at"},
            **connector,
        },
    )


def test_row_becomes_json_object() -> None:
    row = {
        "event_id": "e1",
        "ticket_id": "T-1",
        "event_type": "ticket_created",
        "tenant_id": "t",
        "occurred_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "updated_at": datetime(2026, 1, 2, tzinfo=timezone.utc),
    }
    objs = Dummy([row]).discover(_spec(), None)
    assert len(objs) == 1
    assert objs[0].key == "e1"
    assert objs[0].uri == "db://biz/e1"
    assert objs[0].connector == "dummy"
    assert b"ticket_id" in objs[0].payload
    assert objs[0].content_type == "application/json"


def test_since_filters_and_is_passed_down() -> None:
    old = {"event_id": "old", "updated_at": datetime(2026, 1, 1, tzinfo=timezone.utc)}
    new = {"event_id": "new", "updated_at": datetime(2026, 2, 1, tzinfo=timezone.utc)}
    conn = Dummy([old, new])
    since = datetime(2026, 1, 15, tzinfo=timezone.utc)
    objs = conn.discover(_spec(), since)
    assert [o.key for o in objs] == ["new"]
    assert conn.params == {"since": since}


def test_body_column_parses_json() -> None:
    row = {
        "event_id": "e1",
        "updated_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "body": '{"ticket_id":"T-1"}',
    }
    objs = Dummy([row]).discover(_spec(body_column="body"), None)
    assert b'"ticket_id"' in objs[0].payload


def test_as_utc_accepts_str_and_naive() -> None:
    assert as_utc("2026-01-01T00:00:00Z") == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert as_utc(datetime(2026, 1, 1)) == datetime(2026, 1, 1, tzinfo=timezone.utc)


def test_ref_without_address_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    """有 credential_ref 却没 DSN/HOST 时，不能静默退回 localhost。"""
    monkeypatch.setenv("CONTEXTA_CRED_NOPE_TOKEN", "t")
    with pytest.raises(FetchError):
        Dummy([{"event_id": "e", "updated_at": datetime(2026, 1, 1, tzinfo=timezone.utc)}]).discover(
            _spec(credential_ref="nope"), None
        )

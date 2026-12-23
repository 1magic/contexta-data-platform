"""CDC 冷链路 sync：折叠、墓碑、provenance、游标推进（不连外部服务）。"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

from ingest import cdc, land
from ingest.connectors.base import FetchedObject


def _spec() -> SimpleNamespace:
    return SimpleNamespace(
        source_id="flex_order",
        connector={"type": "cdc", "fields": {"id": "id"}},
        location="s3://b/_cdc/flex_order/",
    )


def _obj(ident: str, seq: int, op: str, row: dict, token: str, ts: datetime) -> FetchedObject:
    merged = {"id": ident, "op": op, "change_seq": seq, "change_ts": ts, **row}
    return FetchedObject(
        key=f"{ident}@{seq}",
        uri=f"s3://b/_cdc/flex_order/{token}",
        size=1,
        content_type="application/x-ndjson",
        sha256="x",
        last_modified=ts,
        connector="cdc",
        row=merged,
        cursor_token=token,
    )


def _patch(monkeypatch, objs, *, state=None, captured=None):
    monkeypatch.setattr(cdc.registry, "load_mirror", lambda sid: _spec())
    monkeypatch.setattr(cdc.mirror_tables, "ensure_all", lambda: [])

    calls: dict = {"save": None, "discover_cursor": "unset"}

    def fake_discover(spec, since=None, cursor_token=None):
        calls["discover_cursor"] = cursor_token
        return objs

    monkeypatch.setattr(cdc.fetch, "discover", fake_discover)

    @contextmanager
    def fake_connection():
        yield object()

    monkeypatch.setattr(cdc.db, "connection", fake_connection)
    monkeypatch.setattr(cdc.db, "load_state", lambda conn, sid: state)

    def fake_save(conn, **kwargs):
        calls["save"] = kwargs

    monkeypatch.setattr(cdc.db, "save_success", fake_save)

    def fake_append(table, rows, spec, bid):
        if captured is not None:
            captured["table"] = table.name
            captured["rows"] = rows
            captured["batch_id"] = bid
        return land.LandResult(
            rows_landed=len(rows), rows_duplicated=0, commit_hash="abcdef123456", tag="t"
        )

    monkeypatch.setattr(cdc.land, "append_rows", fake_append)
    return calls


def test_sync_collapses_strips_tombstone_and_advances_token(monkeypatch) -> None:
    ts1 = datetime(2026, 12, 17, 1, 0, tzinfo=timezone.utc)
    ts2 = datetime(2026, 12, 17, 1, 1, tzinfo=timezone.utc)
    ts3 = datetime(2026, 12, 17, 1, 2, tzinfo=timezone.utc)
    objs = [
        _obj("a", 1, "c", {"remark": "old"}, "p/dt=2026-12-17/part-0001.jsonl", ts1),
        _obj(
            "a",
            3,
            "u",
            {"remark": "new", "service_fee_rate": "12"},
            "p/dt=2026-12-17/part-0002.jsonl",
            ts3,
        ),
        _obj(
            "b",
            2,
            "d",
            {"remark": "should be dropped"},
            "p/dt=2026-12-17/part-0002.jsonl",
            ts2,
        ),
    ]
    captured: dict = {}
    calls = _patch(monkeypatch, objs, state={"cursor_token": "old-token"}, captured=captured)

    result = cdc.sync("flex_order", batch_id="batch_20261217T0100Z")

    assert calls["discover_cursor"] == "old-token"
    assert result["rows"] == 3
    assert result["rows_collapsed"] == 2
    assert result["rows_landed"] == 2
    assert captured["table"] == "cm_flex_order_change"

    by_id = {r["id"]: r for r in captured["rows"]}
    a = by_id["a"]
    assert a["op"] == "u"
    assert a["change_seq"] == 3
    assert a["remark"] == "new"
    assert a["service_fee_rate"] == Decimal("12")
    assert isinstance(a["ingested_at"], datetime)
    assert a["ingested_at"].tzinfo is not None
    assert a["source_id"] == "flex_order"
    assert a["ingest_batch_id"] == "batch_20261217T0100Z"

    b = by_id["b"]
    assert b["op"] == "d"
    assert b["remark"] is None
    assert b["change_seq"] == 2

    assert calls["save"]["cursor_token"] == "p/dt=2026-12-17/part-0002.jsonl"
    assert calls["save"]["cursor_at"] == ts3
    assert result["cursor_token"] == "p/dt=2026-12-17/part-0002.jsonl"


def test_sync_no_new_objects_is_noop(monkeypatch) -> None:
    calls = _patch(monkeypatch, [], state={"cursor_token": "p/part-1.jsonl"})
    result = cdc.sync("flex_order")
    assert result["rows"] == 0
    assert result["rows_landed"] == 0
    assert calls["save"] is None


def test_sync_ignore_cursor_passes_none(monkeypatch) -> None:
    objs = [_obj("a", 1, "c", {"remark": "x"}, "p/part-1.jsonl", datetime(2026, 12, 17, tzinfo=timezone.utc))]
    calls = _patch(monkeypatch, objs, state={"cursor_token": "old"})
    cdc.sync("flex_order", ignore_cursor=True)
    assert calls["discover_cursor"] is None


def test_sync_coerces_timestamp_and_long_types(monkeypatch) -> None:
    objs = [
        _obj(
            "a",
            1,
            "c",
            {
                "modify_time": "2026-12-16 08:30:00",
                "occupant_time": "0000-00-00 00:00:00",
                "sys_begin_date": "0000-00-00",
                "service_fee_rate": 5,
            },
            "p/part-1.jsonl",
            datetime(2026, 12, 17, tzinfo=timezone.utc),
        )
    ]
    captured: dict = {}
    _patch(monkeypatch, objs, state=None, captured=captured)
    cdc.sync("flex_order")
    row = captured["rows"][0]
    assert row["modify_time"] == datetime(2026, 12, 16, 8, 30)
    assert row["occupant_time"] is None
    assert row["sys_begin_date"] is None
    assert row["service_fee_rate"] == Decimal("5")


def test_sync_snapshot_tombstones_stale_ids_and_ignores_unknown_columns(monkeypatch) -> None:
    ts = datetime(2026, 12, 17, 1, 0, tzinfo=timezone.utc)
    objs = [_obj("a", 10, "r", {"remark": "live", "phone": "pii"}, "p/part-1.jsonl", ts)]
    captured: dict = {}
    _patch(monkeypatch, objs, state={"cursor_token": "old"}, captured=captured)
    monkeypatch.setattr(cdc, "_current_live_ids", lambda table, sid: {"a", "gone"})

    result = cdc.sync("flex_order", batch_id="batch_snap")

    assert result["rows_tombstoned"] == 1
    rows = {r["id"]: r for r in captured["rows"]}
    assert rows["a"]["op"] == "r"
    assert "phone" not in rows["a"]
    tomb = rows["gone"]
    assert tomb["op"] == "d"
    assert tomb["change_seq"] == 10
    assert tomb["remark"] is None

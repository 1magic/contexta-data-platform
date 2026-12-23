"""CDC producer 纯逻辑与编排（不连源库/不写真实 S3）。"""

from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from ingest import cdc_producer as prod
from ingest.registry import parse_spec


class _FakeConn:
    def __init__(self, store: dict) -> None:
        self.store = store
        self._row = None

    def execute(self, sql: str, params=()):
        if sql.lstrip().upper().startswith("SELECT"):
            state = self.store.get(params[0])
            self._row = (
                (state["log_file"], state["log_pos"], state.get("snapshot_done", False))
                if state
                else None
            )
        else:
            source_id, log_file, log_pos, snapshot_done = params
            self.store[source_id] = {
                "source_id": source_id,
                "log_file": log_file,
                "log_pos": int(log_pos),
                "snapshot_done": bool(snapshot_done),
            }
        return self

    def fetchone(self):
        return self._row


def _patch_db(monkeypatch, store: dict) -> None:
    @contextmanager
    def fake_connection():
        yield _FakeConn(store)

    monkeypatch.setattr(prod.db, "connection", fake_connection)


class WriteRowsEvent:
    pass


class UpdateRowsEvent:
    pass


class DeleteRowsEvent:
    pass


class QueryEvent:
    pass


def test_encode_seq_is_monotonic_across_files_and_positions() -> None:
    a = prod.encode_seq("mysql-bin.000123", 456, 0)
    b = prod.encode_seq("mysql-bin.000123", 456, 1)
    c = prod.encode_seq("mysql-bin.000123", 457, 0)
    d = prod.encode_seq("mysql-bin.000124", 4, 0)
    assert a < b < c < d


def test_encode_seq_handles_non_numeric_filename() -> None:
    assert prod.encode_seq("binlog", 10) == 10 * prod.SEQ_POS_MULT


def test_json_value_converts_mysql_types() -> None:
    assert prod.json_value(Decimal("12.30")) == "12.30"
    assert prod.json_value(date(2026, 12, 17)) == "2026-12-17"
    assert prod.json_value(datetime(2026, 12, 17, 1, 2, 3)) == "2026-12-17 01:02:03"
    assert prod.json_value(b"abc") == "abc"
    assert prod.json_value(None) is None


def _event(cls, rows, table="cm_flex_order", ts=1700000000):
    ev = cls()
    ev.rows = rows
    ev.table = table
    ev.timestamp = ts
    return ev


def test_event_to_records_maps_ops_filters_columns_and_rows() -> None:
    cols = ["id", "remark"]
    write = _event(WriteRowsEvent, [{"values": {"id": "a", "remark": "hi", "phone": "pii"}}])
    recs = prod.event_to_records(
        write, log_file="mysql-bin.000123", log_pos=100, table="cm_flex_order", id_col="id", columns=cols
    )
    assert len(recs) == 1
    assert recs[0]["op"] == "c"
    assert recs[0]["row"] == {"id": "a", "remark": "hi"}  # PII 列被过滤
    assert "phone" not in json.dumps(recs[0])

    upd = _event(
        UpdateRowsEvent,
        [{"before_values": {"id": "a", "remark": "old"}, "after_values": {"id": "a", "remark": "new"}}],
    )
    recs = prod.event_to_records(
        upd, log_file="mysql-bin.000123", log_pos=101, table="cm_flex_order", id_col="id", columns=cols
    )
    assert recs[0]["op"] == "u" and recs[0]["row"]["remark"] == "new"

    dele = _event(DeleteRowsEvent, [{"values": {"id": "a", "remark": "gone", "phone": "x"}}])
    recs = prod.event_to_records(
        dele, log_file="mysql-bin.000123", log_pos=102, table="cm_flex_order", id_col="id", columns=cols
    )
    assert recs[0]["op"] == "d" and recs[0]["row"] == {"id": "a"}


def test_event_to_records_ignores_other_table_and_unknown_events() -> None:
    other = _event(WriteRowsEvent, [{"values": {"id": "a"}}], table="other_table")
    assert prod.event_to_records(
        other, log_file="mysql-bin.000123", log_pos=1, table="cm_flex_order", id_col="id", columns=["id"]
    ) == []
    wrong_db = _event(WriteRowsEvent, [{"values": {"id": "a"}}])
    wrong_db.schema = "other_db"
    assert prod.event_to_records(
        wrong_db, log_file="mysql-bin.000123", log_pos=1, table="cm_flex_order", id_col="id",
        columns=["id"], database="target_db",
    ) == []
    right_db = _event(WriteRowsEvent, [{"values": {"id": "a"}}])
    right_db.schema = "target_db"
    assert len(prod.event_to_records(
        right_db, log_file="mysql-bin.000123", log_pos=1, table="cm_flex_order", id_col="id",
        columns=["id"], database="target_db",
    )) == 1
    assert prod.event_to_records(
        _event(QueryEvent, []), log_file="mysql-bin.000123", log_pos=1,
        table="cm_flex_order", id_col="id", columns=["id"],
    ) == []


def test_delete_event_without_pk_raises() -> None:
    ev = _event(DeleteRowsEvent, [{"values": {"remark": "x"}}])
    with pytest.raises(prod.ProducerError):
        prod.event_to_records(
            ev, log_file="mysql-bin.000123", log_pos=1,
            table="cm_flex_order", id_col="id", columns=["id", "remark"],
        )


def test_read_binlog_early_return_when_no_position_advance() -> None:
    events, file, pos = prod._read_binlog(
        {},
        server_id=1,
        database="db",
        table="t",
        state={"log_file": "mysql-bin.000123", "log_pos": 456},
        id_col="id",
        columns=["id"],
        target_file="mysql-bin.000123",
        target_pos=456,
    )
    assert events == []
    assert (file, pos) == ("mysql-bin.000123", 456)


def test_state_roundtrip(monkeypatch) -> None:
    store: dict = {}
    _patch_db(monkeypatch, store)
    assert prod.load_state("flex_order") is None
    prod.save_state(
        "flex_order",
        {"source_id": "flex_order", "log_file": "mysql-bin.000001", "log_pos": 4, "snapshot_done": True},
    )
    state = prod.load_state("flex_order")
    assert state["log_pos"] == 4
    assert state["log_file"] == "mysql-bin.000001"
    assert state["snapshot_done"] is True


def _spec():
    return parse_spec(
        "flex_order",
        {
            "source_id": "flex_order",
            "contract": "cm_flex_order@1.0.0",
            "serving": False,
            "connector": {
                "type": "cdc",
                "bucket": "contexta-landing",
                "prefix": "_cdc/flex_order/",
                "format": "jsonl",
                "fields": {"id": "id"},
            },
            "producer": {
                "type": "mysql_binlog",
                "credential_ref": "biz_test",
                "table": "cm_flex_order",
                "server_id": 2049101,
            },
        },
    )


def _patch_produce(monkeypatch):
    store: dict = {}
    _patch_db(monkeypatch, store)
    spec = _spec()
    monkeypatch.setattr(prod.registry, "load_mirror", lambda sid: spec)
    monkeypatch.setattr(
        prod,
        "credentials",
        SimpleNamespace(resolve=lambda ref: {"dsn": "mysql://u:p@localhost:3306/db"}),
    )
    captured: dict = {"written": []}

    def fake_write(spec_arg, content, now=None):
        captured["written"].append(content)
        return f"_cdc/flex_order/dt={now:%Y-%m-%d}/part-test.jsonl" if now else "_cdc/flex_order/dt=x/part-test.jsonl"

    monkeypatch.setattr(prod, "_write_landing", fake_write)
    monkeypatch.setattr(prod, "_master_status", lambda settings: ("mysql-bin.000123", 999))
    return captured


def test_produce_first_run_snapshots_and_saves_state(monkeypatch) -> None:
    captured = _patch_produce(monkeypatch)
    monkeypatch.setattr(prod, "_master_status", lambda settings: ("mysql-bin.000123", 456))
    monkeypatch.setattr(
        prod,
        "_snapshot_rows",
        lambda settings, database, table, columns: [
            {"id": "a", "remark": "x", "phone": "should-not-land"}
        ],
    )

    result = prod.produce("flex_order")

    assert result["snapshot"] is True
    assert result["events"] == 1
    assert result["log_file"] == "mysql-bin.000123" and result["log_pos"] == 456
    assert len(captured["written"]) == 1
    event = json.loads(captured["written"][0].strip())
    assert event["op"] == "r"
    assert event["change_seq"] == prod.encode_seq("mysql-bin.000123", 456, 0)
    assert event["row"] == {"id": "a", "remark": "x"}
    state = prod.load_state("flex_order")
    assert state["log_file"] == "mysql-bin.000123" and state["log_pos"] == 456
    assert state["snapshot_done"] is True


def test_produce_incremental_writes_events_and_advances_state(monkeypatch) -> None:
    captured = _patch_produce(monkeypatch)
    prod.save_state(
        "flex_order",
        {"source_id": "flex_order", "log_file": "mysql-bin.000123", "log_pos": 456, "snapshot_done": True},
    )
    event = {
        "op": "u",
        "change_seq": prod.encode_seq("mysql-bin.000123", 789, 0),
        "change_ts": "2026-12-17T01:02:03+00:00",
        "table": "cm_flex_order",
        "row": {"id": "a", "remark": "y"},
    }
    monkeypatch.setattr(
        prod, "_read_binlog",
        lambda settings, **kw: ([event], "mysql-bin.000123", 789),
    )

    result = prod.produce("flex_order")

    assert result["snapshot"] is False
    assert result["events"] == 1
    assert json.loads(captured["written"][0].strip()) == event
    state = prod.load_state("flex_order")
    assert state["log_pos"] == 789
    assert state["snapshot_done"] is True


def test_produce_no_events_still_advances_state(monkeypatch) -> None:
    captured = _patch_produce(monkeypatch)
    prod.save_state("flex_order", {"source_id": "flex_order", "log_file": "mysql-bin.000123", "log_pos": 456})
    monkeypatch.setattr(
        prod, "_read_binlog",
        lambda settings, **kw: ([], "mysql-bin.000124", 4),
    )

    result = prod.produce("flex_order")

    assert result["events"] == 0
    assert result["file"] is None
    assert captured["written"] == []
    state = prod.load_state("flex_order")
    assert state["log_file"] == "mysql-bin.000124" and state["log_pos"] == 4


def test_produce_dry_run_does_not_write_or_save_state(monkeypatch) -> None:
    captured = _patch_produce(monkeypatch)
    monkeypatch.setattr(prod, "_master_status", lambda settings: ("mysql-bin.000123", 456))
    monkeypatch.setattr(prod, "_snapshot_rows", lambda *a, **kw: [{"id": "a"}])

    result = prod.produce("flex_order", dry_run=True)

    assert result["events"] == 1
    assert captured["written"] == []
    assert prod.load_state("flex_order") is None


def test_binlog_error_classification_separates_privilege_and_expiry() -> None:
    priv = Exception(1227, "Access denied; you need REPLICATION SLAVE privilege")
    assert isinstance(prod._wrap_binlog_error(priv), prod.BinlogPrivilegeError)

    expired = Exception("Could not find log file mysql-bin.000001")
    assert isinstance(prod._wrap_binlog_error(expired), prod.BinlogExpiredError)

    code_expired = Exception(1236, "Got fatal error from master")
    assert isinstance(prod._wrap_binlog_error(code_expired), prod.BinlogExpiredError)


def test_produce_expired_binlog_falls_back_to_snapshot(monkeypatch) -> None:
    captured = _patch_produce(monkeypatch)
    prod.save_state(
        "flex_order",
        {"source_id": "flex_order", "log_file": "mysql-bin.000123", "log_pos": 456, "snapshot_done": True},
    )
    monkeypatch.setattr(prod, "_master_status", lambda settings: ("mysql-bin.000123", 900))
    monkeypatch.setattr(
        prod,
        "_read_binlog",
        lambda settings, **kw: (_ for _ in ()).throw(prod.BinlogExpiredError("binlog 过期")),
    )
    monkeypatch.setattr(prod, "_snapshot_rows", lambda *a, **kw: [{"id": "a", "remark": "fresh"}])

    result = prod.produce("flex_order")

    assert result["snapshot"] is True
    assert result["events"] == 1
    event = json.loads(captured["written"][0].strip())
    assert event["op"] == "r"
    assert event["row"] == {"id": "a", "remark": "fresh"}
    state = prod.load_state("flex_order")
    assert state["log_file"] == "mysql-bin.000123" and state["log_pos"] == 900


def test_produce_rewinds_state_snapshot_without_reading_binlog(monkeypatch) -> None:
    captured = _patch_produce(monkeypatch)
    prod.save_state(
        "flex_order",
        {"source_id": "flex_order", "log_file": "mysql-bin.000201", "log_pos": 10, "snapshot_done": True},
    )
    monkeypatch.setattr(prod, "_master_status", lambda settings: ("mysql-bin.000200", 99))
    monkeypatch.setattr(
        prod,
        "_read_binlog",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("位点回退时不应去读 binlog")),
    )
    monkeypatch.setattr(prod, "_snapshot_rows", lambda *a, **kw: [{"id": "b"}])

    result = prod.produce("flex_order")

    assert result["snapshot"] is True
    assert json.loads(captured["written"][0].strip())["op"] == "r"
    state = prod.load_state("flex_order")
    assert state["log_file"] == "mysql-bin.000200" and state["log_pos"] == 99

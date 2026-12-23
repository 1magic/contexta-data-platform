"""CDC 落地文件连接器：JSONL 解析、游标过滤、批内折叠。"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from io import BytesIO
from types import SimpleNamespace

import pytest

from ingest.connectors.base import FetchError
from ingest.connectors.cdc import (
    CdcConnector,
    collapse_changes,
    parse_change_file,
)
from ingest.registry import parse_spec


def _line(**kw: object) -> str:
    base = {
        "op": "c",
        "change_seq": 1,
        "change_ts": "2026-12-17T01:02:03Z",
        "table": "cm_flex_order",
        "row": {"id": "1"},
    }
    base.update(kw)
    return json.dumps(base, ensure_ascii=False)


def test_parse_change_file_valid_and_skips_blank_lines() -> None:
    text = "\n" + _line() + "\n\n" + _line(change_seq=2, op="u") + "\n"
    events = parse_change_file(text, "part-1.jsonl")
    assert [e["change_seq"] for e in events] == [1, 2]
    assert [e["op"] for e in events] == ["c", "u"]


@pytest.mark.parametrize(
    "line, expect",
    [
        ("not json", "不是合法 JSON"),
        (_line(op="x"), "op="),
        (_line(change_seq="abc"), "change_seq"),
        (_line(change_seq=True), "change_seq"),
        (_line(row=[]), "row 必须是 JSON 对象"),
    ],
)
def test_parse_change_file_rejects_bad_lines(line: str, expect: str) -> None:
    with pytest.raises(FetchError) as exc:
        parse_change_file(line, "bad.jsonl")
    assert expect in str(exc.value)


def _obj(seq: int, op: str, ident: str = "1"):  # noqa: ANN001
    return SimpleNamespace(
        key=f"{ident}@{seq}",
        uri=f"s3://b/p/{ident}@{seq}",
        row={"id": ident, "op": op, "change_seq": seq},
    )


def test_collapse_keeps_max_seq_per_key() -> None:
    objs = [_obj(1, "c", "a"), _obj(3, "u", "a"), _obj(2, "c", "b")]
    out = collapse_changes(objs, id_col="id")
    got = {o.row["id"]: o.row["change_seq"] for o in out}
    assert got == {"a": 3, "b": 2}


def test_collapse_delete_wins_over_earlier_update() -> None:
    objs = [_obj(5, "u", "a"), _obj(9, "d", "a")]
    out = collapse_changes(objs, id_col="id")
    assert len(out) == 1
    assert out[0].row["op"] == "d"
    assert out[0].row["change_seq"] == 9


def test_collapse_missing_id_rejected() -> None:
    bad = SimpleNamespace(uri="s3://b/p/x", row={"op": "c", "change_seq": 1})
    with pytest.raises(FetchError):
        collapse_changes([bad], id_col="id")


class _FakeFile:
    def __init__(self, data: bytes) -> None:
        self._data = data

    def __enter__(self) -> "_FakeFile":
        return self

    def __exit__(self, *exc: object) -> bool:
        return False

    def read(self) -> bytes:
        return self._data


class _FakeFS:
    def __init__(self, files: dict[str, tuple[bytes, datetime]]) -> None:
        self.files = files

    def exists(self, path: str) -> bool:
        return True

    def find(self, root: str, detail: bool = True) -> dict[str, dict]:
        out = {}
        for path, (_, modified) in self.files.items():
            out[path] = {"type": "file", "LastModified": modified, "size": len(self.files[path][0])}
        return out

    def open(self, path: str, mode: str = "rb") -> _FakeFile:
        return _FakeFile(self.files[path][0])


def _spec() -> SimpleNamespace:
    return SimpleNamespace(
        source_id="flex_order",
        bucket="b",
        root="b/p/",
        connector={"type": "cdc", "bucket": "b", "prefix": "p/", "fields": {"id": "id"}},
    )


def test_discover_filters_by_cursor_token_and_sets_rows(monkeypatch) -> None:
    ts = datetime(2026, 12, 17, 1, 0, tzinfo=timezone.utc)
    files = {
        "b/p/dt=2026-12-16/part-0001.jsonl": (_line(change_seq=1, row={"id": "a"}).encode(), ts),
        "b/p/dt=2026-12-17/part-0002.jsonl": (
            _line(change_seq=2, op="u", row={"id": "a", "status": "paid"}).encode(),
            ts,
        ),
    }
    conn = CdcConnector()
    monkeypatch.setattr(conn, "_client", lambda spec: _FakeFS(files))

    all_objs = conn.discover(_spec(), None)
    assert [o.row["change_seq"] for o in all_objs] == [1, 2]
    assert all_objs[0].cursor_token == "p/dt=2026-12-16/part-0001.jsonl"
    assert all_objs[1].row["op"] == "u"
    assert all_objs[1].row["status"] == "paid"
    assert all_objs[1].connector == "cdc"

    tail = conn.discover(_spec(), None, cursor_token="p/dt=2026-12-16/part-0001.jsonl")
    assert [o.row["change_seq"] for o in tail] == [2]


def test_registry_accepts_cdc_connector() -> None:
    spec = parse_spec(
        "flex_order",
        {
            "source_id": "flex_order",
            "contract": "cm_flex_order@1.0.0",
            "serving": False,
            "connector": {"type": "cdc", "bucket": "b", "prefix": "_cdc/flex_order/", "format": "jsonl"},
        },
    )
    assert spec.connector["type"] == "cdc"
    assert spec.root == "b/_cdc/flex_order/"
    assert spec.location == "s3://b/_cdc/flex_order/"


def test_registry_rejects_unsupported_cdc_format() -> None:
    with pytest.raises(Exception):  # SourceSpecError
        parse_spec(
            "flex_order",
            {
                "source_id": "flex_order",
                "contract": "cm_flex_order@1.0.0",
                "serving": False,
                "connector": {"type": "cdc", "bucket": "b", "prefix": "p/", "format": "parquet"},
            },
        )

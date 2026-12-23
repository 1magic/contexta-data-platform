"""CDC 落地文件连接器：把 S3/MinIO 上的变更事件 JSONL 变成 FetchedObject。

落地格式（一行一个事件）：
    {"op":"c|u|d|r","change_seq":123,"change_ts":"2026-...Z",
     "table":"cm_flex_order","row":{...}}

约定：
- 同一 source 内 `change_seq` 单调递增（producer 用 binlog 位点 / LSN 编码）。
- `op=d` 是墓碑，`row` 至少带主键。
- 每个文件被视为原子产出的微批；游标 token 是最后处理的对象 key。
- 平台按文件 key 字典序遍历，只处理 `key > cursor_token` 的文件。
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from ingest.connectors.base import FetchedObject, FetchError, sha256_of
from ingest.connectors.s3 import S3Connector

ALLOWED_OPS = frozenset({"c", "u", "d", "r"})

_S3 = S3Connector()


def parse_change_ts(value: Any) -> datetime | None:
    """把 change_ts（ISO 字符串 / epoch / datetime）归一成 UTC aware datetime。"""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        seconds = value / 1000 if abs(value) > 1e12 else value
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    text = str(value).replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as e:
        raise FetchError(f"change_ts 不是合法时间：{value!r}（{e}）") from None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def parse_change_file(text: str, source_file: str = "change.jsonl") -> list[dict[str, Any]]:
    """解析单个 JSONL 落地文件，逐行校验。空行忽略。"""
    events: list[dict[str, Any]] = []
    for lineno, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError as e:
            raise FetchError(f"{source_file}:{lineno} 不是合法 JSON：{e}") from None
        if not isinstance(event, dict):
            raise FetchError(f"{source_file}:{lineno} 事件必须是 JSON 对象")
        op = event.get("op")
        if op not in ALLOWED_OPS:
            raise FetchError(
                f"{source_file}:{lineno} op={op!r} 非法；只允许 {sorted(ALLOWED_OPS)}"
            )
        seq = event.get("change_seq")
        if isinstance(seq, bool) or not isinstance(seq, int):
            raise FetchError(
                f"{source_file}:{lineno} change_seq 必须是整数，现在是 {seq!r}"
            )
        row = event.get("row")
        if not isinstance(row, dict):
            raise FetchError(f"{source_file}:{lineno} row 必须是 JSON 对象")
        events.append(
            {
                "op": op,
                "change_seq": seq,
                "change_ts": event.get("change_ts"),
                "table": event.get("table"),
                "row": row,
            }
        )
    return events


def collapse_changes(objs: list[FetchedObject], id_col: str = "id") -> list[FetchedObject]:
    """同一批内按主键折叠：每个 key 保留 change_seq 最大的一条事件。"""
    latest: dict[str, FetchedObject] = {}
    for obj in objs:
        row = obj.row or {}
        key = row.get(id_col)
        if key is None:
            raise FetchError(f"CDC 事件缺主键 {id_col!r}：{obj.uri}")
        prev = latest.get(str(key))
        if prev is None or int(row["change_seq"]) > int((prev.row or {})["change_seq"]):
            latest[str(key)] = obj
    return list(latest.values())


class CdcConnector:
    name = "cdc"

    def _client(self, spec):
        return _S3._client_for(spec)

    def discover(
        self, spec, since, cursor_token: str | None = None
    ) -> list[FetchedObject]:
        fs = self._client(spec)
        root = spec.root
        if not fs.exists(root):
            raise FetchError(
                f"CDC 落地路径不存在：s3://{root}\n"
                f"        让 CDC producer 先把变更事件写到该前缀（见源 YAML 的 notes）"
            )
        fields = spec.connector.get("fields") or {}
        id_col = str(fields.get("id") or "id")

        out: list[FetchedObject] = []
        for path, info in sorted(fs.find(root, detail=True).items()):
            if info.get("type") != "file":
                continue
            key = path.split("/", 1)[1] if "/" in path else path
            # 只消费正式落地文件；producer 的临时/辅助文件不应被当成事件
            if not key.endswith(".jsonl"):
                continue
            if cursor_token is not None and key <= cursor_token:
                continue
            try:
                with fs.open(path, "rb") as fh:
                    text = fh.read().decode("utf-8")
            except Exception as e:  # noqa: BLE001
                raise FetchError(f"读取 CDC 文件失败：{key}：{type(e).__name__}: {e}") from e

            events = parse_change_file(text, key)
            file_modified = info.get("LastModified") or datetime.now(timezone.utc)
            for event in events:
                row = dict(event["row"])
                ident = row.get(id_col)
                if ident is None:
                    raise FetchError(
                        f"{key} 事件缺主键 {id_col!r}（change_seq={event['change_seq']}）"
                    )
                ts = parse_change_ts(event.get("change_ts")) or file_modified
                row["op"] = event["op"]
                row["change_seq"] = event["change_seq"]
                row["change_ts"] = ts
                payload = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                out.append(
                    FetchedObject(
                        key=f"{ident}@{event['change_seq']}",
                        uri=f"s3://{spec.bucket}/{key}",
                        size=len(payload),
                        content_type="application/x-ndjson",
                        sha256=sha256_of(payload),
                        last_modified=ts,
                        connector="cdc",
                        payload=payload,
                        row=row,
                        cursor_token=key,
                    )
                )
        return out

    def read_bytes(self, obj: FetchedObject) -> bytes:
        if obj.payload is None:
            raise FetchError(f"CDC 对象没有缓存正文：{obj.uri}")
        return obj.payload

    def location(self, spec) -> str:
        return f"s3://{spec.root}"

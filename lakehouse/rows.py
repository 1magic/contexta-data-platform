"""契约报文 → raw 行 的翻译层。

放这里的理由：**「字段怎么摆」这件事只有一处**。
以前它在 land.py 里（`_to_arrow` 里一行一行手写 `r["object"]["uri"]`），后果是：
land 只认识 doc_asset，加第二张表要动 land —— 而 land 是「唯一写湖仓的地方」，
改它风险最高。现在 land 只做四件事：取表定义、翻译、判重、append，一行业务字段都不认识。

三件事必须同时在这里，否则它们会各走各的：

  ① 拍平（nested → 列）   —— 嵌套结构怎么落地
  ② 幂等键取值            —— 哪几列组合起来算「同一行」
  ③ Arrow 组装            —— required 列要 nullable=False（见 catalog.py 坑 2）

加一张表 = 在 FLATTENERS 里加一个函数。**别在 land 里加 if。**
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Callable

import pyarrow as pa
from pyiceberg.types import TimestamptzType

from lakehouse.catalog import arrow_schema_for
from lakehouse.raw_tables import RawTable


def micros(value: Any) -> int | None:
    """ISO 字符串 / datetime → epoch 微秒。Arrow 的 timestamp("us") 只认这个。"""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, datetime):
        return int(value.timestamp() * 1_000_000)
    return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp() * 1_000_000)


# ------------------------------------------------------------------ 每张表一个翻译器


def _flatten_doc_asset(record: dict) -> dict[str, Any]:
    """object 结构拍成 object_* 四列。raw 不做查询优化，拍平让下游少写一次 struct 解包。"""
    obj = record["object"]
    return {
        "asset_id": record["asset_id"],
        "schema_version": record["schema_version"],
        "source_id": record["source_id"],
        "ingest_batch_id": record["ingest_batch_id"],
        "object_uri": obj["uri"],
        "object_sha256": obj["sha256"],
        "object_size_bytes": obj["size_bytes"],
        "object_content_type": obj["content_type"],
        "title": record.get("title"),
        "lang": record.get("lang"),
        "pii": record.get("pii"),
        "owner": record.get("owner"),
        "ingested_at": record["ingested_at"],
        "source_updated_at": record.get("source_updated_at"),
    }


def _flatten_ticket_event(record: dict) -> dict[str, Any]:
    """payload（object）拍成一列 JSON 字符串。

    为什么存 JSON 而不是继续拍平：payload 是**事件自带的半结构化附加信息**，
    它的字段集合属于上游的业务口径，不属于我们的表结构。拍平意味着上游加一个键
    就要改 Iceberg 表 —— 那会把「事件流」变成「每来一种事件改一次表」。
    需要按 payload 里的字段查的时候，Trino 侧 json_extract 足够用。
    """
    payload = record.get("payload")
    return {
        "event_id": record["event_id"],
        "schema_version": record["schema_version"],
        "source_id": record["source_id"],
        "ingest_batch_id": record["ingest_batch_id"],
        "ticket_id": record["ticket_id"],
        "event_type": record["event_type"],
        "tenant_id": record["tenant_id"],
        "priority": record.get("priority"),
        # sort_keys + 固定分隔符：同一份 payload 必然得到同一串字节，
        # 否则下游按 payload 做比对/去重时会因为键序不同而误判。
        "payload": json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        if payload
        else None,
        "occurred_at": record["occurred_at"],
        "ingested_at": record["ingested_at"],
        "pii": record.get("pii"),
        "owner": record.get("owner"),
    }


FLATTENERS: dict[str, Callable[[dict], dict[str, Any]]] = {
    "doc_asset": _flatten_doc_asset,
    "ticket_event": _flatten_ticket_event,
}


def flatten(table: RawTable, record: dict) -> dict[str, Any]:
    fn = FLATTENERS.get(table.name)
    if fn is None:
        raise KeyError(
            f"raw.{table.name} 没有报文翻译器（lakehouse/rows.py 的 FLATTENERS）。"
            f"加表四步里的第 ③ 步漏了。"
        )
    return fn(record)


def dedupe_value(table: RawTable, row: dict[str, Any]) -> tuple:
    """一行在幂等键上的取值。键没声明就直接炸 —— 不许「没有键就都算新的」。"""
    if not table.dedupe_key:
        raise ValueError(f"raw.{table.name} 没声明 dedupe_key，land 不知道该按什么判重")
    return tuple(row.get(col) for col in table.dedupe_key)


def as_arrow(table: RawTable, rows: list[dict[str, Any]]) -> pa.Table:
    """行 → Arrow。按 schema 列序取，时间列统一转微秒。"""
    schema = arrow_schema_for(table.schema)
    arrays: dict[str, pa.Array] = {}
    for field in table.schema.fields:
        values = [row.get(field.name) for row in rows]
        if isinstance(field.field_type, TimestamptzType):
            arrays[field.name] = pa.array([micros(v) for v in values], type=pa.timestamp("us", tz="UTC"))
        else:
            arrays[field.name] = pa.array(values)
    return pa.table(arrays, schema=schema)

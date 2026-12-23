"""从 catalog 生成 SQLMesh `external_models.yaml`（ADR 0014）。

不再在模型仓手维护外部表声明：source of truth 是 `lakehouse/*_tables.py`，
按 manifest `inputs` 过滤后生成临时工程的 external_models.yaml。
"""

from __future__ import annotations

from typing import Any

import yaml
from pyiceberg import types as t

from lakehouse.mirror_tables import CHANGE_TABLES, MIRROR_TABLES
from lakehouse.parsed_tables import doc_text_schema
from lakehouse.raw_tables import RAW_TABLES

DESCRIPTIONS = {
    "raw.doc_asset": "接入作业写入的原始文档资产（append-only，同一 asset_id 可能多行）",
    "raw.record_event": "接入作业写入的记录事件流（append-only，同一记录多行，按事件时间分区）",
    "bronze.doc_text": "解析层出口：对象字节解码成的归一化文本（一个内容版本一行，append-only）",
    "raw.cm_flex_order": "灵活短租订单增量镜像（保留 modify_time 版本，供 silver 当前态模型读取）",
    "raw.cm_flex_order_renew": "灵活短租续租单增量镜像（保留 modify_time 版本，供 silver 当前态模型读取）",
    "raw.cm_flex_order_change": "灵活短租订单 CDC 变更事件（op + change_seq，供 silver 当前态重放）",
    "raw.cm_flex_order_renew_change": "灵活短租续租单 CDC 变更事件（op + change_seq，供 silver 当前态重放）",
}


def _trino_type(field: Any) -> str:
    ftype = field.field_type
    mapping = (
        (t.StringType, "VARCHAR"),
        (t.TimestamptzType, "TIMESTAMP WITH TIME ZONE"),
        (t.TimestampType, "TIMESTAMP"),
        (t.DateType, "DATE"),
        (t.IntegerType, "INTEGER"),
        (t.LongType, "BIGINT"),
        (t.BooleanType, "BOOLEAN"),
    )
    for cls, name in mapping:
        if isinstance(ftype, cls):
            return name
    if isinstance(ftype, t.DecimalType):
        return f"DECIMAL({ftype.precision},{ftype.scale})"
    return type(ftype).__name__.upper()


def _schema_for(logical: str):
    parts = logical.split(".")
    if len(parts) != 2:
        raise KeyError(f"非法逻辑表名：{logical}")
    schema, table = parts
    if schema == "raw":
        if table in RAW_TABLES:
            return RAW_TABLES[table].schema
        mirrors = {m.name: m for m in MIRROR_TABLES.values()}
        if table in mirrors:
            return mirrors[table].schema
        changes = {m.name: m for m in CHANGE_TABLES.values()}
        if table in changes:
            return changes[table].schema
    if logical == "bronze.doc_text":
        return doc_text_schema()
    raise KeyError(f"catalog 中没有外部表 {logical}")


def generate_external_models(inputs: list[str]) -> list[dict]:
    out: list[dict] = []
    for logical in inputs:
        schema = _schema_for(logical)
        columns = {f.name: _trino_type(f) for f in schema.fields}
        out.append({
            "name": f"iceberg.{logical}",
            "description": DESCRIPTIONS.get(logical, logical),
            "columns": columns,
        })
    return out


def render_external_models_yaml(inputs: list[str]) -> str:
    entries = generate_external_models(inputs)
    header = (
        "# 自动生成（ADR 0014）：由 data-platform/runtime/sqlmesh/external_models.py\n"
        "# 从 lakehouse 表定义按 manifest.inputs 过滤生成，不要在临时工程里手改。\n"
    )
    return header + yaml.safe_dump(entries, sort_keys=False, allow_unicode=True)

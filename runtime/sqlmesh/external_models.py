"""从 catalog 生成 SQLMesh `external_models.yaml`（ADR 0014）。

不再在模型仓手维护外部表声明：source of truth 是 `lakehouse/*_tables.py`，
按 manifest `inputs` 过滤后生成临时工程的 external_models.yaml。
"""

from __future__ import annotations

from typing import Any

import yaml
from pyiceberg import types as t

from lakehouse.mig_tables import MIG_TABLES
from lakehouse.mirror_tables import MIRROR_TABLES
from lakehouse.parsed_tables import doc_text_schema
from lakehouse.raw_tables import RAW_TABLES

DESCRIPTIONS = {
    "raw.doc_asset": "接入作业写入的原始文档资产（append-only，同一 asset_id 可能多行）",
    "raw.ticket_event": "接入作业写入的工单事件流（append-only，同一工单多行，按事件时间分区）",
    "bronze.doc_text": "解析层出口：对象字节解码成的归一化文本（一个内容版本一行，append-only）",
    "mig.doc_asset": "Spark 清洗作业产出的当前有效文档资产（与 bronze.doc_asset 同结构，可逐行对拍）",
    "mig.ticket_activity": "工单活动明细：事件流 LEFT JOIN 工单当前态（Spark 清洗产出，可与 silver.ticket_current 对拍）",
    "raw.cm_flex_order": "灵活短租订单增量镜像（保留 modify_time 版本，供 mig 当前态模型读取）",
    "raw.cm_flex_order_renew": "灵活短租续租单增量镜像（保留 modify_time 版本，供 mig 当前态模型读取）",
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
    if logical == "bronze.doc_text":
        return doc_text_schema()
    if schema == "mig" and table in MIG_TABLES:
        return MIG_TABLES[table].schema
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

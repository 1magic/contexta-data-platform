"""业务库镜像表定义：`raw.cm_flex_order` / `raw.cm_flex_order_renew`。

和 `raw_tables.py` 的区别：
    raw_tables 是**契约表**（doc_asset / record_event），字段由 JSON Schema 契约决定；
    这里是**业务库镜像**，字段由源表 DDL 决定。两者都落在 `raw` namespace，
    都靠 `land.append_rows` 的幂等键 + Nessie tag 保证可回滚。

镜像表比源表多三列溯源：`source_id` / `ingest_batch_id` / `ingested_at`。
幂等键统一是 `(source_id, id, modify_time)`：
    · `id` 是源表主键；
    · `modify_time` 让「同一主键的多次更新」落成多行版本，而不是被主键判重吞掉；
    · `source_id` 隔离同一个源在测试/生产的重复。

列集刻意对齐旧 change 目标（54/16 列），不含 phone / phone_hash / phone_md5 /
sex / birth_date 等 PII 列——PII 单独一轮，不和迁移混在一起。
"""

from __future__ import annotations

from dataclasses import dataclass

from pyiceberg.schema import Schema
from pyiceberg.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
    TimestampType,
)

NAMESPACE = "raw"

# (列名, 类型) 顺序与 SELECT 一致，便于人工核对。
_FLEX_ORDER_COLUMNS: list[tuple[str, object]] = [
    ("id", StringType()),
    ("project_id", StringType()),
    ("project_name", StringType()),
    ("order_no", StringType()),
    ("order_team_id", StringType()),
    ("order_team_no", StringType()),
    ("customer_id", StringType()),
    ("agreement_id", StringType()),
    ("resource_id", StringType()),
    ("company_id", StringType()),
    ("company_name", StringType()),
    ("stock_id", StringType()),
    ("stock_name", StringType()),
    ("begin_time", TimestampType()),
    ("end_time", TimestampType()),
    ("occupant_time", TimestampType()),
    ("terraces_time", TimestampType()),
    ("occupant_out_time", TimestampType()),
    ("sys_begin_date", DateType()),
    ("sys_end_date", DateType()),
    ("signed_method", StringType()),
    ("signed_time", TimestampType()),
    ("signed_by", StringType()),
    ("closed_time", TimestampType()),
    ("closed_by", StringType()),
    ("closed_reason", StringType()),
    ("status", StringType()),
    ("check_status", StringType()),
    ("type", StringType()),
    ("is_terraces", IntegerType()),
    ("pay_type", IntegerType()),
    ("pay_mode", IntegerType()),
    ("order_source", StringType()),
    ("previous_order_id", StringType()),
    ("customer_type", StringType()),
    ("added_tax_rate", DecimalType(18, 2)),
    ("service_fee_rate", DecimalType(10, 0)),
    ("channel", StringType()),
    ("channel_order_id", StringType()),
    ("market_channel_text", StringType()),
    ("market_child_channel_text", StringType()),
    ("market", StringType()),
    ("guarantee_rule", StringType()),
    ("is_work_account", IntegerType()),
    ("is_relation", IntegerType()),
    ("remark", StringType()),
    ("create_time", TimestampType()),
    ("modify_time", TimestampType()),
    ("is_delete", IntegerType()),
    ("create_user_id", StringType()),
    ("create_user_name", StringType()),
    ("responsible_user_id", StringType()),
    ("responsible_user_name", StringType()),
    ("latest_checkout_time", TimestampType()),
]

_FLEX_ORDER_RENEW_COLUMNS: list[tuple[str, object]] = [
    ("id", StringType()),
    ("order_renew_id", StringType()),
    ("order_id", StringType()),
    ("project_id", StringType()),
    ("project_name", StringType()),
    ("order_team_id", StringType()),
    ("customer_id", StringType()),
    ("type", StringType()),
    ("remark", StringType()),
    ("create_user_id", StringType()),
    ("create_user_name", StringType()),
    ("status", StringType()),
    ("is_finish", IntegerType()),
    ("create_time", TimestampType()),
    ("modify_time", TimestampType()),
    ("is_delete", IntegerType()),
]

_PROVENANCE: list[tuple[str, object]] = [
    ("source_id", StringType()),
    ("ingest_batch_id", StringType()),
    ("ingested_at", TimestamptzType()),
]

_REQUIRED = {"id", "modify_time", "source_id", "ingest_batch_id", "ingested_at"}

# CDC 变更事件表的元数据列。op: c/u/d/r；change_seq 是同源内单调递增的变更序号。
_CHANGE_COLUMNS: list[tuple[str, object]] = [
    ("op", StringType()),
    ("change_seq", LongType()),
    ("change_ts", TimestamptzType()),
]

# 墓碑（op=d）只带主键，所以业务列（除 id）必须 nullable。
_CHANGE_REQUIRED = {"id", "source_id", "op", "change_seq", "ingest_batch_id", "ingested_at"}


def _schema(columns: list[tuple[str, object]]) -> Schema:
    fields = [
        NestedField(i, name, typ, required=name in _REQUIRED)  # type: ignore[arg-type]
        for i, (name, typ) in enumerate(columns, start=1)
    ]
    return Schema(*fields)


def _change_schema(columns: list[tuple[str, object]]) -> Schema:
    fields = [
        NestedField(i, name, typ, required=name in _CHANGE_REQUIRED)  # type: ignore[arg-type]
        for i, (name, typ) in enumerate(columns, start=1)
    ]
    return Schema(*fields)


@dataclass(frozen=True)
class MirrorTable:
    name: str
    schema: Schema
    dedupe_key: tuple[str, ...]
    comment: str


MIRROR_TABLES: dict[str, MirrorTable] = {
    "flex_order": MirrorTable(
        name="cm_flex_order",
        schema=_schema(_FLEX_ORDER_COLUMNS + _PROVENANCE),
        dedupe_key=("source_id", "id", "modify_time"),
        comment="灵活短租订单（业务库 cm_flex_order 的增量镜像，保留 modify_time 版本）",
    ),
    "flex_order_renew": MirrorTable(
        name="cm_flex_order_renew",
        schema=_schema(_FLEX_ORDER_RENEW_COLUMNS + _PROVENANCE),
        dedupe_key=("source_id", "id", "modify_time"),
        comment="灵活短租续租单（业务库 cm_flex_order_renew 的增量镜像，保留 modify_time 版本）",
    ),
}


# CDC 变更事件表：同一源一条链路对应一张 change 表。
# 与 row 镜像表的区别是幂等键换成 (source_id, id, change_seq) 且带 op，
# 因此硬删除（op=d）和无 modify_time 的表都能表达。
CHANGE_TABLES: dict[str, MirrorTable] = {
    "flex_order": MirrorTable(
        name="cm_flex_order_change",
        schema=_change_schema(_FLEX_ORDER_COLUMNS + _CHANGE_COLUMNS + _PROVENANCE),
        dedupe_key=("source_id", "id", "change_seq"),
        comment="灵活短租订单 CDC 变更事件（op + change_seq，供 silver 当前态重放）",
    ),
    "flex_order_renew": MirrorTable(
        name="cm_flex_order_renew_change",
        schema=_change_schema(_FLEX_ORDER_RENEW_COLUMNS + _CHANGE_COLUMNS + _PROVENANCE),
        dedupe_key=("source_id", "id", "change_seq"),
        comment="灵活短租续租单 CDC 变更事件（op + change_seq，供 silver 当前态重放）",
    ),
}


def table_for(source_id: str) -> MirrorTable:
    try:
        return MIRROR_TABLES[source_id]
    except KeyError:
        known = ", ".join(sorted(MIRROR_TABLES))
        raise KeyError(f"没有镜像表定义：{source_id!r}；已知：{known}") from None


def change_table_for(source_id: str) -> MirrorTable:
    try:
        return CHANGE_TABLES[source_id]
    except KeyError:
        known = ", ".join(sorted(CHANGE_TABLES))
        raise KeyError(f"没有 CDC 变更表定义：{source_id!r}；已知：{known}") from None


def ensure_all(namespace: str = NAMESPACE) -> list[str]:
    from lakehouse.catalog import catalog

    cat = catalog()
    cat.create_namespace_if_not_exists(namespace)
    created: list[str] = []
    for table in [*MIRROR_TABLES.values(), *CHANGE_TABLES.values()]:
        ident = (namespace, table.name)
        if cat.table_exists(ident):
            print(f"  [exists] {namespace}.{table.name}")
            continue
        cat.create_table(ident, schema=table.schema, properties={"comment": table.comment})
        print(f"  [create] {namespace}.{table.name}")
        created.append(table.name)
    return created


def main(argv: list[str]) -> int:
    cmd = argv[1] if len(argv) > 1 else "list"
    if cmd == "ensure":
        print(f"namespace = {NAMESPACE}")
        created = ensure_all()
        print(f"完成：新建 {len(created)} 张，其余已存在。")
        return 0
    if cmd == "list":
        for table in [*MIRROR_TABLES.values(), *CHANGE_TABLES.values()]:
            print(f"{NAMESPACE}.{table.name}  字段 {len(table.schema.fields)} 个")
            print(f"  幂等键 {'+'.join(table.dedupe_key)}")
        return 0
    print("用法：python -m lakehouse.mirror_tables [ensure|list]")
    return 1


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv))

"""mig 层的表定义：**Spark 清洗作业的出口**。这里同样是「结构的唯一真相」。

谁写：data-model 的 Spark 作业（`ctx model spark-run` / 平台 job_runner 调 `spark.clean_doc_asset`），由 Dagster asset 触发。
谁读：SQLMesh —— 在 `sqlmesh/external_models.yaml` 里声明只读，接下下游 DAG。
      **SQLMesh 看不见这张表的内容变化**（EXTERNAL 不执行查询），
      所以「有新数据了」这个信号必须由编排层显式传（`--restate-model`）。
      这正是 Dagster 存在于这条链上的理由，不是冗余。

为什么单独一个 schema，而不是写进 bronze：
  bronze / silver 归 SQLMesh 管（网关 = Trino，kind FULL / INCREMENTAL）。
  Spark 作业写进 bronze 就成了「同一张表两个写入者」—— infra/ROADMAP §4 的红线。
  名字上把写入者分开，谁写哪张表不用查文档、也不用猜。同理，反方向也不许：
  不许给 mig 层的表加 SQLMesh 的 kind，那会让两个引擎写同一张表。

列与分区**逐项照抄 `raw.doc_asset`**，刻意的，不是偷懒：
  本层第一个作业只做「append-only 收成一 asset 一行」这一件清洗，不改结构
  （改名、拼业务字段、算指标都是 silver 的事，不该在这一层发生）。
  结构一致才能拿 `bronze.doc_asset` 对拍 —— **对拍是这条链路唯一的正确性证据**。
  没有它，作业跑绿只证明「写进去了」，证明不了「写得对」，
  而那正是 SQLMesh Spark 网关那次踩的坑：跑绿、有表、0 行。

复用 `RAW_TABLES["doc_asset"]` 的 schema 对象而不是重写 14 行，是因为重复的
结构定义一定会漂移，而列名漂移的表现是「对拍差几行」，查起来极贵。

用法：
    python -m lakehouse.mig_tables ensure   # 建 namespace + 建表（幂等）
    python -m lakehouse.mig_tables list     # 打出所有定义
"""

from __future__ import annotations

import sys
from dataclasses import dataclass

from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import BooleanType, LongType, NestedField, StringType, TimestamptzType

from lakehouse.catalog import catalog
from lakehouse.mirror_tables import MIRROR_TABLES
from lakehouse.raw_tables import RAW_TABLES

NAMESPACE = "mig"

# 与 raw_tables 同一个惯例：分区字段 id 从 1000 起，避开普通列。
PARTITION_FIELD_ID_BASE = 1000


@dataclass(frozen=True)
class MigTable:
    name: str
    schema: Schema
    # 复用上游同类表的分区 spec 时，schema 必须也一并复用 —— 分区字段是按
    # field_id 引用的，换了 schema 而 spec 没换，会指到别的列上（且不报错）。
    spec: PartitionSpec | None
    comment: str
    written_by: str


def _doc_asset() -> MigTable:
    """Spark 版 `bronze.doc_asset`：按 (source_id, asset_id) 取最新一次接入。

    对拍对象就是 `bronze.doc_asset`。两者应该在同样的输入上给出同样的行，
    差一行都说明清洗逻辑迁移得不对。
    """
    raw = RAW_TABLES["doc_asset"]
    return MigTable(
        name="doc_asset",
        schema=raw.schema,
        spec=raw.spec,
        comment=(
            "当前有效的文档资产（Spark 清洗作业产出）。"
            "写入者=data-model 的 mig 作业；读者=SQLMesh（EXTERNAL 只读）。"
        ),
        written_by="spark.clean_doc_asset",
    )


def _ticket_activity() -> MigTable:
    """工单活动明细：每条事件 + 它所属工单的当前态。**这是本层第一个 join 作业。**

    对拍对象是 `silver.ticket_current` —— 但不是逐行对（这边是事件粒度，
    那边是工单一粒度），而是取 `DISTINCT (source_id, tenant_id, ticket_id,
    ticket_* 那 9 列)` 去比。能这么比的前提是：工单维度的每一列在同一张工单的
    所有事件行上必须**完全相同**。如果它们在不同事件行上漂移了，对拍会直接
    比出「工单数变多」——这本身就是 join 写错的信号，比逐列比对更早报警。

    为什么列要拆成「事件本体 / 解析出的 / 工单维度 / 派生」四段：
    这不是审美，是给对拍留锚点。前 13 列与 raw.ticket_event **同序同名**，
    所以「事件侧有没有搬错」可以直接 EXCEPT 比；后 9 列工单维度与
    silver.ticket_current **同义**，所以「聚合口径有没有漂」也能直接比。
    两段分开验，出问题时不用猜是哪一半坏了 —— 混在一起就只能靠肉眼。

    分区轴跟 raw.ticket_event 一致（occurred_at），不是 ingested_at：
    这张表回答「哪一天发生了什么」，迟到事件必须落回它本来的那一天。
    和 raw 那段的理由相同，写在这里是因为**这一层很容易想当然改成接入时间**。
    """
    schema = Schema(
        # ── 段一：事件本体（与 raw.ticket_event 同序，便于 EXCEPT 对拍）──
        NestedField(1, "event_id", StringType(), required=True, doc="evt_<16位hex>"),
        NestedField(2, "schema_version", StringType(), required=True),
        NestedField(3, "source_id", StringType(), required=True),
        NestedField(4, "ingest_batch_id", StringType(), required=True),
        NestedField(5, "ticket_id", StringType(), required=True, doc="业务键：工单号"),
        NestedField(6, "event_type", StringType(), required=True),
        NestedField(7, "tenant_id", StringType(), required=True),
        NestedField(8, "priority", StringType(), required=False, doc="事件自身的优先级，可缺"),
        NestedField(9, "payload", StringType(), required=False, doc="原文保留，解析结果在段二"),
        NestedField(10, "occurred_at", TimestamptzType(), required=True, doc="事件发生时间，分区轴"),
        NestedField(11, "ingested_at", TimestamptzType(), required=True),
        NestedField(12, "pii", StringType(), required=False, doc="事件级 pii；工单级见 ticket_pii"),
        NestedField(13, "owner", StringType(), required=True),
        # ── 段二：从 payload 解出来的两个业务字段 ──
        # 解析结果落成列，是为了让下游不必再摸 payload —— 每多一个下游解析 JSON，
        # 就多一份「解析规则偷偷不一致」的机会。
        NestedField(14, "event_status", StringType(), required=False, doc="payload.status"),
        NestedField(15, "event_assignee", StringType(), required=False, doc="payload.assignee"),
        # ── 段三：join 进来的工单维度（对应 silver.ticket_current 的同义列）──
        NestedField(16, "ticket_current_status", StringType(), required=False),
        NestedField(17, "ticket_current_priority", StringType(), required=False),
        NestedField(18, "ticket_current_assignee", StringType(), required=False),
        NestedField(19, "ticket_created_at", TimestamptzType(), required=False,
                    doc="只在真有 ticket_created 事件时才有值，不用 min 冒充"),
        NestedField(20, "ticket_closed_at", TimestamptzType(), required=False,
                    doc="当前处于终态才有值；被重开则回到 NULL"),
        NestedField(21, "ticket_event_count", LongType(), required=True),
        NestedField(22, "ticket_last_event_at", TimestamptzType(), required=False),
        NestedField(23, "ticket_last_event_type", StringType(), required=False),
        NestedField(24, "ticket_pii", StringType(), required=False,
                    doc="工单级 pii，组内取最高（只升不降）"),
        # ── 段四：基于上面两段的派生 ──
        NestedField(25, "event_seq", LongType(), required=True,
                    doc="该事件在本工单内的时间序号，从 1 起"),
        NestedField(26, "is_latest_event", BooleanType(), required=True),
        NestedField(27, "seconds_since_created", LongType(), required=False,
                    doc="距建单秒数；工单没有创建事件时为 NULL"),
    )
    spec = PartitionSpec(
        PartitionField(
            source_id=10,  # occurred_at
            field_id=PARTITION_FIELD_ID_BASE,
            transform=DayTransform(),
            name="occurred_day",
        )
    )
    return MigTable(
        name="ticket_activity",
        schema=schema,
        spec=spec,
        comment=(
            "工单活动明细：事件流 LEFT JOIN 工单当前态（Spark 清洗作业产出）。"
            "写入者=data-model 的 mig 作业；读者=SQLMesh（EXTERNAL 只读）。"
        ),
        written_by="spark.clean_ticket_activity",
    )


MIG_TABLES: dict[str, MigTable] = {
    "doc_asset": _doc_asset(),
    "ticket_activity": _ticket_activity(),
}


def ensure_all(namespace: str = NAMESPACE) -> list[str]:
    cat = catalog()
    cat.create_namespace_if_not_exists(namespace)
    created: list[str] = []
    for table in MIG_TABLES.values():
        ident = (namespace, table.name)
        if cat.table_exists(ident):
            print(f"  [exists] {namespace}.{table.name}")
            continue
        kwargs = {
            "schema": table.schema,
            "properties": {
                "comment": table.comment,
                "contexta.owner": "data-model@contexta",
                # 写进表属性，是为了让「这张表谁写」在 Iceberg 元数据里就答得出来，
                # 而不是必须翻到 external_models.yaml 去看。
                "contexta.written_by": table.written_by,
            },
        }
        # 当前态表不分分区；PyIceberg 在 partition_spec=None 时会去访问 .fields。
        if table.spec is not None:
            kwargs["partition_spec"] = table.spec
        cat.create_table(ident, **kwargs)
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
        for t in MIG_TABLES.values():
            print(f"{NAMESPACE}.{t.name}  ← 写入者 {t.written_by}")
            print(f"  字段 {len(t.schema.fields)} 个，分区 {t.spec or '（无）'}")
        return 0
    print("用法：python -m lakehouse.mig_tables [ensure|list]")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))

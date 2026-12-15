"""raw 层的表定义。**这里是 raw 结构的唯一真相**，SQLMesh 的 EXTERNAL 模型只能跟着它走。

一张表 = 一条记录 = 结构 + 分区 + **幂等键**。三样缺一样，这张表就落不下去：
下游（land.py）不看契约名硬编码，只看这张表说「按哪几列判重」。

加一张表要动四处，一处都不能少（第二张表是拿 ticket_event 真验出来的）：
    ① 契约            contracts/data/<name>.schema.json（+ 契约测试）
    ② 本文件一条记录   schema / spec / dedupe_key
    ③ 报文翻译器       lakehouse/rows.py 的 FLATTENERS（契约报文 → raw 行）
    ④ 源侧             sources/<source>.yaml 指向新契约
原来这里写的是「写契约 + 加一条记录，不需要改任何逻辑代码」—— **那句话是错的**：
写这张表的时候 land.py 里 `TABLE = "doc_asset"` 是硬编码，gate.py 也只认文档报文。
现在 land / run 真的做到不看契约名了（只查 RAW_TABLES + FLATTENERS），
但「一条记录 + 一个翻译器」仍然是最小成本，别指望零代码。

分区键按「回填和对账拿哪根轴切」来选，两张表选的不是同一根轴：
    · raw.doc_asset  → days(ingested_at)（接入时间）
      文档源的时间会迟到、会补录、还会乱序，接入时间是单调的，按它切分区才对得上。
    · raw.ticket_event → days(occurred_at)（事件时间）
      事件流要按天对账，迟到事件必须落进**它本来属于的那一天**，否则「12 月 2 日的
      KPI」会因为上游补录而被改写两次。分区是数据归属，不是物理写入顺序 ——
      后写入的分区文件落在旧日期上是完全正常的。
    两张表都保留了另一根时间列（source_updated_at / ingested_at），SQLMesh 那层要用再切。

用法：
    python -m lakehouse.raw_tables ensure     # 建 namespace + 建表（幂等）
    python -m lakehouse.raw_tables list       # 打出所有定义
"""

from __future__ import annotations

import sys
from dataclasses import dataclass

from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import LongType, NestedField, StringType, TimestamptzType

from lakehouse.catalog import catalog

NAMESPACE = "raw"

# 分区字段的 field_id 从 1000 起，避开普通列的 1..N —— 这是 Iceberg 的惯例，
# 混用会导致 schema evolution 时字段 id 冲突。
PARTITION_FIELD_ID_BASE = 1000


@dataclass(frozen=True)
class RawTable:
    name: str
    contract: str
    schema: Schema
    spec: PartitionSpec
    comment: str
    # 幂等键：land 用它判「这一行是不是已经落过了」。**不叫 id 而叫键**，
    # 因为它是一组列：(source_id, 内容/业务 id)。带上源是因为两个源可能给同一个 id。
    dedupe_key: tuple[str, ...] = ()


def _doc_asset() -> RawTable:
    """对应 contracts/data/doc_asset.schema.json。

    列的顺序和契约一致；嵌套的 object 拍平成 object_* 三列 + uri：
    raw 层不做查询优化，拍平是为了让下游 SQL 少写一次 struct 解包，
    而结构校验在入湖之前已经由契约做过了（门禁阶段）。
    """
    schema = Schema(
        NestedField(1, "asset_id", StringType(), required=True, doc="doc_<16位hex>，由内容指纹派生"),
        NestedField(2, "schema_version", StringType(), required=True, doc="契约版本，如 1.0.0"),
        NestedField(3, "source_id", StringType(), required=True, doc="溯源：来自哪个源"),
        NestedField(4, "ingest_batch_id", StringType(), required=True, doc="溯源：哪一批，按批可回滚"),
        NestedField(5, "object_uri", StringType(), required=True),
        NestedField(6, "object_sha256", StringType(), required=True, doc="内容指纹，也是幂等键的一部分"),
        NestedField(7, "object_size_bytes", LongType(), required=True),
        NestedField(8, "object_content_type", StringType(), required=True),
        NestedField(9, "title", StringType(), required=False),
        NestedField(10, "lang", StringType(), required=True, doc="zh / en / zh_en / other，决定分词策略"),
        NestedField(11, "pii", StringType(), required=True, doc="none / low / high；无默认值，漏标按 high 处理"),
        NestedField(12, "owner", StringType(), required=True, doc="团队标识，不是个人"),
        NestedField(13, "ingested_at", TimestamptzType(), required=True, doc="接入时间（UTC）"),
        NestedField(14, "source_updated_at", TimestamptzType(), required=False, doc="源侧最后修改时间"),
    )
    spec = PartitionSpec(
        PartitionField(
            source_id=13,
            field_id=PARTITION_FIELD_ID_BASE,
            transform=DayTransform(),
            name="ingested_day",
        )
    )
    return RawTable(
        name="doc_asset",
        contract="doc_asset@1.0.0",
        schema=schema,
        spec=spec,
        comment="原始文档资产。写入者=data-model 接入作业；读者=SQLMesh bronze/解析层。",
        # 按内容指纹判重：同一份文件重复接入必须得到同一个 asset_id，这是契约原话。
        dedupe_key=("source_id", "object_sha256"),
    )


def _ticket_event() -> RawTable:
    """对应 contracts/data/ticket_event.schema.json。

    和 doc_asset 最大的差别在**幂等键**，不在列：
        文档 → (source_id, object_sha256)  内容指纹，字节说了算
        事件 → (source_id, event_id)       业务键，事件身份说了算
    上游把同一批事件重新导出一遍（换缩进、加个 note 字段），字节变了但事件没变。
    拿 sha 判重会把同一事件落两行，之后按天对账就会重复计数 —— 而且不报错。

    payload 在契约里是 object，这里拍平成 VARCHAR 存 JSON：
    raw 层不做查询优化，解析留给需要它的那一层（Trino 有 json_extract，够用）。
    拍平不是为了省事，是为了「raw 的列固定」，不然 payload 里加一个键就要改表结构。
    """
    schema = Schema(
        NestedField(1, "event_id", StringType(), required=True, doc="evt_<16位hex>，由业务键派生"),
        NestedField(2, "schema_version", StringType(), required=True, doc="契约版本，如 1.0.0"),
        NestedField(3, "source_id", StringType(), required=True, doc="溯源：来自哪个源"),
        NestedField(4, "ingest_batch_id", StringType(), required=True, doc="溯源：哪一批，按批可回滚"),
        NestedField(5, "ticket_id", StringType(), required=True, doc="业务键：工单号"),
        NestedField(6, "event_type", StringType(), required=True, doc="事件类型（白名单）"),
        NestedField(7, "tenant_id", StringType(), required=True, doc="租户；跨租户串数是灾难"),
        NestedField(8, "priority", StringType(), required=False, doc="p1..p4，可缺"),
        NestedField(9, "payload", StringType(), required=False, doc="事件附加信息，JSON 字符串"),
        NestedField(10, "occurred_at", TimestamptzType(), required=True, doc="事件发生时间（UTC），分区轴"),
        NestedField(11, "ingested_at", TimestamptzType(), required=True, doc="接入时间（UTC），迟到证据"),
        NestedField(12, "pii", StringType(), required=True, doc="none / low / high；无默认值"),
        NestedField(13, "owner", StringType(), required=True, doc="团队标识，不是个人"),
    )
    spec = PartitionSpec(
        PartitionField(
            source_id=10,               # occurred_at
            field_id=PARTITION_FIELD_ID_BASE,
            transform=DayTransform(),
            name="occurred_day",
        )
    )
    return RawTable(
        name="ticket_event",
        contract="ticket_event@1.0.0",
        schema=schema,
        spec=spec,
        comment="工单事件流（append-only）。写入者=data-model 接入作业；读者=bronze 与工单事实表。",
        dedupe_key=("source_id", "event_id"),
    )


RAW_TABLES: dict[str, RawTable] = {
    "doc_asset": _doc_asset(),
    "ticket_event": _ticket_event(),
}


def table_for_contract(contract_name: str) -> RawTable:
    """契约名 → raw 表定义。找不到就当场报错，**不许**退回默认表。

    退回默认值是这类代码最危险的一种"方便"：新源声明了一个没建表的契约，
    结果数据被静默写进 doc_asset —— 表能写、行数也涨，只有 schema 全错。
    """
    table = RAW_TABLES.get(contract_name)
    if table is None:
        known = ", ".join(sorted(RAW_TABLES)) or "(空)"
        raise KeyError(
            f"契约 {contract_name!r} 没有对应的 raw 表；已知：{known}。"
            f"加表顺序见本文件开头（契约 → 本文件 → rows.py 翻译器 → 源 YAML）。"
        )
    return table


def ensure_all(namespace: str = NAMESPACE) -> list[str]:
    cat = catalog()
    cat.create_namespace_if_not_exists(namespace)
    created: list[str] = []
    for table in RAW_TABLES.values():
        ident = (namespace, table.name)
        if cat.table_exists(ident):
            print(f"  [exists] {namespace}.{table.name}")
            continue
        cat.create_table(
            ident,
            schema=table.schema,
            partition_spec=table.spec,
            properties={
                "comment": table.comment,
                "contexta.contract": table.contract,
                "contexta.owner": "data-model@contexta",
            },
        )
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
        for t in RAW_TABLES.values():
            print(f"{NAMESPACE}.{t.name}  ← 契约 {t.contract}")
            print(f"  字段 {len(t.schema.fields)} 个，分区 {t.spec}")
            print(f"  幂等键 {t.dedupe_key or '（未声明 —— land 会拒写）'}")
        return 0
    print("用法：python -m lakehouse.raw_tables [ensure|list]")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))

"""解析层的表定义。**这里是 bronze.doc_text 结构的唯一真相。**

## 为什么需要这张表：整条链上没有任何一层存过正文

raw / bronze / silver 到现在为止都只搬**元数据**：uri、sha256、size、content_type、title…
正文一直在 S3 躺着，没有被任何一层读出来过。这不是疏漏，是刻意的边界
（`ingest/fetch.py` 开头第 1 条：「只取元数据，不取内容」；`read_bytes()` 的注释也写了
「正文是解析层的事」）。解析层就是这里，这张表就是它的出口。

## 为什么落在 bronze 而不是新开一个 namespace

分层按「谁加工过」，不按「谁写入」：
    原始字节 + 完整性三元组      → raw    （接入作业写）
    解码成可读文本 + 解析指纹     → bronze （解析作业写）
    按文档重算的切片与锚点        → silver （SQLMesh 写）
文本是「从字节里清洗出来的东西」，那就是 bronze 的语义。多开一个 `parsed` namespace
只会让「这条链到底分几层」变模糊。

## 为什么它是 EXTERNAL，而 bronze.doc_asset 是 SQLMesh 管的

同一层里两张表两个写入者，听起来别扭，但这正是**能力决定归属**：

    bronze.doc_asset —— 纯 SQL 能算（ROW_NUMBER 取最新），交给 SQLMesh，白拿血缘与增量
    bronze.doc_text  —— 纯 SQL **算不出来**（要读 S3 字节、解 HTML、以后还要 OCR）
                        只能由 Python 作业写，SQLMesh 在 external_models.yaml 里声明只读

这和 raw 表的处理方式完全一致（计划 §4.2 原话：「raw 表是 EXTERNAL——它由 Dagster 写，
SQLMesh 只声明、只读，保证血缘能连上但绝不去重建它」）。区别只是这一层恰好叫 bronze。
代价说清楚：**SQLMesh 看不见它的内容变化**，所以刷新必须由编排层触发
（同一个理由让 Dagster 存在，见 orchestration/definitions.py 开头）。

## 幂等键为什么是 (source_id, asset_id) 而不是 object_uri

asset_id = `doc_` + sha256[:16]，是**内容指纹**。同一个 object_uri 被改成新内容时，
它会是新的 asset_id —— 于是「同一个文件改过几次」在表里留下几行，历史可查。
拿 object_uri 判重会把历史覆盖掉，那和 raw 层「append-only 的版本流水」的语义就矛盾了。
带上 source_id 的理由和 raw 一样：两个源放了同一份文件，各自都要有自己的一行。

## 分区为什么按 parsed_at 而不是业务时间

没有业务时间可用（文档没有可靠的「发布日」）。解析时间是单调的，回填和对账都按它切。
真要按文档日期切，等 silver 层从正文里抽出日期再说。

用法：
    python -m lakehouse.parsed_tables ensure    # 建 namespace + 建表（幂等）
    python -m lakehouse.parsed_tables list      # 打出定义
"""

from __future__ import annotations

import sys

from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import LongType, NestedField, StringType, TimestamptzType

from lakehouse.catalog import catalog

NAMESPACE = "bronze"
TABLE = "doc_text"

# 和 raw_tables.py 一致：分区字段 id 从 1000 起，避开普通列 1..N。
PARTITION_FIELD_ID_BASE = 1000


def doc_text_schema() -> Schema:
    return Schema(
        # ── 溯源族：从哪一版内容解出来的 ────────────────────────────────────
        NestedField(1, "source_id", StringType(), required=True, doc="溯源：来自哪个源"),
        NestedField(2, "asset_id", StringType(), required=True,
                    doc="内容指纹 ID；同一内容只解一次，重跑不产生新行"),
        NestedField(3, "object_uri", StringType(), required=True),
        NestedField(4, "object_sha256", StringType(), required=True),
        NestedField(5, "object_content_type", StringType(), required=True),
        # ── 解析结果：**失败也要落一行**，不许静默丢 ─────────────────────────
        # 只落成功的行，「这 20 份文档去哪了」就变成翻日志才能回答的问题。
        # 落一行 parse_status=unsupported_format，下游一眼能数出缺口，
        # 而且「类型不支持」和「文件坏了」是两件事，不能混成同一个沉默。
        NestedField(6, "parse_status", StringType(), required=True,
                    doc="ok / unsupported_format / empty / object_missing / content_mismatch / error"),
        NestedField(7, "parse_error", StringType(), required=False,
                    doc="status != ok 时的原因；ok 时为 null"),
        NestedField(8, "parser", StringType(), required=True,
                    doc="解析器标识+版本，如 markdown-v1 / html-v1；换解析器要能追溯"),
        # ── 正文 ────────────────────────────────────────────────────────────
        NestedField(9, "text", StringType(), required=False,
                    doc="归一化正文（只留 LF、去行尾空白、最多一个空行）；非 ok 时为 null"),
        NestedField(10, "char_count", LongType(), required=True, doc="正文字符数；非 ok 时为 0"),
        NestedField(11, "block_count", LongType(), required=True,
                    doc="空行分隔的块数 —— 切分前先知道「这份文档能切几块」"),
        NestedField(12, "parsed_hash", StringType(), required=True,
                    doc="sha256(text)[:32]；内容没变时重解析必须得到同一个值"),
        NestedField(13, "parsed_at", TimestamptzType(), required=True, doc="解析时间（UTC），分区轴"),
    )


def doc_text_spec() -> PartitionSpec:
    return PartitionSpec(
        PartitionField(
            source_id=13,                # parsed_at
            field_id=PARTITION_FIELD_ID_BASE,
            transform=DayTransform(),
            name="parsed_day",
        )
    )


def ensure(namespace: str = NAMESPACE) -> bool:
    """建表。已存在返回 False（幂等，反复跑不报错）。"""
    cat = catalog()
    cat.create_namespace_if_not_exists(namespace)
    ident = (namespace, TABLE)
    if cat.table_exists(ident):
        print(f"  [exists] {namespace}.{TABLE}")
        return False
    cat.create_table(
        ident,
        schema=doc_text_schema(),
        partition_spec=doc_text_spec(),
        properties={
            "comment": "解析层出口：对象字节解码成归一化文本。写入者=data-model 解析作业；"
                       "读者=silver 切片模型。**SQLMesh 只声明只读，不许重建**。",
            "contexta.owner": "data-model@contexta",
            "contexta.writer": "parse.run",
        },
    )
    print(f"  [create] {namespace}.{TABLE}")
    return True


def main(argv: list[str]) -> int:
    cmd = argv[1] if len(argv) > 1 else "list"
    if cmd == "ensure":
        print(f"namespace = {NAMESPACE}")
        print("完成：新建 1 张。")
        ensure()
        return 0
    if cmd == "list":
        schema = doc_text_schema()
        print(f"{NAMESPACE}.{TABLE}")
        print(f"  字段 {len(schema.fields)} 个，分区 {doc_text_spec()}")
        for f in schema.fields:
            print(f"    {f.field_id:>2} {f.name:<22} {'REQ' if f.required else '   '}  {f.doc or ''}")
        return 0
    print("用法：python -m lakehouse.parsed_tables [ensure|list]")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))

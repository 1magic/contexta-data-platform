"""③ land：唯一真正写湖仓的一步。**一次运行 = 一个 commit = 一个 tag。**

这一层刻意**不认识任何业务字段**。它只做四件事：

    表定义（RAW_TABLES[契约名]） → 翻译（rows.flatten） → 判重（rows.dedupe_value） → append

为什么为此专门重构一次：加第二张表（ticket_event）的时候，原版 land 里写着
`TABLE = "doc_asset"`，`_to_arrow()` 一行一行手写 `r["object"]["uri"]`。结果是
**「加一张表」实际要改的是「唯一写湖仓的地方」** —— 那是全仓最不该动的文件。
现在换表只换数据（RAW_TABLES + FLATTENERS），代码不动。

关键的三个决定：

1. **一批只 append 一次**（一个 Arrow table，一个 Iceberg snapshot，一个 Nessie commit）。
   分批 append 会让「这批数据落没落全」变成猜谜，也让 tag 指不清是哪一刻。

2. **幂等放在这一层，靠表上声明的幂等键**，不是靠"别重跑"。
   重跑必须安全：源侧会重发、作业会重试、人会手滑。写之前先看已有的键集合，
   已存在的不再写 —— 这样同批重跑 landed=0，行数不变。
   **注意键是按表声明的，不是全局统一的**：文档表按内容指纹（sha256），
   事件表按业务键（event_id）。同一事件被上游重新导出（字节变了），
   sha 会变而 event_id 不变 —— 拿错了键，同一事件会被算两遍，而且不报错。

3. **写完立刻取 commit hash 并打 tag**。
   Nessie 下 hash 只能记不能读（引用名必须字母开头），不打 tag 就等于「这批数据回看不了」。
   tag 名直接用 batch_id：`batch_20261203T0540Z` —— 一眼能对上是哪批。

已知的代价（不藏着）：
    `existing_keys()` 是**全表扫描**。几十行的时候这是最简单也最对的做法，
    但 raw 涨到百万级必须换掉：要么在 raw 上建幂等键的等值删除索引，
    要么让接入侧维护一张指纹表。现在不提前优化，但把它写在这里，免得以后假装它是 O(1)。
"""

from __future__ import annotations

from dataclasses import dataclass

from ingest.registry import SourceSpec
from lakehouse.catalog import (
    NessieError,
    assign_ref,
    catalog,
    create_tag,
    current_commit,
    load_table,
)
from lakehouse.raw_tables import NAMESPACE, RAW_TABLES, RawTable, table_for_contract
from lakehouse.rows import as_arrow, dedupe_value, flatten


@dataclass
class LandResult:
    rows_landed: int
    rows_duplicated: int
    commit_hash: str
    tag: str | None
    # 落到了哪张表。留个显式字段，是因为「我以为在写 doc_asset，其实写进 ticket_event」
    # 这种错不会报任何异常 —— 表能写、行数也涨，只有数据全错。
    table: str = ""


def existing_keys(table: RawTable, source_id: str) -> set[tuple]:
    """该源在这张表上已经落过的幂等键。见模块开头的扫描代价说明。

    返回的元组**就是 dedupe_key 那几列的值**（顺序一致，包含 source_id）。
    早先这里把 source_id 剥掉再进集合，结果调用方要按位置取 event_id 时全错位 ——
    「省一列」换来的是每个人都要记住「这个集合少一列」，不值。
    """
    t = load_table((NAMESPACE, table.name))
    arrow = t.scan().to_arrow()
    if arrow.num_rows == 0:
        return set()
    columns = [arrow.column(c).to_pylist() for c in table.dedupe_key]
    src_at = table.dedupe_key.index("source_id") if "source_id" in table.dedupe_key else None
    keys: set[tuple] = set()
    for values in zip(*columns):
        if src_at is not None and values[src_at] != source_id:
            continue
        keys.add(values)
    return keys


def existing_sha256(source_id: str) -> set[tuple]:
    """兼容旧调用点（m2 用它数「指纹数 == 行数」）。文档表的幂等键就是内容指纹。"""
    return existing_keys(table_for_contract("doc_asset"), source_id)


def append(records: list[dict], spec: SourceSpec, batch_id: str) -> LandResult:
    table = table_for_contract(spec.contract_name)
    if not records:
        return LandResult(0, 0, current_commit(), None, table.name)
    rows = [flatten(table, r) for r in records]
    return append_rows(table, rows, spec, batch_id)


def append_rows(table, rows: list[dict], spec: SourceSpec, batch_id: str) -> LandResult:
    """把已经拍平/原生的行 append 进 Iceberg。契约管线和镜像管线共用。

    `table` 只要求有 `.name` / `.schema` / `.dedupe_key`——RawTable 和 MirrorTable
    都满足。这就是「唯一写湖仓的地方」不被加表拖累的关键。
    """
    if not rows:
        return LandResult(0, 0, current_commit(), None, table.name)

    seen = existing_keys(table, spec.source_id)
    # 批内也要去重：`seen` 是批前一次性算出来的，如果只做一次 filter，
    # **同一批里**出现两个幂等键相同的对象（同一份文档放在两个目录 / 同一事件被导出两次）
    # 就会都落盘。实测踩过：同批两路径同内容 → raw 落 2 行同 (source_id, sha256)。
    fresh: list[dict] = []
    for row in rows:
        key = dedupe_value(table, row)
        if key in seen:
            continue
        seen.add(key)
        fresh.append(row)
    duplicated = len(rows) - len(fresh)
    if not fresh:
        return LandResult(0, duplicated, current_commit(), None, table.name)

    t = load_table((NAMESPACE, table.name))
    t.append(
        as_arrow(table, fresh),
        # snapshot_properties 会进 Iceberg 的 metadata，但**不会**进 Nessie 的 commit message，
        # 所以别指望在 `make refs-log` 里看到批次号（跑一次就知道了）。
        snapshot_properties={"contexta.batch": batch_id, "contexta.source": spec.source_id},
    )
    commit = current_commit()
    tag = tag_name(spec, batch_id, commit)
    # 故意**不捕获**这里的异常：数据已经落盘了，但锚点没打上，等于这批以后读不回来。
    # 让整个运行失败才对 —— 重跑时指纹去重会落 0 行，然后重新打 tag，自愈。
    create_tag(tag, at=commit)

    return LandResult(len(fresh), duplicated, commit, tag, table.name)


def tag_name(spec: SourceSpec, batch_id: str, commit: str) -> str:
    """`<source_id>.<batch_id>.<commit 前 8 位>`。

    两个坑一次解决：

    ① **batch_id 不含源**。契约把格式钉死成 `batch_<日期>T<时分>Z`，两个源同一分钟接入
       就会生成同一个 batch_id，tag 名直接撞车。实测撞过：seed_verify 的 tag 拿到了
       seed_s3_apac 那次的 commit，读回来 0 行。所以 tag 名必须带源前缀。

    ② **Nessie 的 tag 是真不可变** —— 想把已存在的 tag 指到新 commit 会直接 400
       （assign 只对 branch 生效）。既然动不了，就别让名字有歧义：带上 commit 前缀，
       一次落盘一个 tag，一个 tag 精确对应一个 commit。
       同批重试多落一次，就多一个 tag，两个都读得回来，谁也不会覆盖谁。

    "回看某一批"的正确姿势：去 `ops.run_evidence.detail ->> 'tag'` 拿这个名字，
    而不是自己拼 —— 名字是产出的，不是猜的。
    """
    return f"{spec.source_id}.{batch_id}.{commit[:8]}"


def main(argv: list[str]) -> int:
    """只跑 land 不给用：gate 的输出是内存里的报文，这里没有独立入口。
    手动看表状态请用 `make verify-raw` 或 Trino。"""
    source = argv[1] if len(argv) > 1 else ""
    for name, table in RAW_TABLES.items():
        keys = existing_keys(table, source)
        print(f"raw.{name:14} 源 {source or '(未指定)'} 已有 {len(keys)} 个幂等键"
              f"（键 = {'+'.join(table.dedupe_key)}）")
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv))

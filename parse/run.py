"""③ run：解析作业。**一次运行 = 一个 Iceberg snapshot = 一个 Nessie commit。**

    读 bronze.doc_asset（每个**内容版本**一行）
      → 跳过已解析过的 asset_id
      → 读 S3 字节 → extract（纯函数）
      → 一次 append 写 bronze.doc_text

## 为什么读 bronze.doc_asset，而不是 silver.doc_object

**解析的对象是「内容版本」，不是「文档当前态」。** bronze 的主键是 asset_id（内容指纹），
同一个文件改过三版就是三行；silver 把它收成「一文档一行」，只留最新版本。
切片要的是后者吗？不是 —— 锚点一旦指向某个 chunk，它必须能钉在**当时那一版内容**上，
拿当前态去解，历史版本的 chunk 就再也解不出来了。

从 raw 读也能拿到全部版本，但要自己去重（同一个 (source_id, asset_id) 可能有多行接入流水），
那等于把 bronze 的 ROW_NUMBER 在 Python 里再写一遍 —— 两边将来一定会分叉。bronze 已经
把这个去重做完并写在 SQL 里了，直接用它。

## 为什么走 Trino 而不是 PyIceberg

`bronze.doc_asset` / `silver.doc_object` 在 Nessie 里**不是表，是视图** ——
SQLMesh 把物理表写成 `sqlmesh__bronze.bronze__doc_asset__<指纹>`，再建一个同名视图指过去
（所以 `list_tables` 里 bronze 只有我们这张 doc_text，Trino 里却看得见 doc_asset）。
PyIceberg 只能 load 表、不能 load 视图，直接调会得到
`NoSuchTableException: Table does not exist: bronze.doc_asset` —— 而表明明是有的。

去读 `sqlmesh__bronze.*__<指纹>` 也能行，但那是**内部实现**：模型一改，指纹就变，
解析作业会突然读不到表。走 Trino 读视图是走公开的那一面。

**跨层读表是允许的**：解析层读 bronze 不是「越界」，是「消费上游产物」；
越界指的是去写别人的表。这里只读。代价是解析作业多一个 Trino 在跑的前提 ——
和 SQLMesh 本身对 Trino 的依赖是同一个，不多一条。

## 幂等靠内容指纹，不靠「别重跑」

asset_id 是内容指纹（doc_ + sha256[:16]）。同一个文件改成新内容 = 新的 asset_id = 新的一行；
没改 = 同一个 asset_id = 跳过。所以：
    · 每小时跑一次，99% 的时间一条都不写（这是正常的，不是坏了）
    · 文件改内容，下一次自动多一行，历史保留
    · 中途崩了重跑，已写的不重复写

`--force` 是给验证用的：重解析已存在的 asset_id。它**不等于**「覆盖」——
append-only 的表里会出现同 asset_id 两行，读的时候要按 parsed_at 取最新。
生产路径不该用它，所以它只在 DoD 里出现。

## 已知代价（和 land.py 一样，不藏着）

`existing_ids()` 是**全表扫描**。几十到几千行时这是最简单也最对的做法。
涨到几十万行时要么给 doc_text 建 asset_id 的等值索引，要么让解析层维护一张
「已解析指纹表」—— 现在不提前优化，但写在这里，免得以后假装它是 O(1)。

## 失败不中断整批

一份文档解析失败不该让另外十九份陪着不落。每个对象的结果独立编码进 parse_status，
一次 append 全落。**但作业本身不抛异常** —— 它返回统计，由调用方（Dagster asset）
决定要不要 raise。这个分工和 ingest/run.py 返回退出码是同一个套路。
"""

from __future__ import annotations

import hashlib
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone

import pyarrow as arrow
from trino.dbapi import connect as trino_connect

from ingest.fetch import client as s3_client
from lakehouse.catalog import arrow_schema_for, catalog, config, load_table
from lakehouse.parsed_tables import NAMESPACE, TABLE, ensure, doc_text_schema
from parse.extract import extract

OBJECT_TABLE = ("bronze", "doc_asset")
TEXT_TABLE = (NAMESPACE, TABLE)

# 走 Trino 读视图（理由见文件头）。连接参数和 sqlmesh/config.py 的 gateway 保持一致：
# 两边连的不是同一处的话，「SQLMesh 算出来的表」和「解析作业读到的表」会悄悄不是同一份。
TRINO = dict(
    host=os.environ.get("CONTEXTA_TRINO_HOST", "localhost"),
    port=int(os.environ.get("CONTEXTA_TRINO_PORT", "8080")),
    user=os.environ.get("CONTEXTA_TRINO_USER", "contexta"),
    catalog=os.environ.get("CONTEXTA_TRINO_CATALOG", "iceberg"),
)

# 解析器换代时改这里：能一眼看出「这行是哪一代解出来的」。
# 改它会让 parsed_hash 的语义随之改变（同内容不同解析器 = 不同文本 = 不同 hash），
# 所以不要用它来标记「代码逻辑微调」。
PARSER_VERSION = "p1"


@dataclass
class ParseResult:
    parsed: int = 0
    skipped: int = 0
    by_status: dict[str, int] = field(default_factory=dict)
    failures: list[str] = field(default_factory=list)
    commit_hash: str = ""

    @property
    def ok(self) -> bool:
        """有多少真解出了文本。注意 0 也可能是正常情况（全都已解析过）。"""
        return self.by_status.get("ok", 0)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def content_versions(source_id: str = "") -> list[dict]:
    """bronze.doc_asset 的全部内容版本（一个 asset_id 一行）。

    两种「查不到」要分开对待，这是这个函数唯一容易写错的地方：
      · **表还不存在**（SQLMesh 一次都没跑过）→ 返回空列表。那是「还没走到那一步」。
      · **连不上 Trino** → 直接抛。环境坏了却返回空，会让「解析了 0 份」看起来
        和「没有新文档」一模一样 —— 而这两种情况的处置方式完全相反（一个去修环境，
        一个什么都不用做）。
    """
    sql = (
        "SELECT asset_id, source_id, object_uri, object_sha256, object_content_type "
        f"FROM iceberg.{OBJECT_TABLE[0]}.{OBJECT_TABLE[1]}"
        + (f" WHERE source_id = '{source_id}'" if source_id else "")
    )
    try:
        conn = trino_connect(**TRINO, schema=OBJECT_TABLE[0])
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(
            f"连不上 Trino（{TRINO['host']}:{TRINO['port']}）—— 解析作业要读 bronze 的视图，"
            f"Trino 是前提。先 `make up`。原始错误：{type(e).__name__}: {e}"
        ) from e

    with conn:
        cur = conn.cursor()
        try:
            cur.execute(sql)
        except Exception as e:  # noqa: BLE001
            msg = str(e)
            if "does not exist" in msg or "TABLE_NOT_FOUND" in msg:
                return []
            raise
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def existing_ids() -> set[str]:
    """已经解析过的 asset_id。表不存在 = 空集合。"""
    try:
        table = load_table(TEXT_TABLE)
    except Exception:  # noqa: BLE001
        return set()
    cols = [c.name for c in table.scan().to_arrow().schema]
    if "asset_id" not in cols:
        return set()
    return {r["asset_id"] for r in table.scan(selected_fields=("asset_id",)).to_arrow().to_pylist()}


def _read_bytes(uri: str) -> bytes:
    """按 uri 读整份对象。**uri 里带桶名**，别退化成 key（见 ingest/fetch.read_bytes 的注释）。"""
    with s3_client().open(uri.removeprefix("s3://"), "rb") as fh:
        return fh.read()


def _row(obj: dict, when: datetime) -> dict:
    """一个对象 → 一行 doc_text。**每种失败都有自己的名字**，理由见下面「四种未成功」。"""
    from parse.extract import Extracted

    content_type = obj.get("object_content_type") or ""
    uri = obj["object_uri"]
    expected_sha = obj.get("object_sha256") or ""

    def row(status: str, got: Extracted) -> dict:
        text = got.text or ""
        return {
            "source_id": obj["source_id"],
            "asset_id": obj["asset_id"],
            "object_uri": uri,
            "object_sha256": expected_sha,
            "object_content_type": content_type,
            "parse_status": status,
            "parse_error": got.error,
            "parser": got.parser,
            "text": got.text,
            "char_count": got.char_count,
            "block_count": got.block_count,
            "parsed_hash": hashlib.sha256(text.encode()).hexdigest()[:32] if text else "",
            "parsed_at": when,
        }

    # ── 四种未成功，各说各的 ─────────────────────────────────────────────
    # 这四种**处置方式完全不同**，所以不能合并成一个 error：
    #   object_missing    源侧对象已经不在了（验证造数跑完就删、源侧清理）→ 去找源，重接一次
    #   content_mismatch  对象还在但内容变了 → 说明同一个 uri 被覆盖过，这是**数据事故**信号
    #   unsupported_format 我们解不了（pdf/docx）→ P2 上 docling
    #   error             读失败/解码失败 → 真异常，要修代码
    try:
        data = _read_bytes(uri)
    except FileNotFoundError:
        return row("object_missing", Extracted(
            "object_missing", None, "none", f"对象不在 S3 上：{uri.split('/', 3)[-1]}", 0, 0))
    except Exception as e:  # noqa: BLE001
        return row("error", Extracted("error", None, "none", f"读取失败 {type(e).__name__}: {e}", 0, 0))

    # 内容完整性：raw 记的是「接入那一刻的 sha」，S3 允许同名覆盖。
    # 不校验的话，我们会拿**现在**的字节去给**旧**的 asset_id 造文本，
    # 于是 chunk 挂在一个说自己是 A 版、实际是 B 版内容的资产下面 —— 而且不报错。
    actual = hashlib.sha256(data).hexdigest()
    if expected_sha and actual != expected_sha:
        return row("content_mismatch", Extracted(
            "content_mismatch", None, "none",
            f"字节与接入时不一致：记录 {expected_sha[:12]}… / 实际 {actual[:12]}…", 0, 0))

    got = extract(content_type, data)
    return row(got.status, got)


def _to_arrow(rows: list[dict]) -> arrow.Table:
    """按 Iceberg schema 的 required 对齐 nullable —— 不对齐 append 会被拒
    （`Mismatch in fields: Table field required / Dataframe field optional`）。"""
    schema = arrow_schema_for(doc_text_schema())
    columns = {name: [r[name] for r in rows] for name in schema.names}
    return arrow.table({k: arrow.array(v, type=schema.field(k).type) for k, v in columns.items()},
                       schema=schema)


def parse_all(limit: int = 0, force: bool = False, source_id: str = "") -> ParseResult:
    """解析当前所有未解析过的文档。`limit` 给冒烟用，`force` 给验证用。"""
    from serve import tracing

    with tracing.span("parse.run", **{
        "parse.limit": int(limit),
        "parse.force": bool(force),
        "parse.source": source_id or "*",
    }) as sp:
        result = _parse_all_impl(limit=limit, force=force, source_id=source_id)
        tracing.annotate(sp, **{
            "parse.parsed": result.parsed,
            "parse.skipped": result.skipped,
        })
        return result


def _parse_all_impl(limit: int = 0, force: bool = False, source_id: str = "") -> ParseResult:
    ensure()
    objects = content_versions(source_id)
    if not objects:
        return ParseResult()

    seen = set() if force else existing_ids()
    result = ParseResult()
    rows: list[dict] = []
    when = _now()

    for obj in sorted(objects, key=lambda o: (o["source_id"], o["object_uri"], o["asset_id"])):
        if obj["asset_id"] in seen:
            result.skipped += 1
            continue
        if limit and len(rows) >= limit:
            break
        row = _row(obj, when)
        rows.append(row)
        result.by_status[row["parse_status"]] = result.by_status.get(row["parse_status"], 0) + 1
        if row["parse_status"] != "ok":
            result.failures.append(f"{row['object_uri']} → {row['parse_status']}：{row['parse_error']}")

    if not rows:
        return result

    table = load_table(TEXT_TABLE)
    table.append(
        _to_arrow(rows),
        # snapshot_properties 进 Iceberg metadata，方便回看「这个 snapshot 是哪一代解析器写的」。
        snapshot_properties={
            "contexta.parser_version": PARSER_VERSION,
            "contexta.parsed_rows": str(len(rows)),
        },
    )
    result.parsed = len(rows)
    result.commit_hash = _current_commit()
    return result


def _current_commit() -> str:
    """写入之后的 Nessie commit。拿不到不算失败（解析结果已经在 Iceberg 里了）。"""
    try:
        from lakehouse.catalog import current_commit

        return current_commit()
    except Exception:  # noqa: BLE001
        return ""


def main(argv: list[str]) -> int:
    limit = 0
    force = "--force" in argv
    source_id = ""
    for i, a in enumerate(argv):
        if a == "--limit" and i + 1 < len(argv):
            limit = int(argv[i + 1])
        if a == "--source" and i + 1 < len(argv):
            source_id = argv[i + 1]

    if len(argv) > 1 and argv[1] in ("-h", "--help"):
        print("用法：python -m parse.run [--limit N] [--force] [--source <source_id>]")
        return 0

    import os
    import time
    import uuid

    from serve import logging_json, tracing

    tracing.setup()
    trace_id = os.environ.get("CONTEXTA_TRACE_ID") or uuid.uuid4().hex[:16]
    started = time.perf_counter()
    cfg = config()
    print(f"湖仓 {cfg.catalog_uri}｜对象表 {OBJECT_TABLE[0]}.{OBJECT_TABLE[1]} → {TEXT_TABLE[0]}.{TEXT_TABLE[1]}")
    with tracing.span("parse.main", **{tracing.TRACE_ID_ATTR: trace_id}):
        r = parse_all(limit=limit, force=force, source_id=source_id)
    logging_json.log_event(
        "parse.completed",
        service="contexta-parse",
        component="parse.run",
        trace_id=trace_id,
        parsed=r.parsed,
        skipped=r.skipped,
        by_status=r.by_status,
        failures=len(r.failures),
        commit=r.commit_hash,
        duration_ms=round((time.perf_counter() - started) * 1000, 2),
    )
    print(f"解析 {r.parsed} 行｜跳过（已解析）{r.skipped}｜状态 {r.by_status or '（无写入）'}")
    if r.failures:
        print(f"未成功的 {len(r.failures)} 份：")
        for f in r.failures[:10]:
            print(f"  · {f}")
        if len(r.failures) > 10:
            print(f"  …还有 {len(r.failures) - 10} 份")
    if r.commit_hash:
        print(f"commit {r.commit_hash[:12]}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

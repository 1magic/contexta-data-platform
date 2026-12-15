"""连湖仓（Iceberg REST catalog）的唯一入口。

所有要碰 Iceberg 的代码都从这里拿 catalog / table，**不要自己 load_catalog**：
下面那两处坑不知道的人一定会再踩一遍。

坑 1｜服务端会改写你的 S3 endpoint
    Nessie 在 load_table 的响应里下发一份 "client config"，里面带着它自己配的
    S3 endpoint（容器内网 `http://minio:9000`）。PyIceberg 的合并顺序是
    `{**表属性, **服务端 config}` —— 服务端优先，所以你在 catalog 属性里写的
    `s3.endpoint` 会被**静默覆盖**，然后宿主机上就报
    "Cannot connect to host minio:9000"。这里在加载后按本进程的网络位置重建 FileIO。

坑 2｜Arrow 侧的 nullable 必须跟 Iceberg 的 required 对齐
    Iceberg 里 `required` 的列，传进来的 Arrow 列必须是 `nullable=False`，
    否则 append 报 "Mismatch in fields: Table field required / Dataframe field optional"。
    而 `schema.as_arrow()` 一律生成 nullable 列，所以不能直接用，要用 arrow_schema_for()。

坑 3｜hash 不能当引用名，历史只能「换引用」读
    Nessie 的 Iceberg REST 只返回**当前快照**，历史在 commit log 里。想把某一点读回来，
    唯一入口是 `prefix=<引用名>`（本文件的 `catalog(ref=...)`）。
    但引用名必须是**具名**的 branch/tag —— 拿 64 位 hash 当前缀会被拒：
        GET /iceberg/v1/<hash>/... → 400 Reference name must start with a letter
    所以架构上的锚点是 **(ref, hash) 二元组**：hash 不可变、ref 可移动，只记一个都定位不回来。
    「回滚前先打 tag」不是好习惯，是硬规矩：指针一移，原位置只剩 hash，读不回来。

环境变量（data-model 自己的 .env，不读 data-platform 的文件——两仓不互相依赖）：
    CONTEXTA_CATALOG_URI   默认 http://localhost:19120/iceberg/
    CONTEXTA_WAREHOUSE     默认 s3://contexta/warehouse
    CONTEXTA_NESSIE_API    默认由 catalog uri 推导（http://host:port/api）
    S3_ENDPOINT            默认 http://localhost:9000
    S3_ACCESS_KEY / S3_SECRET_KEY / S3_REGION
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from functools import lru_cache

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.io import load_file_io
from pyiceberg.schema import Schema
from pyiceberg.table import Table

DEFAULT_REF = "main"


@dataclass(frozen=True)
class LakehouseConfig:
    catalog_uri: str
    warehouse: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str

    @classmethod
    def from_env(cls) -> "LakehouseConfig":
        return cls(
            catalog_uri=os.environ.get("CONTEXTA_CATALOG_URI", "http://localhost:19120/iceberg/"),
            warehouse=os.environ.get("CONTEXTA_WAREHOUSE", "s3://contexta/warehouse"),
            s3_endpoint=os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
            s3_access_key=os.environ.get("S3_ACCESS_KEY", "minioadmin"),
            s3_secret_key=os.environ.get("S3_SECRET_KEY", "minioadmin"),
            s3_region=os.environ.get("S3_REGION", "us-east-1"),
        )

    def io_properties(self) -> dict[str, str]:
        return {
            "s3.endpoint": self.s3_endpoint,
            "s3.access-key-id": self.s3_access_key,
            "s3.secret-access-key": self.s3_secret_key,
            "s3.region": self.s3_region,
            "s3.path-style-access": "true",
        }


@lru_cache(maxsize=1)
def config() -> LakehouseConfig:
    return LakehouseConfig.from_env()


@lru_cache(maxsize=8)
def catalog(ref: str = DEFAULT_REF) -> Catalog:
    """拿某个引用上的 catalog。**换引用 = 换时间点**，这是 Nessie 下唯一的时间旅行入口。

    `prefix=ref` 交给 PyIceberg，最终打到 `/iceberg/v1/<ref>/...`。
    ref 必须是具名的（main / 分支名 / tag 名），不能是 hash —— 见模块开头坑 3。
    """
    if not ref:
        raise ValueError(
            "ref 不能为空：读历史必须给一个具名的 branch / tag。"
            "hash 不能当引用名（Nessie 会拒），所以别把 commit hash 传进来。"
        )
    cfg = config()
    return load_catalog(
        "contexta",
        type="rest",
        uri=cfg.catalog_uri,
        warehouse=cfg.warehouse,
        prefix=ref,
        **cfg.io_properties(),
    )


def load_table(identifier: str | tuple[str, ...], ref: str = DEFAULT_REF) -> Table:
    """加载表，并把 FileIO 换成本进程真正能连到的那一个（见模块开头坑 1）。

    `ref` 决定看到的是哪一刻：默认 main（最新），传 tag 名就能读到打 tag 那时的样子。
    """
    ident = (identifier,) if isinstance(identifier, str) else identifier
    table = catalog(ref).load_table(ident)
    cfg = config()
    # Nessie 下发的 config 覆盖了 endpoint，这里重新按本地网络位置组一份。
    io = load_file_io({**table.metadata.properties, **cfg.io_properties()}, table.metadata_location)
    return Table(
        identifier=ident,
        metadata=table.metadata,
        metadata_location=table.metadata_location,
        io=io,
        catalog=table.catalog,
        config={},
    )


def arrow_schema_for(schema: Schema) -> pa.Schema:
    """按 Iceberg 的 required 生成 Arrow schema（见模块开头坑 2）。"""
    arrow = schema.as_arrow()
    nullable = {f.name: not f.required for f in schema.fields}
    return pa.schema([pa.field(f.name, f.type, nullable=nullable[f.name]) for f in arrow])


# ---------------------------------------------------------------- 引用（ref）操作
# 这一段碰的是 Nessie 自己的 REST API，不是 Iceberg REST。两套 API 别混：
#   · Iceberg REST（/iceberg/v1/...）—— 读写表，认 prefix=ref
#   · Nessie API（/api/v1|v2/...）—— 管引用、查 commit log、打 tag、回退
# 版本差异实测（0.110.1）：
#   · 建引用只能走 v1 的 POST /api/v1/trees/tree + 完整 body；v2 的 POST /trees 不认
#   · 改引用 / 删引用都必须带 expectedHash，否则 400（这是好事：防并发覆盖）
#   · 查 commit log 要 v2 的 GET /api/v2/trees/{ref}/history


class NessieError(RuntimeError):
    """Nessie 侧的错误。带 HTTP 状态和响应片段，不要只抛一个 urllib 的裸异常。"""


def nessie_api() -> str:
    """Nessie API 根地址。默认由 catalog uri 推导，环境变量可覆盖。"""
    override = os.environ.get("CONTEXTA_NESSIE_API")
    if override:
        return override.rstrip("/")
    parsed = urllib.parse.urlparse(config().catalog_uri)
    return f"{parsed.scheme}://{parsed.netloc}/api"


def _http(method: str, path: str, body: dict | None = None) -> dict | None:
    url = nessie_api() + path
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read()
            return json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")
        raise NessieError(f"{method} {url} → HTTP {e.code}：{detail[:400]}") from None
    except urllib.error.URLError as e:
        raise NessieError(f"连不上 Nessie（{url}）：{e.reason}；先 `make up`") from None


def current_commit(ref: str = DEFAULT_REF) -> str:
    """某引用当前的 commit hash（64 位 hex）。**这是要记进 PG 的那个值。**"""
    resp = _http("GET", f"/v1/trees/tree/{urllib.parse.quote(ref)}")
    return resp["hash"]


def list_refs() -> list[dict]:
    """所有 branch / tag。返回原始字典（type / name / hash）。"""
    resp = _http("GET", "/v2/trees") or {}
    return resp.get("references", [])


def commit_log(ref: str = DEFAULT_REF, limit: int = 20) -> list[dict]:
    """倒序 commit 列表。hash / parent / message / time 四样，够做归因和找父提交。"""
    resp = _http("GET", f"/v2/trees/{urllib.parse.quote(ref)}/history?maxRecords={int(limit)}") or {}
    out: list[dict] = []
    for entry in resp.get("logEntries", []):
        meta = entry.get("commitMeta", {})
        out.append(
            {
                "hash": meta.get("hash"),
                "parent": entry.get("parentCommitHash"),
                "message": (meta.get("message") or "").strip(),
                "time": meta.get("commitTime"),
            }
        )
    return out


def create_tag(name: str, at: str | None = None, ref: str = DEFAULT_REF) -> str:
    """在 `at`（默认=ref 的当前 commit）打一个不可变 tag，返回它指向的 hash。

    tag 一打就只读，是「发布版本 ↔ 数据版本」的锚点，也是「想回看某一点」的**前置条件**
    —— hash 读不了，只有具名引用能读。
    """
    target = at or current_commit(ref)
    resp = _http("POST", "/v1/trees/tree", {"type": "TAG", "name": name, "hash": target}) or {}
    return resp.get("hash", target)


def assign_branch(name: str, to_hash: str, expected_hash: str | None = None) -> None:
    """把分支指针移到 `to_hash` —— **这就是 Nessie 下的「回滚」**。

    注意语义：改的是引用，不是某张表。该分支上**所有表一起**回到那一刻，
    所以「只撤一张表」在这里做不到（要撤就写补偿批）。
    `expected_hash` 传当前值即可防并发互相覆盖。
    """
    assign_ref(name, to_hash, expected_hash=expected_hash, kind="branch")


def assign_ref(name: str, to_hash: str, expected_hash: str | None = None, kind: str = "branch") -> None:
    """移动任意引用（branch 或 tag）。tag 一般不该动，但「同一批重试后把 tag 指到最终 commit」
    是合法用法 —— 保持 tag 单调前进，而不是留一个指向半成品的旧 tag。

    ── 2026-12-07 修：这里原来只发 query 参数，不带 body，而 Nessie 0.110.1 会拒绝 ──

    旧写法是：

        PUT /v1/trees/branch/main?expectedHash=<old>&hash=<new>        （body 为空）

    返回 400 `assignReference.assignTo: must not be null`。也就是说，
    `make rollback HASH=…`（→ `lakehouse.refs rollback` → 这里）**从来没有跑通过**。
    它看起来一直有：命令在、帮助在、警告文案写得比谁都全，
    只是真正移动指针的那一行少了一个 body —— 而这条路径平时没人走，
    等到真需要回滚的那天才发现。

    正确形状是把 `Reference` 放进 body，query 只留并发保护：

        PUT /v1/trees/branch/main?expectedHash=<old>
        {"type": "BRANCH", "name": "main", "hash": "<new>"}

    顺带说明为什么一开始会写错：报错信息是「assignTo 不能为空」，
    而人读它的第一反应是「那我在 body 里加 assignTo 吧」，于是往
    `/v2` 上试、往 `{"assignTo": …}` 上试，全都不对 —— 因为**缺的是 body 本身**，
    不是缺某个字段。报错说的是它没收到东西，不是它收到了看不懂的东西。
    """
    if kind not in ("branch", "tag"):
        raise ValueError("kind 只能是 branch 或 tag")
    expected = expected_hash or current_commit(name)
    _http(
        "PUT",
        f"/v1/trees/{kind}/{urllib.parse.quote(name)}?expectedHash={expected}",
        {"type": kind.upper(), "name": name, "hash": to_hash},
    )


def delete_ref(name: str, kind: str = "branch") -> None:
    """删 branch / tag。必须带 expectedHash，所以先查一次再删（两段式，防误删）。"""
    if kind not in ("branch", "tag"):
        raise ValueError("kind 只能是 branch 或 tag")
    current = current_commit(name)
    _http("DELETE", f"/v1/trees/{kind}/{urllib.parse.quote(name)}?expectedHash={current}")


def iceberg_ref_status(ref: str, timeout: float = 10) -> int:
    """探 `GET /iceberg/v1/<ref>/namespaces` 的状态码，**不抛异常**，给断言用。

    存在的意义：`iceberg_ref_status(<64 位 hash>)` 必须返回 400 —— 这条负向断言
    钉住「hash 不能当引用名」，免得以后有人又写回 `scan(snapshot_id=...)`。
    """
    url = f"{config().catalog_uri.rstrip('/')}/v1/{urllib.parse.quote(ref)}/namespaces"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code
    except urllib.error.URLError:
        return -1


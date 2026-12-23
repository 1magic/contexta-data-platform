"""① fetch：按源的连接器类型，把「源上有什么」变成一张统一的清单。

这一层现在只做分发，具体实现在 `ingest/connectors/`：

    s3       湖仓/落地的对象存储（造数、验收、现有 seed 源）
    postgres 业务库（行 → record_event）
    mysql    业务库（行 → record_event）

为什么不把 if 写在这里：`gate` / `land` / `run` 只认 `FetchedObject`。
加一种源应该只加一个 connector，不动接入主链路 —— 和「加一张表只动数据」同一个原则。

**这一阶段不搬数据，也不写任何东西**（文件类连接器会在 discover 时读正文算 sha256，
但它不落盘）。落盘永远是 `land`。
"""

from __future__ import annotations

import sys
from datetime import datetime

from ingest.connectors.base import Connector, FetchedObject, FetchError
from ingest.connectors.cdc import CdcConnector
from ingest.connectors.mysql import MySqlConnector
from ingest.connectors.postgres import PostgresConnector
from ingest.connectors.s3 import S3Connector

_CONNECTORS: dict[str, Connector] = {
    "s3": S3Connector(),
    "postgres": PostgresConnector(),
    "mysql": MySqlConnector(),
    "cdc": CdcConnector(),
}


def get(name: str) -> Connector:
    try:
        return _CONNECTORS[name]
    except KeyError:
        raise FetchError(
            f"未知连接器类型 {name!r}；已知：{sorted(_CONNECTORS)}"
        ) from None


def discover(
    spec, since: datetime | None = None, cursor_token: str | None = None
) -> list[FetchedObject]:
    return get(spec.connector["type"]).discover(spec, since, cursor_token=cursor_token)


def read_bytes(obj: FetchedObject) -> bytes:
    """读对象正文。HTTP/文件/数据库在 discover 时已缓存，S3 现读。"""
    if obj.payload is not None:
        return obj.payload
    return get(obj.connector).read_bytes(obj)


def location(spec) -> str:
    return get(spec.connector["type"]).location(spec)


def client():
    """造数工具（seeds/、verify/）用的默认 S3 客户端。

    它们只写本地/测试桶，所以和「接入连接器」分开：这里不按源分发。
    """
    return get("s3").client()  # type: ignore[attr-defined]


__all__ = [
    "Connector",
    "FetchedObject",
    "FetchError",
    "client",
    "discover",
    "get",
    "location",
    "read_bytes",
]


def main(argv: list[str]) -> int:
    from ingest.registry import load

    if len(argv) < 2:
        print("用法：python -m ingest.fetch <source_id>")
        return 1
    spec = load(argv[1])
    objs = discover(spec)
    print(f"{spec.source_id}：发现 {len(objs)} 个对象（{location(spec)}）")
    for o in objs:
        print(f"  {o.sha256[:12]}  {o.size:>8}B  {o.content_type:28} {o.key}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

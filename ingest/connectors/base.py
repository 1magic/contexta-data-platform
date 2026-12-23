"""连接器契约：把「源上有什么」变成统一的 FetchedObject 清单。

这一层只定义**形状**，不碰任何具体存储：

    discover(spec, since) -> list[FetchedObject]
    read_bytes(obj)       -> bytes
    location(spec)        -> str

为什么必须有这层，而不是在 fetch.py 里写 if：
    `land` / `gate` / `run` 只认 FetchedObject。加一种源（S3 → HTTP / 文件 / 以后的 JDBC）
    应该只加一个 connector 实现，不动接入主链路。这和「加一张表只动数据、不动 land」
    是同一个原则：**别让最不该动的文件成为加源的代价**。

FetchedObject 比 S3 时代多了两个字段：
    connector  产物来自哪一种连接器（read_bytes 用它分发）
    payload    已经读到的正文（HTTP / 文件在 discover 时就读了，不必再请求一次）
    client     仅 S3 用：带着凭据的 s3fs 实例，避免 read_bytes 时重新解析凭据
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol, runtime_checkable

CHUNK = 1024 * 1024


class FetchError(RuntimeError):
    """源不可达 / 路径不存在 / 响应不合法。跟「数据坏了」是两回事，别混成一个错误码。"""


@dataclass(frozen=True)
class FetchedObject:
    key: str
    uri: str
    size: int
    content_type: str
    sha256: str
    last_modified: datetime
    meta: dict[str, str] = field(default_factory=dict)
    connector: str = "s3"
    payload: bytes | None = None
    # CDC 等非时间游标：记录产出该对象的落地文件 key / 位点 token。
    cursor_token: str | None = None
    # 业务库连接器保留原始行（datetime/Decimal 等原生类型），镜像落湖仓时直接用它，
    # 不要从 payload 的 JSON 字符串反解，否则时间/小数类型会丢。
    row: dict | None = field(default=None, repr=False, compare=False)
    # FetchedObject 会被打印/比较，s3fs 实例不该进 repr。
    client: object | None = field(default=None, repr=False, compare=False)


@runtime_checkable
class Connector(Protocol):
    name: str

    def discover(
        self, spec, since: datetime | None, cursor_token: str | None = None
    ) -> list[FetchedObject]: ...

    def read_bytes(self, obj: FetchedObject) -> bytes: ...

    def location(self, spec) -> str: ...


def sha256_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_of_file(fh) -> str:
    digest = hashlib.sha256()
    while chunk := fh.read(CHUNK):
        digest.update(chunk)
    return digest.hexdigest()

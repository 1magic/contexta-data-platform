"""S3 连接器：把桶里的对象变成 FetchedObject。

这一层是从原来的 `ingest/fetch.py` 搬过来的，行为不变。两个关键点保留：

1. **只取元数据 + 自算 sha256**。S3 的 ETag 对分片上传不可靠，拿它当内容指纹
   会让「同一份文件、不同指纹」，幂等直接失效。
2. **时间游标用 LastModified**。水位按时间推进，只有 `LastModified > since` 算新。

凭据：
    默认走湖仓那套环境变量（S3_ENDPOINT / S3_ACCESS_KEY / S3_SECRET_KEY）。
    源声明了 `credential_ref` 时改用该引用（例如另一个 S3 账号）：
        CONTEXTA_CRED_<REF>_ACCESS_KEY / ..._SECRET_KEY，endpoint/region 可在 YAML 覆盖。
"""

from __future__ import annotations

import os

import s3fs

from ingest import credentials
from ingest.connectors.base import FetchedObject, FetchError, sha256_of_file


def _default_client() -> s3fs.S3FileSystem:
    # 延迟 import：只有真的用 S3 才需要 pyiceberg 的配置。
    from lakehouse.catalog import config

    cfg = config()
    return s3fs.S3FileSystem(
        key=cfg.s3_access_key,
        secret=cfg.s3_secret_key,
        client_kwargs={"endpoint_url": cfg.s3_endpoint, "region_name": cfg.s3_region},
    )


_default: s3fs.S3FileSystem | None = None


def default_client() -> s3fs.S3FileSystem:
    global _default
    if _default is None:
        _default = _default_client()
    return _default


def _head(fs: s3fs.S3FileSystem, bucket: str, key: str) -> tuple[str, dict[str, str]]:
    resp = fs.call_s3("head_object", Bucket=bucket, Key=key)
    # MinIO 会把自定义元数据的键原样返回；大小写统一按小写处理，免得上游换个写法就失配。
    meta = {str(k).lower(): str(v) for k, v in (resp.get("Metadata") or {}).items()}
    return str(resp.get("ContentType") or "binary/octet-stream"), meta


def _sha256_of_path(fs: s3fs.S3FileSystem, path: str) -> str:
    with fs.open(path, "rb") as fh:
        return sha256_of_file(fh)


class S3Connector:
    name = "s3"

    def client(self) -> s3fs.S3FileSystem:
        """造数工具用的默认客户端（湖仓那套凭据）。"""
        return default_client()

    def _client_for(self, spec) -> s3fs.S3FileSystem:
        ref = spec.connector.get("credential_ref")
        if not ref:
            return default_client()
        creds = credentials.require(ref, "access_key", "secret_key")
        endpoint = spec.connector.get("endpoint") or os.environ.get("S3_ENDPOINT", "http://localhost:9000")
        region = spec.connector.get("region") or os.environ.get("S3_REGION", "us-east-1")
        return s3fs.S3FileSystem(
            key=creds["access_key"],
            secret=creds["secret_key"],
            client_kwargs={"endpoint_url": endpoint, "region_name": region},
        )

    def discover(self, spec, since, cursor_token: str | None = None) -> list[FetchedObject]:
        fs = self._client_for(spec)
        root = spec.root
        if not fs.exists(root):
            raise FetchError(
                f"源路径不存在：s3://{root}\n"
                f"        本地环境先 `make up`（会建桶），再造数据：`make seed`"
            )

        found: list[FetchedObject] = []
        for path, info in sorted(fs.find(root, detail=True).items()):
            if info.get("type") != "file":
                continue
            modified = info["LastModified"]
            if since is not None and modified <= since:
                continue
            key = path.split("/", 1)[1]
            content_type, meta = _head(fs, spec.bucket, key)
            found.append(
                FetchedObject(
                    key=key,
                    uri=f"s3://{spec.bucket}/{key}",
                    size=int(info["size"]),
                    content_type=content_type,
                    sha256=_sha256_of_path(fs, path),
                    last_modified=modified,
                    meta=meta,
                    connector="s3",
                    client=fs,
                )
            )
        return found

    def read_bytes(self, obj: FetchedObject) -> bytes:
        # 路径用 obj.uri 而不是 obj.key：key 里没有桶名，拿 key 去 open 会打到不存在的桶。
        fs = obj.client or default_client()
        with fs.open(obj.uri.removeprefix("s3://"), "rb") as fh:
            return fh.read()

    def location(self, spec) -> str:
        return f"s3://{spec.root}"

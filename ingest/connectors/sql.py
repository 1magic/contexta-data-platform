"""业务库连接器（Postgres / MySQL）的共享部分。

一行记录怎么变成 `record_event` 对象
-----------------------------------
    fields.id          必填：行的幂等键（进 FetchedObject.key）
    fields.updated_at  必填：游标列（源侧最后修改时间，不是业务时间）
    body_column        可选：整条事件 JSON 存在某一列时用；不给则整行序列化
    content_type       可选：字面值，默认 application/json

「整行序列化」是默认，因为事件契约的字段（record_id / event_type / tenant_id /
occurred_at / payload）本来就是行里的列。多出来的列（event_id / updated_at）会被
`gate._build_record_event` 忽略 —— **源头多加字段不会把下游带崩**，这是设计。

两条边界
--------
1. 只读。连接器不写业务库；源侧应配只读角色。
2. 批式拉取，不是 CDC。游标是 `updated_at`，ROADMAP §4 明确不做流式。
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal

from ingest import credentials
from ingest.connectors.base import FetchedObject, FetchError, sha256_of

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def json_default(value: object) -> object:
    """DB 行里常见的非 JSON 类型。时间统一按契约的 `...Z` 口径（与 gate.iso_utc 一致）。"""
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", "replace")
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def as_utc(value: object) -> datetime:
    """把 DB 驱动返回的时间归一到 UTC aware。驱动可能是 datetime / str / epoch。"""
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, tz=timezone.utc)
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)
        except ValueError as e:
            raise FetchError(f"updated_at 不是合法时间：{value!r}（{e}）") from None
    raise FetchError(f"updated_at 列类型不支持：{type(value).__name__}")


class SqlConnector:
    """方言无关的部分。子类只负责 `rows()`。"""

    name = ""

    def rows(self, creds: dict[str, str], cfg: dict, query: str, params: dict) -> list[dict]:
        raise NotImplementedError

    def discover(
        self, spec, since: datetime | None, cursor_token: str | None = None
    ) -> list[FetchedObject]:
        cfg = spec.connector
        fields = cfg.get("fields") or {}
        id_col = fields.get("id")
        upd_col = fields.get("updated_at")
        if not id_col or not upd_col:
            raise FetchError(
                f"源 {spec.source_id} 的 connector.fields 必须给 id / updated_at"
            )
        query = cfg.get("query")
        if not query:
            raise FetchError(f"源 {spec.source_id} 的 connector 缺 query")

        ref = cfg.get("credential_ref")
        creds = credentials.resolve(ref)
        # 有引用却只解析出无关字段时，方言会退回 localhost —— 那正是「悄悄连错库」。
        # 生产源由 registry 强制要求 credential_ref；这里再守一道地址。
        if ref and not (creds.get("dsn") or creds.get("host") or cfg.get("host")):
            raise FetchError(
                f"credential_ref={ref!r} 至少要给 DSN 或 HOST —— 缺了会静默退回 localhost"
            )
        rows = self.rows(creds, cfg, query, {"since": since or EPOCH})

        content_type = cfg.get("content_type", "application/json")
        out: list[FetchedObject] = []
        for row in rows:
            if id_col not in row or upd_col not in row:
                raise FetchError(
                    f"查询结果缺列：需要 {id_col!r} / {upd_col!r}，实际 {sorted(row)}"
                )
            updated = as_utc(row[upd_col])
            # SQL 已经过滤过；这里再滤一次是防御：驱动时区/字符串比较不可靠。
            if since is not None and updated <= since:
                continue
            body = self._body(row, cfg)
            raw = json.dumps(
                body, ensure_ascii=False, separators=(",", ":"), default=json_default
            ).encode("utf-8")
            ident = str(row[id_col])
            out.append(
                FetchedObject(
                    key=ident,
                    uri=f"db://{spec.source_id}/{ident}",
                    size=len(raw),
                    content_type=content_type,
                    sha256=sha256_of(raw),
                    last_modified=updated,
                    meta={},
                    connector=self.name,
                    payload=raw,
                    row=row,
                )
            )
        return out

    @staticmethod
    def _body(row: dict, cfg: dict) -> object:
        column = cfg.get("body_column")
        if not column:
            return dict(row)
        value = row.get(column)
        if isinstance(value, (dict, list)):
            return value
        if isinstance(value, (bytes, bytearray)):
            value = value.decode("utf-8")
        if isinstance(value, str):
            try:
                return json.loads(value)
            except json.JSONDecodeError as e:
                raise FetchError(f"body_column={column!r} 不是合法 JSON：{e}") from None
        raise FetchError(f"body_column={column!r} 的值类型不支持：{type(value).__name__}")

    def read_bytes(self, obj: FetchedObject) -> bytes:
        if obj.payload is None:
            raise FetchError(
                f"数据库对象 {obj.uri} 没有缓存正文（discover 阶段必须落 payload）"
            )
        return obj.payload

    def location(self, spec) -> str:
        return f"{spec.connector.get('type')}://{spec.connector.get('credential_ref') or '?'}"

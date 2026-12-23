"""CDC 冷链路同步：落地 JSONL → raw change 表。

与 `ingest.mirror` 的区别：
- 数据来源是 CDC 落地文件（status/op/change_seq），不是源库轮询；
- 落的是独立 change 表（`raw.<table>_change`），能表达硬删除（op=d）和无 modify_time 表；
- 游标是 landing 对象 key（`ops.ingest_state.cursor_token`），不是源库时间。

用法：
    python -m ingest.cdc --source flex_order --dry-run
    python -m ingest.cdc --source flex_order
    python -m ingest.cdc --source flex_order --ignore-cursor
"""

from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from pyiceberg.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)

from ingest import db, fetch, land, registry
from ingest.connectors.cdc import collapse_changes
from lakehouse import mirror_tables


def default_batch_id() -> str:
    return f"batch_{datetime.now(timezone.utc):%Y%m%dT%H%MZ}"


def _parse_ts(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, (int, float)):
        seconds = value / 1000 if abs(value) > 1e12 else value
        dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
    else:
        try:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _coerce_row(table, row: dict[str, Any]) -> dict[str, Any]:
    """按 Iceberg schema 把 JSON 里的字符串归一成对应类型（时间/日期/小数/整数）。"""
    out: dict[str, Any] = {}
    for field in table.schema.fields:
        value = row.get(field.name)
        if value is None:
            out[field.name] = None
            continue
        ftype = field.field_type
        if isinstance(ftype, TimestampType):
            # MySQL 零日期（0000-00-00 00:00:00）解析不出来，按 NULL 落；
            # 留原字符串会让 Arrow 组装直接 TypeError。
            out[field.name] = _parse_ts(value)
        elif isinstance(ftype, DateType):
            if isinstance(value, (datetime, date)):
                out[field.name] = value.date() if isinstance(value, datetime) else value
            else:
                try:
                    out[field.name] = date.fromisoformat(str(value)[:10])
                except ValueError:
                    out[field.name] = None
        elif isinstance(ftype, DecimalType):
            out[field.name] = Decimal(str(value))
        elif isinstance(ftype, (IntegerType, LongType)):
            out[field.name] = int(value) if not isinstance(value, bool) else value
        elif isinstance(ftype, BooleanType):
            if isinstance(value, str):
                out[field.name] = value.strip().lower() in ("1", "true", "t", "yes")
            else:
                out[field.name] = bool(value)
        elif isinstance(ftype, StringType):
            out[field.name] = value if isinstance(value, str) else str(value)
        else:
            out[field.name] = value
    return out


def _current_live_ids(table, source_id: str) -> set[str]:
    """change 表里当前仍存活的 id（按 change_seq 取每 id 最新，排除 op=d）。"""
    from lakehouse.catalog import load_table

    t = load_table((mirror_tables.NAMESPACE, table.name))
    arrow = t.scan(selected_fields=("source_id", "id", "change_seq", "op")).to_arrow()
    latest: dict[str, tuple[int, str]] = {}
    for rec in arrow.to_pylist():
        if rec.get("source_id") != source_id or rec.get("id") is None:
            continue
        ident = str(rec["id"])
        seq = int(rec["change_seq"])
        op = str(rec.get("op"))
        prev = latest.get(ident)
        if prev is None or seq >= prev[0]:
            latest[ident] = (seq, op)
    return {ident for ident, (_seq, op) in latest.items() if op != "d"}


def _tombstone(
    table,
    *,
    ident: str,
    id_col: str,
    change_seq: int,
    change_ts: datetime,
    source_id: str,
    batch_id: str,
    ingested_at: datetime,
) -> dict[str, Any]:
    row = {
        id_col: ident,
        "op": "d",
        "change_seq": change_seq,
        "change_ts": change_ts,
    }
    coerced = _coerce_row(table, row)
    coerced["source_id"] = source_id
    coerced["ingest_batch_id"] = batch_id
    coerced["ingested_at"] = ingested_at
    return coerced


def sync(
    source_id: str,
    *,
    batch_id: str | None = None,
    ignore_cursor: bool = False,
    dry_run: bool = False,
) -> dict:
    spec = registry.load_mirror(source_id)
    table = mirror_tables.change_table_for(source_id)
    fields = spec.connector.get("fields") or {}
    id_col = str(fields.get("id") or "id")
    bid = batch_id or default_batch_id()

    token: str | None = None
    if not ignore_cursor:
        with db.connection() as conn:
            state = db.load_state(conn, spec.source_id)
        token = (state or {}).get("cursor_token")

    objs = fetch.discover(spec, None, cursor_token=token)
    print(f"{spec.source_id}: {len(objs)} 条变更事件（cursor={token or '无'}，落地 {spec.location}）")
    if not objs:
        return {
            "source_id": spec.source_id,
            "rows": 0,
            "rows_collapsed": 0,
            "rows_tombstoned": 0,
            "rows_landed": 0,
            "rows_duplicated": 0,
            "commit": None,
            "tag": None,
            "cursor_token": token,
        }

    selected = collapse_changes(objs, id_col=id_col)
    has_snapshot = any((obj.row or {}).get("op") == "r" for obj in selected)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    rows: list[dict[str, Any]] = []
    for obj in selected:
        raw_row = obj.row or {}
        if raw_row.get("op") == "d":
            # 墓碑只保留主键与变更元数据，避免残留旧业务列
            row = {
                id_col: raw_row.get(id_col),
                "op": "d",
                "change_seq": raw_row["change_seq"],
                "change_ts": raw_row.get("change_ts"),
            }
        else:
            row = dict(raw_row)
        coerced = _coerce_row(table, row)
        coerced["source_id"] = spec.source_id
        coerced["ingest_batch_id"] = bid
        coerced["ingested_at"] = now
        rows.append(coerced)

    if dry_run:
        for row in rows[:5]:
            print(f"  sample: id={row.get(id_col)} op={row.get('op')} change_seq={row.get('change_seq')}")
        return {
            "source_id": spec.source_id,
            "rows": len(objs),
            "rows_collapsed": len(rows),
            "rows_tombstoned": 0,
            "dry_run": True,
        }

    mirror_tables.ensure_all()
    tombstoned = 0
    if has_snapshot:
        incoming_ids = {str(r[id_col]) for r in rows if r.get(id_col) is not None}
        live_ids = _current_live_ids(table, spec.source_id)
        snapshot_seq = max((int(r["change_seq"]) for r in rows), default=0)
        for ident in sorted(live_ids - incoming_ids):
            rows.append(
                _tombstone(
                    table,
                    ident=ident,
                    id_col=id_col,
                    change_seq=snapshot_seq,
                    change_ts=now,
                    source_id=spec.source_id,
                    batch_id=bid,
                    ingested_at=now,
                )
            )
            tombstoned += 1
        if tombstoned:
            print(f"  快照对账：{tombstoned} 个旧 id 不在本次快照里，补墓碑")

    result = land.append_rows(table, rows, spec, bid)
    print(f"  折叠 {len(objs)} → {len(rows)}；落 {result.rows_landed} 行，重复跳过 {result.rows_duplicated} 行")
    print(f"  commit {result.commit_hash[:16]}...  tag {result.tag or '（未创建）'}")

    tokens = [obj.cursor_token for obj in objs if obj.cursor_token]
    last_token = max(tokens) if tokens else token
    last_ts = max((obj.last_modified for obj in objs), default=now)
    with db.connection() as conn:
        db.save_success(
            conn,
            source_id=spec.source_id,
            cursor_at=last_ts,
            cursor_id=None,
            cursor_token=last_token,
            batch_id=bid,
            ref="main",
            commit=result.commit_hash,
        )
    print(f"  游标推到 {last_token}")
    return {
        "source_id": spec.source_id,
        "rows": len(objs),
        "rows_collapsed": len(rows),
        "rows_tombstoned": tombstoned,
        "rows_landed": result.rows_landed,
        "rows_duplicated": result.rows_duplicated,
        "commit": result.commit_hash,
        "tag": result.tag,
        "cursor_token": last_token,
    }


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingest.cdc", description="CDC 冷链路同步")
    ap.add_argument("--source", required=True, help="镜像源 id（sources/mirror/<id>.yaml）")
    ap.add_argument("--batch-id", default=None)
    ap.add_argument("--ignore-cursor", action="store_true")
    ap.add_argument("--dry-run", action="store_true", help="只解析并折叠，不落湖仓")
    args = ap.parse_args(argv[1:])
    sync(
        args.source,
        batch_id=args.batch_id,
        ignore_cursor=args.ignore_cursor,
        dry_run=args.dry_run,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

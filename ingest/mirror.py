"""业务库镜像同步：增量抽取 → raw 镜像表（保留 `modify_time` 版本）。

契约管线是 fetch → gate → land；镜像是 fetch → land（源表 DDL 就是结构契约）。
落湖仓复用 `land.append_rows` 的幂等键 + Nessie tag，所以镜像同样可回滚。

用法（DB 源已切 CDC 落地文件的请改用 `python -m ingest.cdc`，本模块留给仍走轮询的镜像源）：
    python -m ingest.mirror --source <source_id> --dry-run
    python -m ingest.mirror --source <source_id>
    python -m ingest.mirror --source <source_id> --ignore-cursor
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone

from pyiceberg.types import DateType, TimestampType, TimestamptzType

from ingest import db, fetch, land, registry
from lakehouse import mirror_tables


def _clean_row(table, row: dict) -> dict:
    """MySQL 的零日期（`0000-00-00 ...`）驱动会返回字符串，不能直接进 timestamp 列。

    只对 schema 里声明为时间/日期的列做归一，别误伤真实的字符串列（比如 remark）。
    """
    out = dict(row)
    for field in table.schema.fields:
        value = out.get(field.name)
        if (
            isinstance(value, str)
            and isinstance(field.field_type, (TimestampType, TimestamptzType, DateType))
            and value.startswith("0000-00-00")
        ):
            out[field.name] = None
    return out


def default_batch_id() -> str:
    return f"batch_{datetime.now(timezone.utc):%Y%m%dT%H%MZ}"


def sync(
    source_id: str,
    *,
    batch_id: str | None = None,
    ignore_cursor: bool = False,
    dry_run: bool = False,
) -> dict:
    spec = registry.load_mirror(source_id)
    if spec.connector.get("type") == "cdc":
        raise RuntimeError(
            f"源 {source_id} 已切到 CDC 落地文件，请用 `python -m ingest.cdc --source {source_id}`"
        )
    table = mirror_tables.table_for(source_id)
    bid = batch_id or default_batch_id()

    since = None
    if not ignore_cursor:
        with db.connection() as conn:
            state = db.load_state(conn, spec.source_id)
        since = (state or {}).get("cursor_updated_at")

    objs = fetch.discover(spec, since)
    print(f"{spec.source_id}: {len(objs)} 行（{spec.contract}，since={since or '全量'}）")
    if not objs:
        return {
            "source_id": spec.source_id,
            "rows": 0,
            "rows_landed": 0,
            "rows_duplicated": 0,
            "commit": None,
            "tag": None,
            "cursor": None,
        }

    print(f"  modify_time: {min(o.last_modified for o in objs)} ~ {max(o.last_modified for o in objs)}")
    if dry_run:
        for obj in objs[:3]:
            row = obj.row or {}
            print(
                f"  sample: id={row.get('id')} "
                f"modify_time={row.get('modify_time')} "
                f"is_delete={row.get('is_delete')}"
            )
        return {"source_id": spec.source_id, "rows": len(objs), "dry_run": True}

    mirror_tables.ensure_all()
    now = datetime.now(timezone.utc).replace(microsecond=0)
    rows: list[dict] = []
    for obj in objs:
        row = _clean_row(table, obj.row or {})
        row.update(source_id=spec.source_id, ingest_batch_id=bid, ingested_at=now)
        rows.append(row)

    result = land.append_rows(table, rows, spec, bid)
    print(f"  落 {result.rows_landed} 行，重复跳过 {result.rows_duplicated} 行")
    print(f"  commit {result.commit_hash[:16]}...  tag {result.tag or '（未创建）'}")

    newest = max(objs, key=lambda o: (o.last_modified, o.key))
    with db.connection() as conn:
        db.save_success(
            conn,
            source_id=spec.source_id,
            cursor_at=newest.last_modified,
            cursor_id=newest.key,
            batch_id=bid,
            ref="main",
            commit=result.commit_hash,
        )
    print(f"  水位推到 {newest.last_modified.isoformat()}（{newest.key}）")
    return {
        "source_id": spec.source_id,
        "rows": len(objs),
        "rows_landed": result.rows_landed,
        "rows_duplicated": result.rows_duplicated,
        "commit": result.commit_hash,
        "tag": result.tag,
        "cursor": newest.last_modified.isoformat(),
    }


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingest.mirror", description="业务库镜像同步")
    ap.add_argument("--source", required=True, help="镜像源 id（sources/mirror/<id>.yaml）")
    ap.add_argument("--batch-id", default=None)
    ap.add_argument("--ignore-cursor", action="store_true")
    ap.add_argument("--dry-run", action="store_true", help="只抽取并打印，不落湖仓")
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

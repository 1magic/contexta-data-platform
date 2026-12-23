"""CDC producer（MySQL 5.6 定时 binlog 消费 → landing JSONL）。

设计位置：
    它只负责把「源库发生过的变更」写成 `s3://.../_cdc/<source>/dt=.../part-*.jsonl`，
    不写 Iceberg、不写 PG。消费侧是 `ingest.cdc`（平台唯一写湖仓者）。

运行方式：
    按 Dagster 日程执行（或手动 `python -m ingest.cdc_producer --source flex_order`）。
    首次运行（无 state 文件）先做一次全量快照（op=r），记录 SHOW MASTER STATUS 位点；
    之后每次从保存的 binlog file/pos 增量读到当前末尾（blocking=False）。

前提：
    - 源库 MySQL 5.6+，`log_bin=ON`、`binlog_format=ROW`（建议 `binlog_row_image=FULL`）；
    - 凭据对应账号需要 `REPLICATION SLAVE`、`REPLICATION CLIENT`（以及读取源表/SELECT 权限）；
    - binlog 保留时长大于调度间隔（过期会需要重新快照）。

位点状态：
    存 PG `ops.cdc_producer_state`（`log_file` / `log_pos` / `snapshot_done`），
    跨宿主机与容器共享同一份游标，与平台侧的 `ops.ingest_state.cursor_token` 是两层游标。
    源库 binlog 过期或位点回退时自动重做全量快照。
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import uuid
import zlib
from datetime import date, datetime, time, timezone
from decimal import Decimal
from typing import Any

from ingest import credentials, db, registry
from lakehouse import mirror_tables

# change_seq 编码：file_num * 1e13 + log_pos * 1e3 + row_idx（BIGINT 安全，字典序即 binlog 顺序）
SEQ_FILE_MULT = 10**13
SEQ_POS_MULT = 10**3

_META_COLUMNS = frozenset(
    {"op", "change_seq", "change_ts", "source_id", "ingest_batch_id", "ingested_at"}
)
_FILE_NUM_RE = re.compile(r"\.(\d+)$")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_EVENT_OPS = {
    "WriteRowsEvent": "c",
    "UpdateRowsEvent": "u",
    "DeleteRowsEvent": "d",
}


class ProducerError(RuntimeError):
    """producer 配置/状态/源库读取失败。"""


class BinlogPrivilegeError(ProducerError):
    """源库账号缺少复制权限（REPLICATION SLAVE / REPLICATION CLIENT）。"""


class BinlogExpiredError(ProducerError):
    """保存的 binlog 位点已不存在（日志被 purge / 主库重置）。"""


def _load_state(conn, source_id: str) -> dict | None:
    row = conn.execute(
        """SELECT log_file, log_pos, snapshot_done
             FROM ops.cdc_producer_state
            WHERE source_id = %s""",
        (source_id,),
    ).fetchone()
    if not row:
        return None
    log_file, log_pos, snapshot_done = row
    if not log_file or log_pos is None:
        raise ProducerError(f"producer state 不合法：source_id={source_id}")
    return {
        "source_id": source_id,
        "log_file": str(log_file),
        "log_pos": int(log_pos),
        "snapshot_done": bool(snapshot_done),
    }


def load_state(source_id: str) -> dict | None:
    with db.connection() as conn:
        return _load_state(conn, source_id)


def _save_state(conn, source_id: str, state: dict) -> None:
    conn.execute(
        """INSERT INTO ops.cdc_producer_state
               (source_id, log_file, log_pos, snapshot_done, updated_at)
           VALUES (%s, %s, %s, %s, now())
           ON CONFLICT (source_id) DO UPDATE
              SET log_file      = EXCLUDED.log_file,
                  log_pos       = EXCLUDED.log_pos,
                  snapshot_done = EXCLUDED.snapshot_done,
                  updated_at    = now()""",
        (
            source_id,
            str(state["log_file"]),
            int(state["log_pos"]),
            bool(state.get("snapshot_done")),
        ),
    )


def save_state(source_id: str, state: dict) -> None:
    with db.connection() as conn:
        _save_state(conn, source_id, state)


def encode_seq(log_file: str, log_pos: int, row_idx: int = 0) -> int:
    """binlog 位点 → 同源单调递增整数。"""
    match = _FILE_NUM_RE.search(log_file or "")
    file_num = int(match.group(1)) if match else 0
    return file_num * SEQ_FILE_MULT + int(log_pos) * SEQ_POS_MULT + int(row_idx)


def json_value(value: Any) -> Any:
    """binlog 行值 → JSON 可序列化值。"""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, time):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", "replace")
    if isinstance(value, (list, tuple)):
        return [json_value(v) for v in value]
    if isinstance(value, dict):
        return {str(k): json_value(v) for k, v in value.items()}
    return str(value)


def business_columns(table) -> list[str]:
    """change 表里除变更元数据/溯源列之外的业务列（用于过滤 PII 等未声明列）。"""
    return [f.name for f in table.schema.fields if f.name not in _META_COLUMNS]


def _filter_row(row: dict[str, Any], columns: list[str]) -> dict[str, Any]:
    return {c: json_value(row[c]) for c in columns if c in row}


def snapshot_records(
    rows: list[dict[str, Any]],
    *,
    log_file: str,
    log_pos: int,
    table: str,
    columns: list[str],
    ts: str | None = None,
) -> list[dict[str, Any]]:
    """全量快照行 → op=r 事件；同一基线的起点的 change_seq 一致（键按 id 区分）。"""
    seq = encode_seq(log_file, log_pos, 0)
    return [
        {
            "op": "r",
            "change_seq": seq,
            "change_ts": ts,
            "table": table,
            "row": _filter_row(row, columns),
        }
        for row in rows
    ]


def event_to_records(
    event: Any,
    *,
    log_file: str,
    log_pos: int,
    table: str,
    id_col: str,
    columns: list[str],
    database: str | None = None,
) -> list[dict[str, Any]]:
    """RowEvent（Write/Update/Delete）→ 一个或多个 change 事件。"""
    op = _EVENT_OPS.get(type(event).__name__)
    if op is None:
        return []
    if getattr(event, "table", None) != table:
        return []
    if database and getattr(event, "schema", None) != database:
        return []
    ts_raw = getattr(event, "timestamp", None)
    ts = (
        datetime.fromtimestamp(int(ts_raw), tz=timezone.utc).isoformat()
        if ts_raw
        else None
    )
    out: list[dict[str, Any]] = []
    for idx, row in enumerate(getattr(event, "rows", []) or []):
        if op == "u":
            values = row.get("after_values") or {}
        else:
            values = row.get("values") or {}
        if op == "d":
            ident = values.get(id_col)
            if ident is None:
                raise ProducerError(
                    f"DELETE 事件缺少主键 {id_col!r}（table={table}, pos={log_pos}）"
                )
            payload = {id_col: json_value(ident)}
        else:
            payload = _filter_row(values, columns)
        out.append(
            {
                "op": op,
                "change_seq": encode_seq(log_file, log_pos, idx),
                "change_ts": ts,
                "table": table,
                "row": payload,
            }
        )
    return out


def _connection_settings(creds: dict[str, str], cfg: dict[str, Any]) -> tuple[dict[str, Any], str]:
    """返回 (pymysql/BinLogStreamReader 连接参数, 源库 schema 名)。"""
    from ingest.connectors.mysql import MySqlConnector

    kwargs = MySqlConnector._kwargs(creds, cfg)
    settings = {
        "host": kwargs.get("host") or "localhost",
        "port": int(kwargs.get("port") or 3306),
        "user": kwargs.get("user") or "root",
        "password": kwargs.get("password") or "",
    }
    database = str(cfg.get("database") or kwargs.get("database") or "")
    return settings, database


def _quote_ident(name: str) -> str:
    if not _IDENT_RE.fullmatch(name):
        raise ProducerError(f"非法标识符：{name!r}")
    return f"`{name}`"


def _master_status(settings: dict[str, Any]) -> tuple[str, int]:
    import pymysql

    try:
        conn = pymysql.connect(**settings, connect_timeout=10, read_timeout=30)
    except pymysql.err.OperationalError as e:
        msg = str(e)
        if "privilege" in msg.lower() or "access denied" in msg.lower() or e.args and e.args[0] == 1227:
            raise BinlogPrivilegeError(
                f"读取 binlog 位点需要 REPLICATION CLIENT 权限：{msg}"
            ) from e
        raise ProducerError(f"连接源库失败：{msg}") from e
    try:
        cur = conn.cursor()
        try:
            cur.execute("SHOW MASTER STATUS")
            row = cur.fetchone()
        except pymysql.err.OperationalError as e:
            msg = str(e)
            if "privilege" in msg.lower() or (e.args and e.args[0] == 1227):
                raise BinlogPrivilegeError(
                    f"读取 binlog 位点需要 REPLICATION CLIENT 权限：{msg}"
                ) from e
            raise ProducerError(f"SHOW MASTER STATUS 失败：{msg}") from e
        if not row:
            raise ProducerError("SHOW MASTER STATUS 为空 —— 源库未开启 binlog？")
        return str(row[0]), int(row[1])
    finally:
        conn.close()


def _snapshot_rows(
    settings: dict[str, Any], database: str, table: str, columns: list[str]
) -> list[dict[str, Any]]:
    import pymysql
    import pymysql.cursors

    if not columns:
        raise ProducerError("change 表没有业务列，无法快照")
    sql = (
        f"SELECT {', '.join(_quote_ident(c) for c in columns)} "
        f"FROM {_quote_ident(table)}"
    )
    kwargs = dict(settings)
    if database:
        kwargs["database"] = database
    conn = pymysql.connect(
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=10,
        read_timeout=300,
        **kwargs,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()


def _read_binlog(
    settings: dict[str, Any],
    *,
    server_id: int,
    database: str,
    table: str,
    state: dict[str, Any],
    id_col: str,
    columns: list[str],
    target_file: str,
    target_pos: int,
) -> tuple[list[dict[str, Any]], str, int]:
    start_file = str(state["log_file"])
    start_pos = int(state["log_pos"])
    if encode_seq(target_file, target_pos) <= encode_seq(start_file, start_pos):
        return [], start_file, start_pos
    try:
        from pymysqlreplication import BinLogStreamReader
    except ImportError as e:  # pragma: no cover
        raise ProducerError("缺少依赖 mysql-replication，先 `make env`") from e

    # 不传 only_events/only_tables：需要看到每个事件的位置，才能在到达 target 时有界停止
    #（MySQL 5.6/PolarDB 上 BINLOG_DUMP_NON_BLOCK 不保证及时 EOF；靠 target 位点截断）。
    kwargs: dict[str, Any] = {
        "connection_settings": settings,
        "server_id": server_id,
        "resume_stream": True,
        "blocking": True,
        "log_file": state["log_file"],
        "log_pos": int(state["log_pos"]),
    }

    final_file = str(state["log_file"])
    final_pos = int(state["log_pos"])
    target_seq = encode_seq(target_file, target_pos)
    events: list[dict[str, Any]] = []
    try:
        stream = BinLogStreamReader(**kwargs)
    except Exception as e:  # noqa: BLE001 - 复制权限/连接错误
        raise _wrap_binlog_error(e) from e

    try:
        for event in stream:
            log_file = str(stream.log_file or final_file)
            log_pos = int(stream.log_pos if stream.log_pos is not None else final_pos)
            records = event_to_records(
                event,
                log_file=log_file,
                log_pos=log_pos,
                table=table,
                id_col=id_col,
                columns=columns,
                database=database or None,
            )
            if records:
                events.extend(records)
            if encode_seq(log_file, log_pos) > encode_seq(final_file, final_pos):
                final_file, final_pos = log_file, log_pos
            if encode_seq(final_file, final_pos) >= target_seq:
                break
    except ProducerError:
        raise
    except Exception as e:  # noqa: BLE001
        raise _wrap_binlog_error(e) from e
    finally:
        try:
            stream.close()
        except Exception:  # noqa: BLE001
            pass
    return events, final_file, final_pos


def _is_binlog_expired_error(e: Exception) -> bool:
    msg = str(e).lower()
    code = e.args[0] if getattr(e, "args", None) else None
    if code in (1236,):  # ER_MASTER_FATAL_ERROR_READING_BINLOG
        return True
    return any(
        text in msg
        for text in (
            "could not find log file",
            "could not find target log",
            "log file",
            "has been purged",
            "purged",
            "not found in the master",
        )
    )


def _wrap_binlog_error(e: Exception) -> ProducerError:
    msg = str(e)
    low = msg.lower()
    code = e.args[0] if getattr(e, "args", None) else None
    if _is_binlog_expired_error(e):
        return BinlogExpiredError(
            "保存的 binlog 位点已不存在（被清理或主库重置），需要重做全量快照："
            f"{msg}"
        )
    if (
        "replication" in low
        or "privilege" in low
        or "access denied" in low
        or code in (1227, 1045)
    ):
        return BinlogPrivilegeError(
            "读取 binlog 需要源库账号具备 REPLICATION SLAVE / REPLICATION CLIENT 权限："
            f"{msg}"
        )
    return ProducerError(f"读取 binlog 失败：{type(e).__name__}: {msg}")


def _write_landing(spec, content: str, *, now: datetime | None = None) -> str:
    from ingest.connectors.s3 import S3Connector

    now = now or datetime.now(timezone.utc)
    prefix = spec.prefix.strip("/")
    # 微秒级时间戳保证同一秒内多次产出仍按字典序单调（随机后缀只防重名）
    name = f"part-{now:%Y%m%dT%H%M%S%fZ}-{uuid.uuid4().hex[:8]}.jsonl"
    key = f"{prefix}/dt={now:%Y-%m-%d}/{name}" if prefix else f"dt={now:%Y-%m-%d}/{name}"
    path = f"{spec.bucket}/{key}"
    fs = S3Connector()._client_for(spec)
    with fs.open(path, "wb") as fh:
        fh.write(content.encode("utf-8"))
    return key


def _take_snapshot(
    settings: dict[str, Any],
    *,
    database: str,
    table_name: str,
    columns: list[str],
    log_file: str,
    log_pos: int,
) -> list[dict[str, Any]]:
    rows = _snapshot_rows(settings, database, table_name, columns)
    return snapshot_records(
        rows,
        log_file=log_file,
        log_pos=log_pos,
        table=table_name,
        columns=columns,
        ts=datetime.now(timezone.utc).isoformat(),
    )


def produce(
    source_id: str,
    *,
    dry_run: bool = False,
    force_snapshot: bool = False,
) -> dict:
    spec = registry.load_mirror(source_id)
    cfg = spec.producer or {}
    if not cfg:
        raise ProducerError(f"源 {source_id} 没有 producer 配置（sources/mirror/{source_id}.yaml）")
    ptype = str(cfg.get("type") or "mysql_binlog")
    if ptype != "mysql_binlog":
        raise ProducerError(f"不支持的 producer 类型：{ptype!r}")

    table_def = mirror_tables.change_table_for(source_id)
    columns = business_columns(table_def)
    id_col = str(
        (spec.connector.get("fields") or {}).get("id")
        or cfg.get("id_column")
        or "id"
    )
    table_name = str(cfg.get("table") or spec.contract_name)

    cred_ref = cfg.get("credential_ref") or spec.connector.get("credential_ref")
    if not cred_ref:
        raise ProducerError(f"源 {source_id} 的 producer 缺 credential_ref")
    creds = credentials.resolve(str(cred_ref))
    settings, database = _connection_settings(creds, cfg)

    server_id = int(
        cfg.get("server_id")
        or (2_000_000 + (zlib.crc32(source_id.encode()) % 1_000_000))
    )

    state = None if force_snapshot else load_state(source_id)
    snapshot = state is None
    if state is None:
        log_file, log_pos = _master_status(settings)
        events = _take_snapshot(
            settings,
            database=database,
            table_name=table_name,
            columns=columns,
            log_file=log_file,
            log_pos=log_pos,
        )
        new_file, new_pos = log_file, log_pos
    else:
        target_file, target_pos = _master_status(settings)
        state_seq = encode_seq(str(state["log_file"]), int(state["log_pos"]))
        target_seq = encode_seq(target_file, target_pos)
        if target_seq == state_seq:
            events, new_file, new_pos = [], str(state["log_file"]), int(state["log_pos"])
        elif target_seq < state_seq:
            print(
                f"{source_id}: 源库位点回退（{state['log_file']}:{state['log_pos']} → "
                f"{target_file}:{target_pos}），自动重做全量快照"
            )
            snapshot = True
            events = _take_snapshot(
                settings,
                database=database,
                table_name=table_name,
                columns=columns,
                log_file=target_file,
                log_pos=target_pos,
            )
            new_file, new_pos = target_file, target_pos
        else:
            try:
                events, new_file, new_pos = _read_binlog(
                    settings,
                    server_id=server_id,
                    database=database,
                    table=table_name,
                    state=state,
                    id_col=id_col,
                    columns=columns,
                    target_file=target_file,
                    target_pos=target_pos,
                )
            except BinlogExpiredError as e:
                print(f"{source_id}: {e}；自动重做全量快照")
                snapshot = True
                events = _take_snapshot(
                    settings,
                    database=database,
                    table_name=table_name,
                    columns=columns,
                    log_file=target_file,
                    log_pos=target_pos,
                )
                new_file, new_pos = target_file, target_pos

    written_key = None
    if events:
        content = "".join(
            json.dumps(ev, ensure_ascii=False, separators=(",", ":")) + "\n"
            for ev in events
        )
        if dry_run:
            print(f"[dry-run] {source_id}: {len(events)} 条事件，不写落地文件")
            for ev in events[:3]:
                print(f"  sample: op={ev['op']} seq={ev['change_seq']} row={ev['row']}")
        else:
            written_key = _write_landing(spec, content)
            print(f"{source_id}: 写 {len(events)} 条事件 → s3://{spec.bucket}/{written_key}")

    if not dry_run:
        save_state(
            source_id,
            {
                "source_id": source_id,
                "log_file": new_file,
                "log_pos": int(new_pos),
                "snapshot_done": bool(snapshot or (state or {}).get("snapshot_done")),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        print(f"{source_id}: producer 位点 {new_file}:{new_pos}")

    return {
        "source_id": source_id,
        "snapshot": snapshot,
        "events": len(events),
        "file": written_key,
        "log_file": new_file,
        "log_pos": int(new_pos),
        "dry_run": dry_run,
    }


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(prog="python -m ingest.cdc_producer", description="MySQL binlog CDC producer")
    ap.add_argument("--source", required=True, help="镜像源 id（sources/mirror/<id>.yaml）")
    ap.add_argument("--dry-run", action="store_true", help="只读取/打印，不写落地文件和位点")
    ap.add_argument("--snapshot", action="store_true", help="忽略已保存位点，重新做全量快照")
    args = ap.parse_args(argv[1:])
    try:
        produce(args.source, dry_run=args.dry_run, force_snapshot=args.snapshot)
    except ProducerError as e:
        print(f"[FATAL] {e}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

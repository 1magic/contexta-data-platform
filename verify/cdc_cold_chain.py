"""DoD：CDC 冷链路（producer → landing JSONL → raw change 表 → silver 当前态）。

验七件事：
  ① 位点持久化：producer 状态在 PG `ops.cdc_producer_state`，跨宿主机/容器共享；
  ② 权限边界：contexta_model 可读写位点表、不能 DELETE / DDL；
  ③ producer 逻辑：PII 列过滤、op 映射、墓碑缺主键报错、权限/过期错误分类；
  ④ 过期兜底：binlog 位点失效或回退时自动重做全量快照；
  ⑤ 连接器：JSONL 校验、游标续读（只处理 key > cursor_token）；
  ⑥ sync 幂等：批内折叠、墓碑裁剪、未知列（PII）不落表、游标提交式推进；
  ⑦ 快照对账：全量快照里不存在的旧 id 补墓碑。

退出码：
  0  全过
  3  环境没起来（PG / 迁移缺失）
  4  有条目没通过
"""

from __future__ import annotations

import json
import os
import sys
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import psycopg

PLATFORM = Path(__file__).resolve().parents[1]
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

from ingest import cdc, cdc_producer as prod  # noqa: E402
from ingest.connectors.base import FetchedObject, FetchError  # noqa: E402
from ingest.connectors.cdc import CdcConnector, collapse_changes, parse_change_file  # noqa: E402
from ingest.registry import parse_spec  # noqa: E402
from lakehouse import mirror_tables  # noqa: E402

PROBE = "__verify_cdc_cold_chain__"
results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return bool(ok)


def _conn(user: str, password: str, autocommit: bool = True):
    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=user,
        password=password,
        dbname=os.environ.get("PG_DATABASE", "contexta"),
        autocommit=autocommit,
        connect_timeout=3,
    )


def _denied(conn, sql: str) -> tuple[bool, str]:
    try:
        conn.execute(sql)
        return False, "居然执行成功"
    except psycopg.Error as e:
        msg = str(e).strip().splitlines()[0]
        return "permission denied" in msg.lower(), msg


def _fake_fs(files: dict[str, bytes]):
    class _File:
        def __init__(self, data: bytes) -> None:
            self._data = data

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self) -> bytes:
            return self._data

    class _FS:
        def exists(self, path: str) -> bool:
            return True

        def find(self, root: str, detail: bool = True) -> dict[str, dict]:
            ts = datetime(2026, 12, 17, tzinfo=timezone.utc)
            return {
                path: {"type": "file", "LastModified": ts, "size": len(data)}
                for path, data in files.items()
            }

        def open(self, path: str, mode: str = "rb"):
            return _File(files[path])

    return _FS()


def _line(**kw) -> str:
    base = {
        "op": "c",
        "change_seq": 1,
        "change_ts": "2026-12-17T01:02:03Z",
        "table": "cm_flex_order",
        "row": {"id": "1"},
    }
    base.update(kw)
    return json.dumps(base, ensure_ascii=False)


def main() -> int:
    print("=" * 72)
    print("DoD · CDC 冷链路（位点 / 续读幂等 / 墓碑 / PII / 权限 / 过期重快照）")
    print("=" * 72)

    admin_user = os.environ.get("PG_USER", "contexta")
    admin_pwd = os.environ.get("PG_PASSWORD", "contexta_dev")
    model_user = os.environ.get("MODEL_DB_USER", "contexta_model")
    model_pwd = os.environ.get("MODEL_DB_PASSWORD", "contexta_model_dev")

    try:
        admin = _conn(admin_user, admin_pwd)
        admin.execute("SELECT 1 FROM ops.cdc_producer_state LIMIT 0")
    except Exception as e:  # noqa: BLE001
        print(f"  [FATAL] PG / 迁移未就绪：{type(e).__name__}: {e}")
        print("  先 make up && make migrate")
        return 3

    try:
        print("\n① 位点表结构与权限边界")
        row = admin.execute(
            """SELECT column_name FROM information_schema.columns
               WHERE table_schema='ops' AND table_name='cdc_producer_state'"""
        ).fetchall()
        cols = {r[0] for r in row}
        check(
            "ops.cdc_producer_state 列齐全",
            {"source_id", "log_file", "log_pos", "snapshot_done", "updated_at"} <= cols,
            str(sorted(cols)),
        )

        try:
            model = _conn(model_user, model_pwd)
        except Exception as e:  # noqa: BLE001
            check("contexta_model 能连上业务库", False, f"{type(e).__name__}: {e}")
            return 3

        try:
            ok, err = _denied(model, f"DELETE FROM ops.cdc_producer_state WHERE source_id='{PROBE}'")
            check("contexta_model 不能 DELETE 位点表", ok, err)
            ok, err = _denied(model, "CREATE TABLE ops.cdc_probe_x (id int)")
            check("contexta_model 不能 DDL", ok, err)

            print("\n② producer 位点读写（经 PG，不落本地文件）")
            probe_state = {
                "source_id": PROBE,
                "log_file": "mysql-bin.000123",
                "log_pos": 456,
                "snapshot_done": True,
            }
            with patch.dict(os.environ, {"PG_USER": model_user, "PG_PASSWORD": model_pwd}):
                prod.save_state(PROBE, probe_state)
                loaded = prod.load_state(PROBE)
            check(
                "save_state → load_state 往返一致",
                loaded is not None
                and loaded["log_file"] == probe_state["log_file"]
                and loaded["log_pos"] == probe_state["log_pos"]
                and loaded["snapshot_done"] is True,
                str(loaded),
            )
        finally:
            model.close()
            admin.execute("DELETE FROM ops.cdc_producer_state WHERE source_id = %s", (PROBE,))

        print("\n③ producer 逻辑（PII / op / 错误分类）")
        table_def = mirror_tables.change_table_for("flex_order")
        cols_biz = prod.business_columns(table_def)
        check("producer 业务列不含 PII（phone）", "phone" not in cols_biz and "id" in cols_biz)

        class WriteRowsEvent:
            pass

        class DeleteRowsEvent:
            pass

        write = WriteRowsEvent()
        write.rows = [{"values": {"id": "a", "remark": "hi", "phone": "pii"}}]
        write.table = "cm_flex_order"
        write.timestamp = 1700000000
        recs = prod.event_to_records(
            write,
            log_file="mysql-bin.000123",
            log_pos=100,
            table="cm_flex_order",
            id_col="id",
            columns=cols_biz,
        )
        check(
            "写入行按列白名单落盘（PII 被过滤）",
            len(recs) == 1
            and recs[0]["op"] == "c"
            and recs[0]["row"] == {"id": "a", "remark": "hi"},
            str(recs[0] if recs else None),
        )
        dele = DeleteRowsEvent()
        dele.rows = [{"values": {"id": "a", "remark": "gone"}}]
        dele.table = "cm_flex_order"
        dele.timestamp = 1700000000
        recs = prod.event_to_records(
            dele,
            log_file="mysql-bin.000123",
            log_pos=101,
            table="cm_flex_order",
            id_col="id",
            columns=cols_biz,
        )
        check(
            "DELETE 变成只带主键的墓碑",
            recs and recs[0]["op"] == "d" and recs[0]["row"] == {"id": "a"},
            str(recs[0] if recs else None),
        )
        bad = DeleteRowsEvent()
        bad.rows = [{"values": {"remark": "no pk"}}]
        bad.table = "cm_flex_order"
        bad.timestamp = 1700000000
        try:
            prod.event_to_records(
                bad,
                log_file="mysql-bin.000123",
                log_pos=102,
                table="cm_flex_order",
                id_col="id",
                columns=cols_biz,
            )
            missing_pk_ok = False
        except prod.ProducerError:
            missing_pk_ok = True
        check("墓碑缺主键直接报错", missing_pk_ok)

        priv = prod._wrap_binlog_error(Exception(1227, "REPLICATION SLAVE privilege required"))
        expired = prod._wrap_binlog_error(Exception("Could not find log file mysql-bin.000001"))
        check(
            "权限不足 → BinlogPrivilegeError；binlog 过期 → BinlogExpiredError",
            isinstance(priv, prod.BinlogPrivilegeError)
            and isinstance(expired, prod.BinlogExpiredError),
        )

        print("\n④ binlog 过期/位点回退 → 自动重做全量快照")
        spec = parse_spec(
            "flex_order",
            {
                "source_id": "flex_order",
                "contract": "cm_flex_order@1.0.0",
                "serving": False,
                "connector": {
                    "type": "cdc",
                    "bucket": "contexta-landing",
                    "prefix": "_cdc/flex_order/",
                    "format": "jsonl",
                    "fields": {"id": "id"},
                },
                "producer": {
                    "type": "mysql_binlog",
                    "credential_ref": "x",
                    "table": "cm_flex_order",
                    "server_id": 1,
                },
            },
        )
        written: list[str] = []
        saved: list[dict] = []
        with (
            patch.object(prod.registry, "load_mirror", return_value=spec),
            patch.object(prod.credentials, "resolve", return_value={"dsn": "mysql://u:p@h/db"}),
            patch.object(prod, "_connection_settings", return_value=({}, "db")),
            patch.object(
                prod,
                "load_state",
                return_value={
                    "source_id": "flex_order",
                    "log_file": "mysql-bin.000123",
                    "log_pos": 456,
                    "snapshot_done": True,
                },
            ),
            patch.object(prod, "save_state", side_effect=lambda sid, st: saved.append(st)),
            patch.object(prod, "_master_status", return_value=("mysql-bin.000123", 900)),
            patch.object(prod, "_read_binlog", side_effect=prod.BinlogExpiredError("expired")),
            patch.object(prod, "_snapshot_rows", return_value=[{"id": "a", "remark": "fresh"}]),
            patch.object(
                prod,
                "_write_landing",
                side_effect=lambda spec_arg, content, now=None: written.append(content) or "part-x.jsonl",
            ),
        ):
            result = prod.produce("flex_order")
        event = json.loads(written[0].strip()) if written else {}
        check(
            "binlog 过期时自动产出 op=r 快照并推进位点到 target",
            result["snapshot"] is True
            and event.get("op") == "r"
            and saved
            and saved[-1]["log_file"] == "mysql-bin.000123"
            and saved[-1]["log_pos"] == 900,
            str({"result": result, "saved": saved[-1] if saved else None}),
        )

        print("\n⑤ 连接器：JSONL 校验 + 游标续读")
        parsed = parse_change_file(_line() + "\n" + _line(change_seq=2, op="u") + "\n")
        check("合法 JSONL 解析两行", [e["change_seq"] for e in parsed] == [1, 2])
        try:
            parse_change_file(_line(op="x"))
            bad_op_ok = False
        except FetchError:
            bad_op_ok = True
        check("非法 op 被拒", bad_op_ok)

        files = {
            "b/p/dt=2026-12-16/part-0001.jsonl": _line(change_seq=1, row={"id": "a"}).encode(),
            "b/p/dt=2026-12-17/part-0002.jsonl": _line(
                change_seq=2, op="u", row={"id": "a", "remark": "new"}
            ).encode(),
        }
        cdc_spec = SimpleNamespace(
            source_id="flex_order",
            bucket="b",
            root="b/p/",
            connector={"type": "cdc", "bucket": "b", "prefix": "p/", "fields": {"id": "id"}},
        )
        conn = CdcConnector()
        with patch.object(conn, "_client", return_value=_fake_fs(files)):
            all_objs = conn.discover(cdc_spec, None)
            tail = conn.discover(cdc_spec, None, cursor_token="p/dt=2026-12-16/part-0001.jsonl")
        check(
            "游标续读只返回 key > cursor_token 的文件",
            len(all_objs) == 2
            and len(tail) == 1
            and tail[0].cursor_token == "p/dt=2026-12-17/part-0002.jsonl",
        )

        print("\n⑥ sync：折叠 / 墓碑 / 未知列 / 游标推进 / 幂等续读")
        ts = datetime(2026, 12, 17, tzinfo=timezone.utc)

        def _obj(ident: str, seq: int, op: str, row: dict, token: str) -> FetchedObject:
            merged = {"id": ident, "op": op, "change_seq": seq, "change_ts": ts, **row}
            return FetchedObject(
                key=f"{ident}@{seq}",
                uri=f"s3://b/p/{token}",
                size=1,
                content_type="application/x-ndjson",
                sha256="x",
                last_modified=ts,
                connector="cdc",
                row=merged,
                cursor_token=token,
            )

        objs = [
            _obj("a", 1, "c", {"remark": "old", "phone": "pii"}, "p/part-1.jsonl"),
            _obj("a", 3, "u", {"remark": "new"}, "p/part-2.jsonl"),
            _obj("b", 2, "d", {"remark": "gone"}, "p/part-2.jsonl"),
        ]
        state_store: dict = {"cursor_token": "p/part-0.jsonl"}
        captured: dict = {"save": None}
        saved_calls: list[dict] = []

        def fake_discover(spec_arg, since=None, cursor_token=None):
            captured["discover_cursor"] = cursor_token
            if cursor_token == "p/part-2.jsonl":
                return []
            return objs

        def fake_append(table, rows, spec_arg, bid):
            captured["table"] = table.name
            captured["rows"] = rows
            return SimpleNamespace(rows_landed=len(rows), rows_duplicated=0, commit_hash="abc123", tag="t")

        def fake_save_success(conn, **kw):
            state_store["cursor_token"] = kw.get("cursor_token")
            saved_calls.append(kw)

        @contextmanager
        def fake_db_connection():
            yield object()

        with (
            patch.object(cdc.registry, "load_mirror", return_value=SimpleNamespace(**{
                "source_id": "flex_order",
                "connector": {"type": "cdc", "fields": {"id": "id"}},
                "location": "s3://b/p/",
            })),
            patch.object(cdc.mirror_tables, "ensure_all", return_value=[]),
            patch.object(cdc.fetch, "discover", side_effect=fake_discover),
            patch.object(cdc.db, "connection", fake_db_connection),
            patch.object(cdc.db, "load_state", return_value=state_store),
            patch.object(cdc.db, "save_success", side_effect=fake_save_success),
            patch.object(cdc.land, "append_rows", side_effect=fake_append),
        ):
            result = cdc.sync("flex_order", batch_id="batch_verify")
            second = cdc.sync("flex_order", batch_id="batch_verify")

        rows_by_id = {r["id"]: r for r in captured.get("rows", [])}
        check(
            "批内折叠保留最大 change_seq，墓碑裁剪成主键",
            len(captured.get("rows", [])) == 2
            and rows_by_id["a"]["change_seq"] == 3
            and rows_by_id["a"]["remark"] == "new"
            and rows_by_id["b"]["op"] == "d"
            and rows_by_id["b"]["remark"] is None,
        )
        check("未知列（PII）不落 change 表", "phone" not in rows_by_id["a"])
        check(
            "游标提交式推进到最后一个文件 key",
            saved_calls
            and saved_calls[-1]["cursor_token"] == "p/part-2.jsonl"
            and result["cursor_token"] == "p/part-2.jsonl",
            str(saved_calls[-1] if saved_calls else None),
        )
        check(
            "同一游标重跑为空转（幂等续读，不重复落盘）",
            second["rows"] == 0 and len(saved_calls) == 1,
        )

        print("\n⑦ 快照对账：full snapshot 缺失的旧 id 补墓碑")
        snap_objs = [_obj("a", 10, "r", {"remark": "live"}, "p/part-9.jsonl")]
        captured2: dict = {}
        saved_calls2: list[dict] = []
        with (
            patch.object(cdc.registry, "load_mirror", return_value=SimpleNamespace(**{
                "source_id": "flex_order",
                "connector": {"type": "cdc", "fields": {"id": "id"}},
                "location": "s3://b/p/",
            })),
            patch.object(cdc.mirror_tables, "ensure_all", return_value=[]),
            patch.object(cdc.fetch, "discover", return_value=snap_objs),
            patch.object(cdc.db, "connection", fake_db_connection),
            patch.object(cdc.db, "load_state", return_value={"cursor_token": "p/part-8.jsonl"}),
            patch.object(cdc.db, "save_success", side_effect=lambda conn, **kw: saved_calls2.append(kw)),
            patch.object(cdc, "_current_live_ids", return_value={"a", "gone"}),
            patch.object(
                cdc.land,
                "append_rows",
                side_effect=lambda table, rows, spec_arg, bid: (
                    captured2.update({"rows": rows})
                    or SimpleNamespace(rows_landed=len(rows), rows_duplicated=0, commit_hash="abc", tag="t")
                ),
            ),
        ):
            snap_result = cdc.sync("flex_order", batch_id="batch_snap")
        snap_rows = {r["id"]: r for r in captured2.get("rows", [])}
        check(
            "快照里不存在的旧 id 补 op=d 墓碑且序号不低于快照",
            snap_result["rows_tombstoned"] == 1
            and snap_rows["gone"]["op"] == "d"
            and snap_rows["gone"]["change_seq"] >= 10,
        )
    finally:
        admin.close()

    total = len(results)
    passed = sum(1 for _, ok, _ in results if ok)
    print("\n" + "=" * 72)
    print(f"{passed}/{total} 通过")
    if passed != total:
        print("\n未通过：")
        for label, ok, detail in results:
            if not ok:
                print(f"  ✗ {label}" + (f"\n    {detail}" if detail else ""))
        return 4
    return 0


if __name__ == "__main__":
    sys.exit(main())

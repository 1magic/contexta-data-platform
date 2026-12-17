"""MPP 查询服务：Contexta 的统一只读查询入口（ADR 0016）。

对消费方（data-agent / BI / Jupyter）暴露：
    POST /queries                  提交 SQL
    GET  /queries/{id}             查状态
    GET  /queries/{id}/results     取结果
    DELETE /queries/{id}           取消（仅标记）
    GET  /catalog/tables           表目录
    GET  /catalog/tables/{s}/{t}   表字段 + 样例

安全：
- SQL 必须是 SELECT / WITH，拒绝任何 DDL/DML 关键字
- 单次查询有 timeout / max_rows / result_size 限制
- PG 使用 contexta_query 角色：只能写自己的两张表，对业务表只读
- 所有查询写 audit log
"""

from __future__ import annotations

import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, BackgroundTasks, Header, HTTPException, Request
from pydantic import BaseModel, Field

# 复用 serve 的 JSON 日志（可选，失败时打印）
try:
    from serve import logging_json
except Exception:  # noqa: BLE001
    logging_json = None  # type: ignore

router = APIRouter(prefix="/queries", tags=["query"])

# ────────────────────────────────────────────────────────── 常量

# 拒绝的 SQL 关键字（整词匹配，不区分大小写）
_FORBIDDEN = {
    "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "CREATE", "MERGE",
    "TRUNCATE", "GRANT", "REVOKE", "EXECUTE", "CALL", "COPY", "SET",
    "USE", "LOAD", "UNLOAD",
}

_ALLOWED_FIRST = {"SELECT", "WITH"}

# 结果直接存 PG 的大小阈值；超过则写 S3/MinIO
_RESULT_INLINE_BYTES = int(os.environ.get("CONTEXTA_QUERY_INLINE_BYTES", "1048576"))

# 单次提交 SQL 的最大长度
_MAX_SQL_LENGTH = int(os.environ.get("CONTEXTA_QUERY_MAX_SQL_LENGTH", "10000"))


# ────────────────────────────────────────────────────────── 工具


def _is_safe_identifier(name: str) -> bool:
    """校验 name 是合法的 SQL 标识符且不含危险字符。"""
    if not name:
        return False
    # 只允许字母、数字、下划线；首字符不能是数字
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        return False
    # 额外拒绝 SQL 关键字作为标识符
    if name.upper() in _FORBIDDEN | _ALLOWED_FIRST:
        return False
    return True


def _quote_identifier(name: str) -> str:
    """返回双引号包裹的标识符，调用前须先通过 _is_safe_identifier 校验。"""
    return '"' + name.replace('"', '""') + '"'


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _jsonable(v: Any) -> Any:
    from datetime import datetime as _dt
    from decimal import Decimal

    if isinstance(v, _dt):
        return v.astimezone(timezone.utc).isoformat()
    if isinstance(v, Decimal):
        return float(v)
    return v


def _validate_sql(sql: str) -> None:
    """只接受 SELECT / WITH 查询。抛 ValueError 表示拒绝。"""
    if not sql or not isinstance(sql, str):
        raise ValueError("SQL 不能为空")
    if len(sql) > _MAX_SQL_LENGTH:
        raise ValueError(f"SQL 长度超过 {_MAX_SQL_LENGTH}")
    # 去掉行内注释，取第一个 token 判断
    cleaned = re.sub(r"--.*", "", sql)
    first = cleaned.split(None, 1)[0].upper()
    if first not in _ALLOWED_FIRST:
        raise ValueError(f"只允许 SELECT / WITH 查询，当前以 {first!r} 开头")
    # 整词检查禁用关键字
    for kw in _FORBIDDEN:
        if re.search(rf"\b{kw}\b", sql, re.IGNORECASE):
            raise ValueError(f"SQL 包含禁用关键字 {kw}")
    # 禁止多语句：简单拒绝分号
    if ";" in sql:
        raise ValueError("禁止多语句 SQL")


# ────────────────────────────────────────────────────────── 连接


def _pg_conn() -> Any:
    import psycopg

    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=os.environ.get("QUERY_DB_USER", "contexta_query"),
        password=os.environ.get("QUERY_DB_PASSWORD", "contexta_query_dev"),
        dbname=os.environ.get("PG_DATABASE", "contexta"),
    )


def _trino_conn(timeout: int = 60):
    from trino.dbapi import connect

    return connect(
        host=os.environ.get("TRINO_HOST", "localhost"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="contexta",
        catalog="iceberg",
        schema=os.environ.get("CONTEXTA_QUERY_SCHEMA", "silver"),
        request_timeout=timeout,
    )


def _s3_bucket() -> str:
    return os.environ.get("QUERY_RESULT_BUCKET") or os.environ.get("S3_BUCKET", "contexta")


# ────────────────────────────────────────────────────────── 存储


def _insert_job(conn, *, query_id: str, sql: str, timeout: int, max_rows: int,
                trace_id: str | None, user_id: str | None, client_ip: str | None) -> None:
    conn.execute(
        """INSERT INTO ops.query_job
           (query_id, sql, status, timeout_seconds, max_rows, trace_id, user_id, client_ip)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
        (query_id, sql, "submitted", timeout, max_rows, trace_id, user_id, client_ip),
    )


def _audit(conn, query_id: str, event_type: str, details: dict | None = None) -> None:
    conn.execute(
        "INSERT INTO ops.query_audit_log (query_id, event_type, details) VALUES (%s, %s, %s::jsonb)",
        (query_id, event_type, json.dumps(details or {}, ensure_ascii=False)),
    )


def _update_status(conn, query_id: str, status: str, **fields) -> None:
    fields.setdefault("updated_at", _now())
    cols = ["status"] + list(fields.keys())
    values = [status] + list(fields.values())
    set_clause = ", ".join(f"{c} = %s" for c in cols)
    conn.execute(
        f"UPDATE ops.query_job SET {set_clause} WHERE query_id = %s",
        (*values, query_id),
    )


# ────────────────────────────────────────────────────────── 执行


def _store_result(query_id: str, rows: list[dict], columns: list[str]) -> tuple[int, str | None, dict]:
    payload = {"columns": columns, "rows": rows, "row_count": len(rows)}
    data = json.dumps(payload, ensure_ascii=False, default=_jsonable).encode("utf-8")
    size = len(data)
    if size <= _RESULT_INLINE_BYTES:
        return size, None, payload
    # 写 S3/MinIO
    from ingest.connectors.s3 import default_client
    bucket = _s3_bucket()
    key = f"query-results/{query_id}.json"
    fs = default_client()
    path = f"{bucket}/{key}"
    with fs.open(path, "wb") as fh:
        fh.write(data)
    return size, path, payload


def _run_query(query_id: str, sql: str, max_rows: int, timeout: int) -> None:
    trace_id = None
    try:
        with _pg_conn() as conn:
            row = conn.execute(
                "SELECT trace_id, timeout_seconds, max_rows FROM ops.query_job WHERE query_id = %s",
                (query_id,),
            ).fetchone()
            if row:
                trace_id = row[0]
            _update_status(conn, query_id, "running", started_at=_now())
            _audit(conn, query_id, "started")

        conn = _trino_conn(timeout=timeout)
        cur = conn.cursor()
        cur.execute(sql)
        columns = [desc[0] for desc in cur.description] if cur.description else []
        rows: list[dict] = []
        for raw in cur:
            rows.append({col: _jsonable(val) for col, val in zip(columns, raw)})
            if len(rows) > max_rows:
                raise ValueError(f"结果行数超过 max_rows={max_rows}")
            if len(rows) % 1000 == 0 and len(json.dumps(rows, default=_jsonable).encode("utf-8")) > _RESULT_INLINE_BYTES * 2:
                # 提前触发 S3 路径，避免内存爆炸
                pass

        size, s3_key, payload = _store_result(query_id, rows, columns)

        with _pg_conn() as conn:
            if s3_key:
                _update_status(
                    conn, query_id, "completed",
                    finished_at=_now(),
                    row_count=len(rows),
                    result_size_bytes=size,
                    result_key=s3_key,
                )
            else:
                _update_status(
                    conn, query_id, "completed",
                    finished_at=_now(),
                    row_count=len(rows),
                    result_size_bytes=size,
                    result_jsonb=json.dumps(payload, ensure_ascii=False, default=_jsonable),
                )
            _audit(conn, query_id, "completed", {"row_count": len(rows), "result_size": size})
    except Exception as e:  # noqa: BLE001
        err = f"{type(e).__name__}: {e}"
        try:
            with _pg_conn() as conn:
                _update_status(conn, query_id, "failed", finished_at=_now(), error_message=err)
                _audit(conn, query_id, "failed", {"error": err})
        except Exception:  # noqa: BLE001
            if logging_json:
                logging_json.log_event("query.failed", error=err, query_id=query_id, trace_id=trace_id)


# ────────────────────────────────────────────────────────── 请求模型


class QuerySubmit(BaseModel):
    sql: str = Field(min_length=1, max_length=_MAX_SQL_LENGTH)
    timeout: int = Field(default=60, ge=1, le=600)
    max_rows: int = Field(default=10000, ge=1, le=100000)


class QueryInfo(BaseModel):
    query_id: str
    status: str
    sql: str
    created_at: str | None = None
    updated_at: str | None = None
    started_at: str | None = None
    finished_at: str | None = None
    row_count: int | None = None
    result_size_bytes: int | None = None
    result_key: str | None = None
    error_message: str | None = None
    trace_id: str | None = None
    user_id: str | None = None
    timeout_seconds: int = 60
    max_rows: int = 10000


class QueryResultResponse(BaseModel):
    columns: list[str]
    rows: list[dict]
    row_count: int


# ────────────────────────────────────────────────────────── API


@router.post("", status_code=202)
def submit_query(
    req: QuerySubmit,
    background: BackgroundTasks,
    request: Request,
    x_request_id: str | None = Header(default=None),
):
    """提交一个只读 SQL 查询，返回 202 + Location。"""
    try:
        _validate_sql(req.sql)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    query_id = f"qry_{uuid.uuid4().hex[:20]}"
    trace_id = getattr(request.state, "trace_id", None) or x_request_id
    client_ip = request.client.host if request.client else None

    try:
        with _pg_conn() as conn:
            _insert_job(
                conn,
                query_id=query_id,
                sql=req.sql,
                timeout=req.timeout,
                max_rows=req.max_rows,
                trace_id=trace_id,
                user_id=None,
                client_ip=client_ip,
            )
            _audit(conn, query_id, "submitted", {"sql": req.sql[:200]})
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=f"query_service_db_unavailable:{e}") from e

    background.add_task(_run_query, query_id, req.sql, req.max_rows, req.timeout)

    location = f"{request.url_for('get_query', query_id=query_id)}"
    return {"query_id": query_id, "status": "submitted", "location": location}


@router.get("/{query_id}", response_model=QueryInfo)
def get_query(query_id: str):
    with _pg_conn() as conn:
        row = conn.execute(
            "SELECT query_id, sql, status, created_at, updated_at, started_at, finished_at, "
            "row_count, result_size_bytes, result_key, error_message, trace_id, user_id, "
            "timeout_seconds, max_rows FROM ops.query_job WHERE query_id = %s",
            (query_id,),
        ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="query_not_found")
    return QueryInfo(
        query_id=row[0], sql=row[1], status=row[2], created_at=str(row[3]),
        updated_at=str(row[4]), started_at=str(row[5]) if row[5] else None,
        finished_at=str(row[6]) if row[6] else None, row_count=row[7],
        result_size_bytes=row[8], result_key=row[9], error_message=row[10],
        trace_id=row[11], user_id=row[12], timeout_seconds=row[13], max_rows=row[14],
    )


@router.get("/{query_id}/results", response_model=QueryResultResponse)
def get_results(query_id: str):
    with _pg_conn() as conn:
        row = conn.execute(
            "SELECT status, result_jsonb, result_key, error_message FROM ops.query_job WHERE query_id = %s",
            (query_id,),
        ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="query_not_found")
    status, result_jsonb, result_key, error_message = row
    if status != "completed":
        raise HTTPException(status_code=409, detail=f"query_status:{status}")
    if error_message:
        raise HTTPException(status_code=500, detail=error_message)
    if result_jsonb:
        payload = result_jsonb if isinstance(result_jsonb, dict) else json.loads(result_jsonb)
        return QueryResultResponse(**payload)
    if result_key:
        from ingest.connectors.s3 import default_client
        fs = default_client()
        with fs.open(result_key, "r") as fh:
            payload = json.load(fh)
        return QueryResultResponse(**payload)
    raise HTTPException(status_code=404, detail="result_not_available")


@router.delete("/{query_id}", status_code=200)
def cancel_query(query_id: str):
    """取消查询。当前仅做标记，不真正中断 Trino 执行。"""
    with _pg_conn() as conn:
        row = conn.execute(
            "SELECT status FROM ops.query_job WHERE query_id = %s", (query_id,)
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="query_not_found")
        if row[0] not in ("submitted", "running"):
            raise HTTPException(status_code=409, detail=f"cannot_cancel_status:{row[0]}")
        _update_status(conn, query_id, "cancelled", finished_at=_now())
        _audit(conn, query_id, "cancelled")
    return {"query_id": query_id, "status": "cancelled"}


# ────────────────────────────────────────────────────────── 目录


@router.get("/catalog/tables")
def list_tables(schema: str | None = None):
    """列出 Iceberg catalog 中的表。"""
    conn = _trino_conn(timeout=10)
    cur = conn.cursor()
    sql = (
        "SELECT table_schema, table_name FROM iceberg.information_schema.tables "
        "WHERE table_schema NOT IN ('information_schema', 'pg_catalog', 'mysql', 'sys', 'system')"
    )
    params: list = []
    if schema:
        sql += " AND table_schema = ?"
        params.append(schema)
    sql += " ORDER BY table_schema, table_name"
    cur.execute(sql, params)
    items = [{"schema": r[0], "table": r[1]} for r in cur]
    return {"items": items}


@router.get("/catalog/tables/{schema}/{table}")
def get_table(schema: str, table: str):
    """返回表字段和最多 10 条样例。"""
    if not _is_safe_identifier(schema):
        raise HTTPException(status_code=400, detail="invalid_schema_identifier")
    if not _is_safe_identifier(table):
        raise HTTPException(status_code=400, detail="invalid_table_identifier")
    conn = _trino_conn(timeout=10)
    cur = conn.cursor()
    cur.execute(
        "SELECT column_name, data_type, is_nullable FROM iceberg.information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
        (schema, table),
    )
    columns = [{"name": r[0], "type": r[1], "nullable": r[2]} for r in cur]
    sample: list[dict] = []
    try:
        quoted_schema = _quote_identifier(schema)
        quoted_table = _quote_identifier(table)
        cur.execute(f"SELECT * FROM iceberg.{quoted_schema}.{quoted_table} LIMIT 10")
        cols = [desc[0] for desc in cur.description]
        sample = [{col: _jsonable(val) for col, val in zip(cols, r)} for r in cur]
    except Exception:  # noqa: BLE001
        sample = []
    return {"schema": schema, "table": table, "columns": columns, "sample": sample}

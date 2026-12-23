"""④ record 要用的三张 ops 表 —— data-model 唯一的 PG 写口。

权限是刻意卡的（见 data-platform 的 0004_roles.sql）：这个角色只能
SELECT/INSERT/UPDATE 三张表，没有 DDL、没有 DELETE、看不见 idx 和 mig。
所以这里所有函数都只有三种动作：插一行、改一行、查一行 —— 没有"清理"。

连接用环境变量 PG_*，默认就是受限角色 contexta_model。
别为了图方便改成超级用户：那样「数据归生产者」这句话就只剩口号了。
"""

from __future__ import annotations

import json
import os
import uuid
from contextlib import contextmanager
from typing import Iterator

import psycopg

STAGES = ("fetch", "gate", "land", "record")


@contextmanager
def connection() -> Iterator[psycopg.Connection]:
    conn = psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=os.environ.get("PG_USER", "contexta_model"),
        password=os.environ.get("PG_PASSWORD", "contexta_model_dev"),
        dbname=os.environ.get("PG_DATABASE", "contexta"),
        autocommit=True,
    )
    try:
        yield conn
    finally:
        conn.close()


def new_run_id(stage: str) -> str:
    return f"run_{stage}_{uuid.uuid4().hex[:20]}"


def evidence_start(conn, run_id: str, source_id: str, batch_id: str, stage: str) -> None:
    """先记 started 再干活。半路被 kill 时，这条 'started' 就是证据：
    它告诉你「这个阶段进去了但没出来」，比什么都没有强得多。"""
    conn.execute(
        """INSERT INTO ops.run_evidence (run_id, source_id, batch_id, stage, status, started_at)
           VALUES (%s, %s, %s, %s, 'started', now())""",
        (run_id, source_id, batch_id, stage),
    )


def evidence_finish(
    conn,
    run_id: str,
    status: str,
    *,
    rows_read: int | None = None,
    rows_landed: int | None = None,
    rows_rejected: int | None = None,
    ref: str | None = None,
    commit: str | None = None,
    detail: dict | None = None,
) -> None:
    conn.execute(
        """UPDATE ops.run_evidence
              SET status = %s,
                  finished_at = now(),
                  rows_read = COALESCE(%s, rows_read),
                  rows_landed = COALESCE(%s, rows_landed),
                  rows_rejected = COALESCE(%s, rows_rejected),
                  nessie_ref = COALESCE(%s, nessie_ref),
                  nessie_commit_hash = COALESCE(%s, nessie_commit_hash),
                  detail = COALESCE(%s::jsonb, detail)
            WHERE run_id = %s""",
        (
            status,
            rows_read,
            rows_landed,
            rows_rejected,
            ref,
            commit,
            json.dumps(detail, ensure_ascii=False) if detail else None,
            run_id,
        ),
    )


def record_violation(
    conn,
    *,
    source_id: str,
    batch_id: str,
    asset_ref: str,
    contract: str,
    failed_field: str,
    message: str,
    severity: str = "reject",
) -> None:
    """契约违规是**待处理工单**，不是日志。payload 只放能定位问题的片段，别把整份报文塞进来。"""
    conn.execute(
        """INSERT INTO gov.contract_violation
               (source_id, batch_id, asset_ref, contract, failed_field, severity, payload)
           VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)""",
        (
            source_id,
            batch_id,
            asset_ref,
            contract,
            failed_field,
            severity,
            json.dumps({"message": message}, ensure_ascii=False),
        ),
    )


def load_state(conn, source_id: str) -> dict | None:
    row = conn.execute(
        """SELECT cursor_updated_at, cursor_id, cursor_token, last_batch_id, last_ref,
                  last_commit_hash, last_success_at, consecutive_failures
             FROM ops.ingest_state WHERE source_id = %s AND partition_key = ''""",
        (source_id,),
    ).fetchone()
    if row is None:
        return None
    keys = (
        "cursor_updated_at",
        "cursor_id",
        "cursor_token",
        "last_batch_id",
        "last_ref",
        "last_commit_hash",
        "last_success_at",
        "consecutive_failures",
    )
    return dict(zip(keys, row))


def save_success(
    conn,
    *,
    source_id: str,
    cursor_at,
    cursor_id: str | None,
    batch_id: str,
    ref: str,
    commit: str,
    cursor_token: str | None = None,
) -> None:
    """**提交式推进**：这个函数只能在 Iceberg 真的落盘成功之后调用。

    反过来（先推水位再落盘）= 进程一被杀，这批数据永远不来、系统还以为跑过了。
    恢复失败计数也在这一句里 —— 成功一次就把 consecutive_failures 清零。

    `cursor_token` 是 CDC 等非时间游标；未传的旧调用方用 COALESCE 保留已有值。
    """
    conn.execute(
        """INSERT INTO ops.ingest_state
               (source_id, partition_key, cursor_updated_at, cursor_id, cursor_token,
                last_batch_id, last_ref, last_commit_hash, last_success_at,
                consecutive_failures, updated_at)
           VALUES (%s, '', %s, %s, %s, %s, %s, %s, now(), 0, now())
           ON CONFLICT (source_id, partition_key) DO UPDATE
              SET cursor_updated_at    = EXCLUDED.cursor_updated_at,
                  cursor_id            = EXCLUDED.cursor_id,
                  cursor_token         = COALESCE(EXCLUDED.cursor_token, ops.ingest_state.cursor_token),
                  last_batch_id        = EXCLUDED.last_batch_id,
                  last_ref             = EXCLUDED.last_ref,
                  last_commit_hash     = EXCLUDED.last_commit_hash,
                  last_success_at      = now(),
                  consecutive_failures = 0,
                  updated_at           = now()""",
        (source_id, cursor_at, cursor_id, cursor_token, batch_id, ref, commit),
    )


def bump_failure(conn, source_id: str) -> int:
    """失败计数 +1，返回新值。到阈值该让调度器停这个源（那是 Dagster 的事，不在这）。"""
    row = conn.execute(
        """INSERT INTO ops.ingest_state (source_id, partition_key, consecutive_failures, updated_at)
           VALUES (%s, '', 1, now())
           ON CONFLICT (source_id, partition_key) DO UPDATE
              SET consecutive_failures = ops.ingest_state.consecutive_failures + 1,
                  updated_at = now()
           RETURNING consecutive_failures""",
        (source_id,),
    ).fetchone()
    return int(row[0])

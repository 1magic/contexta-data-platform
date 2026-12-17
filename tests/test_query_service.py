"""MPP 查询服务接口测试。

这里用 mock 替代真实的 PG/Trino，验证路由、参数校验、状态机和结果读取。
真实执行路径在 `verify/m25_query_service.py`（DoD）里覆盖。
"""

from __future__ import annotations

import json
import pytest
from fastapi.testclient import TestClient

from serve import api
from serve import query_service as qs


class FakeCursor:
    def __init__(self, conn, sql: str, params: tuple):
        self.conn = conn
        self.sql = sql
        self.params = params

    def fetchone(self):
        sql = self.sql
        params = self.params
        if "FROM ops.query_job" not in sql:
            return None
        qid = params[-1]
        job = self.conn.jobs.get(qid)
        if not job:
            return None
        if "status, result_jsonb, result_key, error_message" in sql:
            return (
                job.get("status"),
                job.get("result_jsonb"),
                job.get("result_key"),
                job.get("error_message"),
            )
        if "query_id, sql, status, created_at, updated_at" in sql:
            return (
                job["query_id"],
                job["sql"],
                job.get("status", "submitted"),
                job.get("created_at"),
                job.get("updated_at"),
                job.get("started_at"),
                job.get("finished_at"),
                job.get("row_count"),
                job.get("result_size_bytes"),
                job.get("result_key"),
                job.get("error_message"),
                job.get("trace_id"),
                job.get("user_id"),
                job.get("timeout_seconds", 60),
                job.get("max_rows", 10000),
            )
        return None

    def fetchall(self):
        return []


class FakeConnection:
    def __init__(self):
        self.jobs: dict[str, dict] = {}
        self.audits: list[dict] = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        # 测试 fake：吞掉所有异常，让后续逻辑继续抛出 HTTPException
        return True

    def execute(self, sql: str, params: tuple | None = None):
        params = params or ()
        if "INSERT INTO ops.query_job" in sql:
            self.jobs[params[0]] = {
                "query_id": params[0],
                "sql": params[1],
                "status": params[2],
                "timeout_seconds": params[3],
                "max_rows": params[4],
                "trace_id": params[5],
                "user_id": params[6],
                "client_ip": params[7],
                "created_at": "now",
                "updated_at": "now",
            }
            return FakeCursor(self, sql, params)
        if "INSERT INTO ops.query_audit_log" in sql:
            self.audits.append({"query_id": params[0], "event_type": params[1]})
            return FakeCursor(self, sql, params)
        if "UPDATE ops.query_job SET" in sql:
            # params order: status, other fields..., query_id
            qid = params[-1]
            job = self.jobs.get(qid)
            if job:
                # 简单解析：status 总是第一个字段
                job["status"] = params[0]
                # 后续字段按列名顺序映射（与 _update_status 一致）
                # 我们只需要能覆盖 status 即可，其余字段在测试里不重要
            return FakeCursor(self, sql, params)
        if "SELECT" in sql and "FROM ops.query_job" in sql:
            return FakeCursor(self, sql, params)
        return FakeCursor(self, sql, params)


@pytest.fixture
def fake_conn(monkeypatch):
    conn = FakeConnection()

    def fake_pg():
        return conn

    monkeypatch.setattr(qs, "_pg_conn", fake_pg)
    monkeypatch.setattr(qs, "_run_query", lambda *args, **kw: None)
    return conn


@pytest.fixture
def client(fake_conn):  # noqa: ARG001
    return TestClient(api.app)


def test_submit_valid_query(client, fake_conn):  # noqa: ARG001
    resp = client.post("/queries", json={"sql": "SELECT 1 AS a"})
    print("RESP", resp.status_code, resp.text)
    assert resp.status_code == 202
    body = resp.json()
    assert body["status"] == "submitted"
    assert body["query_id"].startswith("qry_")
    assert body["location"].endswith(f"/queries/{body['query_id']}")
    assert body["query_id"] in fake_conn.jobs


def test_submit_invalid_dml(client):
    resp = client.post("/queries", json={"sql": "DELETE FROM silver.record_current"})
    assert resp.status_code == 400
    assert "DELETE" in resp.json()["detail"]


def test_submit_multiple_statements(client):
    resp = client.post("/queries", json={"sql": "SELECT 1; SELECT 2"})
    assert resp.status_code == 400
    assert "多语句" in resp.json()["detail"]


def test_get_query(client, fake_conn):
    resp = client.post("/queries", json={"sql": "SELECT 1"})
    qid = resp.json()["query_id"]
    resp2 = client.get(f"/queries/{qid}")
    assert resp2.status_code == 200
    assert resp2.json()["query_id"] == qid
    assert resp2.json()["status"] == "submitted"


def test_get_query_not_found(client):
    resp = client.get("/queries/qry_notexist")
    assert resp.status_code == 404


def test_get_results_inline(client, fake_conn):
    resp = client.post("/queries", json={"sql": "SELECT 1 AS n"})
    qid = resp.json()["query_id"]
    fake_conn.jobs[qid]["status"] = "completed"
    fake_conn.jobs[qid]["result_jsonb"] = json.dumps(
        {"columns": ["n"], "rows": [{"n": 1}], "row_count": 1}
    )

    resp2 = client.get(f"/queries/{qid}/results")
    assert resp2.status_code == 200
    body = resp2.json()
    assert body["row_count"] == 1
    assert body["rows"] == [{"n": 1}]


def test_get_results_not_completed(client, fake_conn):
    resp = client.post("/queries", json={"sql": "SELECT 1"})
    qid = resp.json()["query_id"]
    fake_conn.jobs[qid]["status"] = "running"
    resp2 = client.get(f"/queries/{qid}/results")
    assert resp2.status_code == 409

"""DoD：MPP 查询服务（ADR 0016）—— 提交只读 SQL、异步拿结果、目录接口。

退出码：
  0  全过
  3  环境没起来（PG / Trino / 服务起不来）
  4  有条目没通过
  5  链路执行失败
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import psycopg

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
for p in (str(PLATFORM), str(DATA_MODEL)):
    if p not in sys.path:
        sys.path.insert(0, p)

from _env import harden  # noqa: E402

harden()

API_PORT = int(os.environ.get("CONTEXTA_VERIFY_API_PORT", "8765"))
API_BASE = f"http://127.0.0.1:{API_PORT}"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def http_json(path: str, payload: dict | None = None, timeout: float = 30.0) -> tuple[int, dict]:
    url = API_BASE + path
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        url, data=data, headers={"content-type": "application/json"},
        method="POST" if data else "GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")
        try:
            return e.code, json.loads(body)
        except json.JSONDecodeError:
            return e.code, {"raw": body}


class ApiServer:
    def __init__(self) -> None:
        self.proc: subprocess.Popen | None = None

    def __enter__(self):
        env = dict(os.environ)
        env["CONTEXTA_API_PORT"] = str(API_PORT)
        env["CONTEXTA_API_HOST"] = "127.0.0.1"
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "serve.api"],
            cwd=str(PLATFORM),
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                urllib.request.urlopen(f"{API_BASE}/healthz", timeout=1)
                break
            except Exception:  # noqa: BLE001
                time.sleep(0.5)
        else:
            raise RuntimeError("API 起不来")
        return self

    def __exit__(self, *args):
        if self.proc:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except Exception:  # noqa: BLE001
                self.proc.kill()


def pg_conn():
    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=os.environ.get("PG_USER", "contexta"),
        password=os.environ.get("PG_PASSWORD", "contexta_dev"),
        dbname=os.environ.get("PG_DATABASE", "contexta"),
    )


def main() -> int:
    # 确保迁移已应用
    try:
        with pg_conn() as conn:
            conn.execute("SELECT 1 FROM ops.query_job LIMIT 0")
    except Exception as e:  # noqa: BLE001
        print(f"环境未就绪：ops.query_job 不存在 ({e})")
        return 3

    with ApiServer():
        # 1. 提交合法查询
        status, body = http_json("/queries", {"sql": "SELECT 1 AS n"})
        check("submit_query_202", status == 202)
        query_id = body.get("query_id")
        check("submit_returns_query_id", bool(query_id))

        # 2. 轮询到完成
        final_status = ""
        if query_id:
            for _ in range(10):
                status, info = http_json(f"/queries/{query_id}")
                if info.get("status") in ("completed", "failed"):
                    final_status = info.get("status")
                    break
                time.sleep(0.5)
        check("query_completes", final_status == "completed")

        # 3. 取结果
        if final_status == "completed":
            status, result = http_json(f"/queries/{query_id}/results")
            check("results_status_200", status == 200)
            check("results_have_columns_and_rows", "columns" in result and "rows" in result)
        else:
            check("results_have_columns_and_rows", False, "查询未完成，无法取结果")

        # 4. DDL/DML 被拒绝
        status, _ = http_json("/queries", {"sql": "DROP TABLE silver.record_current"})
        check("ddl_rejected_400", status == 400)

        # 5. 目录接口
        status, catalog = http_json("/queries/catalog/tables?schema=silver")
        check("catalog_tables_200", status == 200)
        check("catalog_has_tables", isinstance(catalog.get("items"), list) and len(catalog["items"]) > 0)

        status, table = http_json("/queries/catalog/tables/silver/record_current")
        check("catalog_table_200", status == 200)
        check("catalog_table_has_columns", "columns" in table and len(table["columns"]) > 0)

    failed = [label for label, ok, _ in results if not ok]
    if failed:
        print(f"\n失败项：{failed}")
        return 4
    print("\n全部通过")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Postgres 连接器。

凭据（`credential_ref`）支持两种写法：
    整条 DSN：CONTEXTA_CRED_<REF>_DSN=postgresql://user:pass@host:5432/db
    逐字段：  ..._HOST / ..._PORT / ..._DATABASE / ..._USERNAME / ..._PASSWORD

为什么 DSN 优先：一个变量描述完整连接，最不容易漏字段；逐字段留给不方便拼 DSN 的环境。
"""

from __future__ import annotations

from ingest.connectors.sql import SqlConnector


class PostgresConnector(SqlConnector):
    name = "postgres"

    def rows(self, creds: dict[str, str], cfg: dict, query: str, params: dict) -> list[dict]:
        import psycopg
        from psycopg.rows import dict_row

        common = {
            "row_factory": dict_row,
            "autocommit": True,  # 只读查询，开事务只会多一步 rollback
            "connect_timeout": int(cfg.get("connect_timeout", 10)),
        }
        if creds.get("dsn"):
            conn = psycopg.connect(creds["dsn"], **common)
        else:
            conn = psycopg.connect(
                **common,
                host=creds.get("host") or cfg.get("host") or "localhost",
                port=int(creds.get("port") or cfg.get("port") or 5432),
                dbname=creds.get("database") or creds.get("dbname") or cfg.get("database") or "postgres",
                user=creds.get("user") or creds.get("username") or cfg.get("user") or "postgres",
                password=creds.get("password") or "",
            )
        try:
            with conn.cursor() as cur:
                cur.execute(query, params)
                return [dict(row) for row in cur.fetchall()]
        finally:
            conn.close()

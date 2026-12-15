"""MySQL 连接器。

驱动用 **pymysql**（纯 Python），不依赖 libmysqlclient。`import pymysql` 放在 `rows()` 里，
所以没装驱动的环境仍能 import 本模块（只是不能用这个源）。

凭据写法同 Postgres：DSN 或逐字段。

    CONTEXTA_CRED_<REF>_DSN=mysql://user:pass@host:3306/db
    或 ..._HOST / ..._PORT / ..._DATABASE / ..._USERNAME / ..._PASSWORD
"""

from __future__ import annotations

from urllib.parse import unquote

from ingest.connectors.sql import SqlConnector


def parse_dsn(dsn: str) -> dict:
    """解析 `mysql://user:pass@host:port/db`。

    **不能用 urlparse**：密码里的 `#` 会被当成 fragment、`@` 会被当分隔符，
    结果是 host=None、db 为空。这里按 DSN 的语法手工切：
      - 最后一个 `@` 才是 userinfo / host 的分界（密码里可以有 `@`）；
      - user / password 以第一个 `:` 分；
      - host / port / db 以 `:` 和 `/` 分。
    标准 DSN 仍应先做百分号编码；这里兼容未编码的常见字符。
    """
    body = dsn.split("://", 1)[1] if "://" in dsn else dsn
    userinfo, hostpart = body.rsplit("@", 1)
    user, _, password = userinfo.partition(":")
    hostport, _, database = hostpart.partition("/")
    host, _, port = hostport.partition(":")
    return {
        "host": host or "localhost",
        "port": int(port) if port else 3306,
        "user": unquote(user) or "root",
        "password": unquote(password),
        "database": unquote(database) or None,
    }


class MySqlConnector(SqlConnector):
    name = "mysql"

    @staticmethod
    def _kwargs(creds: dict[str, str], cfg: dict) -> dict:
        dsn = creds.get("dsn")
        if dsn:
            return parse_dsn(dsn)
        return {
            "host": creds.get("host") or cfg.get("host") or "localhost",
            "port": int(creds.get("port") or cfg.get("port") or 3306),
            "user": creds.get("user") or creds.get("username") or "root",
            "password": creds.get("password") or "",
            "database": creds.get("database") or cfg.get("database") or None,
        }

    def rows(self, creds: dict[str, str], cfg: dict, query: str, params: dict) -> list[dict]:
        import pymysql
        import pymysql.cursors

        conn = pymysql.connect(
            cursorclass=pymysql.cursors.DictCursor,
            connect_timeout=int(cfg.get("connect_timeout", 10)),
            read_timeout=int(cfg.get("read_timeout", 60)),
            **self._kwargs(creds, cfg),
        )
        try:
            with conn.cursor() as cur:
                cur.execute(query, params)
                return [dict(row) for row in cur.fetchall()]
        finally:
            conn.close()

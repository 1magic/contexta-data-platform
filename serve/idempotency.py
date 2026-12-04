"""幂等键：让「同一个请求发两次」在副作用上等价于「发一次」。

## 为什么这件事不能靠「先查再写」

最常见的写法是：

    if not exists(key):   # ← 这里
        do_side_effect()
        insert(key)

两个请求同时到，两个都看到「不存在」，两个都做了副作用。查重和写入之间那段空白，
就是幂等的全部难点。所以这里**第一件事是抢**：`INSERT ... ON CONFLICT DO NOTHING`
让数据库做裁决，抢到的那一个才执行，抢不到的去读结果。

## 三种「第二个人」的处境，必须分开

  ① 同 key + 同 payload + 已完成  → 重放（replayed=true），返回第一次的响应；
  ② 同 key + **不同 payload**     → 409。绝不能返回上一次的结果：
     「我改了参数重试，却拿到旧答案」比直接报错难查一万倍；
  ③ 同 key + 同 payload + 进行中  → 409。P1 不做等待（等待需要超时、取消、
     客户端断开处理，那是一整套会话管理，不是幂等键该顺带解决的事）。

## 为什么 failed 允许重试

失败意味着上次没留下副作用，重试是合理的。但「允许重试」不等于「一定能重试」：
更新语句带 `WHERE status = 'failed'` 做乐观锁，抢不到的按 ③ 处理 —— 否则两个重试
同时进来，就回到本模块开头那个问题。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

import psycopg

from serve.lexical_index import pg_conn

FRESH = "fresh"
REPLAYED = "replayed"
CONFLICT = "conflict"
IN_PROGRESS = "in_progress"


class IdempotencyConflict(RuntimeError):
    """同 key 不能复用。`code` 给客户端区分的理由（不是给人看的散文）。"""

    def __init__(self, code: str, detail: str = ""):
        super().__init__(f"{code}: {detail}" if detail else code)
        self.code = code
        self.detail = detail


@dataclass
class Outcome:
    response: dict
    replayed: bool


def request_hash(payload: dict) -> str:
    """请求体哈希。`sort_keys` + 紧凑分隔符：只要求「同样的请求」，
    不要求「同样的字节序」—— JSON 的空白和 key 顺序不该改变幂等性。"""
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def run_once(key: str, scope: str, payload: dict, fn) -> Outcome:
    """执行一次（或重放）。`fn` 无参，返回 dict（会被存成 response 快照）。

    注意 fn **在事务之外**执行：它可能是一次跨存储调用（Trino），
    把它包进 PG 事务里，等于让 Iceberg 的延迟去占 PG 的连接和锁。
    代价是「执行完了但状态没写进去」的窗口 —— 那个窗口里 key 会停在 in_progress，
    之后的请求拿 409，人一看就知道去看日志。**宁可卡住也不要静默重复执行。**
    """
    h = request_hash(payload)

    with pg_conn() as conn:
        conn.autocommit = True
        claimed = conn.execute(
            """
            INSERT INTO ops.idempotency_key (key, scope, request_hash, status)
            VALUES (%s, %s, %s, 'in_progress')
            ON CONFLICT (key) DO NOTHING
            RETURNING key
            """,
            (key, scope, h),
        ).fetchone()

        if not claimed:
            row = conn.execute(
                "SELECT scope, request_hash, status, response FROM ops.idempotency_key WHERE key = %s",
                (key,),
            ).fetchone()
            if row is None:
                # 抢失败却又读不到：只可能是同一瞬间被别人删了。
                # 报出来而不是重试 —— 自动重试会掩盖掉「有人在删这张表」这个事实。
                raise IdempotencyConflict("key_vanished", key)
            old_scope, old_hash, status, response = row
            if old_scope != scope:
                raise IdempotencyConflict(
                    "scope_mismatch", f"key 已被 {old_scope} 使用，本次是 {scope}"
                )
            if old_hash != h:
                raise IdempotencyConflict("payload_mismatch", "同 key 不同请求体")
            if status == "done":
                return Outcome(response=response or {}, replayed=True)
            if status == "failed":
                resumed = conn.execute(
                    "UPDATE ops.idempotency_key SET status = 'in_progress' "
                    "WHERE key = %s AND status = 'failed' RETURNING key",
                    (key,),
                ).fetchone()
                if not resumed:
                    raise IdempotencyConflict("in_progress", "另一个重试已经抢到")
            else:
                raise IdempotencyConflict("in_progress", "同 key 的请求正在执行")

    # ── 到这里，这个 key 归我 ───────────────────────────────────────────
    try:
        result = fn()
    except Exception:
        with pg_conn() as conn:
            conn.autocommit = True
            conn.execute(
                "UPDATE ops.idempotency_key SET status = 'failed', completed_at = now() WHERE key = %s",
                (key,),
            )
        raise

    with pg_conn() as conn:
        conn.autocommit = True
        conn.execute(
            "UPDATE ops.idempotency_key SET status = 'done', response = %s, completed_at = now() "
            "WHERE key = %s",
            (json.dumps(result, ensure_ascii=False), key),
        )
    return Outcome(response=result, replayed=False)


def stats(key: str) -> dict | None:
    """看一个 key 的现状（DoD 与排查共用，避免各自写一条 SQL 各查各的）。"""
    with pg_conn() as conn:
        row = conn.execute(
            "SELECT scope, status, request_hash, created_at, completed_at "
            "FROM ops.idempotency_key WHERE key = %s",
            (key,),
        ).fetchone()
    if not row:
        return None
    return dict(zip(("scope", "status", "request_hash", "created_at", "completed_at"), row))

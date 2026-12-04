"""只读工具（B9：P1 只注册一个）。

## 为什么是 `get_ticket`，不是「再来一个检索」

RAG 只能从**正文**里找东西：它能告诉你「文档里提到工单 INC0012345 应该 4 小时响应」，
但它回答不了「INC0012345 现在是什么状态」—— 状态不在正文里，在事实表里。

工具的形态和检索正好相反：**按主键精确命中，返回结构化字段**。
P1 只放这一个，因为它同时演示了三件后面要反复用的事：跨存储只读、失败可区分、敏感字段收敛。

## 为什么不返回 pii 原文

工具的暴露面比检索大：检索返回的是一段文档，工具返回的是一条记录，客户端很可能直接渲染。
`silver.ticket_current` 有 `pii` 列，P1 直接不返回它，只给一个 `pii_present` 布尔。

不是「以后再说」—— 等 M4 的 `gov.pii_policy` 落地才按角色放开。
在那之前，少返回一个字段不会有人抱怨，多返回一个字段可能已经在别人的日志里了。

## 为什么工具也要超时

它查 Trino。Trino 慢的时候，没有超时的工具调用会把 copilot 的整轮对话卡住 ——
而用户看到的只是「AI 不回话」。超时后返回结构化错误，至少前端能说「工单系统暂时不可用」。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timezone

from serve.citations import call_with_timeout

TICKET_TABLE = "iceberg.silver.ticket_current"

# 返回给客户端的字段。**白名单**，不是黑名单：新增列不会自动泄漏出去。
PUBLIC_COLUMNS = (
    "tenant_id",
    "ticket_id",
    "current_status",
    "current_priority",
    "current_assignee",
    "created_at",
    "closed_at",
    "last_event_at",
    "last_event_type",
    "event_count",
)


class ToolUnavailable(RuntimeError):
    """工具暂时不可用（跨存储超时 / 连接失败）。调用方转成结构化错误，不上抛成 500。"""


@dataclass
class ToolSpec:
    name: str
    description: str
    params: tuple[str, ...]
    read_only: bool = True


TOOLS: dict[str, ToolSpec] = {
    "get_ticket": ToolSpec(
        name="get_ticket",
        description="按 ticket_id 精确查询工单当前状态（只读）。不返回 PII 原文。",
        params=("ticket_id",),
    ),
}


def list_tools() -> list[dict]:
    """给 copilot 的「工具清单」。前端 / 未来的 function-calling 都从这份长出来。"""
    return [
        {"name": t.name, "description": t.description, "params": list(t.params), "read_only": t.read_only}
        for t in TOOLS.values()
    ]


def get_ticket(ticket_id: str, timeout: float = 5.0) -> dict:
    """查一张工单。找不到时返回 `found=false` 而**不抛** ——
    「没有这张工单」是一个正常答案，把它做成异常会让调用方被迫用 try 包住正常流程。"""

    if not ticket_id or not ticket_id.strip():
        # 空参数是客户端 bug，不是「查不到」。分开报，否则排查时会以为是数据问题。
        raise ValueError("ticket_id 不能为空")

    tid = ticket_id.strip()

    def query() -> dict:
        from trino.dbapi import connect

        conn = connect(
            host=os.environ.get("TRINO_HOST", "localhost"),
            port=int(os.environ.get("TRINO_PORT", "8080")),
            user="contexta",
            catalog="iceberg",
            schema="silver",
        )
        cur = conn.cursor()
        # 参数化（trino.dbapi 用 qmark）。ticket_id 来自 HTTP，永远按外部数据处理。
        cur.execute(
            "SELECT " + ", ".join(PUBLIC_COLUMNS) + ", pii "
            f"FROM {TICKET_TABLE} WHERE ticket_id = ? ORDER BY last_event_at DESC LIMIT 1",
            [tid],
        )
        row = cur.fetchone()
        if not row:
            return {"found": False, "ticket_id": tid}
        cols = list(PUBLIC_COLUMNS) + ["pii"]
        rec = dict(zip(cols, row))
        pii = rec.pop("pii", None)
        return {
            "found": True,
            "ticket_id": tid,
            "ticket": {k: _jsonable(v) for k, v in rec.items()},
            "pii_present": bool(pii),
        }

    try:
        return call_with_timeout(query, timeout)
    except TimeoutError as e:
        raise ToolUnavailable(f"tool_timeout:{e}") from e
    except ToolUnavailable:
        raise
    except ValueError:
        raise
    except Exception as e:  # noqa: BLE001 - 跨存储失败种类太多，统一成「不可用」
        raise ToolUnavailable(f"tool_failed:{type(e).__name__}:{e}") from e


def _jsonable(v):
    """datetime / Decimal → JSON 友好。Trino 返回的是 Python 对象，不能直接进 json.dumps。"""
    if isinstance(v, datetime):
        return v.astimezone(timezone.utc).isoformat()
    if hasattr(v, "as_tuple"):  # Decimal
        return float(v)
    return v

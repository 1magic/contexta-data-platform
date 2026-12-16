"""结构化日志（ADR 0015 阶段 A）。

统一输出一行 JSON，自动带上当前业务 trace_id；敏感字段脱敏。
业务的主流程不依赖它：写日志失败最多影响观测，不影响请求。
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from typing import Any

_SENSITIVE_HINTS = ("password", "secret", "token", "dsn", "api_key", "authorization", "cookie")
_OMIT_KEYS = ("q", "question", "answer", "text", "quote", "content", "sql")


def _sanitize(value: Any, key: str = "") -> Any:
    key_l = key.lower()
    if key_l and any(h in key_l for h in _SENSITIVE_HINTS):
        return "***"
    if key_l in _OMIT_KEYS:
        return "<redacted>"
    if isinstance(value, dict):
        return {k: _sanitize(v, str(k)) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_sanitize(v) for v in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def log_event(event: str, *, level: str = "INFO", **fields: Any) -> None:
    """写一行 JSON。绝不抛异常。"""
    try:
        payload: dict[str, Any] = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": level.upper(),
            "event": event,
        }
        try:
            from serve import tracing

            tid = tracing.current_trace()
            if tid:
                payload["trace_id"] = tid
            otel_tid = tracing.current_otel_trace_id()
            if otel_tid:
                payload["otel_trace_id"] = otel_tid
        except Exception:  # noqa: BLE001
            pass
        for key, value in fields.items():
            if value is not None and key not in ("ts", "level", "event"):
                payload[key] = _sanitize(value, key)
        print(json.dumps(payload, ensure_ascii=False, default=str), file=sys.stdout, flush=True)
        log_file = __import__("os").environ.get("CONTEXTA_LOG_FILE", "")
        if log_file:
            from pathlib import Path

            p = Path(log_file)
            p.parent.mkdir(parents=True, exist_ok=True)
            with p.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    except Exception:  # noqa: BLE001
        pass

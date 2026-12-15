"""用户级 profile 配置（ADR 0014）。

位置：`~/.config/contexta/profiles.json`（可用 `CONTEXTA_CONFIG_DIR` 覆盖）。
模型开发者把共享测试湖仓 / 测试业务库的连接写在这里，不进任何代码仓。

值支持 `env:VAR`：运行时从环境变量解析，避免把凭据明文落盘。
"""

from __future__ import annotations

import json
import os
from pathlib import Path

CONFIG_DIR = Path(os.environ.get("CONTEXTA_CONFIG_DIR", Path.home() / ".config" / "contexta"))
PROFILES_FILE = CONFIG_DIR / "profiles.json"

_SENSITIVE_HINTS = ("PASSWORD", "SECRET", "KEY", "TOKEN", "DSN", "CRED")


def load_data() -> dict:
    if not PROFILES_FILE.exists():
        return {"active": None, "profiles": {}}
    try:
        data = json.loads(PROFILES_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"active": None, "profiles": {}}
    if not isinstance(data, dict):
        return {"active": None, "profiles": {}}
    data.setdefault("active", None)
    data.setdefault("profiles", {})
    return data


def save_data(data: dict) -> None:
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)
    PROFILES_FILE.write_text(
        json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True),
        encoding="utf-8",
    )


def set_profile(name: str, pairs: list[str], use: bool = False) -> dict:
    env: dict[str, str] = {}
    for item in pairs:
        if "=" not in item:
            raise ValueError(f"需要 KEY=VALUE，收到 {item!r}")
        key, value = item.split("=", 1)
        key = key.strip()
        if not key:
            raise ValueError(f"空的环境变量名：{item!r}")
        env[key] = value
    data = load_data()
    data["profiles"][name] = {"env": env}
    if use:
        data["active"] = name
    save_data(data)
    return data


def use_profile(name: str) -> dict:
    data = load_data()
    if name not in data["profiles"]:
        raise KeyError(f"profile 不存在：{name}")
    data["active"] = name
    save_data(data)
    return data


def resolved_env(profile: dict | None) -> dict[str, str]:
    if not profile:
        return {}
    out: dict[str, str] = {}
    for key, value in (profile.get("env") or {}).items():
        if isinstance(value, str) and value.startswith("env:"):
            var = value[4:]
            if var in os.environ:
                out[key] = os.environ[var]
        elif value is not None:
            out[key] = str(value)
    return out


def apply_active_env(override: bool = False) -> dict[str, str]:
    data = load_data()
    name = data.get("active")
    profile = data["profiles"].get(name) if name else None
    env = resolved_env(profile)
    for key, value in env.items():
        if override or key not in os.environ:
            os.environ[key] = value
    return env


def mask(key: str, value: str) -> str:
    if any(h in key.upper() for h in _SENSITIVE_HINTS) and value:
        return "***"
    return value

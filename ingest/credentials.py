"""凭据解析：YAML 里只写 `credential_ref`（一个名字），真值从环境变量来。

为什么要有这一层
----------------
源定义（`sources/*.yaml`）进版本库，环境变量不进。把账号密码写进 YAML 的那一刻，
「同一份 YAML 在本地和线上含义不同」和「密钥进了 git 历史」两件事同时发生。
所以 YAML 只声明**引用名**，值由部署环境注入（data-platform 的 `.env` / secret store / CI secrets）。

命名规则
--------
    CONTEXTA_CRED_<REF>_<FIELD>     逐字段，例：..._DSN / ..._HOST / ..._USERNAME / ..._PASSWORD
    CONTEXTA_CRED_<REF>             整个 JSON，例：{"dsn": "postgresql://..."}（compose 一行塞进来）

`<REF>` 规范化：大写，非字母数字转下划线。`biz_pg` → `CONTEXTA_CRED_BIZ_PG_`。
"""

from __future__ import annotations

import json
import os
import re


class CredentialError(KeyError):
    """引用解析失败。和「源不可达」分开：这是配置问题，不是网络问题。"""


def slug(ref: str) -> str:
    return re.sub(r"[^0-9A-Za-z]+", "_", ref).strip("_").upper()


def env_prefix(ref: str) -> str:
    return f"CONTEXTA_CRED_{slug(ref)}_"


def resolve(ref: str | None) -> dict[str, str]:
    """把 `credential_ref` 解析成字段字典。没有引用返回空字典（不是错误）。"""
    if not ref:
        return {}

    # 形式一：整块 JSON。优先于逐字段，方便 compose 只透传一个变量。
    blob = os.environ.get(env_prefix(ref).rstrip("_"))
    if blob:
        try:
            data = json.loads(blob)
        except json.JSONDecodeError as e:
            raise CredentialError(f"CONTEXTA_CRED_{slug(ref)} 不是合法 JSON：{e}") from None
        if not isinstance(data, dict):
            raise CredentialError(
                f"CONTEXTA_CRED_{slug(ref)} 必须是 JSON 对象，现在是 {type(data).__name__}"
            )
        return {str(k).lower(): str(v) for k, v in data.items()}

    # 形式二：逐字段。空值视为没给，避免 `.env` 里留一行空 key 就把缺字段掩盖过去。
    prefix = env_prefix(ref)
    creds = {
        key[len(prefix):].lower(): value
        for key, value in os.environ.items()
        if key.startswith(prefix) and value
    }
    if not creds:
        raise CredentialError(
            f"源声明了 credential_ref={ref!r}，但环境里没有 CONTEXTA_CRED_{slug(ref)}_*。"
            f"至少给一个字段，例如 CONTEXTA_CRED_{slug(ref)}_DSN=... 或 CONTEXTA_CRED_{slug(ref)}=..."
        )
    return creds


def require(ref: str | None, *fields: str) -> dict[str, str]:
    """解析并校验必填字段。`ref` 为空时直接返回空字典（调用方自己决定要不要用）。"""
    creds = resolve(ref)
    if not ref:
        return creds
    missing = [f for f in fields if not creds.get(f)]
    if missing:
        raise CredentialError(
            f"credential_ref={ref!r} 缺字段 {missing}（前缀 CONTEXTA_CRED_{slug(ref)}_）"
        )
    return creds

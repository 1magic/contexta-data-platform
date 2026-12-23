"""源注册表：`sources/*.yaml` → SourceSpec。

为什么要有这一层（而不是把连接信息写进代码）：
    加第二个源的正确成本应该是「写一个 YAML + 跑一次」，不是「改代码 + 测试 + 发版」。

`connector` 是唯一允许「配置驱动」的连接部分：

    connector:
      type: s3 | postgres | mysql
      ...类型专属字段...
      credential_ref: <名字>      # 只有名字；真值从环境变量来（见 ingest/credentials.py）

刻意不放的东西：
    · 账号 / 密码 / token / DSN —— 那些是环境，不是源属性。YAML 里只写 `credential_ref`，
      值由 data-platform 的 `.env` / secret store 注入。写进 YAML 的那一刻，
      「同一份 YAML 两个环境含义不同」和「密钥进了 git 历史」会同时发生。
    · owner / pii 的缺省 —— owner 必须源侧逐个声明（没声明就是坏数据）。
      pii 可以在源级给策略（整个源都是同一敏感级别是常见的），但必须显式写在 defaults 里。

`serving` 为什么必填、且没有缺省值：
    「这个源的文档要不要出现在用户能检索到的答案里」是一个**业务决定**，
    不是配置细节。给它一个默认值（无论 true 还是 false）等于替人做了这个决定，
    而两种默认都会出事：默认 true → 测试源漏进生产索引，索引悄悄变成一半假数据；
    默认 false → 新接的真源静默不被检索，用户问什么都说「没找到」。
    所以缺这一项直接报错，让人在写 YAML 的那一刻就回答它。
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml


def _resolve_env(value: str) -> str:
    """把字符串里的 ${ENV} / ${ENV:-default} 替换成环境变量值。

    只支持两种形式：
        ${VAR}              → 环境变量值，缺则空串
        ${VAR:-default}     → 环境变量值，缺则 default
    """

    def repl(match: re.Match[str]) -> str:
        body = match.group(1)
        if ":-" in body:
            var, default = body.split(":-", 1)
            return os.environ.get(var, default)
        return os.environ.get(body, "")

    return re.sub(r"\$\{([^}]+)\}", repl, value)

SOURCES_DIR = Path(__file__).resolve().parents[1] / "sources"
# 业务库镜像源放在子目录：`list_sources()` 只 glob 顶层，daemon 不会把它们当契约源建 asset。
MIRROR_DIR = SOURCES_DIR / "mirror"

CONNECTOR_TYPES = frozenset({"s3", "postgres", "mysql", "cdc"})

# 这些键一旦出现在 YAML 里，就是凭据被写进了版本库。`credential_ref` 是名字，不在名单里。
_SECRET_KEYS = {
    "password", "passwd", "secret", "secret_key", "secret_access_key",
    "access_key", "access_key_id", "token", "api_key", "apikey", "authorization",
}
# 这两棵子树里是「列名 / SQL 文本」，不是连接参数；跳过以免把业务列名误判成凭据。
_SKIP_SUBTREES = {"fields", "query"}


class SourceSpecError(ValueError):
    """注册表写错了。这条错误要一眼看出是 YAML 的问题，不是代码的问题。"""


@dataclass(frozen=True)
class SourceSpec:
    source_id: str
    contract: str
    # **没有缺省值，也不许有。** 曾经写成 `serving: bool = True`，而 `load()` 里
    # 同时有一道「缺 serving 就报错」的校验 —— 两道门看起来都在，实际上只有一道：
    # 任何人绕开 `load()` 直接构造 SourceSpec（测试、迁移脚本、将来的 V2 加载器），
    # 都会拿到 True，而 True 恰好是「静默把测试源放进生产索引」那一侧。
    serving: bool
    connector: dict[str, object]
    # 只有 s3 有：造数/验收脚本直接拿它们拼 `s3://bucket/prefix/`。
    bucket: str = ""
    prefix: str = ""
    defaults: dict[str, str] = field(default_factory=dict)
    display_name: str = ""
    notes: str = ""
    # CDC producer 配置（例如 mysql_binlog）；不是平台消费端连接信息。
    producer: dict[str, object] = field(default_factory=dict)

    @property
    def contract_name(self) -> str:
        return self.contract.split("@", 1)[0]

    @property
    def contract_version(self) -> str:
        return self.contract.split("@", 1)[1]

    @property
    def root(self) -> str:
        """s3fs 用的路径：`bucket/prefix/`。非 S3 类源返回空串（它们没有桶）。"""
        if self.connector.get("type") not in ("s3", "cdc"):
            return ""
        prefix = self.prefix.strip("/")
        return f"{self.bucket}/{prefix}/" if prefix else f"{self.bucket}/"

    @property
    def location(self) -> str:
        """给人看的地址。**不解析凭据** —— 这里只显示引用名，不碰真值。"""
        ctype = self.connector.get("type")
        if ctype in ("s3", "cdc"):
            return f"s3://{self.root}"
        if ctype in ("postgres", "mysql"):
            return f"{ctype}://{self.connector.get('credential_ref') or '?'}"
        return str(ctype)


def _require(data: dict, path: str) -> str:
    node: object = data
    for part in path.split("."):
        if not isinstance(node, dict) or part not in node:
            raise SourceSpecError(f"注册表缺字段 {path}")
        node = node[part]
    return str(node)


def _check_no_secrets(node: object, path: str = "connector") -> None:
    if isinstance(node, dict):
        for key, value in node.items():
            name = str(key)
            if name.lower() in _SECRET_KEYS:
                raise SourceSpecError(
                    f"{path}.{name} 看起来是凭据；YAML 里只写 credential_ref，"
                    f"真值从环境变量注入（见 ingest/credentials.py）"
                )
            if name in _SKIP_SUBTREES:
                continue
            _check_no_secrets(value, f"{path}.{name}")
    elif isinstance(node, list):
        for i, value in enumerate(node):
            _check_no_secrets(value, f"{path}[{i}]")


def parse_spec(source_id: str, data: dict) -> SourceSpec:
    """纯函数：YAML 字典 → SourceSpec。抽出来是为了能单测，不用碰文件系统。"""
    if data.get("source_id") != source_id:
        raise SourceSpecError(
            f"source_id（{data.get('source_id')}）跟文件名（{source_id}）不一致 —— "
            f"两处必须同名，否则溯源时会找错源"
        )

    contract = _require(data, "contract")
    if "@" not in contract:
        raise SourceSpecError(f"contract 要写成 name@version，现在是 {contract!r}")

    if "serving" not in data:
        raise SourceSpecError(
            f"{source_id}.yaml 缺 serving —— 这个源的文档要不要进生产检索？"
            f"必须写 true 或 false：不给默认值，因为这个决定不该由默认值替你做"
        )
    if not isinstance(data["serving"], bool):
        raise SourceSpecError(
            f"{source_id}.yaml 的 serving 要写布尔值（true/false），现在是 {data['serving']!r} —— "
            f"写成 \"false\" / \"no\" 会被当成非空字符串，也就是真值"
        )

    connector = data.get("connector")
    if not isinstance(connector, dict):
        raise SourceSpecError(
            f"{source_id}.yaml 缺 connector 块（type: {' | '.join(sorted(CONNECTOR_TYPES))}）"
        )
    ctype = connector.get("type")
    if ctype not in CONNECTOR_TYPES:
        raise SourceSpecError(
            f"{source_id}.yaml 的 connector.type={ctype!r} 不支持；可选 {sorted(CONNECTOR_TYPES)}"
        )
    _check_no_secrets(connector)

    bucket = ""
    prefix = ""
    if ctype in ("s3", "cdc"):
        bucket = _resolve_env(_require(connector, "bucket"))
        prefix = _resolve_env(str(connector.get("prefix") or ""))
        if ctype == "cdc":
            fmt = str(connector.get("format") or "jsonl")
            if fmt != "jsonl":
                raise SourceSpecError(
                    f"{source_id}.yaml 的 cdc 连接器只支持 format=jsonl，现在是 {fmt!r}"
                )
            fields = connector.get("fields")
            if fields is not None and not isinstance(fields, dict):
                raise SourceSpecError(f"{source_id}.yaml 的 connector.fields 必须是对象")
    else:
        if not connector.get("credential_ref"):
            raise SourceSpecError(
                f"{source_id}.yaml 的 connector 是 {ctype}，必须给 credential_ref —— "
                f"YAML 不放账号密码，真值从环境变量来"
            )
        if not connector.get("query"):
            raise SourceSpecError(f"{source_id}.yaml 的 connector 缺 query")
        fields = connector.get("fields")
        if not isinstance(fields, dict) or not fields.get("id") or not fields.get("updated_at"):
            raise SourceSpecError(
                f"{source_id}.yaml 的 connector.fields 必须给 id / updated_at"
            )

    producer_raw = data.get("producer") or {}
    if not isinstance(producer_raw, dict):
        raise SourceSpecError(f"{source_id}.yaml 的 producer 必须是对象")
    if producer_raw:
        _check_no_secrets(producer_raw, "producer")

    return SourceSpec(
        source_id=source_id,
        contract=contract,
        serving=data["serving"],
        connector=connector,
        bucket=bucket,
        prefix=prefix,
        defaults={str(k): str(v) for k, v in (data.get("defaults") or {}).items()},
        display_name=str(data.get("display_name") or ""),
        notes=str(data.get("notes") or ""),
        producer=producer_raw,
    )


def load(source_id: str) -> SourceSpec:
    path = SOURCES_DIR / f"{source_id}.yaml"
    if not path.exists():
        known = ", ".join(list_sources()) or "(空)"
        raise SourceSpecError(f"没有这个源：{source_id}；已知源：{known}")
    return parse_spec(source_id, yaml.safe_load(path.read_text()) or {})


def list_mirror_sources() -> list[str]:
    """业务库镜像源。和 `list_sources()` 分开：镜像不参与契约门禁，也不进 daemon asset 图。"""
    if not MIRROR_DIR.exists():
        return []
    return sorted(p.stem for p in MIRROR_DIR.glob("*.yaml"))


def load_mirror(source_id: str) -> SourceSpec:
    path = MIRROR_DIR / f"{source_id}.yaml"
    if not path.exists():
        known = ", ".join(list_mirror_sources()) or "(空)"
        raise SourceSpecError(f"没有这个镜像源：{source_id}；已知：{known}")
    return parse_spec(source_id, yaml.safe_load(path.read_text()) or {})


def serving_sources() -> list[str]:
    """能进生产检索的源。索引层按这个白名单取数（见 serve/lexical_index.read_chunks）。"""
    return [sid for sid in list_sources() if load(sid).serving]


def test_sources() -> list[str]:
    """明确标了 serving: false 的源 —— 只有 DoD 会碰它们。"""
    return [sid for sid in list_sources() if not load(sid).serving]


def list_sources() -> list[str]:
    if not SOURCES_DIR.exists():
        return []
    return sorted(p.stem for p in SOURCES_DIR.glob("*.yaml"))


def main(argv: list[str]) -> int:
    cmd = argv[1] if len(argv) > 1 else "list"
    if cmd == "list":
        for sid in list_sources():
            spec = load(sid)
            mark = "生产" if spec.serving else "测试"
            print(f"{spec.source_id:16} {spec.contract:20} {spec.location:32} [{mark}]")
            print(f"{'':16} 缺省策略 {spec.defaults or '(无)'}")
        return 0
    if cmd == "show" and len(argv) > 2:
        spec = load(argv[2])
        print(f"source_id  {spec.source_id}")
        print(f"contract   {spec.contract}")
        print(f"connector  {spec.connector.get('type')}")
        print(f"location   {spec.location}")
        print(f"serving    {spec.serving}")
        print(f"defaults   {spec.defaults}")
        return 0
    print("用法：python -m ingest.registry [list|show <source_id>]")
    return 1


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv))

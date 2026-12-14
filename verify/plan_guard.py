#!/usr/bin/env python3
"""变更门禁：声明层静态一致性 + SQLMesh plan 结果校验。CI 与本地共用。

为什么需要它
------------
`sqlmesh plan` 对「计划里有变更」也返回 0，只有真出错才非 0。所以「命令跑通了」
不等于「这次变更可以合」。这里把两件事分开：

    --static   不连任何服务，只校验**声明层**是否自洽（CI 第一道，最快）
    --plan f   校验一份已生成的 plan 输出（本地/兜底用；CI 的 plan 已交给官方 bot）

静态校验的四条，都是「改一处忘另一处、且不报错」的地方：

  1. transforms/external_models.yaml 的列 ←→ lakehouse/{raw,parsed,mig,mirror}_tables.py
     同一份 schema 有多个副本，漂移不会当场报错，只会在 plan 阶段露出一份对不上的列清单。
  2. source → contract → raw_tables → contracts/data/*.schema.json
     源指向一个没建表的契约时，数据会落空，而表本身还在、行数还是 0。
  3. transforms/models/**/*.sql 的 MODEL name ←→ 文件路径推导出的名字。
  4. 模型 SQL 里 FROM / JOIN 的 iceberg.<schema>.<table> 必须解析到
     「项目内模型」或「external_models 声明」，否则是拼错的表名。

退出码沿用仓内 verify 的约定：
    0 通过 / 2 用法或环境错误 / 4 断言失败 / 5 plan 输出里有错误标记
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

import yaml

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_ASSERT = 4
EXIT_PLAN_ERROR = 5

PLATFORM = Path(__file__).resolve().parents[1]          # data-platform
CTX = PLATFORM.parent                                   # 工作区根
DATA_MODEL = Path(
    os.environ.get("CONTEXTA_DATA_MODEL") or (CTX / "data-model")
).resolve()
TRANSFORMS = DATA_MODEL / "transforms"

OWNED_SCHEMAS = {"raw", "bronze", "silver", "mig"}


# --------------------------------------------------------------------- 工具


def _load_yaml(path: Path):
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _norm_type(text: object) -> str:
    return re.sub(r"\s+", " ", str(text).strip().upper())


def _trino_type(field) -> str:
    """Iceberg 字段类型 → Trino 类型名，跟 external_models.yaml 的写法对齐。

    只覆盖本项目用到的四种；出现新类型时返回类名大写，宁可让差异露出来，
    也不静默当成匹配。
    """
    from pyiceberg import types as t

    ftype = field.field_type
    mapping = (
        (t.StringType, "VARCHAR"),
        # Timestamptz 放前面：PyIceberg 里它可能是 TimestampType 的子类。
        (t.TimestamptzType, "TIMESTAMP WITH TIME ZONE"),
        (t.TimestampType, "TIMESTAMP"),
        (t.DateType, "DATE"),
        (t.IntegerType, "INTEGER"),
        (t.LongType, "BIGINT"),
        (t.BooleanType, "BOOLEAN"),
    )
    for cls, name in mapping:
        if isinstance(ftype, cls):
            return name
    if isinstance(ftype, t.DecimalType):
        return f"DECIMAL({ftype.precision},{ftype.scale})"
    return type(ftype).__name__.upper()


def _strip_sql_comments(sql: str) -> str:
    """去掉 -- 行注释和 /* */ 块注释。

    模型文件里注释比 SQL 还多，不先剥掉会把注释里提到的表名当成真实引用，
    于是守卫报一堆假阳性 —— 假阳性多了这条检查就会被关掉，比没有更糟。
    """
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    sql = re.sub(r"--[^\n]*", " ", sql)
    return sql


def _walk_secrets(obj, prefix: str = "config"):
    if isinstance(obj, dict):
        for key, value in obj.items():
            path = f"{prefix}.{key}"
            if isinstance(key, str) and (key == "password" or key.endswith("_password")):
                yield path, value
            yield from _walk_secrets(value, path)
    elif isinstance(obj, list):
        for i, value in enumerate(obj):
            yield from _walk_secrets(value, f"{prefix}[{i}]")


def _check(label: str, before: int, errors: list[str]) -> None:
    if len(errors) == before:
        print(f"  ✓ {label}")


# --------------------------------------------------------------------- static


def run_static() -> int:
    print(f"[static] data-model = {DATA_MODEL}")
    if not TRANSFORMS.is_dir():
        print(f"  ✗ 找不到 {TRANSFORMS}（data-model 没 checkout？）", file=sys.stderr)
        return EXIT_USAGE

    try:
        if str(DATA_MODEL) not in sys.path:
            sys.path.insert(0, str(DATA_MODEL))
        from lakehouse.mig_tables import MIG_TABLES
        from lakehouse.mirror_tables import MIRROR_TABLES
        from lakehouse.parsed_tables import doc_text_schema
        from lakehouse.raw_tables import RAW_TABLES
    except Exception as exc:  # noqa: BLE001 - 缺依赖/路径错，统一按环境错误
        print(f"  ✗ 加载表定义失败：{type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_USAGE

    # MIRROR_TABLES 的 key 是 source_id（flex_order），这里按真实表名查。
    mirror_by_name = {t.name: t for t in MIRROR_TABLES.values()}

    def schema_for(bare: str):
        """<schema>.<table> → (Iceberg Schema, None) / (None, 错误) / (None, None)=跳过。"""
        parts = bare.split(".")
        if len(parts) != 2:
            return None, f"表名不是 <schema>.<table>：{bare}"
        schema, table = parts
        if schema == "raw":
            t = RAW_TABLES.get(table)
            if t:
                return t.schema, None
            m = mirror_by_name.get(table)
            return (m.schema, None) if m else (
                None, f"raw_tables.py / mirror_tables.py 里没有 {table}"
            )
        if schema == "bronze" and table == "doc_text":
            return doc_text_schema(), None
        if schema == "mig":
            t = MIG_TABLES.get(table)
            return (t.schema, None) if t else (None, f"mig_tables.py 里没有 {table}")
        return None, None  # 别的写入者管的表，不在这里比对

    errors: list[str] = []
    warnings: list[str] = []

    # ── 1. external_models.yaml ←→ lakehouse 表定义 ────────────────────────
    before = len(errors)
    externals = _load_yaml(TRANSFORMS / "external_models.yaml") or []
    compared = 0
    for ext in externals:
        ident = ext.get("name", "")
        bare = ident.removeprefix("iceberg.")
        schema, problem = schema_for(bare)
        if problem:
            errors.append(f"external_models: {problem}")
            continue
        if schema is None:
            warnings.append(f"external_models: {ident} 不归 lakehouse 表定义管，跳过列比对")
            continue

        declared = list((ext.get("columns") or {}).items())
        actual = [(f.name, _trino_type(f)) for f in schema.fields]
        if [n for n, _ in declared] != [n for n, _ in actual]:
            errors.append(
                f"列名漂移：{ident}\n"
                f"      external_models.yaml : {[n for n, _ in declared]}\n"
                f"      lakehouse 表定义      : {[n for n, _ in actual]}"
            )
            continue
        for (name, dtype), (_, atype) in zip(declared, actual):
            if _norm_type(dtype) != _norm_type(atype):
                errors.append(f"列类型不一致：{ident}.{name} 声明={dtype} 定义={atype}")
        compared += 1
    _check(f"external_models ↔ 表定义（{compared} 张一致）", before, errors)

    # ── 2. source → contract → raw_tables → contracts/*.schema.json ────────
    before = len(errors)
    raw_contracts = {t.contract for t in RAW_TABLES.values()}
    sources_dir = DATA_MODEL / "sources"
    for source in sorted(sources_dir.glob("*.yaml")):
        spec = _load_yaml(source) or {}
        contract = spec.get("contract")
        if not contract:
            errors.append(f"source {source.name}: 缺 contract 字段")
        elif contract not in raw_contracts:
            errors.append(
                f"source {source.name}: 契约 {contract} 不在 raw_tables 里"
                f"（已知 {sorted(raw_contracts)}）"
            )
    for contract in sorted(raw_contracts):
        name = contract.split("@", 1)[0]
        schema_path = DATA_MODEL / "contracts" / "data" / f"{name}.schema.json"
        if not schema_path.exists():
            errors.append(f"契约 {contract} 缺文件 {schema_path.relative_to(DATA_MODEL)}")
    _check("sources ↔ contracts ↔ raw_tables", before, errors)

    # ── 3. 模型文件路径 ←→ MODEL name ─────────────────────────────────────
    before = len(errors)
    models_dir = TRANSFORMS / "models"
    defined: set[str] = set()
    if not models_dir.is_dir():
        errors.append(f"找不到模型目录 {models_dir}")
    else:
        for sql in sorted(models_dir.rglob("*.sql")):
            expected = str(sql.relative_to(models_dir).with_suffix("")).replace(os.sep, ".")
            defined.add(expected)
            body = sql.read_text(encoding="utf-8")
            block = re.search(r"MODEL\s*\((.*?)\)\s*;", body, re.S)
            if not block:
                errors.append(f"{sql.relative_to(TRANSFORMS)}: 没有 MODEL(...) 块")
                continue
            name = re.search(r"(?m)^\s*name\s+([A-Za-z_][\w.]*)\s*,", block.group(1))
            if name and name.group(1) != expected:
                errors.append(
                    f"{sql.relative_to(TRANSFORMS)}: MODEL name={name.group(1)} "
                    f"与路径推导 {expected} 不一致"
                )
    _check(f"模型文件 ↔ MODEL name（{len(defined)} 个）", before, errors)

    # ── 4. 模型引用的表必须能解析 ─────────────────────────────────────────
    before = len(errors)
    external_refs = {e.get("name", "").removeprefix("iceberg.") for e in externals}
    known = defined | external_refs
    refs: set[str] = set()
    if models_dir.is_dir():
        for sql in sorted(models_dir.rglob("*.sql")):
            body = _strip_sql_comments(sql.read_text(encoding="utf-8"))
            for m in re.finditer(
                r"\b(?:FROM|JOIN)\s+(?:iceberg\.)?([A-Za-z_][\w]*)\.([A-Za-z_][\w]*)\b",
                body,
                re.I,
            ):
                schema, table = m.group(1).lower(), m.group(2).lower()
                if schema in OWNED_SCHEMAS:
                    refs.add(f"{schema}.{table}")
    for ref in sorted(refs):
        if ref not in known:
            errors.append(f"模型引用了未定义/未声明的表：{ref}")
    _check(f"模型引用可解析（{len(refs)} 处）", before, errors)

    # ── 5. 凭据卫生（只警告，不阻断）──────────────────────────────────────
    config_path = TRANSFORMS / "config.yaml"
    if config_path.exists():
        for path, value in _walk_secrets(_load_yaml(config_path) or {}):
            if isinstance(value, str) and value.strip() and "env_var" not in value:
                warnings.append(
                    f"config.yaml 有明文凭据 {path}={value!r}；"
                    f"建议改由 SQLMESH__* 环境变量注入"
                )

    # ── 汇总 ──────────────────────────────────────────────────────────────
    if warnings:
        print("  ! 警告（不阻断）：")
        for w in warnings:
            print(f"    - {w}")
    if errors:
        print(f"  ✗ 发现 {len(errors)} 个问题：", file=sys.stderr)
        for e in errors:
            print(f"    - {e}", file=sys.stderr)
        return EXIT_ASSERT
    print("  ✓ 静态守卫通过")
    return EXIT_OK


# ----------------------------------------------------------------------- plan


def run_plan(
    path: str,
    *,
    allow_breaking: bool,
    expect_empty: bool,
    allow_models: list[str],
) -> int:
    p = Path(path)
    if not p.is_file():
        print(f"找不到 plan 输出文件：{p}", file=sys.stderr)
        return EXIT_USAGE
    text = p.read_text(encoding="utf-8", errors="replace")
    print(f"[plan] {p}")

    # 明显错误：SQLMesh 出错时通常伴随 Traceback 或行首 Error。
    if "Traceback (most recent call last)" in text or re.search(
        r"(?m)^\s*(?:ERROR|Error)\b", text
    ):
        print("  ✗ plan 输出里出现错误标记（Traceback / Error）", file=sys.stderr)
        return EXIT_PLAN_ERROR

    errors: list[str] = []

    if re.search(r"\(Breaking\)", text, re.I) and not allow_breaking:
        errors.append(
            "plan 含 Breaking 变更（改 gateway/dialect/start 或删列都会触发）；"
            "确认无误后加 --allow-breaking"
        )

    if expect_empty and not re.search(r"No changes to plan", text, re.I):
        errors.append("期望空计划，但输出里没有 'No changes to plan'")

    if allow_models:
        modified = set(
            re.findall(r"(?m)^\s*Directly Modified:\s*([A-Za-z_][\w.]*)", text)
        )
        unexpected = sorted(modified - set(allow_models))
        if modified and unexpected:
            errors.append(f"直接修改了未在白名单里的模型：{unexpected}")
        elif not modified:
            print(
                "  ! 没从输出里解析到 'Directly Modified' 行，模型白名单未生效",
                file=sys.stderr,
            )

    if errors:
        for e in errors:
            print(f"  ✗ {e}", file=sys.stderr)
        return EXIT_ASSERT
    print("  ✓ plan 结果通过校验")
    return EXIT_OK


# ------------------------------------------------------------------------ CLI


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="SQLMesh 变更门禁：声明层静态一致性 / plan 结果校验"
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--static", action="store_true", help="校验声明层一致性（不连服务）")
    group.add_argument("--plan", metavar="FILE", help="校验一份 SQLMesh plan 输出文件")
    parser.add_argument(
        "--allow-breaking", action="store_true", help="允许 plan 里出现 Breaking 变更"
    )
    parser.add_argument(
        "--expect-empty", action="store_true", help="要求 plan 为 'No changes to plan'"
    )
    parser.add_argument(
        "--allow-model",
        action="append",
        default=[],
        metavar="NAME",
        help="允许被直接修改的模型名，可重复",
    )
    args = parser.parse_args(argv)

    if args.static:
        return run_static()
    return run_plan(
        args.plan,
        allow_breaking=args.allow_breaking,
        expect_empty=args.expect_empty,
        allow_models=args.allow_model,
    )


if __name__ == "__main__":
    sys.exit(main())

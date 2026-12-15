"""空壳物理表清理：`snapshots=0` **且** `files=0` 的 SQLMesh 物理表。

## 空壳是什么，不是什么

判据是 Iceberg 元数据的两张表：

    COUNT(*) FROM "<schema>"."<table>$snapshots" == 0
    COUNT(*) FROM "<schema>"."<table>$files"     == 0

只有**两个都是 0** 才是「从来没写过」。`COUNT(*) = 0` 不是判据：一张表可以
「有 snapshot、有文件、但 0 行」，那是写过空数据，另一回事；反过来，视图指向
一张 0 行表时 `COUNT(*)` 也为 0，而它可能是有 snapshot 的真实数据（只是恰好没行）。

## 为什么需要清理

SQLMesh 换 fingerprint 就会建新的物理表；如果某次 plan 只建了表、没写数据
（P0 兼容层那次事故就是这样），`sqlmesh__<schema>` 里会留下 0/0 的空壳。
视图可能被指到空壳上，生产读到 0 行，而所有退出码都是 0。

清理只删**没被任何当前视图引用**的空壳；当前视图指向的物理表永远在保护集里。
保护集通过 `serve.datafiles.resolve()` 现算 —— 视图定义里有物理表名，
而物理表名带 fingerprint，不能写死。

## 历史 ref 的 caveat（必须知道）

只保护**当前视图**。`release_*` / `pre_rollback_*` tag 指向的旧视图可能引用
一张今天已经没人引用的 0/0 表；删掉它之后，回到那个 tag 的视图会报「表不存在」。
0/0 表本身没有数据，删掉不会丢数据，但**会丢那个历史视图的可读性**。
所以 apply 需要显式 `--apply`，且输出里会重复这条 caveat。需要更严格时，
后续可以加 `--protect-refs` 去解析具名 tag 的视图（本期不做）。

## 用法

    python -m serve.tablegc            # 只读：列出候选与保护集
    python -m serve.tablegc --json     # 机器可读
    python -m serve.tablegc --apply    # 真删（Makefile: APPLY=1）

退出码（沿用仓内约定）：
    0  通过 / 没有候选
    2  用法错误
    3  连不上 Trino / 湖仓
    4  拒绝（视图解析不了、候选里有保护表、或 apply 时不再是空壳）
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
if str(DATA_MODEL) not in sys.path:
    sys.path.insert(0, str(DATA_MODEL))

from serve import datafiles  # noqa: E402

PHYSICAL_SCHEMA_LIKE = "sqlmesh__%"
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_UNREACHABLE = 3
EXIT_REFUSED = 4


class TableGcUnreachable(Exception):
    """Trino / 湖仓连不上 —— 不是数据问题。"""


class TableGcRefused(Exception):
    """按规矩这次不该删。"""

    def __init__(self, reason: str, detail: str):
        super().__init__(detail)
        self.reason = reason
        self.detail = detail


def is_shell(snapshots: int, files: int) -> bool:
    """空壳的纯函数判据。verify 的判别力自检也用它。"""
    return snapshots == 0 and files == 0


def _ident(name: str) -> str:
    if not _IDENT.match(name):
        raise TableGcRefused("bad_ident", f"不是合法标识符：{name!r}")
    return name


def _count(cur, schema: str, table: str, part: str) -> int:
    schema, table = _ident(schema), _ident(table)
    cur.execute(f'SELECT COUNT(*) FROM iceberg."{schema}"."{table}${part}"')
    return int(cur.fetchone()[0])


def _physical_tables(cur) -> list[tuple[str, str]]:
    cur.execute(
        "SELECT table_schema, table_name FROM iceberg.information_schema.tables "
        "WHERE table_schema LIKE ? AND table_type = 'BASE TABLE' "
        "ORDER BY table_schema, table_name",
        (PHYSICAL_SCHEMA_LIKE,),
    )
    return [(r[0], r[1]) for r in cur.fetchall()]


def _views(cur) -> list[tuple[str, str]]:
    # 逻辑视图在 bronze/silver/mig/p0，以及 plan-dev 产生的 <schema>__dev。
    # 物理 schema（sqlmesh__*）里没有 view；information_schema 也不在范围里。
    cur.execute(
        "SELECT table_schema, table_name FROM iceberg.information_schema.views "
        "WHERE table_schema IN ('bronze', 'silver', 'mig', 'p0') "
        "   OR table_schema LIKE '%__dev' "
        "ORDER BY table_schema, table_name"
    )
    return [(r[0], r[1]) for r in cur.fetchall()]


def _protected_map(cur, views: list[tuple[str, str]]) -> dict[tuple[str, str], list[str]]:
    """物理表 → 引用它的逻辑视图。解析失败要拒绝，不能当没引用。"""
    out: dict[tuple[str, str], list[str]] = {}
    for schema, table in views:
        try:
            physical = datafiles.resolve(cur, schema, table)
        except Exception as e:  # noqa: BLE001
            raise TableGcRefused(
                "unresolved_view",
                f"{schema}.{table} 解析不了物理表：{type(e).__name__}: {e}",
            ) from e
        for ps, pt in physical:
            out.setdefault((ps, pt), []).append(f"{schema}.{table}")
    return out


def _survey(cur) -> tuple[list[tuple[str, str]], set[tuple[str, str]], dict]:
    """枚举物理表并数 $snapshots / $files。返回 (全部物理表, 空壳集合, 计数)。"""
    physical = _physical_tables(cur)
    shells: set[tuple[str, str]] = set()
    counts: dict[tuple[str, str], tuple[int, int]] = {}
    for schema, table in physical:
        snaps = _count(cur, schema, table, "snapshots")
        files = _count(cur, schema, table, "files")
        counts[(schema, table)] = (snaps, files)
        if is_shell(snaps, files):
            shells.add((schema, table))
    return physical, shells, counts


def plan(conn=None) -> dict:
    """只读：列出空壳候选、保护集、以及「视图指向空壳」的违规。"""
    try:
        conn = conn or datafiles.trino_conn(request_timeout=5, max_attempts=1)
        cur = conn.cursor()
        physical, shells, counts = _survey(cur)
        views = _views(cur)
        protected_map = _protected_map(cur, views)
    except TableGcRefused:
        raise
    except Exception as e:  # noqa: BLE001
        raise TableGcUnreachable(f"连不上 Trino / 湖仓：{type(e).__name__}: {e}") from e

    protected = [
        {
            "schema": s,
            "table": t,
            "views": sorted(protected_map[(s, t)]),
        }
        for (s, t) in sorted(shells & set(protected_map))
    ]
    candidates = [
        {"schema": s, "table": t, "snapshots": counts[(s, t)][0], "files": counts[(s, t)][1]}
        for (s, t) in sorted(shells - set(protected_map))
    ]
    # 视图指向空壳：这是事故本身，不是清理候选。
    view_shells = [
        {"view": view, "schema": s, "table": t}
        for (s, t), refs in sorted(protected_map.items())
        if (s, t) in shells
        for view in sorted(refs)
    ]

    return {
        "physical_tables": len(physical),
        "logical_views": len(views),
        "empty_shells": len(shells),
        "protected": protected,
        "candidates": candidates,
        "view_shells": view_shells,
    }


def apply(conn=None) -> dict:
    """真删候选。先整体复核，任何一条不满足就拒绝，不做部分删除。"""
    p = plan()
    if not p["candidates"]:
        return {**p, "deleted": [], "n_deleted": 0}

    # 复核：候选仍在、仍是 0/0、仍不在保护集。用新的连接/游标，避免读到 plan 的旧快照。
    try:
        cur = (conn or datafiles.trino_conn(request_timeout=5, max_attempts=1)).cursor()
        _, shells, counts = _survey(cur)
        protected_now = set(_protected_map(cur, _views(cur)))
    except TableGcRefused:
        raise
    except Exception as e:  # noqa: BLE001
        raise TableGcUnreachable(f"复核时连不上 Trino / 湖仓：{type(e).__name__}: {e}") from e

    for c in p["candidates"]:
        key = (c["schema"], c["table"])
        if key not in shells:
            raise TableGcRefused("not_shell", f"{key[0]}.{key[1]} 在 plan 之后不再是 0/0，拒绝整批删除")
        if key in protected_now:
            raise TableGcRefused(
                "protected", f"{key[0]}.{key[1]} 在 plan 之后被视图引用，拒绝整批删除"
            )
        if not is_shell(*counts[key]):
            raise TableGcRefused("not_shell", f"{key[0]}.{key[1]} 复核不是 0/0")

    from lakehouse.catalog import catalog, current_commit

    before = current_commit()
    deleted: list[str] = []
    for c in p["candidates"]:
        ident = (c["schema"], c["table"])
        catalog().drop_table(ident)
        deleted.append(f"{c['schema']}.{c['table']}")
    after = current_commit()

    return {
        **p,
        "deleted": deleted,
        "n_deleted": len(deleted),
        "commit_before": before,
        "commit_after": after,
    }


def _print_plan(out: dict) -> None:
    print(
        f"物理表 {out['physical_tables']} 张，逻辑视图 {out['logical_views']} 个，"
        f"空壳 {out['empty_shells']} 张"
    )
    if out["view_shells"]:
        print(f"\n⚠️ 视图指向空壳：{len(out['view_shells'])} 处（这是事故，不是清理候选）")
        for x in out["view_shells"]:
            print(f"  ✗ {x['view']} -> {x['schema']}.{x['table']}")
    if out["protected"]:
        print(f"\n保护集（被当前视图引用）：{len(out['protected'])} 张")
        for x in out["protected"]:
            print(f"  🔒 {x['schema']}.{x['table']}  <- {', '.join(x['views'])}")
    if out["candidates"]:
        print(f"\n可删空壳：{len(out['candidates'])} 张")
        for x in out["candidates"]:
            print(f"  ✂ {x['schema']}.{x['table']}")
        print("\n默认只读；确认后 `APPLY=1 make tablegc`（或本脚本 --apply）才删。")
        print("注意：只保护当前视图；历史 release_*/pre_rollback_* tag 的旧视图可能指向被删表。")
    else:
        print("\n没有可删的空壳。")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="空壳物理表清理：默认只读，--apply 才删")
    ap.add_argument("--apply", action="store_true", help="真删未被当前视图引用的 0/0 表")
    ap.add_argument("--json", action="store_true", help="输出 JSON")
    args = ap.parse_args(argv)

    try:
        out = apply() if args.apply else plan()
    except TableGcUnreachable as e:
        print(f"[连不上] {e}")
        return EXIT_UNREACHABLE
    except TableGcRefused as e:
        print(f"[不动] {e.reason}：{e.detail}")
        return EXIT_REFUSED

    if args.json:
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return EXIT_OK

    if args.apply:
        print(
            f"删除 {out['n_deleted']} 张空壳；commit {out.get('commit_before')} -> "
            f"{out.get('commit_after')}"
        )
        for name in out["deleted"]:
            print(f"  ✂ {name}")
        print("caveat：历史 release_*/pre_rollback_* tag 的旧视图可能指向被删表。")
    else:
        _print_plan(out)
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())

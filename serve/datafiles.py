"""数据文件校验：assign 之后，「manifest 说的那批 parquet 还在桶里」得有人问。

## 它替掉的是哪一句

`rollback._probe_data()` 原来的判据是 `SELECT count(*) FROM iceberg.silver.<表>`。
2026-12-08 量了一次，那条判据**根本没碰过对象存储**：

    EXPLAIN ANALYZE SELECT count(*)          FROM iceberg.silver.doc_chunk
        TableScan[...]   Layout: []          Input: 795 rows (0B)
    EXPLAIN ANALYZE SELECT count(chunk_id)   FROM iceberg.silver.doc_chunk
        TableScan[...]                       Input: 795 rows (19.41kB)
                                             Physical input: 44.92kB

第一行的 `Layout: []` 意思是**一列都不读**，`Input: 795 rows (0B)` 是从 manifest 里
记的 `record_count` 来的 —— Trino 连 parquet 文件都不打开。所以那批文件全没了，
`count(*)` 照样返回 795。

待办 33 尾巴上那句「不校验 MinIO 里的文件是否被 GC，被 GC 掉的话查的时候才炸」，
说的就是这件事。**它不是一条「以后再说」的备注，是一个判据比它想表达的意思弱一格。**

## 两道闸，缺一不可

    ① 真读一列   SELECT count(<id 列>)   → 物理输入必须 > 0
    ② 逐个 HEAD  manifest 里的每个文件    → 存在 + 大小与 file_size_in_bytes 一致

① 证明「按这个引用读得动」，② 证明「manifest 和桶对得上」。

为什么 ① 不能省：它才是「视图指向哪张物理表、缓存是不是陈的、引用是不是真移动了」
这些问题的判据，② 完全看不见这些。

为什么 ② 不能省（① 都全扫过了，还查一遍文件做什么）：三条，都不是「多一层保险」——

  · **可处置性**。① 失败只会说「读不出来」；② 会说是哪个对象、差多少字节。
    一次回滚失败之后要有人动手，这两种信息的价值差一个数量级。
  · **读到的范围和声明的范围不是一回事**。① 今天全扫，是因为这两张表没有分区、
    查询也没有谓词；一旦加了谓词下推，一次成功的查询不再证明全集可用。
  · **GC 之后第一个要问的就是它**。「这次清理有没有删错」这个问题，表级读取只能
    回答「已经坏了」，文件级校验才能回答「哪几个不该删」。

## 为什么必须比大小，不能只判「在不在」

manifest 里的 `file_size_in_bytes` 是写入那一刻记的权威值。被截断、半写入、被别的
进程覆盖过的对象**依然存在**，只在读的时候炸。只判 `exists()` 等于把「在」当成「完整」，
而这正是本仓库反复出现的那类错：判据比它想表达的意思弱一格。

## 为什么先把视图解析成物理表

`silver.doc_chunk` / `silver.evidence_anchor` 都是**视图**（SQLMesh 的虚拟层），
而 `$files` 元数据表只能挂在**物理表**上（视图上报 `Table ... does not exist`）。
视图定义里那句 `FROM iceberg.sqlmesh__silver.silver__doc_chunk__2702960575`
就是唯一的桥 —— 物理表名带 SQLMesh 的版本号，**换个 commit 就换名字**，
所以不能写死，必须每次现解析。解析不出来就抛，不猜。

## 三种失败必须分开（这个模块最容易写错的地方）

    ok          文件都在、大小都对
    missing     manifest 指着、桶里没有         → 数据坏了，回滚必须拒
    mismatch    在，但大小不对                   → 数据坏了，回滚必须拒
    unreachable 探针自己连不上 / 没凭据          → **不是数据坏了**
    unresolved  视图解析不出来 / `$files` 查不动  → **不是数据坏了**

后两种不拦回滚。理由是它们出现的前提：① 那道闸已经全表扫过一遍，而那次扫描
就是从**这个桶**里读的字节。既然 Trino 刚读出来，桶就是通的 —— 这时 HEAD 失败
只可能是**探针进程自己的 endpoint / 凭据不对**（宿主机与容器两套网络位置，坑 3 的
同一个来源），`$files` 失败只可能是视图定义的写法变了。为一个配置 / 解析问题去
回退一次成功的回滚，是拿体检仪的电池去修身体。

但「不拦」不等于「不管」：`verify/m25` ⑫ 有一条结构断言
「校验环境里 verdict 不许是 unreachable」。配置没生效和配置生效走同一条代码路径时，
只有结构断言抓得住 —— 坑 87 / 89 的同一课。

## 退出码（`python -m serve.datafiles`）

    0  文件级校验通过
    1  数据坏了（missing / mismatch / unreadable / empty）
    2  探针没电（unreachable / unresolved）—— 换一台机器、换一份凭据再跑，别去改数据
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

# 逻辑表 → 用来「真读一次」的列。必须是 NOT NULL 的 id 列：`count(可空列)` 会把
# NULL 数掉，一张全是 NULL 的列会让探针误报「没行」。这两列都是契约里的必填项。
LOGICAL = (
    ("doc_chunk", "chunk_id"),
    ("evidence_anchor", "anchor_id"),
)
SCHEMA = "silver"

# 视图套视图的最多跳数。留 4 跳是因为「bronze 视图 → silver 视图 → 物理表」这种
# 链在 SQLMesh 里是合法形态；不设上限的话，环状定义会变成死循环。
MAX_HOPS = 4

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# 视图定义里指向物理表的唯一线索。只认 `FROM/JOIN iceberg.<schema>.<table>` ——
# 带引号、带别名的写法这里不支持，解析不出来会抛，而不是静默返回空清单。
_PHYS_REF = re.compile(
    r"\b(?:FROM|JOIN)\s+iceberg\.([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)",
    re.IGNORECASE,
)

OK = "ok"
MISSING = "missing"
MISMATCH = "mismatch"
UNREACHABLE = "unreachable"
UNREADABLE = "unreadable"      # Trino 连不上 / 查询报错
EMPTY = "empty"                # 读得到表，但一行都没有 —— 退过头了
NO_FILES = "no_files"          # manifest 里一个文件都没有（空表 / 空快照）
UNRESOLVED = "unresolved"      # 视图解析不出来 / $files 查不动 —— 探针这一侧的事

# 拦回滚的结论。**`unreachable` / `unresolved` 不在里面**，理由见模块头部：
# 它们出现的前提是第一关已经真读过了，而那一次读就是从同一个桶里拿的字节。
BLOCKING = (UNREADABLE, EMPTY, NO_FILES, MISSING, MISMATCH)


def _ident(name: str) -> str:
    if not _IDENT.match(name):
        raise ValueError(f"不是合法的标识符：{name!r}")
    return name


def trino_conn(request_timeout: float = 30.0, max_attempts: int = 3):
    from trino.dbapi import connect

    return connect(
        host=os.environ.get("TRINO_HOST", "localhost"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="contexta",
        catalog="iceberg",
        schema=SCHEMA,
        request_timeout=request_timeout,
        max_attempts=max_attempts,
    )


def _kind(cur, schema: str, table: str) -> str:
    cur.execute(
        "SELECT table_type FROM iceberg.information_schema.tables "
        "WHERE table_schema = ? AND table_name = ?",
        (schema, table),
    )
    row = cur.fetchone()
    return row[0] if row else ""


def _view_definition(cur, schema: str, table: str) -> str:
    cur.execute(
        "SELECT view_definition FROM iceberg.information_schema.views "
        "WHERE table_schema = ? AND table_name = ?",
        (schema, table),
    )
    row = cur.fetchone()
    return row[0] if row else ""


def resolve(cur, schema: str, table: str) -> list[tuple[str, str]]:
    """逻辑名 → 物理表清单。视图可能套视图、也可能 join 多张表，全都展开。

    **解析失败要抛，不能返回空。** 返回空的话上层会得到「0 个文件」，
    而那和「表是空的」长得一模一样 —— 一个解析问题会被当成一个数据问题。
    """
    out: list[tuple[str, str]] = []
    queue: list[tuple[str, str]] = [(_ident(schema), _ident(table))]
    seen: set[tuple[str, str]] = set()
    while queue:
        s, t = queue.pop(0)
        if (s, t) in seen:
            raise ValueError(f"视图解析成环：{s}.{t}")
        seen.add((s, t))
        if len(seen) > MAX_HOPS:
            raise ValueError(f"视图解析超过 {MAX_HOPS} 跳：{schema}.{table}")
        kind = _kind(cur, s, t)
        if kind == "BASE TABLE":
            out.append((s, t))
            continue
        if kind != "VIEW":
            raise ValueError(f"{s}.{t} 既不是表也不是视图（table_type={kind!r}）")
        refs = _PHYS_REF.findall(_view_definition(cur, s, t))
        if not refs:
            raise ValueError(
                f"{s}.{t} 的视图定义里找不到 `FROM iceberg.<schema>.<table>`，"
                f"物理表定位不了：{_view_definition(cur, s, t)[:120]!r}"
            )
        queue.extend(refs)
    return out


def manifest_files(cur, schema: str, table: str) -> list[dict]:
    """当前快照声明的全部文件。**delete 文件也要算** —— 读数据时要读它们。

    `content`：0 = data，1 = position delete，2 = equality delete。
    只查 `content = 0` 的话，一次 merge-on-read 之后的 position delete 文件被删掉
    不会被发现，而那正是「查询结果静默少了行」的经典来源。
    """
    sql = (
        'SELECT file_path, file_size_in_bytes, content, record_count '
        f'FROM iceberg."{_ident(schema)}"."{_ident(table)}$files"'
    )
    cur.execute(sql)
    return [
        {"path": r[0], "bytes": r[1], "content": r[2], "records": r[3]}
        for r in cur.fetchall()
    ]


def io_properties(props: dict | None = None) -> dict:
    """S3 访问参数。走 `lakehouse.catalog` 的同一份配置 —— 不自己拼。

    这里刻意不复用 catalog 对象：catalog 是「读 Iceberg 元数据」的入口，
    而这里只需要「对一个 s3:// 路径发 HEAD」。共用配置、不共用实例。
    """
    if props:
        return props
    from lakehouse.catalog import config

    return config().io_properties()


def endpoint_of(props: dict | None = None) -> str:
    return io_properties(props).get("s3.endpoint", "?")


def head(objects: list[dict], props: dict | None = None) -> tuple[list[dict], str | None]:
    """逐个对象 HEAD。返回 (逐条结果, 首个不可达错误)。

    不可达**立刻停**，不继续试剩下的：连不上一次就会连不上 N 次，
    而 N 次超时叠起来会把一次回滚卡到超时上限，看起来像「回滚挂了」。
    """
    from pyiceberg.io import load_file_io

    io = load_file_io(io_properties(props))
    out: list[dict] = []
    err: str | None = None
    for item in objects:
        try:
            f = io.new_input(item["path"])
            if not f.exists():
                out.append({**item, "state": MISSING})
                continue
            actual = len(f)
            out.append({
                **item,
                "actual": actual,
                "state": OK if actual == item["bytes"] else MISMATCH,
            })
        except Exception as e:  # noqa: BLE001 —— 凭据 / 端点 / 网络，统一成「没电」
            err = f"{type(e).__name__}: {str(e)[:140]}"
            break
    return out, err


def check(
    tables=LOGICAL,
    schema: str = SCHEMA,
    conn=None,
    props: dict | None = None,
) -> dict:
    """回答「数据侧此刻能不能用」，答案里带上是哪一关没过。

    返回的 `ok` 是**拦不拦**，`verdict` 是**到底什么情况**。两者不是一回事：
    `unreachable` 时 `ok=True`（不拦）而 `verdict != ok`（有话要说）。
    把它们合成一个布尔，就是坑 76「报告还写着 complete」的另一种写法。
    """
    own = conn is None
    schema = _ident(schema)
    if own:
        try:
            conn = trino_conn()
        except Exception as e:  # noqa: BLE001
            return _result(UNREADABLE, detail=f"连不上 Trino：{type(e).__name__}: {str(e)[:140]}")

    out = _result(OK)
    out["endpoint"] = endpoint_of(props)
    rows: dict[str, int] = {}
    objects: list[dict] = []
    cur = conn.cursor()

    # 第一关：真读一列。这一关失败是**数据侧**的事 —— 表和视图都读不出来。
    try:
        for logical, col in tables:
            _ident(logical), _ident(col)
            cur.execute(f"SELECT count({col}) FROM iceberg.{schema}.{logical}")
            rows[logical] = cur.fetchone()[0]
    except Exception as e:  # noqa: BLE001 —— 跨存储读的失败种类太多，统一成「读不了」
        return _result(UNREADABLE, detail=f"数据侧读不出来：{type(e).__name__}: {str(e)[:160]}")

    out["rows"] = rows
    empty = [t for t, n in rows.items() if not n]
    if empty:
        return _result(EMPTY, out, detail=f"读得到表但没行：{'/'.join(empty)} —— 退过头了")

    # 第二关的准备工作：解析物理表、取文件清单。**这一段的失败不算数据坏** ——
    # 第一关刚从这个桶里读出过字节，说明表和文件都在；这里挂掉只可能是
    # 「视图定义换了写法」或「$files 元数据表查不动」，那是探针自己的事。
    try:
        for logical in rows:
            phys = resolve(cur, schema, logical)
            entry = {"physical": [f"{s}.{t}" for s, t in phys], "files": 0, "bytes": 0}
            for s, t in phys:
                for f in manifest_files(cur, s, t):
                    objects.append(f)
                    entry["files"] += 1
                    entry["bytes"] += f["bytes"] or 0
            out["tables"][logical] = entry
    except Exception as e:  # noqa: BLE001
        return _result(
            UNRESOLVED, out,
            detail=f"物理表 / 文件清单定位不了：{type(e).__name__}: {str(e)[:160]} —— "
                   f"数据已经读过一次，问题在探针这一侧（视图定义换写法了？）",
        )

    if not objects:
        return _result(NO_FILES, out,
                       detail=f"{len(rows)} 张表都有行，但 manifest 里一个文件都没有 —— "
                              f"这不该出现，先查元数据")

    out["files"] = len(objects)
    out["bytes"] = sum(o["bytes"] or 0 for o in objects)
    checked, err = head(objects, props)

    missing = [c for c in checked if c["state"] == MISSING]
    mismatch = [c for c in checked if c["state"] == MISMATCH]
    out["missing"] = [{"path": c["path"], "bytes": c["bytes"]} for c in missing]
    out["mismatch"] = [
        {"path": c["path"], "expected": c["bytes"], "actual": c["actual"]}
        for c in mismatch
    ]
    out["checked"] = len(checked)

    if missing:
        return _result(
            MISSING, out,
            detail=f"{len(objects)} 个文件里少了 {len(missing)} 个（首个 "
                   f"{missing[0]['path']}）—— manifest 还指着它，桶里没有了",
        )
    if mismatch:
        m = mismatch[0]
        return _result(
            MISMATCH, out,
            detail=f"{len(mismatch)} 个文件大小对不上（首个 {m['path']}：manifest 记 "
                   f"{m['bytes']} B，桶里 {m['actual']} B）—— 对象在，但内容不完整",
        )
    if err:
        # 注意这一支**不判 ok=False**：① 那道闸刚从这个桶里读出了字节。
        # 它只说明探针这一侧没电，把 endpoint 写进 detail，让下一个人一眼看到
        # 「查的是 localhost:9000，而容器里该是 minio:9000」这类错。
        return _result(
            UNREACHABLE, out,
            detail=f"文件级校验没做成（endpoint={out['endpoint']}）：{err} —— "
                   f"数据本身已经读过一次，问题在探针这一侧",
        )

    per = "；".join(
        f"{t} {rows[t]} 行 / {e['files']} 个文件 / {e['bytes']} B"
        for t, e in out["tables"].items()
    )
    return _result(OK, out,
                   detail=f"{per} —— 逐个 HEAD 都对（endpoint={out['endpoint']}）")


def _result(verdict: str, base: dict | None = None, *, detail: str = "") -> dict:
    out = {
        "verdict": verdict,
        "ok": verdict not in BLOCKING,
        "tables": {},
        "rows": {},
        "files": 0,
        "bytes": 0,
        "checked": 0,
        "missing": [],
        "mismatch": [],
        "endpoint": "",
        "detail": detail,
    }
    if base:
        # `verdict` / `ok` 由本次调用说了算，base 只贡献「已经查到的现场」。
        # 连 verdict 一起 update 的话，每个分支都会返回 "ok" —— 而那种 bug 的
        # 症状是「所有失败都长得一样」，比崩溃难查得多。
        out.update({k: v for k, v in base.items() if k not in ("verdict", "ok", "detail")})
    out["detail"] = detail
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        prog="serve.datafiles",
        description="校验 silver 的数据文件：manifest 声明的每个 parquet 都在桶里、大小都对",
    )
    ap.add_argument("--json", action="store_true", help="输出完整结构（给机器读）")
    ap.add_argument("--endpoint", default="", help="临时覆盖 S3 endpoint（排查用）")
    args = ap.parse_args(argv)

    props = {"s3.endpoint": args.endpoint} if args.endpoint else None
    if props:
        from lakehouse.catalog import config

        props = {**config().io_properties(), **props}

    r = check(props=props)
    if args.json:
        print(json.dumps(r, ensure_ascii=False, indent=2))
    else:
        print(r["detail"])
        for bad in r["missing"]:
            print(f"  缺失  {bad['path']}（manifest 记 {bad['bytes']} B）")
        for bad in r["mismatch"]:
            print(f"  大小不符  {bad['path']}（manifest {bad['expected']} B / 实际 {bad['actual']} B）")

    if r["verdict"] in (UNREACHABLE, UNRESOLVED):
        return 2
    return 0 if r["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

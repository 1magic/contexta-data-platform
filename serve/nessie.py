"""数据侧引用：服务需要的**判据**，底下全部委托 `lakehouse.catalog`。

## 一句话版

回滚的第三件（数据）现在有门可走了。但门**不是这里造的** ——
`lakehouse/catalog.py` 早就有 `current_commit / commit_log / create_tag / assign_branch`，
`lakehouse/refs.py` 早就有 `pre_rollback_*` 保护 tag。
这个文件只做一件事：把它们的口径翻成服务侧要问的问题
（「这个 commit 在不在历史里」「离 main 多远」「退过去读得出来吗」）。

## 为什么先写了一遍又删掉

第一版这里是从零写的 HTTP 客户端。写完去翻 `make help`，
发现 `make rollback HASH=…` 已经指向 `lakehouse.refs rollback` —— **能力早就在**。
两套实现的风险不是重复，是**分叉**：`catalog.assign_ref` 用 query 参数传 hash，
第一版用 body 传，两边都能跑，于是「本地能回滚、CI 不能回滚」这种问题
要等到真的出事那天才会显形。

顺带纠正第一版里的一个误判：我当时写「v2 的 log 端点是 404，所以只能用 v1」。
实际是**端点名不同** —— `/v2/trees/{ref}/history` 有，`/v2/trees/{ref}/log` 没有。
按「v2 没有历史」去推理，得到的结论会是「历史必须走 v1，版本混用不可避免」，
而真相是「我把 history 记成了 log」。**报错信息说的是「没找到」，不说「你找错了地方」。**

## 数据侧为什么退得动（实验结论，和直觉相反）

  · Iceberg 层**退不了**：`sqlmesh__silver.silver__doc_chunk__…` 的 `$snapshots`
    只有 1 条 —— SQLMesh 用 CREATE OR REPLACE，每次重建都是新快照表，历史被截断。
  · `silver.doc_chunk` 是**视图**，Trino 的 `FOR TIMESTAMP AS OF` 直接
    `NOT_SUPPORTED: Views do not support versioning`。
  · 但 Nessie commit 有两百多条。把 main assign 到旧 commit 之后，同一句
    `SELECT count(*) FROM iceberg.silver.doc_chunk` 从 346 变 339 ——
    视图定义一字未改，变的是「这张表 → 哪个 metadata 文件」的映射。

所以：**表的历史在 Nessie 的 commit 里，不在 Iceberg 的 snapshot 里。**
回滚数据 = 移动一个引用，不重写任何东西。这和 ADR 0009「退役而非删除」
是同一个思路，也是这个项目里少见的**完全可逆的写操作**。
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
if str(DATA_MODEL) not in sys.path:
    sys.path.insert(0, str(DATA_MODEL))

from lakehouse import catalog as _cat  # noqa: E402

# 把 catalog 的异常原样转出去，让调用方只需要认一个名字。
NessieError = _cat.NessieError

DEFAULT_REF = _cat.DEFAULT_REF


def head(ref: str = DEFAULT_REF) -> str:
    """数据侧当前版本 = main 的 commit hash（索引批次用它配对）。"""
    return _cat.current_commit(ref)


def log(limit: int = 50, ref: str = DEFAULT_REF) -> list[dict]:
    """main 的历史，新的在前。

    ── 为什么要在 Python 侧再截一次 ──
    `catalog.commit_log` 把 `maxRecords` 透传给 Nessie 的 v2 `/history`，
    而实测这个参数**不生效**：要 3 条也返回全部（两千多条）。
    于是 `log(3)` 不是「慢」，是「打出一屏」，而人在满屏的
    `Update ICEBERG_TABLE sqlmesh__silver…` 里找不到自己要看的那一条。

    这类「参数被忽略」最难发现的原因：**不报错，结果看起来是对的**（确实包含了
    那 3 条，只是还多了两千条）。判据只能靠数返回条数 —— 所以这里显式切一刀。
    """
    return _cat.commit_log(ref, limit)[:max(0, int(limit))]


def assign(commit: str, expected: str, branch: str = DEFAULT_REF) -> None:
    """把 branch 移到 commit。`expected` 对不上就失败，什么都不改。

    **不吞冲突**：409 必须一路抛到调用方。回滚路径上最不该做的事，
    就是把「有人在写」当成「可以覆盖」。
    """
    _cat.assign_branch(branch, commit, expected_hash=expected)


def tag_now(prefix: str, at: str | None = None, ref: str = DEFAULT_REF) -> str:
    """在 `at` 打一个不可变 tag，返回 tag 名。

    ── 为什么回滚前必须打 ──
    回滚之后原位置只剩一个 hash，而 **hash 不能当 ref 用**（引用名得字母开头）。
    也就是说：不打 tag 的回滚，回程票当场作废。`lakehouse/refs.py` 的
    `cmd_rollback` 早就带了这个动作（`-y` 时自动打），这里复用它，不另起一套。
    """
    name = f"{prefix}_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    _cat.create_tag(name, at=at or head(ref))
    return name


def refs() -> list[dict]:
    """所有引用（`type` / `name` / `hash`），branch 和 tag 混在一起。

    ── 这个返回值里**没有时间** ──
    Nessie 的 `/v2/trees` 只给这三样。想按年龄清理引用，就只剩「读名字」一条路 ——
    所以 `serve/refgc.py` 的 `classify()` 是个只看字符串的纯函数。
    这不是偷懒，是被上游逼出来的唯一选择，顺手还换来一个好处：
    分类规则可以被打桩验（m29 ①），不用真有那么多 tag 才能测。
    """
    return _cat.list_refs()


def drop_tag(name: str, expect: str | None = None) -> None:
    """删一个 tag。`main` 直接拒。

    ── 为什么这里要自己拦一道 ──
    `catalog.delete_ref(name, kind="branch")` 的 `kind` **默认是 branch**。
    也就是说写错一行 `delete_ref(name)` 删掉的是分支 —— 而 main 是分支，
    删了它整个目录就没了。这类默认值比没有默认值危险：没有默认值编译器会拦，
    有默认值则一切静默通过，直到某次参数忘了传。

    所以服务侧只暴露 `drop_tag`，`kind` 写死成 tag，`main` 再显式拒一次。

    `expect` 是并发保护：调用方把 plan 里看到的 hash 传进来，
    这期间有人移动过这个 tag（理论上 tag 不可变，但 `assign_ref` 允许改）就不删。
    """
    if name == DEFAULT_REF:
        raise ValueError(f"{DEFAULT_REF} 是分支，不是 tag")
    cur = _cat.current_commit(name)
    if expect is not None and cur != expect:
        raise NessieError(f"{name} 现在是 {cur[:10]}…，和计划里的 {expect[:10]}… 对不上；不删")
    _cat.delete_ref(name, kind="tag")


def is_ancestor(commit: str, of: str | None = None, ref: str = DEFAULT_REF) -> bool:
    """commit 是否在 ref 的历史里。

    回滚只能回到**自己走过的地方**。凭空一个不在历史里的 commit，要么是别的
    分支的、要么是拼错了 —— 两种都不该 assign 上去，因为 `assign_branch`
    **不校验可达性**，它会老老实实把 main 指过去，然后服务跑在一个
    「谁也没签过字」的版本上。

    实现只要一次请求：Nessie 的 `/history` 返回的是该引用**可达的全部** commit
    （DAG 遍历，不只是第一父链），所以「在列表里」就等于「可达」。
    第一版写成了沿 parent 一条条追，每次循环重拉一次历史 —— 那是 O(n²) 次 HTTP，
    而正确做法是零次额外请求。
    """
    of = of or head(ref)
    if commit == of:
        return True
    return any(e["hash"] == commit for e in _cat.commit_log(ref, 500))


def describe(commit: str, ref: str = DEFAULT_REF) -> dict:
    """最小事实集：在不在历史里、离 main 多远、什么时候、那条提交说了什么。"""
    for i, e in enumerate(_cat.commit_log(ref, 500)):
        if e["hash"] == commit:
            return {
                "commit": commit, "in_history": True, "depth": i,
                "time": e["time"], "message": (e["message"] or "")[:120],
            }
    return {"commit": commit, "in_history": False, "depth": None,
            "time": None, "message": None}

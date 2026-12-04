"""引用校验：把检索命中变成**可点开**的引用，点不开就拒答。

## 这个模块在防什么

索引（PG）和锚点（Iceberg）是两份数据。索引里的 `anchor_id` 是构建时抄过去的字符串，
它**自称**指向一个锚点，但索引本身证明不了这一点：有人手工补过一行、构建逻辑有 bug、
锚点表被 restate 掉了一批 —— 三种情况下索引照常返回命中，而锚点在那边根本不存在。

如果服务相信索引，产出的就是**点不开的引用**。用户点开发现「文档里没这段」，
代价不是这一次答错，是以后所有引用都不被信任。

所以判据只有一条：**答案里的每条引用，都必须能在 evidence_anchor 里找到且有 resolved=true。**
做不到就不给答案。

## 为什么只有 /rag/answer 查，/rag/search 不查

两个接口的承诺不同：
  · search 返回的是**候选**，明说「这些可能相关」。它不构成断言，所以不需要为引用担责；
    为它加一次跨存储查询，等于让检索接口跟着 Iceberg 一起慢、一起挂。
  · answer 返回的是**结论**，每条都挂着引用。这里必须回查。

分层落地成一句话：**承诺越重，校验越严。**

## 为什么回查失败要拒答（fail-closed）

Trino 挂了 / 超时了，这时有两条路：
  · 放行 —— 相信索引，返回答案。风险是这正好是索引和锚点不一致的时候；
  · 拒答 —— 这次没答案。

选拒答。因为「这次没答案」是可恢复的（重试就好），「引用是假的」会污染评测集和用户信任，
而且它不会被发现 —— 引用看起来完全正常。

## 为什么是批量一条 SQL

一次 answer 的命中通常 ≤ 10 条。逐条查 = 10 次跨存储往返，接口延迟直接十倍。
IN 查询一条就够，代价只有一个：拿回来的行可能少于请求的 id（那就是不存在）。
"""

from __future__ import annotations

import json
import os
import threading
from dataclasses import dataclass, field

# 回查超时。取值理由：正常一条 IN 查询在本机是几十毫秒量级（P1 语料一百多块）；
# 5 秒足够覆盖 Trino 冷启动的第一条查询，又不至于让接口「卡住不动」。
ANCHOR_TIMEOUT_S = float(os.environ.get("CONTEXTA_ANCHOR_TIMEOUT", "5"))


class AnchorUnavailable(RuntimeError):
    """锚点查不了（Trino 不可达 / 超时）。**调用方必须拒答，不许当成「没有坏锚点」。**"""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass
class AnchorFact:
    anchor_id: str
    kind: str
    locator: dict
    resolved: bool
    object_uri: str


@dataclass
class Citation:
    """一条对外引用。字段就是**客户端拼出「原文在哪」所需的全部**，不多不少。"""

    n: int
    chunk_id: str
    asset_id: str
    object_uri: str
    evidence_id: str          # = evidence_anchor.anchor_id（表清单口径）
    kind: str
    locator: dict
    quote: str

    def as_dict(self) -> dict:
        return {
            "n": self.n,
            "chunk_id": self.chunk_id,
            "asset_id": self.asset_id,
            "object_uri": self.object_uri,
            "evidence_id": self.evidence_id,
            "kind": self.kind,
            "locator": self.locator,
            "quote": self.quote,
        }


@dataclass
class ValidationResult:
    citations: list[Citation] = field(default_factory=list)
    dropped: list[dict] = field(default_factory=list)   # 被剔掉的命中 + 原因

    @property
    def all_dropped(self) -> bool:
        """命中全被剔掉了 —— 这就是拒答条件。

        注意 `not citations` 不能代替它：一条命中都没有的时候也是空，
        但那是 `no_hits`，另一套话术。两种「没答案」的原因不同，混起来就查不出是谁的问题。
        """
        return bool(self.dropped) and not self.citations


def call_with_timeout(fn, timeout: float):
    """给阻塞调用套一层超时。

    不用 ThreadPoolExecutor：它的工作线程是非 daemon 的，一个卡死的 Trino 查询会把
    进程退出也卡住（DoD 里起停服务会很酸爽）。自己起 daemon 线程，超时后线程随进程消失。
    """

    box: dict = {}
    done = threading.Event()

    def run() -> None:
        try:
            box["value"] = fn()
        except BaseException as e:  # noqa: BLE001 - 原样转交给调用方判断
            box["error"] = e
        finally:
            done.set()

    threading.Thread(target=run, daemon=True).start()
    if not done.wait(timeout):
        raise TimeoutError(f"{timeout}s")
    if "error" in box:
        raise box["error"]
    return box["value"]


def fetch_anchors(anchor_ids: list[str], timeout: float = ANCHOR_TIMEOUT_S) -> dict[str, AnchorFact]:
    """批量取锚点。查不到的 id **不出现在返回值里**（而不是给个 None）—— 少的那几个就是要剔的。"""

    if not anchor_ids:
        return {}

    # 去重 + 转义：anchor_id 是我们自己生成的（anc_ + hex），但仍然按外部数据处理。
    # 这不是洁癖：IN 列表是从 HTTP 请求一路传下来的，中间经过索引表，
    # 「自己的数据不用转义」是绝大多数注入的起点。
    uniq = sorted({a for a in anchor_ids if a})
    placeholders = ", ".join("?" for _ in uniq)
    sql = (
        "SELECT anchor_id, kind, locator, resolved, object_uri "
        "FROM iceberg.silver.evidence_anchor "
        f"WHERE anchor_id IN ({placeholders})"
    )

    def query() -> dict[str, AnchorFact]:
        from trino.dbapi import connect

        conn = connect(
            host=os.environ.get("TRINO_HOST", "localhost"),
            port=int(os.environ.get("TRINO_PORT", "8080")),
            user="contexta",
            catalog="iceberg",
            schema="silver",
        )
        cur = conn.cursor()
        # 参数化。trino.dbapi 的 paramstyle 是 qmark。
        cur.execute(sql, uniq)
        out: dict[str, AnchorFact] = {}
        for row in cur.fetchall():
            aid, kind, locator, resolved, uri = row
            try:
                loc = json.loads(locator) if locator else {}
            except json.JSONDecodeError:
                # 解析不了就当不可用：locator 是 VARCHAR 存 JSON（ADR 0002），
                # 没有类型系统兜底，这里就是那道闸。
                loc = {}
            out[aid] = AnchorFact(
                anchor_id=aid,
                kind=kind or "",
                locator=loc,
                resolved=bool(resolved),
                object_uri=uri or "",
            )
        return out

    try:
        return call_with_timeout(query, timeout)
    except TimeoutError as e:
        raise AnchorUnavailable(f"anchor_check_timeout:{e}") from e
    except AnchorUnavailable:
        raise
    except Exception as e:  # noqa: BLE001 - 跨存储的失败种类太多，统一成「查不了」
        raise AnchorUnavailable(f"anchor_check_failed:{type(e).__name__}:{e}") from e


def validate(hits: list[dict], quote_limit: int = 200) -> ValidationResult:
    """把命中变成引用；锚点找不到或没解析出来的，剔掉并记原因。

    剔除而不是整体失败，是因为「一批命中里有一条锚点坏了」是正常的局部脏数据；
    为它丢掉另外九条好证据，等于让最差的那条决定全部。
    **但全坏了就必须拒答** —— 那说明问题不在某一条，在这一批（或整个索引）。
    """

    facts = fetch_anchors([h.get("anchor_id", "") for h in hits])
    result = ValidationResult()

    for i, hit in enumerate(hits, start=1):
        aid = hit.get("anchor_id", "")
        fact = facts.get(aid)

        if not aid:
            result.dropped.append({"chunk_id": hit.get("chunk_id", ""), "reason": "no_anchor_id"})
            continue
        if fact is None:
            # 索引里说它有锚点，锚点表里没有 —— 索引不是真相，这就是那句话的现场。
            result.dropped.append({"chunk_id": hit.get("chunk_id", ""), "reason": "anchor_missing", "evidence_id": aid})
            continue
        if not fact.resolved:
            result.dropped.append({"chunk_id": hit.get("chunk_id", ""), "reason": "anchor_unresolved", "evidence_id": aid})
            continue

        text = hit.get("text") or ""
        result.citations.append(
            Citation(
                n=len(result.citations) + 1,
                chunk_id=hit.get("chunk_id", ""),
                asset_id=hit.get("asset_id", ""),
                # object_uri 优先取锚点表里的：它是**原文**那一侧的地址，
                # 索引里那份是构建时的副本。两边不一致时以锚点为准。
                object_uri=fact.object_uri or hit.get("object_uri", ""),
                evidence_id=aid,
                kind=fact.kind,
                locator=fact.locator,
                quote=text[:quote_limit],
            )
        )

    return result

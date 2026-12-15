"""索引回滚（计划 B15 的另一半）：让「superseded 批次是回滚的退路」这句话有门可走。

## 为什么需要这个模块

`lexical_index.py`、`vector_index.py`、`m13`、`m15` 里一共七处注释写着
「旧批次留着是回滚要用」。而写这个模块之前，**没有任何代码能把 ready 切回去** ——
能回滚的唯一办法是手工敲 `UPDATE idx.index_release SET state='ready'`。

于是那句话的现状是：数据在，门不在。这不是「以后补」的问题，它已经在两个地方出事了：

  ① `checklist.check_rollback()` 数了 `count(state='superseded')`，数出来 > 0 就判
     回滚可用。**它数的是行，不是能力。** 行一直在，所以这一项会永远绿，
     而「能不能回」从来没被回答过。
  ② 就算有人真去敲那两行 UPDATE，他也只改了一半 —— 见下面「两个读者」。

## 两个读者，一次事务

「服务跑的是哪一版」这件事被两个独立的读者各自回答：

    ops.release_pointer → ops.release_manifest.components.index_release   服务自称的版本
    idx.index_release WHERE state='ready'                                检索实际用的版本

两者必须互指。只改一个的后果是**两边都不报错**：
指针说 A 版，检索用 B 版。`release.py` 的模块注释第 37 行警告过同一种病
（「回滚完忘了重启，服务带着旧版本跑了一整天，而所有人都以为已经回滚了」），
区别只是那次是进程缓存，这次是第二张表。

所以这里的回滚**必然**要同时写 `idx` 和 `ops` 两个 schema。好在它们是同一个 PG 库，
一个事务就够了 —— 如果哪天它们分库，回滚就必须变成两阶段（先写意图、再执行、再对账），
那会是另一个规模的工程。

## 回滚的单位是「发布版本」，不是「索引批次」

批次号 `irx_xxx` 只说明「这批 chunk 的内容 + 编码器」。它不带
「这次发布评过什么、红线是多少、数据版本是哪个」—— 那些在 manifest 里。

所以 `rollback_to()` 的入参是 `release_id`。回到一个没有 manifest 的索引批次，
等于回到一个没人签过字的版本：它可能评测没过、可能数据版本对不上。
那种回滚在事后无法解释，而**回滚恰恰是最需要事后能解释的操作**。

反过来，一个 manifest 存在但索引批次已经不在了的情况也会发生（`m17` 会 TRUNCATE 重建、
将来批次回收也会删行）。那种 manifest 不能当目标 —— 见 `targets()` 里对行的计数。

## 这个模块**做**的事：三件一起退

写第一版时这里写的是「这个模块不做把数据也退回去」，理由是「索引行自带 text，
所以服务答得对」。那句话不算错，但它把**能否做到**偷换成了**是否需要** ——
而「是否需要」本来该由做出来之后的人来判断，不是由做不到的人来宣布。

第二版补上了第三件。动手前先做实验，结论推翻了原来的假设（详见 `serve/nessie.py` 头部）：

  · Iceberg 层退不了 —— `sqlmesh__silver` 的物理表 `$snapshots` 只有 1 条，
    SQLMesh 用 CREATE OR REPLACE，快照历史每次重建都截断；
  · `silver.doc_chunk` 还是**视图**，Trino 的 `FOR TIMESTAMP AS OF` 直接
    `NOT_SUPPORTED: Views do not support versioning`；
  · 但 Nessie commit 有两百多条，把 main assign 到旧 commit 后，
    同一句 `SELECT count(*)` 从 346 变 339 —— **表的历史在 Nessie 的 commit 里**。

所以「回滚数据」= 移动一个引用，不重写任何东西。这和 ADR 0009「退役而非删除」
是同一个思路，也是这个项目里第一次出现**完全可逆的写操作**。

## 顺序不是随便定的

三件套有两个中间态，它们不等价：

    中间态 A（索引已退、数据未退）：服务用旧索引答，引用按 anchor_id 查**新**数据。
        新数据是旧数据 + 追加，旧锚点还在 → 引用点得开。**可用。**

    中间态 B（索引未退、数据已退）：服务用新索引答，引用查**旧**数据。
        新索引的锚点在旧数据里不存在 → citations 全部剔除 → 拒答。**不可用。**

所以顺序是 **先 PG（索引 + 指针，一个事务）→ 后 Nessie（数据）**。
反过来的话，只要 Nessie 那步慢一点，中间那几秒服务就在拒答，
而「回滚」这个词会让人以为它本该是变好的过程。

## 但顺序定了，补偿也得有

PG 退成功、Nessie 409（这期间有人提交）时会怎样？如果不管，服务就停在
「索引旧 + 数据新」—— 那是个**没人报错**的状态，`state()` 会说 drifted 吗？不会，
drifted 比的是指针和索引。它只会 data_lag=False 而实际错位。

所以 `rollback_to` 在 Nessie 失败时会**把 PG 退回去**，让整体回到原样。
补偿失败的话不硬撑，`outcome=partial` 并如实记进 `ops.service_rollback` ——
一个说「我只做了一半」的回滚，比一个说「成功」的半成品有用得多。
"""

from __future__ import annotations

import json
import os
import secrets
import sys
from datetime import datetime, timezone
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import datafiles  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import nessie  # noqa: E402
from serve import release as rel  # noqa: E402
from serve import writers  # noqa: E402

# 一致性的四种状态。**「没法判断」和「不一致」必须分开**，
# 和 eval_gate 的 insufficient_evidence、checklist 的 warn 是同一个判断：
# 把「没有指针」和「指针和索引对不上」合成一个红，人会去修本来没坏的地方。
OK = "consistent"        # 指针声明的索引批次 == 当前 ready，且它真的有行
DRIFTED = "drifted"      # 两个读者对不上 —— 服务说 A 版，检索用 B 版
DANGLING = "dangling"    # 指针的 manifest 里指的索引批次在 idx 表里不存在
NO_INDEX = "no_index"    # 一个 ready 批次都没有（索引还没建）
NO_POINTER = "no_pointer"  # 还没发布过 —— 谈不上回滚，也谈不上不一致


class RollbackRefused(Exception):
    """拒绝回滚。和 ManifestRefused 一样：这不是出错，是「按规矩这个目标不该回」。"""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


def _ready(conn) -> str | None:
    """转手给 `lx.ready_index()`，见那里的说明。

    这里保留一个同名薄壳，是因为 `rollback.py` 内部四处调用读起来要短；
    但**实现只有一份** —— 原来这段 SQL 在这里，`evaluate.publish()` 又要问
    「现在 ready 是哪批」好把它记进评测报告（迁移 0022），
    两处各写一遍的话，体检说 A、报告记 B，而两个都不报错。
    """
    return lx.ready_index(conn)


def _pointer_release(conn, env: str) -> tuple[str | None, dict | None]:
    """指针指向的 release_id，以及那份 manifest 声明的 index_release。"""
    row = conn.execute(
        "SELECT release_id FROM ops.release_pointer WHERE env = %s", (env,)
    ).fetchone()
    if row is None:
        return None, None
    rel_id = row[0]
    m = conn.execute(
        "SELECT components FROM ops.release_manifest WHERE release_id = %s", (rel_id,)
    ).fetchone()
    if m is None:
        # 指针悬空。FK 应该拦住，但清单是只读地看库，看的时候它可能已经被删了。
        return rel_id, None
    comps = m[0] if isinstance(m[0], dict) else json.loads(m[0])
    return rel_id, {"index_release": comps.get("index_release"), "components": comps}


def rows_of(conn, index_release_id: str) -> int:
    """这一批真正能在检索里落地的行数。

    ── 为什么不看 `state` 字段 ──
    `superseded` 只说明「它曾经 ready、后来被顶掉了」，不说明**行还在**。
    `m17` 会 TRUNCATE 三张表再重灌；将来做批次回收时也会连行一起删。
    删完之后 `idx.index_release` 那行还在（它是账），于是

        SELECT count(*) FROM idx.index_release WHERE state='superseded'

    仍然是正数，看起来「有退路」。而把 ready 切到那个批次，检索会返回 0 条 ——
    **服务不报错，只是所有问题都答「没找到」**。

    这和「改壳不改芯」是同一个错误：用状态字段代表能力。所以这里真数行。
    """
    return conn.execute(
        "SELECT count(*) FROM idx.chunk_lexical WHERE index_release_id = %s",
        (index_release_id,),
    ).fetchone()[0]


def targets(env: str | None = None) -> list[dict]:
    """可以回滚到的发布版本。**不回「没有 manifest 的批次」，也不回「行没了的批次」。**"""
    env = env or rel.DEFAULT_ENV
    with lx.pg_conn() as conn:
        ready = _ready(conn)
        cur_rel, _cur = _pointer_release(conn, env)
        rows = conn.execute(
            """
            SELECT m.release_id, m.components->>'index_release' AS index_release,
                   m.data_snapshot_id, m.eval_report_id, m.created_at
              FROM ops.release_manifest m
             ORDER BY m.created_at DESC
            """
        ).fetchall()
        out = []
        for rel_id, idx_rid, snap, eval_id, created in rows:
            if not idx_rid:
                continue
            info = conn.execute(
                "SELECT state, data_release_id, built_at, chunk_count "
                "FROM idx.index_release WHERE index_release_id = %s",
                (idx_rid,),
            ).fetchone()
            n = rows_of(conn, idx_rid)
            out.append({
                "release_id": rel_id,
                "index_release": idx_rid,
                "batch_state": info[0] if info else None,
                "data_release_id": info[1] if info else snap,
                "built_at": info[2].isoformat() if info and info[2] else None,
                "rows": n,
                "is_current_pointer": rel_id == cur_rel,
                "is_ready": idx_rid == ready,
                # 三个独立的「不能回」的理由，各自有各自的名字。
                # 合成一个 False 的话，人只会看到「不可用」，然后去猜为什么。
                "blocked_by": (
                    "manifest 指向的索引批次不在库里" if info is None else
                    "这批索引已经没行了（看着能回，回去等于空库）" if n == 0 else
                    None
                ),
            })
        return out


def state(env: str | None = None) -> dict:
    """两个读者此刻说的是不是同一版。**随时可跑，不写库。**"""
    env = env or rel.DEFAULT_ENV
    with lx.pg_conn() as conn:
        ready = _ready(conn)
        rel_id, pinfo = _pointer_release(conn, env)
        live = None
        try:
            live = lx.data_release()
        except Exception:  # noqa: BLE001 —— 体检不该因为 Nessie 一时连不上就整场挂掉
            live = None

        base = {"env": env, "ready": ready, "pointer_release": rel_id, "live_data_release": live}

        if rel_id is None:
            return {**base, "verdict": NO_POINTER,
                    "detail": "还没发布过（没有指针）—— 谈不上回滚，也谈不上不一致"}
        if pinfo is None:
            return {**base, "verdict": DANGLING, "detail": f"指针指向 {rel_id}，但那份 manifest 读不出来"}
        if ready is None:
            return {**base, "verdict": NO_INDEX,
                    "detail": "一个 ready 批次都没有 —— 索引还没建，指针指什么都查不出东西"}

        pinned = pinfo["index_release"]
        n = rows_of(conn, pinned)
        if n == 0:
            # `pinned` 必须带回来。第一版没带，于是所有需要「丢了哪一批」的下游
            # 只能去正则里捞 detail 字符串 —— 而 detail 是给人看的，随时会改措辞。
            # 「机器读的结构化字段」和「人读的一句话」不能是同一个东西。
            return {**base, "pinned": pinned, "verdict": DANGLING,
                    "detail": f"指针声明索引批次 {pinned}，但那一批没行了 —— "
                              f"服务说它有版本，检索什么也返回不了"}
        if pinned != ready:
            return {**base, "verdict": DRIFTED, "pinned": pinned,
                    "detail": f"指针说 {pinned}，检索用的却是 {ready} —— 两个都不报错"}

        # 一致 ≠ 完整。索引退回了旧版本时，Nessie main 还在新的那个上。
        pinned_data = conn.execute(
            "SELECT data_release_id FROM idx.index_release WHERE index_release_id = %s",
            (pinned,),
        ).fetchone()[0]

    data_lag = bool(live) and pinned_data != live
    return {
        **base,
        "verdict": OK,
        "pinned": pinned,
        "pinned_data_release": pinned_data,
        "data_lag": data_lag,
        # 三件套的口径。`data_lag` 单独一档的时代已经过去 —— 它现在是一个**可修的状态**，
        # 不是「已知缺口」。所以它的措辞从「这是已知缺口」改成「跑 rollback to 就退了它」，
        # 同一件事，一个会让人记进待办，一个会让人敲命令。
        "parts": {"pointer": True, "index": True, "data": not data_lag},
        "detail": (
            f"指针与索引互指 {pinned}"
            + (f"；数据还在 {live[:12]}（索引钉的是 {pinned_data[:12]}）—— "
               f"跑 `make svc-rollback ROLLBACK=\"to {rel_id}\"` 会把这一件也退回去"
               if data_lag else "；数据侧也在同一个版本上（三件齐）")
        ),
    }


# ------------------------------------------------------- 第三件：数据侧（Nessie）


def _probe_data() -> tuple[bool, str, dict]:
    """真读一次 silver，回答「数据侧此刻能不能用」。**两关都过才算能。**

    ── 为什么不是「assign 返回 204 就算成功」──
    assign 只改一个引用，它不看被指过去的那棵树上到底有什么。退得太远的话，
    `silver.doc_chunk` 视图可能还不存在，或者它指向的物理表已经被 SQLMesh 删掉
    （`sqlmesh__silver` 里有 11 个历史 `doc_object` 物理表，也有被清掉的）。
    这时 assign 依然 204，查询却会报 TABLE_NOT_FOUND。

    所以这里把「回滚成功」定义成**真的能读**。判据取两张表：
    `doc_chunk` 有行、`evidence_anchor` 有行 —— 缺任何一个，服务在线那条引用路径
    （`citations.fetch_anchors`）都会瘸一条腿。只差一行也算失败，
    因为这时候的失败是**整批**的，不是某一条脏数据。

    ── 第二关是 2026-12-08 加的，因为第一关比它想表达的弱一格 ──
    原来的判据是 `SELECT count(*)`。`EXPLAIN ANALYZE` 量出来：

        SELECT count(*)        → TableScan Layout: []   Input: 795 rows (0B)
        SELECT count(chunk_id) → TableScan               Input: 795 rows (19.41kB)
                                                        Physical input: 44.92kB

    第一行读的是 manifest 里记的 `record_count`，**一列都不读，文件都不打开**。
    所以那批 parquet 全没了，`count(*)` 照样返回 795。待办 33 尾巴上那句
    「不校验 MinIO 里的文件是否被 GC」，说的就是这个。

    现在两关：真读一列 + 逐个 HEAD manifest 声明的文件（存在 + 大小一致）。
    细节和「四种失败为什么要分开」在 `serve/datafiles.py` 头部。
    返回三元组：拦不拦 / 给人看的一句话 / 结构化结论。
    """
    r = datafiles.check()
    return r["ok"], r["detail"], r


def data_state(commit: str | None = None) -> dict:
    """数据侧：main 在哪、某个 commit 在哪、退过去安不安全。**只读。**"""
    try:
        live = nessie.head()
    except nessie.NessieError as e:
        return {"live": None, "error": str(e)[:200]}
    out: dict = {"live": live}
    if commit:
        out["target"] = nessie.describe(commit)
    return out


def data_rollback(commit: str, *, verify: bool = True, dry_run: bool = False) -> dict:
    """把 Nessie main 移到 commit。**这是三件套里的第三件。**

    拒绝的三条理由各自可区分（和 `rollback_to` 同一套思路）：
      · commit 不在 main 的历史里 —— 那是别人的版本或拼错了，assign 不校验可达性
      · 已经是这个 commit —— 空操作也是一次「成功」，会污染后面的排查
      · expectedHash 对不上 —— 这期间有人提交过，**这是并发保护生效，不是故障**

    第三条单独成一类很重要：它的正确处置是「人先看一眼新提交」，
    而前两条是「参数给错了」。混成一句「回滚失败」，人只会重试。
    """
    cur_head = nessie.head()
    if commit == cur_head:
        raise RollbackRefused("data_already_there", f"main 已经是 {commit[:12]}，回滚是空操作")
    if not nessie.is_ancestor(commit):
        raise RollbackRefused("data_not_in_history",
                              f"{commit[:12]} 不在 main 的历史里 —— assign 不校验可达性，"
                              f"指过去等于让服务跑一个自己没有证据的版本")
    if dry_run:
        d = nessie.describe(commit)
        return {"dry_run": True, "from": cur_head, "to": commit,
                "depth": d.get("depth"), "time": d.get("time"), "message": d.get("message")}

    # 回滚前先打保护 tag：回滚之后原位置只剩一个 hash，而 **hash 不能当 ref 用**。
    # 不打的话，这条回滚就没有回程票 —— 而「可逆」是这个操作唯一的卖点。
    guard = nessie.tag_now("pre_rollback")
    nessie.assign(commit, expected=cur_head)

    result = {"from": cur_head, "to": commit, "guard_tag": guard,
              "verified": False, "detail": "", "objects": None,
              "files": 0, "bytes": 0}
    if verify:
        ok, detail, objs = _probe_data()
        result["verified"] = ok
        result["detail"] = detail
        result["objects"] = objs["verdict"]
        result["files"] = objs["files"]
        result["bytes"] = objs["bytes"]
        if not ok:
            # 退过去了但读不了 —— **立刻退回原位**，不把一个读不了的数据版本留给服务。
            # 这条路径看起来是「回滚失败」，其实是回滚在保护自己：
            # 它宁可退回一个能用的版本，也不留一个看起来对齐、实际查不动的位置。
            nessie.assign(cur_head, expected=commit)
            # 退回原位之后**再读一次**。原来那句话写的是「原位置可读」，而它是在
            # 没验证的情况下写的 —— 如果整个桶都坏了（GC 删了 main 还指着的文件），
            # 退回去一样读不出来，那句话就是骗人的。两种情况的处置方向完全不同：
            # 「退过头了」→ 换个近一点的 commit；「桶坏了」→ 去查存储，别再回滚。
            back_ok, back_detail, _ = _probe_data()
            tail = (f"原位置可读：{back_detail}" if back_ok
                    else f"⚠ 原位置也读不出来：{back_detail}")
            reason = {
                datafiles.MISSING: "data_files_missing",
                datafiles.MISMATCH: "data_files_truncated",
            }.get(objs["verdict"], "data_unreadable")
            raise RollbackRefused(reason,
                                  f"{detail}（已自动退回 {cur_head[:12]}，"
                                  f"ref={guard}；{tail}）")
    return result


def _record(conn, *, env: str, outcome: str, parts: list[dict], to_release: str,
            from_release: str | None = None, from_index: str | None = None,
            to_index: str | None = None, from_data: str | None = None,
            to_data: str | None = None, reason: str | None = None,
            by: str | None = None) -> str:
    rid = "rbl_" + secrets.token_hex(6)
    conn.execute(
        """
        INSERT INTO ops.service_rollback
               (rollback_id, env, from_release, to_release, from_index, to_index,
                from_data, to_data, parts, outcome, reason, by_user, at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s)
        """,
        (rid, env, from_release, to_release, from_index, to_index, from_data, to_data,
         json.dumps(parts, ensure_ascii=False), outcome, reason,
         by or os.environ.get("USER", "unknown"), datetime.now(timezone.utc)),
    )
    return rid


def history(env: str | None = None, limit: int = 20) -> list[dict]:
    """回滚账。为什么值得单独一张表：回滚成功后库里只剩两行被改过的记录，
    从它们看不出「谁、什么时候、为什么、退成了几件」。"""
    env = env or rel.DEFAULT_ENV
    with lx.pg_conn() as conn:
        try:
            rows = conn.execute(
                "SELECT rollback_id, from_release, to_release, outcome, parts, reason, "
                "       by_user, at FROM ops.service_rollback WHERE env = %s "
                " ORDER BY at DESC LIMIT %s",
                (env, limit),
            ).fetchall()
        except Exception:  # noqa: BLE001 —— 迁移没跑过时不该把 doctor 整场弄挂
            return []
    return [
        {"rollback_id": r[0], "from_release": r[1], "to_release": r[2], "outcome": r[3],
         "parts": r[4] if isinstance(r[4], list) else json.loads(r[4]),
         "reason": r[5], "by": r[6], "at": r[7].isoformat() if r[7] else None}
        for r in rows
    ]


def align_data(by: str | None = None, env: str | None = None) -> dict:
    """把**数据侧**对齐到当前索引批次钉的那个 commit。这是 `data_lag=True` 的修复动作。

    ── 为什么需要一个单独的入口 ──────────────────────────────────────────
    回滚（`rollback_to`）拒绝空操作：目标索引批次已经是 ready 时直接报 `already_ready`。
    而 `data_lag=True` 恰恰**总是**发生在「索引已经在目标版本、只有数据漂走了」的状态 ——
    于是修它没有门可走，只能手工 assign。

    这个状态不是假想的。2026-12-07 真跑三件套时就这么撞上了：

        index  ✓ irx_3da979…  → irx_10496d…   退回去了
        pointer ✓ rel_…7a799f → rel_…25ecfa   退回去了
        data   ✓ df73b7ff…   → f86fd6ef…     退回去了（当场查的，确实是它）
        ……4 秒后
        334acc106f2a  Update ICEBERG_TABLE sqlmesh__silver.silver__evidence_anchor

    **Dagster 的定时 SQLMesh 作业又跑了一遍**，把 main 推回最新。三件都退成功了，
    然后其中一件被别的写入者推走 —— 而回滚报告写的是 `complete`。
    体检没被骗（`data_lag=True` 如实显示），但**报告和体检说的是两件事**，
    这正是 ADR 0011 那条「半途的样子有好几种，处置各不相同」的反面案例。

    ── 所以真正的问题不是「怎么退回去」，是「退回去之后谁在推」──────────
    在一个还有写入者的环境里做引用回滚，回滚的寿命等于**到下一次写入为止**。
    这个函数只负责把引用放回去；要不要先停调度，是操作者的事，而且必须写在手册里。
    （对应手册 `handbook/09-release-rollback.md` 的「回滚要退几件」那一段。）

    打 `pre_align_*` tag：和回滚一样，不留回程票的动作不该被执行。
    """
    env = env or rel.DEFAULT_ENV
    st = state(env)
    pinned = st.get("pinned_data_release")
    live = st.get("live_data_release")
    if not pinned:
        raise RollbackRefused("no_pinned_data", "当前没有钉住的数据版本（索引批次没记 data_release_id）")
    if pinned == live:
        raise RollbackRefused("already_aligned", f"数据已经是指针版本 {pinned[:12]}，无需对齐")
    if not nessie.is_ancestor(pinned):
        raise RollbackRefused(
            "data_not_reachable",
            f"{pinned[:12]} 不在 main 的历史里 —— 它可能已被 GC，或来自别的分支",
        )

    tag = nessie.tag_now("pre_align", at=live)
    nessie.assign(pinned, expected=live)

    out = {"from": live, "to": pinned, "tag": tag, "by": by or "unknown"}
    # ── 记账失败**不能**让这个函数抛 ────────────────────────────────────
    # `nessie.assign` 已经执行了，移动引用不可撤销。此时若 INSERT 失败并抛出，
    # 调用方会以为「没对齐」—— 而实际上数据侧已经退了，账上却是空的。
    # 这个组合最坏：下一次 `state()` 显示一致（因为真的对齐了），
    # 而 `history()` 里查不到这次操作，复盘时无从解释数据为什么退过。
    #
    # 实测踩到过：INSERT 的列名写错→ 抛 UndefinedColumn，而 assign 早在它之前成功。
    # 第二次跑「对齐」时被告知 `already_aligned` —— 账上说没做，数据说做了。
    # 所以顺序是「先动数据、再记账、记账失败只告警」：
    # **账是解释用的，数据是事实；事实完成了，解释缺失不该让事实看起来没发生。**
    try:
      with lx.pg_conn() as conn:
        conn.execute(
            """INSERT INTO ops.service_rollback
                   (rollback_id, env, from_release, to_release, from_index, to_index,
                    from_data, to_data, parts, outcome, reason, by_user, at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s)""",
            (f"ral_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}", env,
             # 数据对齐不动发布版本：`from_release`/`to_release` 记成同一个，
             # 而不是留 NULL。留 NULL 的话，账里会出现「一次没有版本的迁移」，
             # 而复盘时最需要回答的正是「哪一版的数据被推走了、又被推回哪」。
             st.get("pointer_release"), st.get("pointer_release"),
             st.get("pinned"), st.get("pinned"), live, pinned,
             json.dumps({"data": {"state": "ok", "from": live, "to": pinned}}, ensure_ascii=False),
             "complete", "align_data", out["by"], datetime.now(timezone.utc)),
        )
        conn.commit()
    except Exception as e:  # noqa: BLE001 —— 见上面那段：记账失败不该说成「没对齐」
        print(f"[warn] 数据已对齐，但回滚账没记上：{type(e).__name__}: {e}", file=sys.stderr)
    out["after"] = state(env)
    return out


# ------------------------------------------------- 复原：指针悬空时续接到现实

RESTORED = "restored"


def restore_release(by: str | None = None, env: str | None = None,
                    dry_run: bool = False) -> dict:
    """把**悬空的指针**续接回「此刻真实在服务的那一版」。

    ── 它什么时候被需要 ──
    最初的起因是 `m17`（索引可重建性）真的 TRUNCATE 三张表：清空那一刻，指针声明的
    索引批次就没了 —— 而那个批次**不可重建**（批次号里的「数据版本」是 Nessie main，
    数据往前走了就回不来）。于是**每跑一次全量回归，服务就进入「自称有一版、
    检索却答不出」的状态**，而 30 项 DoD 全绿 —— 因为没有任何一项在看指针。
    这个状态是 `make checklist` 的阻断项，而 checklist 故意不进 verify
    （它必然有阻断项），两者一合，就成了盲区。

    **2026-12-08 之后 m17 不再需要它**：清空之前先拷一份，验完原样放回
    （`serve/index_keep.py`，坑 83）。续接能修指针，修不了退路，而退路才是被烧掉的那一半。

    但**这个函数不因此多余**：指针悬空不只由 m17 产生 —— 手工 TRUNCATE、
    批次回收删过头、换了 PG 没搬 `ops`、manifest 写了一半，都会。
    它修的是「服务现在到底在跑什么」这一句话，跟谁造成的无关。

    ── 这不是发布，判据有三条 ──
      ① 它**只在 DANGLING 时动作**，自洽时调用返回 not_needed（不做多余的事）；
      ② 它**不新做评测**：eval 证据从最近一份通过的报告继承，
         `components.eval_evidence` 写明 `inherited`，不让人以为这批内容评过；
      ③ 它**不新定红线**：redlines 从被销毁的那一版原样继承。
    它声明的是「此刻服务实际在跑什么」，不是「这一版可以上」。两者混起来，
    「拒绝发布」这件事就不存在了 —— 而那个拒绝正是 `release.py` 存在的理由。

    ── 为什么值得有一条账 ──
    复原之后库里只多一行指针和一个 manifest，从它们看不出「为什么多了一版」。
    所以同时写 `ops.service_rollback`（outcome=`restored`），复盘时能答
    「这一版不是人发的，是索引重建之后续接的」。
    """
    env = env or rel.DEFAULT_ENV
    by = by or os.environ.get("USER", "unknown")

    st = state(env)
    if st["verdict"] != DANGLING:
        return {"action": "not_needed", "verdict": st["verdict"],
                "detail": st["detail"], "state": st}

    lost_release = st.get("pointer_release")
    lost_index = st.get("pinned")

    with lx.pg_conn() as conn:
        redlines = None
        if lost_release:
            row = conn.execute(
                "SELECT redlines FROM ops.release_manifest WHERE release_id = %s",
                (lost_release,)).fetchone()
            redlines = row[0] if row else None
        if redlines is None:
            # 被销毁那一版的 manifest 都读不出来时，退到最近一版。
            # 不拒绝的理由：红线是「团队约定」，不由版本决定；而 manifest 读不出来
            # 恰恰是最该救的时候。代价是这一版的红线可能与它名义上的来源不同 ——
            # 所以下面把它和 `restored_from` 一起写进 components，读的人能看到从哪来。
            row = conn.execute(
                "SELECT redlines FROM ops.release_manifest "
                "ORDER BY created_at DESC LIMIT 1").fetchone()
            redlines = row[0] if row else None
        ev = conn.execute(
            "SELECT eval_report_id FROM ops.eval_report "
            "WHERE passed IS TRUE AND golden_set_size > 0 "
            "ORDER BY created_at DESC LIMIT 1").fetchone()

    if isinstance(redlines, str):
        redlines = json.loads(redlines)
    if not redlines or ev is None:
        return {"action": "refused", "reason": "no_inheritable_evidence",
                "detail": "找不到可继承的红线或评测证据 —— 此时该人工发一版"
                          "（make release），而不是自动续接", "state": st}

    components = dict(rel.collect_components())

    # `make_manifest` 里有一道「索引钉的数据版本 == 当前 main」，这里必须**自己再做一遍**。
    # 直接 INSERT 绕过了 `make_manifest`，而绕过校验的那条路最容易长出假记录：
    # 索引落后于数据时续接出来的 manifest 会说「这一版的数据是 X」，
    # 而它绑的索引批次其实是按 Y 建的 —— 一份看起来完整、事后无法解释的发布。
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT data_release_id FROM idx.index_release WHERE index_release_id = %s",
            (components["index_release"],)).fetchone()
    idx_data = row[0] if row else None
    if idx_data != components["data_snapshot"]:
        return {"action": "refused", "reason": "data_index_mismatch",
                "detail": f"索引批次 {components['index_release']} 钉的是 {str(idx_data)[:12]}，"
                          f"而数据是 {components['data_snapshot'][:12]} —— "
                          f"索引落后于数据，先 `make index` 再续接（续接只修指针，不修索引）",
                "state": st}

    components |= {
        "restored_from": lost_release or "-",
        "restored_index": lost_index or "-",
        "restore_reason": "index_batch_destroyed_by_rebuild",
        "eval_evidence": "inherited",
    }
    digest = rel.components_digest(components)
    now = datetime.now(timezone.utc)
    # `_r` 是刻意的：一眼能看出这一版不是人发的。发布历史的「人签字」属性
    # 一旦可以被机器批量生成，它就只是另一个时间戳了。
    rid = f"rel_{now:%Y%m%d_%H%M%S}_r{digest[:5]}"

    if dry_run:
        return {"action": "would_restore", "release_id": rid,
                "components": components, "eval_report_id": ev[0], "state": st}

    with lx.pg_conn() as conn:
        conn.execute(
            """
            INSERT INTO ops.release_manifest
                   (release_id, digest, components, data_snapshot_id,
                    eval_report_id, redlines, created_at)
            VALUES (%s, %s, %s::jsonb, %s, %s, %s::jsonb, %s)
            ON CONFLICT (release_id) DO NOTHING
            """,
            (rid, digest, json.dumps(components, ensure_ascii=False),
             components["data_snapshot"], ev[0],
             json.dumps(redlines, ensure_ascii=False), now),
        )
        rbl = _record(
            conn, env=env, outcome=RESTORED,
            parts=[{"part": "pointer", "result": "ok",
                    "detail": f"{lost_release} → {rid}"},
                   {"part": "index", "result": "ok",
                    "detail": f"{lost_index} → {components['index_release']}"}],
            to_release=rid, from_release=lost_release,
            from_index=lost_index, to_index=components["index_release"],
            from_data=None, to_data=components["data_snapshot"],
            reason="index_batch_destroyed_by_rebuild", by=by,
        )
        conn.commit()

    rel.switch_pointer(rid, by, env)
    return {"action": "restored", "release_id": rid, "rollback_id": rbl,
            "components": components, "eval_report_id": ev[0],
            "from_release": lost_release, "from_index": lost_index,
            "after": state(env)}


def rollback_to(release_id: str, by: str | None = None, env: str | None = None,
                with_data: bool = True, window: dict | None = None) -> dict:
    """回滚到某个发布版本：指针和索引批次**在同一个事务里**一起改。

    三分之四的分值在拒绝条件上。能回的目标要同时满足：
      · manifest 存在（否则回到没人签字的版本）
      · 它声明的索引批次在库（否则指针指过去，检索查空）
      · 那一批还有行（`superseded` 不代表行还在 —— 见 `rows_of` 的注释）
      · 它不是当前 ready（回滚到正在跑的版本是空操作，但它看起来像做成了什么）

    最后一条为什么也要拒：一个「成功」的空操作，是后面所有排查的起点。
    谁都不会先去怀疑「那次回滚其实什么也没做」。

    `window` 只为测试注入（默认 None = 真去读 Dagster）。把它做成参数而不是
    在测试里 mock 整个模块，是因为**探测结果是这个函数的输入**，不是它的实现细节 ——
    和 `_check_target` 返回的那几个值同一个性质。生产调用不传。
    """
    env = env or rel.DEFAULT_ENV
    target, data_snapshot, old_ready, n = _check_target(release_id, env)
    old_pointer = _pointer(env)

    # ---------- 第零件：窗口里有没有别的写入者（坑 76）
    #
    # 三件套退的是「此刻」。此刻之后，dagster 每个整点都会把刚退下去的那一格再推回来，
    # 而回滚报告仍然写着 complete —— 2026-12-07 真跑时，间隔是 **4 秒**。
    #
    # 这里只挡硬冲突（有 run 正在跑）。「整点会来一个」**不挡**：生产上 daemon 是常驻的，
    # 挡掉它等于让回滚在正常环境里永远做不了。那种情况记进报告，让人在复盘时看得见。
    w = window if window is not None else writers.probe()
    if w["verdict"] == writers.BUSY:
        raise RollbackRefused("writer_busy", f"{w['detail']}。{w['advice']}")

    # ---------- 第一件 + 第二件：PG，一个事务（见模块头部「顺序不是随便定的」）
    _switch_pg(target, release_id, env, by)
    parts = [
        # window 排在前面：它描述的是「这次回滚当时的环境」，不是一个改动。
        # result 用 ok / warn 两档 —— 它**永远不是 failed**：窗口有写入者不是回滚失败，
        # 是回滚成功之后会被覆盖的风险。把风险写成失败，人会去修回滚，而回滚没坏。
        {"part": "window",
         "result": ("ok" if w["verdict"] == writers.IDLE else "warn"),
         "detail": writers.summary_line(w)},
        {"part": "index", "result": "ok", "detail": f"{old_ready} → {target}（{n} 行）"},
        {"part": "pointer", "result": "ok", "detail": f"{old_pointer} → {release_id}"},
    ]

    # ---------- 第三件：数据
    data_result = None
    try:
        live = nessie.head()
    except nessie.NessieError as e:
        live = None
        parts.append({"part": "data", "result": "skipped",
                      "detail": f"Nessie 读不到（{str(e)[:80]}）—— 数据那一件无从判断"})

    if live is not None and not with_data:
        parts.append({"part": "data", "result": "skipped",
                      "detail": "调用方指定只退两件（--no-data）"})
    elif live is not None and not data_snapshot:
        parts.append({"part": "data", "result": "skipped",
                      "detail": "这份 manifest 没记 data_snapshot_id —— 不知道退到哪个版本"})
    elif live is not None and data_snapshot == live:
        # 数据本来就在那个版本上。**这不是失败，也不是「退成功了」** ——
        # 它是「这一件不需要动」。三种结果在报告里必须分开：
        # 把 skipped 说成 ok，会让「三件都退了」这句话失去意义；
        # 说成 failed，人会去修一件本来正确的事。
        parts.append({"part": "data", "result": "skipped",
                      "detail": f"main 已经是 {live[:12]}，这一件不需要动"})
    elif live is not None:
        try:
            data_result = data_rollback(data_snapshot)
            parts.append({"part": "data", "result": "ok",
                          "detail": f"{data_result['from'][:12]} → {data_snapshot[:12]}"
                                    f"（{data_result['detail']}）"})
        except (RollbackRefused, nessie.NessieError) as e:
            reason = getattr(e, "reason", "data_error")
            detail = getattr(e, "detail", "") or str(e)
            # 数据退不动 —— 把已经退过的 PG 退回去。留一个「索引旧 + 数据新」的状态
            # 比什么都不做更坏：**它不报错**，state() 也不会判 drifted。
            try:
                _switch_pg(old_ready, old_pointer, env, by)
                parts.append({"part": "data", "result": "failed",
                              "detail": f"{reason}: {detail}"})
                parts.append({"part": "compensate", "result": "compensated",
                              "detail": f"PG 已退回 {old_ready} / 指针 {old_pointer}"})
                outcome = "refused"
            except Exception as ce:  # noqa: BLE001
                parts.append({"part": "data", "result": "failed",
                              "detail": f"{reason}: {detail}"})
                parts.append({"part": "compensate", "result": "failed",
                              "detail": f"PG 没退成：{type(ce).__name__}: {str(ce)[:120]}"})
                outcome = "partial"
            rid = _record_safe(env, outcome, parts, release_id, by=by,
                               from_release=old_pointer, from_index=old_ready,
                               to_index=target, to_data=data_snapshot,
                               from_data=live, reason=reason)
            raise RollbackRefused(reason, f"{detail}（rollback_id={rid}）") from e

    ok_parts = [p for p in parts if p["result"] == "ok"]
    outcome = "complete" if len(ok_parts) >= 3 else ("partial" if ok_parts else "refused")
    rid = _record_safe(env, outcome, parts, release_id, by=by,
                       from_release=old_pointer, from_index=old_ready, to_index=target,
                       from_data=live, to_data=data_snapshot)

    st = state(env)
    return {
        "rollback_id": rid,
        "release_id": release_id,
        "index_release": target,
        "replaced": old_ready,
        "rows": n,
        "parts": parts,
        "outcome": outcome,
        "data": data_result,
        "after": st,
    }


def _pointer(env: str) -> str | None:
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT release_id FROM ops.release_pointer WHERE env = %s", (env,)
        ).fetchone()
    return row[0] if row else None


def _record_safe(env: str, outcome: str, parts: list[dict], release_id: str,
                 **kw) -> str:
    """记账失败不该让回滚失败 —— 但也不该被静默吞掉，所以打一行到 stderr。

    权衡在这里：回滚是**恢复动作**，它的价值高于记账；而记账失败的原因是
    「迁移没跑」这种环境问题，让回滚在这时失败，等于在最需要它的时候禁用自己。
    """
    try:
        with lx.pg_conn() as conn:
            return _record(conn, env=env, outcome=outcome, parts=parts,
                           to_release=release_id, **kw)
    except Exception as e:  # noqa: BLE001
        print(f"[warn] 回滚账没写成：{type(e).__name__}: {e}", file=sys.stderr)
        return "rbl_unrecorded"


def _check_target(release_id: str, env: str) -> tuple[str, str | None, str | None, int]:
    """四道拒绝，全在最外层。**拒绝时库一行没动** —— 包括没写回滚账。

    这个函数只读不写，是为了让「拒绝了但改了一半」在结构上不可能发生。
    """
    with lx.pg_conn() as conn:
        m = conn.execute(
            "SELECT components, data_snapshot_id FROM ops.release_manifest WHERE release_id = %s",
            (release_id,),
        ).fetchone()
        if m is None:
            raise RollbackRefused("release_not_found", f"{release_id} 不在 ops.release_manifest 里")
        comps = m[0] if isinstance(m[0], dict) else json.loads(m[0])
        target = comps.get("index_release")
        data_snapshot = m[1] or comps.get("data_snapshot")
        if not target:
            raise RollbackRefused("no_index_release", f"{release_id} 的 components 里没有 index_release")

        info = conn.execute(
            "SELECT state FROM idx.index_release WHERE index_release_id = %s", (target,)
        ).fetchone()
        if info is None:
            raise RollbackRefused("index_release_missing",
                                  f"{release_id} 指向的 {target} 不在 idx.index_release")
        n = rows_of(conn, target)
        if n == 0:
            raise RollbackRefused("index_release_empty",
                                  f"{target} 的行已经没了（state={info[0]} 只说明它曾被顶掉）")

        old_ready = _ready(conn)
        if old_ready == target:
            raise RollbackRefused("already_ready", f"{target} 就是当前批次，回滚是空操作")
    return target, data_snapshot, old_ready, n


def _switch_pg(target: str | None, release_id: str | None, env: str, by: str | None) -> None:
    """把「索引批次 + 指针」一起换到 target / release_id。一个事务。

    顺序要紧：先把旧 ready 降级，再把目标升起来 —— 反过来的话，中间那一刻有
    两个 ready（`idx.index_release` 上的部分唯一索引会报错，而报错信息是
    `duplicate key`，跟「回滚」这件事看起来毫无关系）。

    `target=None` 表示「只改指针」，给补偿路径用（原状本来就没有 ready）。
    """
    with lx.pg_conn() as conn:
        conn.autocommit = False
        old_ready = _ready(conn)
        if target is not None:
            if old_ready and old_ready != target:
                conn.execute(
                    "UPDATE idx.index_release SET state = 'superseded' WHERE index_release_id = %s",
                    (old_ready,),
                )
            conn.execute(
                "UPDATE idx.index_release SET state = 'ready' WHERE index_release_id = %s",
                (target,),
            )
        conn.execute(
            """
            INSERT INTO ops.release_pointer (env, release_id, updated_by, updated_at)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (env) DO UPDATE
               SET release_id = EXCLUDED.release_id,
                   updated_by = EXCLUDED.updated_by,
                   updated_at = EXCLUDED.updated_at
            """,
            (env, release_id, by or os.environ.get("USER", "unknown"),
             datetime.now(timezone.utc)),
        )
        conn.commit()


# ------------------------------------------------------------------ CLI


def main(argv: list[str] | None = None) -> int:
    import argparse

    ap = argparse.ArgumentParser(description="服务回滚三件套：指针 / 索引批次 / 数据版本")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check", help="指针与索引是否互指，数据在哪一版（只读）")
    sub.add_parser("list", help="可以回滚到的发布版本")
    to = sub.add_parser("to", help="回滚到某个 release_id（三件一起退）")
    to.add_argument("release_id")
    to.add_argument("--by", default=os.environ.get("USER", "unknown"))
    to.add_argument("--no-data", action="store_true",
                    help="只退指针和索引，不动 Nessie main（数据留在原地）")
    sub.add_parser("history", help="回滚账：谁在什么时候把什么退到了哪里")
    sub.add_parser("writers", help="窗口体检：此刻（或整点）有没有别人在写 Nessie / idx（只读）")
    data = sub.add_parser("data", help="只看数据侧（第三件）")
    al = sub.add_parser("align-data", help="把数据侧对齐到索引钉的版本（修 data_lag）")
    al.add_argument("--by", default=os.environ.get("USER", "unknown"))
    rs = sub.add_parser("restore", help="指针悬空时续接到当前真实状态（索引被重建之后的复原）")
    rs.add_argument("--by", default=os.environ.get("USER", "unknown"))
    rs.add_argument("--dry-run", action="store_true", help="只说会做什么，不写库")
    data.add_argument("commit", nargs="?", help="给一个 commit 就看它离 main 多远")

    args = ap.parse_args(argv)

    if args.cmd == "check":
        st = state()
        print(json.dumps(st, ensure_ascii=False, indent=2))
        # 退出码：一致 0；不一致/悬空 4（有人要动手）；没指针/没索引 0（不是错，是还没到时候）
        # **注意 data_lag 不算 4**：两件一致、数据落后，服务是能用的（见模块头部），
        # 它是一个该修的状态，不是一个坏掉的状态。
        return 0 if st["verdict"] in (OK, NO_POINTER, NO_INDEX) else 4

    if args.cmd == "writers":
        # 只读。**故意不加 `--force` 之类的开关** —— 这里不是闸门，是体检；
        # 闸门在 rollback_to() 里，判断只有一处。
        w = writers.probe()
        print(writers.summary_line(w))
        if w.get("advice"):
            print(f"建议：{w['advice']}")
        return 1 if w["verdict"] == writers.BUSY else 0

    if args.cmd == "list":
        ts = targets()
        if not ts:
            print("（没有可回的目标：ops.release_manifest 里没有任何一条指向还活着的索引批次）")
            return 0
        for t in ts:
            marks = []
            if t["is_ready"]:
                marks.append("当前索引")
            if t["is_current_pointer"]:
                marks.append("当前指针")
            tail = f"  [{' / '.join(marks)}]" if marks else ""
            print(f"{t['release_id']:<34} → {t['index_release']}  {t['rows']:>4} 行  "
                  f"{t['batch_state']}{tail}")
            if t["blocked_by"]:
                print(f"{'':34}   ✗ 不可用：{t['blocked_by']}")
        return 0

    if args.cmd == "align-data":
        try:
            out = align_data(by=args.by)
        except RollbackRefused as e:
            print(f"[拒绝] {e.reason}：{e.detail}")
            return 4
        print(f"数据已对齐：{out['from'][:12]} → {out['to'][:12]}（回程票 tag: {out['tag']}）")
        print(f"对齐后状态：{out['after']['verdict']} —— data_lag={out['after']['data_lag']}")
        return 0

    if args.cmd == "restore":
        out = restore_release(by=args.by, dry_run=args.dry_run)
        if out["action"] == "not_needed":
            print(f"不用复原：{out['verdict']} —— {out['detail']}")
            return 0
        if out["action"] == "refused":
            print(f"[拒绝] {out['reason']}：{out['detail']}")
            return 4
        if out["action"] == "would_restore":
            print(f"会续接成 {out['release_id']}")
            print(json.dumps(out["components"], ensure_ascii=False, indent=2))
            print(f"评测证据将继承 {out['eval_report_id']}")
            return 0
        print(f"已续接：{out['from_release']} → {out['release_id']}（账 {out['rollback_id']}）")
        print(f"  指针 → 索引批次 {out['components']['index_release']}")
        print(f"  数据 → {out['components']['data_snapshot'][:12]}")
        print(f"  评测证据：继承 {out['eval_report_id']}"
              f"（components.eval_evidence = inherited，这不是一次发布）")
        print(f"  复原后状态：{out['after']['verdict']}")
        return 0 if out["after"]["verdict"] in (OK, DRIFTED) else 4

    if args.cmd == "history":
        hs = history()
        if not hs:
            print("（还没有回滚过）")
            return 0
        for h in hs:
            print(f"{h['at'][:19]}  {h['outcome']:<9} {h['from_release']} → {h['to_release']}"
                  f"  by {h['by']}")
            for p in h["parts"]:
                mark = {"ok": "✓", "skipped": "·", "failed": "✗",
                        "compensated": "↩", "failed_compensate": "!"}.get(p["result"], "?")
                print(f"    {mark} {p['part']:<11} {p['result']:<11} {p['detail'][:90]}")
        return 0

    if args.cmd == "data":
        ds = data_state(args.commit)
        print(json.dumps(ds, ensure_ascii=False, indent=2))
        if args.commit and not (ds.get("target") or {}).get("in_history"):
            print("\n这个 commit 不在 main 的历史里 —— 不能退到那里（assign 不校验可达性）")
            return 4
        return 0

    try:
        out = rollback_to(args.release_id, by=args.by, with_data=not args.no_data)
    except RollbackRefused as e:
        print(f"[拒绝] {e.reason}：{e.detail}")
        return 4

    print(f"回滚到 {out['release_id']}（rollback_id={out['rollback_id']}，"
          f"结论 {out['outcome']}）")
    for p in out["parts"]:
        # `warn` 和 `failed` 用不同的符号，因为处置完全不同：
        # warn 是「回滚成了，但之后可能被覆盖」，人该去看调度；failed 是「这一件没成」。
        # 两者都打 `!` 的话，读的人分不出该修哪一边。
        mark = {"ok": "✓", "warn": "!", "skipped": "·", "failed": "✗",
                "compensated": "↩", "failed_compensate": "!"}.get(p["result"], "?")
        print(f"  {mark} {p['part']:<11} {p['result']:<11} {p['detail']}")
    print(f"\n回滚后状态：{out['after']['verdict']} —— {out['after']['detail']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

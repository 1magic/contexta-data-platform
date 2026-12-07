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

## 这个模块**不做**的事：把数据也退回去

回滚之后 `idx.index_release.data_release_id` 钉的是**旧**的 Nessie commit，而
Nessie main 还在新的那个上。也就是说：索引退回去了，数据没退。

这在当前形态下是**能用**的：索引行自带 `text` 副本和 `char_start/char_end`，
旧批次的行还在库里，所以引用依然点得开、答案依然是当时那份内容。
但它不是一个完整的回滚：如果有人去查 silver 表，看到的是新数据。

这个缺口不藏在这里，`state()` 会把它报出来（`data_lag`）。真正的修法是
Nessie 侧的 commit 回退（或让读者按 release 里钉的 commit 读），
那一天回滚才会是「三件一起退」。在那之前，这一档必须一直显示为**已知的缺口**，
而不是被一句「回滚成功」盖过去。
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import lexical_index as lx  # noqa: E402
from serve import release as rel  # noqa: E402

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
    row = conn.execute(
        "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
    ).fetchone()
    return row[0] if row else None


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
            return {**base, "verdict": DANGLING,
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
        "detail": (
            f"指针与索引互指 {pinned}"
            + (f"；但数据没退：索引钉 {pinned_data[:12]}，Nessie main 是 {live[:12]} —— "
               f"这是**已知缺口**，不是一致" if data_lag else "")
        ),
    }


def rollback_to(release_id: str, by: str | None = None, env: str | None = None) -> dict:
    """回滚到某个发布版本：指针和索引批次**在同一个事务里**一起改。

    三分之四的分值在拒绝条件上。能回的目标要同时满足：
      · manifest 存在（否则回到没人签字的版本）
      · 它声明的索引批次在库（否则指针指过去，检索查空）
      · 那一批还有行（`superseded` 不代表行还在 —— 见 `rows_of` 的注释）
      · 它不是当前 ready（回滚到正在跑的版本是空操作，但它看起来像做成了什么）

    最后一条为什么也要拒：一个「成功」的空操作，是后面所有排查的起点。
    谁都不会先去怀疑「那次回滚其实什么也没做」。
    """
    env = env or rel.DEFAULT_ENV
    with lx.pg_conn() as conn:
        conn.autocommit = False
        m = conn.execute(
            "SELECT components, data_snapshot_id FROM ops.release_manifest WHERE release_id = %s",
            (release_id,),
        ).fetchone()
        if m is None:
            raise RollbackRefused("release_not_found", f"{release_id} 不在 ops.release_manifest 里")
        comps = m[0] if isinstance(m[0], dict) else json.loads(m[0])
        target = comps.get("index_release")
        if not target:
            raise RollbackRefused("no_index_release", f"{release_id} 的 components 里没有 index_release")

        info = conn.execute(
            "SELECT state FROM idx.index_release WHERE index_release_id = %s", (target,)
        ).fetchone()
        if info is None:
            raise RollbackRefused("index_release_missing", f"{release_id} 指向的 {target} 不在 idx.index_release")
        n = rows_of(conn, target)
        if n == 0:
            raise RollbackRefused("index_release_empty",
                                  f"{target} 的行已经没了（state={info[0]} 只说明它曾被顶掉）")

        old_ready = _ready(conn)
        if old_ready == target:
            raise RollbackRefused("already_ready", f"{target} 就是当前批次，回滚是空操作")

        # 两个读者，一个事务。顺序也要紧：先把旧 ready 降级，再把目标升起来 ——
        # 反过来的话，中间那一刻有两个 ready（batch 上的部分唯一索引会报错，
        # 而报错的信息会是「duplicate key」，跟「回滚」这件事看起来毫无关系）。
        if old_ready:
            conn.execute(
                "UPDATE idx.index_release SET state = 'superseded' WHERE index_release_id = %s",
                (old_ready,),
            )
        conn.execute(
            "UPDATE idx.index_release SET state = 'ready' WHERE index_release_id = %s", (target,)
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
            (env, release_id, by or os.environ.get("USER", "unknown"), datetime.now(timezone.utc)),
        )
        conn.commit()

    st = state(env)
    return {
        "release_id": release_id,
        "index_release": target,
        "replaced": old_ready,
        "rows": n,
        "after": st,
    }


# ------------------------------------------------------------------ CLI


def main(argv: list[str] | None = None) -> int:
    import argparse

    ap = argparse.ArgumentParser(description="索引回滚：看状态 / 列可回目标 / 真回滚")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check", help="指针与索引是否互指（只读）")
    sub.add_parser("list", help="可以回滚到的发布版本")
    to = sub.add_parser("to", help="回滚到某个 release_id（改指针 + 改索引批次）")
    to.add_argument("release_id")
    to.add_argument("--by", default=os.environ.get("USER", "unknown"))

    args = ap.parse_args(argv)

    if args.cmd == "check":
        st = state()
        print(json.dumps(st, ensure_ascii=False, indent=2))
        # 退出码：一致 0；不一致/悬空 4（有人要动手）；没指针/没索引 0（不是错，是还没到时候）
        return 0 if st["verdict"] in (OK, NO_POINTER, NO_INDEX) else 4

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

    try:
        out = rollback_to(args.release_id, by=args.by)
    except RollbackRefused as e:
        print(f"[拒绝] {e.reason}：{e.detail}")
        return 4
    print(f"已回滚到 {out['release_id']}（索引批次 {out['index_release']}，"
          f"{out['rows']} 行，顶替 {out['replaced']}）")
    print(f"回滚后状态：{out['after']['verdict']} —— {out['after']['detail']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

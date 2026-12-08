"""DoD：索引回滚 —— 让「superseded 批次是回滚的退路」这句话有门可走。

这个 DoD 存在的理由，是它要验的那个东西**曾经不存在**：

  代码里有七处注释写着「旧批次留着是回滚要用」，而没有任何一行代码能把 ready 切回去。
  唯一可行的回滚办法是手工敲 UPDATE。同时 `checklist` 的「回滚可用」一项
  数的是 `count(state='superseded')` —— 数行数，不是数能力。所以它会永远绿。

这一组条目按「一个声明要被什么打脸才算成立」来排：

  ① 三张表在；有一个 ready 批次。
  ② 造出第二个批次（换编码器名 → 新批次号）。
     **关键断言：旧批次变成 superseded，但它的行还在。**
     如果不先验这一条，后面的「可回」全部建立在假设上 ——
     而 `superseded` 这个词只说明它曾被顶掉，不说明行还在（`m17` 会 TRUNCATE）。
  ③ 造两份 manifest（fixture）：一份指向新批次、一份指向旧批次。
     造 fixture 而不是走 `make_manifest()`，是因为那条路只接受「此刻的 Nessie head」，
     而这里需要一个**指向旧数据版本**的 manifest —— 那种 manifest 正是历史发布留下的样子，
     却没有生成它的合法路径（`make_manifest` 会以 data_index_mismatch 拒绝）。
  ④ 只改指针（`switch_pointer` 的正常用法）→ `state()` 必须判 **drifted**。
     这一条是整个 DoD 的核心：它是「两个读者」这个说法的唯一实证。
     如果这里判 consistent，说明 `state()` 根本没在比两张表，后面的一切都不算。
  ⑤ 四条拒绝：不存在的 release / 批次不在库 / 批次行没了 / 回到当前批次。
     **每条都要额外断言「库一行没动」** —— 一个拒绝了但改了一半的回滚，
     比不拒绝更危险，因为它的错误状态要等下次构建才会暴露。
  ⑥ 真回滚：ready 换到旧批次、指针换到旧 manifest、`state()` 变 consistent，
     并且**检索返回的行带的是旧批次号**。最后这条是「回滚真的生效」的可观察形态：
     只看 state 字段的话，把 UPDATE 写反了也会过。
  ⑦ 可逆：再滚回新批次，一切复原。
  ⑧ `targets()`：能回的都列出来，不能回的带**理由**（不是不出现）。
  ⑨ `data_lag`：回滚之后数据没退这件事必须被报出来，而不是被「回滚成功」盖过去。
  ⑫ 数据侧的判据必须落到**对象**上。这一节先量一件事：同一张表
     `count(*)` 的物理输入是 **0 B**（读的是 manifest 的 record_count，文件都不打开），
     `count(列)` 才真读。不先把这个数量出来，后面所有断言都只是在说「又加了一段代码」。
     然后用**构造输入**验三种失败分得开（missing / mismatch / unreachable），
     并断言真环境里不许是 unreachable —— 配置没生效和配置生效走同一条代码路径时，
     只有结构断言抓得住（坑 87 / 89）。见 `serve/datafiles.py` 与坑 91。

退出码：
  0  全过
  3  环境没起来（PG 连不上 / 表没建 / 索引没建）
  4  有条目没通过
"""

from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import datafiles as df  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import nessie  # noqa: E402
from serve import release as rel  # noqa: E402
from serve import rollback as rb  # noqa: E402
from serve import writers  # noqa: E402
from serve.embedding import HashEmbedder, get_embedder  # noqa: E402

from lakehouse import catalog as _cat  # noqa: E402


def _refs() -> list[dict]:
    """Nessie 的所有引用。⑩ 要断言「打了保护 tag」和「tag 删干净了」——
    这两件事都只能从引用列表看，从 commit 上看不出来。"""
    return _cat.list_refs()

# 测试产物统一前缀。**编码器名也是前缀化的** —— `m15` 用的是 `mock-hash-probe-v1`，
# 如果这里复用同一个名字，两个 DoD 的批次会互相顶替，而症状是
# 「先跑 m15 再跑 m25，m25 的第二批造不出来」，看起来像回滚坏了。
PROBE_MODEL = "mock-hash-rb25-v1"
REL_PREFIX = "rel_verify_m25_"
EVAL_ID = "eval_verify_m25"
ENV = "verify"

results: list[tuple[str, bool, str]] = []

# 起始状态存在模块级：FATAL 分支在 `except` 里，拿不到 main() 的局部变量，
# 而它恰恰是最需要「回滚到开始之前」的那条路径。见文件末尾的注释。
ORIG: dict = {}


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def refused(fn, *a, **kw) -> str:
    try:
        fn(*a, **kw)
        return "<没拒绝>"
    except rb.RollbackRefused as e:
        return e.reason


_UNIT = {"B": 1, "kB": 1024, "MB": 1024 ** 2, "GB": 1024 ** 3}


def physical_input(sql: str) -> float:
    """`EXPLAIN ANALYZE` 里 TableScan 的物理输入字节数。**没有这一行 = 一个字节没读。**

    ⑫ 用它把「为什么需要文件级校验」钉在回归里：同一张表，`count(*)` 的物理输入是 0，
    `count(列)` 不是。判据的强度是可以用一个数字量的，不该只写在注释里。
    """
    cur = df.trino_conn().cursor()
    cur.execute(f"EXPLAIN ANALYZE {sql}")
    text = cur.fetchone()[0]
    m = re.search(r"Physical input: ([\d.]+)\s*(k?M?G?B)\b", text)
    if not m:
        return 0.0
    return float(m.group(1)) * _UNIT.get(m.group(2), 1)


class ProbeEmbedder(HashEmbedder):
    """名字不同、算法相同的第二个编码器 —— 只为一件事：造出第二个批次号。

    批次号哈希的是 `data_release + fingerprint + embedding_model 名`，
    所以换名字是充分条件；算法相同反而更干净（两批的 chunk 集合完全一致，
    回滚前后唯一的区别是批次号）。
    """

    name = PROBE_MODEL


def snapshot() -> dict:
    """库此刻的样子。用来断言「拒绝之后一行没动」。"""
    with lx.pg_conn() as conn:
        ready = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()
        ptr = conn.execute(
            "SELECT release_id FROM ops.release_pointer WHERE env = %s", (ENV,)
        ).fetchone()
        n_rel = conn.execute("SELECT count(*) FROM idx.index_release").fetchone()[0]
    return {
        "ready": ready[0] if ready else None,
        "pointer": ptr[0] if ptr else None,
        "n_index_release": n_rel,
    }


def cleanup(orig: dict | None) -> None:
    """按前缀清，并在最后把 ready 批次恢复成原样。

    顺序不能反：`idx.index_release` 上有「同时只有一个 ready」的偏唯一索引，
    所以「先降级探针批次、再升回原批次」是唯一能过的顺序。
    """
    with lx.pg_conn() as conn:
        conn.execute(
            "DELETE FROM ops.release_pointer WHERE env = %s OR release_id LIKE %s",
            (ENV, REL_PREFIX + "%"),
        )
        conn.execute("DELETE FROM ops.release_manifest WHERE release_id LIKE %s", (REL_PREFIX + "%",))
        conn.execute("DELETE FROM ops.eval_report WHERE eval_report_id = %s", (EVAL_ID,))

        if orig and orig.get("ready"):
            conn.execute(
                "UPDATE idx.index_release SET state = 'superseded' "
                "WHERE state = 'ready' AND index_release_id <> %s",
                (orig["ready"],),
            )
            conn.execute(
                "UPDATE idx.index_release SET state = 'ready' WHERE index_release_id = %s",
                (orig["ready"],),
            )

        # 探针批次连行一起删 —— 它不是「曾经发布过的账」，是本 DoD 的临时脚手架。
        #
        # ── 为什么按 id 前缀也要删一遍 ──
        # 一开始只按 `embedding_model = PROBE_MODEL` 删。但 ⑨ 造的那个 lag 批次
        # 是 `INSERT … SELECT … FROM 原批次`，它**继承了原批次的 embedding_model**
        # （`mock-hash-v1`），于是这条清理条件漏掉它，每次跑 m25 就往库里剩一个
        # 144 行的孤儿批次。症状不是报错，是 `idx.chunk_lexical` 的行数比语料多出一倍，
        # 而「索引变大了」在报告里不显眼 —— 它只像语料在长。
        # 这和 corpus 那边 22 份探针副本是同一个病：**清理条件写的是「我以为它长什么样」**。
        probe = [
            r[0]
            for r in conn.execute(
                "SELECT index_release_id FROM idx.index_release "
                " WHERE embedding_model = %s OR index_release_id LIKE 'irx_verifym25%%'",
                (PROBE_MODEL,),
            ).fetchall()
        ]
        for rid in probe:
            conn.execute("DELETE FROM idx.chunk_lexical WHERE index_release_id = %s", (rid,))
            conn.execute("DELETE FROM idx.chunk_embedding WHERE index_release_id = %s", (rid,))
            conn.execute("DELETE FROM idx.index_release WHERE index_release_id = %s", (rid,))
        conn.commit()


def seed_manifest(conn, release_id: str, index_release: str, data_release: str) -> None:
    """一份最小但形状完整的 manifest：只要求 `components.index_release` 与数据锚点对得上。

    刻意不走 `rel.make_manifest()`：那条路会拿**此刻的** Nessie head 去比，
    于是造不出一份「指向旧数据版本」的 manifest —— 而历史发布留下的一律是那种。
    """
    comps = {
        "catalog": f"nessie@main/{data_release[:12]}",
        "data_snapshot": data_release,
        "data_fingerprint": "verify-m25-fixture",
        "index_release": index_release,
        "embedding_model": PROBE_MODEL,
        "llm_provider": "mock",
    }
    conn.execute(
        """
        INSERT INTO ops.release_manifest
               (release_id, digest, components, data_snapshot_id, eval_report_id, redlines)
        VALUES (%s, %s, %s::jsonb, %s, %s, %s::jsonb)
        """,
        (
            release_id,
            rel.components_digest(comps),
            json.dumps(comps, ensure_ascii=False),
            data_release,
            EVAL_ID,
            json.dumps({"error_rate": 0.02, "p95_latency_ms": 1500, "refusal_rate": 0.15}),
        ),
    )


def main() -> int:
    global ORIG
    orig = ORIG = snapshot()
    print("=" * 74)
    print(f"索引回滚 · 起始状态 ready={orig['ready']} pointer={orig['pointer']}")
    print("=" * 74)

    # 本脚本里所有**真执行**的回滚都注入这个窗口：它验的是三件套本身，不是窗口门。
    #
    # 不注入的后果是这条 DoD 会**随运行时刻红**：整点 daemon 排一个 `ingest_all`，
    # 在 QUEUED → STARTED 之间回滚就被自己的门挡住。那是一种「到期即红」——
    # 而且它红得像功能坏了，实际什么都没坏。
    #
    # 窗口门由 ⑪ 单独验（构造输入 + 真 probe 各一次），所以这里注入不会让任何东西没人看。
    IDLE_WINDOW = {"verdict": writers.IDLE, "runs": [], "queued": [],
                   "heartbeat_age": 30.0, "schedules": [], "will_write": [],
                   "detail": "DoD 注入：假设窗口里没有写入者（窗口本身由 ⑪ 验）",
                   "advice": ""}

    # ---------- ① 环境 ----------
    print("\n① 三张表在，且有一个 ready 批次")
    if orig["ready"] is None:
        print("  [FATAL] 没有 ready 索引批次 —— 先 make index（这一项不该在空库上开跑）")
        return 3
    with lx.pg_conn() as conn:
        have = conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE (table_schema='idx' AND table_name='index_release') "
            "   OR (table_schema='ops' AND table_name IN ('release_manifest','release_pointer'))"
        ).fetchone()[0]
    if not check("idx.index_release + ops.release_manifest + ops.release_pointer 都在", have == 3, f"{have}/3"):
        return 3

    # ---------- ② 造第二个批次 ----------
    print("\n② 造第二个批次（换编码器名），旧批次降级但**行必须还在**")
    cleanup(orig)  # 上一次失败的残留先清掉，否则下面拿到的是半新半旧的状态
    with lx.pg_conn() as conn:
        old_ready = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()[0]
        old_rows_before = rb.rows_of(conn, old_ready)

    built = lx.build(force=True, embedder=ProbeEmbedder())
    new_ready = built.release_id
    check("新批次建成了", built.state == "built", built.summary())
    check("新批次替代了旧批次", new_ready != old_ready, f"{old_ready} → {new_ready}")

    with lx.pg_conn() as conn:
        st = conn.execute(
            "SELECT state FROM idx.index_release WHERE index_release_id = %s", (old_ready,)
        ).fetchone()[0]
        old_rows_after = rb.rows_of(conn, old_ready)
        new_rows = rb.rows_of(conn, new_ready)
    check("旧批次变成 superseded", st == "superseded", f"state={st}")
    # 这一条如果红了，整个「旧批次是退路」的说法就不成立 —— 而 `m17` 的 TRUNCATE
    # 和将来的批次回收都会让它红。红了要改的是 `targets()`/`rollback_to()` 的判据，
    # 不是把这条断言删掉。
    check(
        "旧批次的行还在（superseded ≠ 行没了）",
        old_rows_after == old_rows_before and old_rows_after > 0,
        f"{old_rows_before} → {old_rows_after} 行",
    )
    check("新批次有行", new_rows > 0, f"{new_rows} 行")

    # ---------- ③ manifest fixture ----------
    print("\n③ 造两份 manifest：一份指向新批次，一份指向旧批次")
    with lx.pg_conn() as conn:
        conn.execute(
            "INSERT INTO ops.eval_report (eval_report_id, golden_set_size, metrics, passed, note) "
            "VALUES (%s, 1, %s::jsonb, true, %s) ON CONFLICT (eval_report_id) DO UPDATE "
            "SET golden_set_size = 1, passed = true",
            (EVAL_ID, json.dumps({"note": "verify/m25 造"}), "verify/m25 造"),
        )
        data_new = conn.execute(
            "SELECT data_release_id FROM idx.index_release WHERE index_release_id = %s", (new_ready,)
        ).fetchone()[0]
        data_old = conn.execute(
            "SELECT data_release_id FROM idx.index_release WHERE index_release_id = %s", (old_ready,)
        ).fetchone()[0]
        seed_manifest(conn, REL_PREFIX + "new", new_ready, data_new)
        seed_manifest(conn, REL_PREFIX + "old", old_ready, data_old)
        conn.commit()
    check("两份 manifest 落库", True, f"{REL_PREFIX}new → {new_ready} / {REL_PREFIX}old → {old_ready}")

    # ---------- ④ 只改指针 → 必须判 drifted ----------
    print("\n④ 只改指针（这是 switch_pointer 的日常用法）→ 体检必须判 drifted")
    rel.switch_pointer(REL_PREFIX + "new", "verify/m25", env=ENV)
    st_now = rb.state(ENV)
    check("指针与索引指向同一批时判 consistent", st_now["verdict"] == rb.OK, st_now["detail"])

    rel.switch_pointer(REL_PREFIX + "old", "verify/m25", env=ENV)
    drifted = rb.state(ENV)
    # 这一条是整个 DoD 的核心。只改指针，检索仍然用新批次 ——
    # 两边都不报错，服务自称旧版本、实际发的是新内容。
    check(
        "只改指针不改索引 → drifted（不是 consistent）",
        drifted["verdict"] == rb.DRIFTED,
        drifted["detail"],
    )
    with lx.pg_conn() as conn:
        still_ready = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()[0]
    check(
        "此时代检索引仍在用新批次（证明 drifted 不是笔误，是真的没退）",
        still_ready == new_ready,
        f"ready={still_ready}，指针={REL_PREFIX}old",
    )
    # 清单那一项以前数的是 superseded 行数，所以它在这种情况下判 ok —— 而这是最坏的情况。
    # 断言它现在会翻成 blocked，等于断言「这一项不再是常量」。
    from serve import checklist as cl  # noqa: E402  （重：只在需要的地方 import）

    drift_item = cl.check_rollback(env=ENV)
    check(
        "上线清单的「回滚可用」在 drifted 状态下判 blocked（不再靠数行数）",
        drift_item.verdict == cl.BLOCKED,
        f"{drift_item.verdict}：{drift_item.note[:60]}",
    )

    # ---------- ⑤ 四条拒绝，且库一行没动 ----------
    print("\n⑤ 拒绝的四种理由，各自可区分，且拒绝之后库一行没动")
    with lx.pg_conn() as conn:
        # 造两个「看起来像目标、其实不是」的批次：
        #   fake_missing：manifest 里有、idx 里没有
        #   fake_empty  ：idx 里有、一行都没有（删了行但留了账的形态）
        seed_manifest(conn, REL_PREFIX + "ghost", "irx_verifym25ghost", data_old)
        conn.execute(
            "INSERT INTO idx.index_release (index_release_id, data_release_id, embedding_model, "
            "chunk_count, state) VALUES ('irx_verifym25empty', %s, %s, 0, 'superseded') "
            "ON CONFLICT (index_release_id) DO NOTHING",
            (data_old, PROBE_MODEL),
        )
        seed_manifest(conn, REL_PREFIX + "empty", "irx_verifym25empty", data_old)
        conn.commit()

    before = snapshot()
    cases = [
        (REL_PREFIX + "nope", "release_not_found", "manifest 里根本没有这个 release"),
        (REL_PREFIX + "ghost", "index_release_missing", "manifest 指着的批次不在 idx 表"),
        (REL_PREFIX + "empty", "index_release_empty", "批次在、state=superseded，但一行都没有"),
        (REL_PREFIX + "new", "already_ready", "目标就是当前 ready 批次（成功做成空操作=最坏的结果）"),
    ]
    for rel_id, expect, why in cases:
        got = refused(rb.rollback_to, rel_id, by="verify/m25", env=ENV)
        check(f"拒绝：{why}", got == expect, f"期望 {expect}，实际 {got}")

    after = snapshot()
    check(
        "四次拒绝之后，ready 批次 / 指针 / 批次数都没变",
        before == after,
        f"{before} → {after}",
    )

    # ---------- ⑥ 真回滚 ----------
    print("\n⑥ 真回滚到旧批次：两个读者一起动，且检索真的换了批次")
    # 只测「两个读者」这一层，所以显式 --no-data。
    # 如果这里顺手把数据也退了，⑨「只退两件时 data_lag 必须 True」就永远验不出来 ——
    # 前一条把状态改成「三件齐」，后一条的输入就没了。测试之间互相掩盖比互相依赖更常见。
    out = rb.rollback_to(REL_PREFIX + "old", by="verify/m25", env=ENV, with_data=False,
                        window=IDLE_WINDOW)
    check("回滚后 ready 是旧批次", out["index_release"] == old_ready, f"{out['index_release']}")
    check("回滚后指针是旧 manifest", out["after"]["pointer_release"] == REL_PREFIX + "old",
          str(out["after"]["pointer_release"]))
    check("回滚后体检判 consistent", out["after"]["verdict"] == rb.OK, out["after"]["detail"])
    # 反事实：同一项检查在一致状态下必须判 ok —— 否则上一条的 blocked 就可能是
    # 「这个函数对任何输入都说 blocked」。
    ok_item = cl.check_rollback(env=ENV)
    check(
        "反事实：一致状态下同一项判 ok（不是恒 blocked）",
        ok_item.verdict == cl.OK,
        f"{ok_item.verdict}：{ok_item.note[:60]}",
    )
    with lx.pg_conn() as conn:
        hits = lx.search(conn, "资料库", limit=3)
    # 只看 state 字段的话，把 UPDATE 写反了也会过 —— 所以这里看的是**检索实际用的批次**。
    served = {h["index_release_id"] for h in hits}
    check(
        "检索返回的行带的是旧批次号（回滚真的生效，不是字段好看）",
        served == {old_ready} and bool(hits),
        f"命中 {len(hits)} 条，批次 {served or '—'}",
    )

    # ---------- ⑦ 可逆 ----------
    print("\n⑦ 可逆：再滚回新批次，一切复原")
    back = rb.rollback_to(REL_PREFIX + "new", by="verify/m25", env=ENV, with_data=False,
                          window=IDLE_WINDOW)
    check("再回滚一次成功", back["index_release"] == new_ready, back["index_release"])
    check("复原之后仍然 consistent", back["after"]["verdict"] == rb.OK, back["after"]["detail"])
    with lx.pg_conn() as conn:
        n_ready = conn.execute(
            "SELECT count(*) FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()[0]
    check("两次回滚之后 ready 仍然恰好一个", n_ready == 1, f"{n_ready} 个")

    # ---------- ⑧ targets ----------
    print("\n⑧ 可回目标的清单：能回的列出来，不能回的带理由")
    ts = {t["release_id"]: t for t in rb.targets(ENV)}
    check(
        "旧批次出现在目标里且可用（blocked_by 为空）",
        REL_PREFIX + "old" in ts and ts[REL_PREFIX + "old"]["blocked_by"] is None,
        str(ts.get(REL_PREFIX + "old", {}).get("blocked_by")),
    )
    check(
        "行没了的批次也出现在目标里，但 blocked_by 说得清为什么",
        REL_PREFIX + "empty" in ts and ts[REL_PREFIX + "empty"]["blocked_by"],
        str(ts.get(REL_PREFIX + "empty", {}).get("blocked_by")),
    )
    check(
        "批次不在库的 manifest 也不会被静默略过",
        ts.get(REL_PREFIX + "ghost", {}).get("blocked_by"),
        str(ts.get(REL_PREFIX + "ghost", {}).get("blocked_by")),
    )

    # ---------- ⑨ data_lag：只退两件时，第三件必须显示出来 ----------
    print("\n⑨ 只退两件（--no-data）时，数据那一件必须显示为没退")
    with lx.pg_conn() as conn:
        # 造一个「行都在、但它钉的数据版本不是当前 Nessie head」的批次，然后回过去。
        # 这不是人造的病态输入：**只退两件的每一次回滚都会落到这个形态** ——
        # 索引退回旧版本，而数据往前走。区别只是这个 fixture 把差距放大到不可能忽略。
        conn.execute(
            "INSERT INTO idx.index_release (index_release_id, data_release_id, embedding_model, "
            "chunk_count, state) SELECT 'irx_verifym25lag', %s, embedding_model, chunk_count, "
            "'superseded' FROM idx.index_release WHERE index_release_id = %s "
            "ON CONFLICT (index_release_id) DO NOTHING",
            ("f" * 40, old_ready),
        )
        conn.execute(
            "INSERT INTO idx.chunk_lexical "
            "SELECT 'irx_verifym25lag', chunk_id, asset_id, object_uri, anchor_id, chunk_no, "
            "       char_start, char_end, text, normalized_idents "
            "  FROM idx.chunk_lexical WHERE index_release_id = %s "
            "ON CONFLICT DO NOTHING",
            (old_ready,),
        )
        seed_manifest(conn, REL_PREFIX + "lag", "irx_verifym25lag", "f" * 40)
        conn.commit()

    lag = rb.rollback_to(REL_PREFIX + "lag", by="verify/m25", env=ENV,
                         with_data=False, window=IDLE_WINDOW)["after"]
    check("state() 里有 data_lag 这一档", isinstance(lag.get("data_lag"), bool),
          f"data_lag={lag.get('data_lag')}")
    check(
        "指定 --no-data → data_lag 必须为 True",
        lag.get("data_lag") is True,
        f"索引钉 {str(lag.get('pinned_data_release'))[:12]} / 主分支 {str(lag.get('live_data_release'))[:12]}",
    )
    # 一样重要：不一致要说出来，但**不能把 verdict 也变成红** ——
    # 指针和索引确实互指了（回滚本身是成功的），错的是「数据也退了」这个假设。
    # 把两者合成一个红，下一个人会去修本来正确的那一半。
    check(
        "但仍判 consistent（回滚本身成功了；错的是「数据也退了」这个假设）",
        lag["verdict"] == rb.OK,
        lag["verdict"],
    )
    check(
        "parts 里 data 明确是 False，不是「没提」",
        lag.get("parts", {}).get("data") is False,
        str(lag.get("parts")),
    )
    check(
        "detail 说清「怎么修」，而不是只说「有缺口」",
        "svc-rollback" in lag["detail"],
        lag["detail"][:80],
    )

    # ---------- ⑩ 三件套：数据也退 ----------
    print("\n⑩ 三件一起退：Nessie main 真的移动，且移得回来")
    #
    # 这一段要证明的是「数据侧能退」，而它最容易变成一句口号。
    # 判据必须避开「assign 返回 204」—— 那只是说引用改了，不说服务读得出来，
    # 也不说真的指到了你以为的地方。所以断言的是三件互指：
    #     idx.index_release.data_release_id == manifest.data_snapshot == nessie.head()
    orig_head = nessie.head()
    hist = nessie.log(60)
    # 取一个有点距离、但还在历史里的 commit：太近测不出「动了」，太远可能表还没建。
    d_old = hist[30]["hash"] if len(hist) > 30 else orig_head
    guard_tags_before = {r["name"] for r in _refs() if r["type"] == "TAG"}
    try:
        with lx.pg_conn() as conn:
            conn.execute(
                "INSERT INTO idx.index_release (index_release_id, data_release_id, embedding_model, "
                "chunk_count, state) SELECT 'irx_verifym25tri', %s, embedding_model, chunk_count, "
                "'superseded' FROM idx.index_release WHERE index_release_id = %s "
                "ON CONFLICT (index_release_id) DO NOTHING",
                (d_old, old_ready),
            )
            conn.execute(
                "INSERT INTO idx.chunk_lexical "
                "SELECT 'irx_verifym25tri', chunk_id, asset_id, object_uri, anchor_id, chunk_no, "
                "       char_start, char_end, text, normalized_idents "
                "  FROM idx.chunk_lexical WHERE index_release_id = %s "
                "ON CONFLICT DO NOTHING",
                (old_ready,),
            )
            seed_manifest(conn, REL_PREFIX + "tri", "irx_verifym25tri", d_old)
            conn.commit()

        out = rb.rollback_to(REL_PREFIX + "tri", by="verify/m25", env=ENV, with_data=True,
                             window=IDLE_WINDOW)
        after = out["after"]

        check("回滚结论是 complete（三件都动了）", out["outcome"] == "complete", out["outcome"])
        # 第三件的验收现在有两关：真读一列 + 逐个 HEAD。三件套真跑时它必须也跑，
        # 否则「文件级校验」就只活在一个谁也不会调用的函数里。
        check("数据侧的文件级校验跟着三件套一起跑了，且通过",
              (out.get("data") or {}).get("objects") == df.OK,
              str((out.get("data") or {}).get("objects")))
        check("数据侧真移动了 —— nessie.head() 变成 manifest 记的那个 commit",
              nessie.head() == d_old, f"{nessie.head()[:12]} vs {d_old[:12]}")
        check("退完之后 data_lag 变 False（三件互指，不再是「已知缺口」）",
              after.get("data_lag") is False, str(after.get("data_lag")))
        # window 那一项**不是三件套之一**：它描述的是回滚当时的环境，不是一个改动。
        # 不过滤掉它的话，这条断言会随「窗口里有没有写入者」在 3 项 / 4 项之间跳 ——
        # 那正是「到期即红」的写法，而它红得完全不像环境问题。
        trio = [p["part"] for p in out["parts"]
                if p["part"] != "window" and p["result"] == "ok"]
        check("三件套逐件都是 ok（window 由 ⑪ 单独验，不混进来）",
              trio == ["index", "pointer", "data"],
              str([(p["part"], p["result"]) for p in out["parts"]]))
        tag_after = {r["name"] for r in _refs() if r["type"] == "TAG"} - guard_tags_before
        check("回滚前自动打了保护 tag（回程票）", len(tag_after) == 1, str(tag_after))

        # 账要记全：三件的 before/after 都在，不是只有一个 success
        hs = rb.history(env=ENV, limit=5)
        rec = next((h for h in hs if h["to_release"] == REL_PREFIX + "tri"), None)
        check("回滚账里有一条，且 outcome=complete",
              rec is not None and rec["outcome"] == "complete", str(rec and rec["outcome"]))
        check("账里记了数据侧的 from → to",
              rec is not None and rec["parts"] and
              any(p["part"] == "data" and d_old[:12] in p["detail"] for p in rec["parts"]),
              str(rec and [p["detail"][:40] for p in rec["parts"]]))
    finally:
        # 恢复现场：数据回原位、tag 删掉。**这一段必须自己保证不依赖断言结果**，
        # 否则⑩一红，整个 Nessie 就停在旧 commit 上，后面的 DoD 会红得莫名其妙。
        if nessie.head() != orig_head:
            nessie.assign(orig_head, expected=nessie.head())
        for name in {r["name"] for r in _refs() if r["type"] == "TAG"} - guard_tags_before:
            try:
                _cat.delete_ref(name, kind="tag")
            except Exception:  # noqa: BLE001
                pass

    check("现场已恢复：main 回到原来的 commit", nessie.head() == orig_head,
          f"{nessie.head()[:12]} vs {orig_head[:12]}")

    # 两条拒绝：数据侧的两类「不该退」各有各的名字
    print("\n⑩b 数据侧的两条拒绝")
    with lx.pg_conn() as conn:
        seed_manifest(conn, REL_PREFIX + "ghostdata", "irx_verifym25lag", "a" * 64)
        conn.commit()
    try:
        rb.rollback_to(REL_PREFIX + "ghostdata", by="verify/m25", env=ENV, with_data=True)
        check("退到一个不在历史里的 commit 会被拒", False, "<没拒绝>")
    except rb.RollbackRefused as e:
        check("退到一个不在历史里的 commit 会被拒（assign 不校验可达性）",
              e.reason == "data_not_in_history", e.reason)
    check("被拒之后 main 没动", nessie.head() == orig_head, nessie.head()[:12])

    # ---------- ⑪ 回滚窗口：执行者之外还有谁可能写 ----------
    print("\n⑪ 回滚窗口：执行者以外还有谁可能写")

    # 纯函数部分全部用构造输入。为什么不真起一个 run：那要么慢（等排程），
    # 要么最后没人验 —— 而这一组的核心恰恰是「判定有没有写对」。
    sched = [{"name": "ingest_all_hourly", "status": "DECLARED_IN_CODE"}]
    stopped = [{"name": "ingest_all_hourly", "status": "STOPPED"}]

    w_sched = writers.classify(runs=[], heartbeat_age=30.0, schedules=sched)
    check("DECLARED_IN_CODE 的 schedule **算会跑**",
          w_sched["verdict"] == writers.SCHEDULED,
          f"{w_sched['verdict']}（判据写成 status == RUNNING 的话这里会是 idle，"
          f"而本地正是这个状态 —— 门永远不响）")
    check("会跑的 schedule 名字被列出来（不是只说一句「有人写」）",
          w_sched["will_write"] == ["ingest_all_hourly"], str(w_sched["will_write"]))

    w_stopped = writers.classify(runs=[], heartbeat_age=30.0, schedules=stopped)
    check("全部 STOPPED 且心跳新鲜 → idle（daemon 活着不等于有人写）",
          w_stopped["verdict"] == writers.IDLE, w_stopped["verdict"])

    for st in ("STARTING", "STARTED", "CANCELING"):
        w = writers.classify(runs=[{"run_id": "r", "status": st, "job_name": "ingest_all"}],
                             heartbeat_age=30.0, schedules=sched)
        check(f"{st} 的 run 算「正在写」（硬冲突）", w["verdict"] == writers.BUSY, w["verdict"])

    # QUEUED 单独一档，这是跑这一组时真撞出来的：整点 daemon 排了一个 run，
    # 在 QUEUED → STARTED 之间回滚被自己的门挡住 —— 挡得对，但结论错了，
    # 排队中的 run 一行都还没写。而队列会堵（max_concurrent_runs=1），
    # 一个卡住的 QUEUED 如果算硬冲突，**回滚就永远做不了**。
    w_queued = writers.classify(
        runs=[{"run_id": "r", "status": "QUEUED", "job_name": "ingest_all"}],
        heartbeat_age=30.0, schedules=sched)
    check("QUEUED 不算「正在写」，单独一档（否则卡住的队列把回滚锁死）",
          w_queued["verdict"] == writers.WAITING, w_queued["verdict"])

    w_stale = writers.classify(runs=[], heartbeat_age=writers.STALE_SECS + 60, schedules=sched)
    check("心跳过期 → stale（daemon 可能正在重启，不能当没人写）",
          w_stale["verdict"] == writers.STALE,
          f"{w_stale['verdict']}，阈值 {writers.STALE_SECS:.0f}s")

    w_none = writers.classify(runs=[], heartbeat_age=None, schedules=sched)
    check("从来没有心跳 → idle（没有 daemon，就没有人来执行 schedule）",
          w_none["verdict"] == writers.IDLE, w_none["verdict"])

    # ---------- 真探一次：此刻这台机器到底谁在写 ----------
    real = writers.probe()
    check("真跑一次 probe() 能给出结论（读不到会是 unknown，那也是一句话）",
          real["verdict"] in (writers.BUSY, writers.WAITING, writers.SCHEDULED,
                              writers.STALE, writers.IDLE, writers.UNKNOWN),
          f"{real['verdict']} / {real['detail'][:60]}")
    check("schedules 名单里只有 schedule —— sensor（alert_on_run_failure）不算",
          not any(s["name"] == "alert_on_run_failure" for s in real["schedules"]),
          str([s["name"] for s in real["schedules"]]))

    # ---------- 有 run 在跑时，回滚必须被拒，且**库里一行没动** ----------
    busy = {**real, "verdict": writers.BUSY, "will_write": ["ingest_all_hourly"],
            "detail": "构造：一个 run 正在跑", "advice": "等它跑完",
            "runs": [{"run_id": "x", "status": "STARTED", "job_name": "ingest_all"}]}
    # 目标**必须自己挑一个合法的**：`_check_target` 在窗口检查之前跑，
    # 拿一个已经是 ready 的目标去测，命中的是 `already_ready` —— 那条拒绝更早，
    # 而且它更该先说（目标错了就换个目标，跟有没有 run 在跑无关）。
    # 这不是缺陷，是优先级：**先问「你要去哪」，再问「路上有没有人」**。
    tgt = next((t for t in rb.targets(env=ENV)
                if t["blocked_by"] is None and not t["is_ready"]), None)
    before_busy = snapshot()
    if tgt is None:
        check("有一个可回的非 ready 目标用来测门", False, "没有可用目标")
    else:
        try:
            rb.rollback_to(tgt["release_id"], by="verify/m25", env=ENV,
                           with_data=False, window=busy)
            check("有 run 正在跑时回滚被拒", False, "<没拒绝>")
        except rb.RollbackRefused as e:
            check("有 run 正在跑时回滚被拒，reason=writer_busy",
                  e.reason == "writer_busy", f"{e.reason}（目标 {tgt['release_id']}）")
    after_busy = snapshot()
    check("被拒之后 ready 与指针都没动 —— 拒绝必须是零写入",
          after_busy["ready"] == before_busy["ready"]
          and after_busy["pointer"] == before_busy["pointer"],
          f"{before_busy} → {after_busy}")

    # ---------- 窗口状态要进账，不能只在当场打印一行 ----------
    # 做法：带一份「整点会有人写」的窗口真跑一次回滚，然后看账里写的是什么。
    # 只断言「parts 里有 window」是不够的 —— 那样把它写成 ok 也会过，
    # 而「有写入者却记成 ok」正是坑 76 的那句「报告还写着 complete」。
    sched_window = {**real, "verdict": writers.SCHEDULED,
                    "will_write": ["ingest_all_hourly"],
                    "detail": "SCHEDULER 心跳 5s 前还在，且 ingest_all_hourly 不是 STOPPED"
                              " —— 下一个整点会写 main",
                    "advice": ""}
    if tgt is not None:
        rb.rollback_to(tgt["release_id"], by="verify/m25", env=ENV,
                       with_data=False, window=sched_window)
    hs = rb.history(env=ENV, limit=1)
    rec = hs[0] if hs else None
    win = next((p for p in (rec or {}).get("parts", []) if p["part"] == "window"), None)
    check("回滚账里有 window 这一项", win is not None,
          str(rec and [p["part"] for p in rec["parts"]]))
    check("有写入者时 window 记的是 warn（不是 ok、也不是 failed）",
          win is not None and win["result"] == "warn", str(win))
    check("window 的 detail 说清是谁会写，不是一句「有风险」",
          win is not None and "ingest_all_hourly" in win["detail"], str(win and win["detail"]))

    # ---------- ⑫ 数据侧的第二关：判据必须落到对象上 ----------
    print("\n⑫ 文件级校验：assign 之后，manifest 说的那批 parquet 还在不在")
    #
    # 这一节存在的理由，是原来那个判据**比它想表达的意思弱一格**：
    # `SELECT count(*)` 读的是 manifest 里的 record_count，一个字节都不读。
    # 所以先量这一件事，再验新加的关卡本身 —— 顺序不能反：
    # 不先证明旧判据是空的，后面所有断言都只是在说「又加了一段代码」。
    pi_star = physical_input("SELECT count(*) FROM iceberg.silver.doc_chunk")
    pi_col = physical_input("SELECT count(chunk_id) FROM iceberg.silver.doc_chunk")
    check("count(*) 的物理输入是 0 —— 它读的是元数据，不是文件", pi_star == 0, f"{pi_star} B")
    check("count(列) 的物理输入 > 0 —— 这才是「真读了一次」", pi_col > 0, f"{pi_col} B")

    cur = df.trino_conn().cursor()
    phys = {t: df.resolve(cur, "silver", t) for t, _ in df.LOGICAL}
    check("两张逻辑表都解析到了物理表（$files 挂不到视图上）",
          all(len(v) == 1 for v in phys.values()), str(phys))
    # 物理表名带 SQLMesh 的版本号 —— 这一条断言防的是「解析写死成某个具体名字」：
    # 那样今天绿、下次 plan 一换物理表就悄悄失效，而症状是「文件校验永远通过」。
    check("物理表名带版本号（换 commit 就换名字，不能写死）",
          all(re.search(r"__\d+$", v[0][1]) for v in phys.values()), str(phys))

    r = df.check()
    check("真环境里文件级校验通过，且不是 unreachable",
          r["verdict"] == df.OK, f"{r['verdict']}: {r['detail'][:110]}")
    check("HEAD 成功数 == manifest 声明的文件数", r["checked"] == r["files"],
          f"{r['checked']}/{r['files']}")
    check("读到的字节数 > 0", r["bytes"] > 0, f"{r['bytes']} B")

    # 三种失败用**构造输入**证，不拿真数据去造病态现场 ——
    # 真删一个 parquet 要能恢复，而那正好是这次要防的事故。
    sample = df.manifest_files(cur, *phys["doc_chunk"][0])[0]
    got, _ = df.head([{**sample, "path": sample["path"] + ".gone"}])
    check("桶里没有的对象判 missing（不是异常、也不是 ok）",
          bool(got) and got[0]["state"] == df.MISSING, str(got[:1]))
    got, _ = df.head([{**sample, "bytes": sample["bytes"] + 1}])
    check("大小不符判 mismatch，并把两个数都报出来",
          bool(got) and got[0]["state"] == df.MISMATCH
          and got[0]["actual"] == sample["bytes"], str(got[:1]))
    bad = {**df.io_properties(), "s3.endpoint": "http://127.0.0.1:1"}
    got, err = df.head([sample], props=bad)
    check("连不上时不装成 ok —— 单独一档，不混进「数据坏了」", err is not None, str(err)[:80])
    out = df.check(props=bad)
    # 「不拦」和「不管」是两件事：拦回滚会让一次成功的回滚因为探针没电而退回，
    # 但 verdict 必须说出真相，否则坑 87 换个地方重演。
    check("unreachable 不拦回滚（数据已经真读过一次），但 verdict 要说出来",
          out["ok"] is True and out["verdict"] == df.UNREACHABLE,
          f"ok={out['ok']} verdict={out['verdict']}")
    check("没电的时候 detail 里带 endpoint —— 否则分不清是配错还是数据坏",
          "127.0.0.1:1" in out["detail"], out["detail"][:90])

    # 还有一条路会挂：视图定义换了写法（SQLMesh 改名 / 加了 CTE），解析不出物理表。
    # 它必须判 unresolved 而不是 unreadable —— 后者是「数据坏了」，会拦回滚，
    # 于是探针自己的解析器一改，就有一批本来该成功的回滚被拒。
    real_mf = df.manifest_files
    df.manifest_files = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("解析炸了"))
    try:
        broken = df.check()
    finally:
        df.manifest_files = real_mf
    check("解析 / $files 挂掉时判 unresolved（探针侧），不判 unreadable（数据侧）",
          broken["verdict"] == df.UNRESOLVED and broken["ok"] is True,
          f"{broken['verdict']} ok={broken['ok']}")

    # ---------- 收尾 ----------
    cleanup(orig)
    restored = snapshot()
    check(
        "收尾之后库回到起始状态",
        restored["ready"] == orig["ready"] and restored["pointer"] == orig["pointer"],
        f"{restored}",
    )

    print("\n" + "=" * 74)
    bad = [r for r in results if not r[1]]
    print(f"{len(results) - len(bad)}/{len(results)} 通过")
    if bad:
        print("\n未通过：")
        for label, _, detail in bad:
            print(f"  · {label}" + (f"\n    {detail}" if detail else ""))
        return 4
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as e:  # noqa: BLE001 —— 中途炸掉也要把库恢复原样，否则下一项会红得莫名其妙
        print(f"\n[FATAL] {type(e).__name__}: {e}")
        # ── 用「起始状态」恢复，而不是「此刻的状态」──
        # 这里原来是 `cleanup(snapshot())`。它有个致命前提：此刻的 ready 是正常的。
        # 而 ⑨⑩ 中途炸掉时，此刻的 ready 恰恰是**探针批次**，于是 cleanup 先把探针删了，
        # 再按快照把它「升回 ready」—— UPDATE 命中 0 行，库里就一个 ready 都没有了。
        # 症状不在 m25 里：下一个跑 m13/m14 的 DoD 会红成一片，而它们什么都没改。
        # **恢复动作的输入必须是「回滚前的样子」，不是「现在什么样」。**
        try:
            cleanup(ORIG)
        except Exception:  # noqa: BLE001
            pass
        raise SystemExit(5) from e

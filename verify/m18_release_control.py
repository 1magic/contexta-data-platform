"""DoD：发布控制面骨架（计划 B15）—— manifest 生成与指针切换。

B15 的验收写的是两条：

    缺评测证据时 manifest 拒绝生成
    改指针后服务下一次请求即生效，不重启

第二条容易验（改一下再查一次）。**第一条才是这一层的全部意义**，而它最容易做成摆设：
写个 `if not eval_report_id: raise` 就「通过」了，但那个条件永远不会触发，
因为它从来没在真实数据上被触发过一次。

所以这一组的大部分条目在验**拒绝**：不是「给齐了就放行」，
而是「缺这一项会挡住、缺那一项会挡住、给一份假证据也会挡住」。

  ① 三张表在、且数据侧零权限（新增 ops 表最容易手滑 GRANT —— 那等于
     允许一个数据任务决定线上用哪一版）。
  ② **当前状态下必然拒绝**：这个项目还没有标注评测集（见 ADR 0005），
     所以不传 eval_report_id 时 manifest 必须生成不出来。
     这一条在补出评测集之前**一直会绿**，它红了才说明有人在绕过。
  ③ 空报告（golden_set_size=0 且 passed=true）也要拒绝 ——
     这是最常见的形式主义：建一条记录、指标写 0、passed 写 true。
  ④ 评了没过（passed=false）拒绝。
  ⑤ 红线缺项拒绝；阈值非正数拒绝（`error_rate: 0` 是「永远不触发」的假红线）。
  ⑥ 全齐才生成；同一份组件两次生成 digest 必须相同。
  ⑦ **跨仓配对**（计划 §4.4，这是全项目唯一要同时看两边的地方）：
     造一条索引批次、它的 data_release_id 与当前数据版本不一致 → 必须拒绝。
     反事实：把两边对齐之后同一份输入能过 —— 证明拒绝是「发现不一致」，
     不是「这个函数总是拒」。
  ⑧ 指针：切到 A、切到 B、切回 A，每次 `current_pointer()` 立刻反映。
     回滚和发布走同一个函数 —— 回滚不是一条特权路径。
  ⑨ 指针指向不存在的 manifest → 拒绝（外键会拦，但要在应用层给出可读的理由）。
  ⑩ **不重启就生效**：起一个真实服务，改指针，下一次请求看到的是新版本。
     这条如果实现成「启动时读一次放全局变量」，它也会绿（因为进程没重启）——
     所以额外要求：改之前的那次响应与改之后的那次响应必须**不同**。

退出码：
  0  全过
  3  环境没起来（PG / 表没建 / 服务起不来）
  4  有条目没通过
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import lexical_index as lx  # noqa: E402
from serve import release as rel  # noqa: E402

API_PORT = int(os.environ.get("CONTEXTA_VERIFY_REL_PORT", "8769"))
API_BASE = f"http://127.0.0.1:{API_PORT}"

# 测试产物统一前缀，收尾时按前缀清理，不碰真实发布记录。
EVAL_PREFIX = "eval_verify_"
REL_PREFIX = "rel_verify_"
ENV = "verify"

GOOD_REDLINES = {"error_rate": 0.02, "p95_latency_ms": 1500, "refusal_rate": 0.15}

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def refused(fn, *a, **kw) -> str:
    """调用一次，期望它抛 ManifestRefused。返回 reason；没抛就返回 '<没拒绝>'。"""
    try:
        fn(*a, **kw)
        return "<没拒绝>"
    except rel.ManifestRefused as e:
        return e.reason


def get_json(path: str) -> dict:
    with urllib.request.urlopen(API_BASE + path, timeout=20) as r:
        return json.loads(r.read())


def wait_ready(proc: subprocess.Popen, seconds: float = 40.0) -> bool:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if proc.poll() is not None:
            return False
        try:
            with urllib.request.urlopen(API_BASE + "/healthz", timeout=2):
                return True
        except Exception:  # noqa: BLE001
            time.sleep(0.3)
    return False


def cleanup() -> None:
    """删掉本次 DoD 造的所有东西。按前缀删，绝不清表。"""
    with lx.pg_conn() as conn:
        conn.execute(
            "DELETE FROM ops.release_pointer WHERE release_id LIKE %s OR env = %s",
            (REL_PREFIX + "%", ENV),
        )
        conn.execute("DELETE FROM ops.release_manifest WHERE release_id LIKE %s", (REL_PREFIX + "%",))
        conn.execute("DELETE FROM ops.eval_report WHERE eval_report_id LIKE %s", (EVAL_PREFIX + "%",))
        conn.execute(
            "DELETE FROM idx.index_release WHERE index_release_id LIKE 'irx_verifyfake%'"
        )
        conn.commit()


def seed_eval(conn, name: str, size: int, passed: bool, metrics: dict | None = None,
              *, index_release: str | None = None, llm_name: str | None = None,
              judge_name: str | None = None) -> str:
    """造一份假报告。

    `index_release` / `llm_name` / `judge_name` 是 2026-12-09 加的可选参数（迁移 0022）——
    因为 `check_eval_evidence()` 现在会问「这份证据为谁作证」，而**不知道**的答案
    是「拒绝」。所以每个用例都得显式声明自己要造的是哪种报告：
      · 什么都不传 = 一份不知道评了哪批的报告（用来验 unversioned 被拒）
      · `llm_name="deepseek:replay"` = 回放报告（用来验 replayed 被拒）
      · 传了当前 ready = 能过门的那份
    默认全 `None` 而不是自动填当前 ready：**默认值会让人忘记自己造的是哪一种**，
    而这一组测试的全部意义就是区分它们。
    """
    eid = EVAL_PREFIX + name
    conn.execute(
        "INSERT INTO ops.eval_report "
        "    (eval_report_id, golden_set_size, metrics, passed, note, "
        "     index_release, llm_name, judge_name) "
        "VALUES (%s, %s, %s::jsonb, %s, %s, %s, %s, %s) ON CONFLICT (eval_report_id) DO UPDATE "
        "SET golden_set_size = EXCLUDED.golden_set_size, passed = EXCLUDED.passed, "
        "    metrics = EXCLUDED.metrics, index_release = EXCLUDED.index_release, "
        "    llm_name = EXCLUDED.llm_name, judge_name = EXCLUDED.judge_name",
        (eid, size, json.dumps(metrics or {}, ensure_ascii=False), passed, "verify/m18 造",
         index_release, llm_name, judge_name),
    )
    conn.commit()
    return eid


def main() -> int:
    print("=" * 78)
    print("DoD · 发布控制面骨架（B15）")
    print("=" * 78)

    try:
        with lx.pg_conn() as conn:
            conn.execute("SELECT 1")
    except Exception as e:  # noqa: BLE001
        print(f"\n[环境] PG 连不上：{type(e).__name__}: {e}")
        return 3

    # ── ① 表与权限 ──────────────────────────────────────────────────
    print("\n① 三张表在，且数据侧零权限")
    with lx.pg_conn() as conn:
        have = conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = 'ops' AND table_name IN "
            "('release_manifest', 'release_pointer', 'eval_report')"
        ).fetchone()[0]
        if not check("ops.release_manifest / release_pointer / eval_report 都在", have == 3, f"{have}/3"):
            return 3
        for tbl in ("ops.release_manifest", "ops.release_pointer", "ops.eval_report"):
            priv = conn.execute(
                "SELECT has_table_privilege('contexta_model', %s, 'SELECT'),"
                "       has_table_privilege('contexta_model', %s, 'INSERT'),"
                "       has_table_privilege('contexta_model', %s, 'UPDATE')",
                (tbl, tbl, tbl),
            ).fetchone()
            check(f"contexta_model 对 {tbl} 无任何权限", priv == (False, False, False), str(priv))

    cleanup()

    # ── ② 当前状态必然拒绝 ──────────────────────────────────────────
    print("\n② 没有评测证据 → manifest 拒绝生成（这一条是本层的全部意义）")
    reason = refused(rel.make_manifest, None, GOOD_REDLINES)
    check(
        "不给 eval_report_id 时拒绝，理由是可区分的 no_eval_evidence",
        reason == "no_eval_evidence",
        f"实际 {reason}",
    )

    # ── ③④ 假证据也要拒绝 ─────────────────────────────────────────
    print("\n③④ 假证据：空报告 / 没通过，都要拒绝")
    with lx.pg_conn() as conn:
        empty_id = seed_eval(conn, "empty", 0, True)
        failed_id = seed_eval(conn, "failed", 40, False)

    check(
        "空报告（size=0 但 passed=true）被拒 —— 最常见的形式主义",
        refused(rel.make_manifest, empty_id, GOOD_REDLINES) == "eval_report_empty",
    )
    check(
        "评了没过（passed=false）被拒",
        refused(rel.make_manifest, failed_id, GOOD_REDLINES) == "eval_report_failed",
    )
    check(
        "不存在的报号被拒",
        refused(rel.make_manifest, EVAL_PREFIX + "nope", GOOD_REDLINES) == "eval_report_missing",
    )

    # ── ⑤ 红线 ─────────────────────────────────────────────────────
    print("\n⑤ 红线：缺项 / 非正数都要拒绝")
    with lx.pg_conn() as conn:
        # 这份「好报告」必须钉在**当前 ready 批次**上 —— 0022 之后，一份不知道
        # 自己评了哪批的报告会被 `eval_report_unversioned` 拒。那是它该做的事，
        # 不是测试要绕开的障碍：测试数据得跟着契约走。
        cur_ready = lx.ready_index(conn)
        good_id = seed_eval(conn, "good", 40, True, {"top5": 0.92},
                            index_release=cur_ready, llm_name="deepseek",
                            judge_name="deepseek:combo")
    check(
        "只给一半红线 → 拒绝（缺 refusal_rate）",
        refused(rel.make_manifest, good_id, {"error_rate": 0.02, "p95_latency_ms": 1500})
        == "redlines_incomplete",
    )
    check(
        "阈值非正数 → 拒绝（error_rate: 0 是永远不触发的假红线）",
        refused(
            rel.make_manifest,
            good_id,
            {"error_rate": 0, "p95_latency_ms": 1500, "refusal_rate": 0.15},
        )
        == "redlines_invalid",
    )

    # ── ⑥ 齐全才生成 ────────────────────────────────────────────────
    print("\n⑥ 六组件齐 + 证据通过 + 红线合法 → 生成，且 digest 稳定")
    try:
        m1 = rel.make_manifest(good_id, GOOD_REDLINES, release_id=REL_PREFIX + "a")
    except rel.ManifestRefused as e:
        check("齐全时能生成 manifest", False, f"{e.reason}: {e.detail}")
        cleanup()
        return 4
    check("齐全时能生成 manifest", m1["release_id"] == REL_PREFIX + "a", m1["release_id"])
    check(
        f"六个组件都在（{', '.join(rel.COMPONENTS)}）",
        all(str(m1["components"].get(k) or "").strip() for k in rel.COMPONENTS),
        json.dumps(m1["components"], ensure_ascii=False),
    )
    again = rel.make_manifest(good_id, GOOD_REDLINES, release_id=REL_PREFIX + "b")
    check(
        "同一份组件两次生成，digest 相同（组件集合的标识是内容，不是时间）",
        again["digest"] == m1["digest"],
        f"{again['digest']} vs {m1['digest']}",
    )
    check(
        "两个 release_id 不同但 digest 相同 —— 说明组件没变（重发也是留痕的）",
        again["release_id"] != m1["release_id"],
    )

    # ── ⑦ 跨仓配对 ─────────────────────────────────────────────────
    print("\n⑦ 跨仓配对（计划 §4.4 —— 全项目唯一要同时看两边的地方）")
    with lx.pg_conn() as conn:
        real_snapshot = conn.execute(
            "SELECT data_release_id FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()[0]
        # 造一条「数据版本对不上」的索引批次。这是「数据退了、索引没退」的静态形态 ——
        # 系统不报错、引用还能点开、评测还能过，但答案建立在已撤回的内容上。
        conn.execute(
            """
            INSERT INTO idx.index_release
                   (index_release_id, data_release_id, embedding_model, chunk_count, state)
            VALUES ('irx_verifyfake0000001', %s, 'mock-hash-v1', 0, 'superseded')
            ON CONFLICT (index_release_id) DO UPDATE SET data_release_id = EXCLUDED.data_release_id
            """,
            ("0" * 40,),
        )
        conn.commit()
        # ⑦ 用的报告必须钉在**那个假批次**上。否则它会先被 ⑨ 的
        # `eval_report_stale` 拦下，测到的就不是「跨仓配对」了。
        # **一条测试只该有一个失败理由** —— 两个闸叠在一起时，红了之后
        # 第一件事是猜哪一层坏了，而猜错的代价是去修本来正确的那一半。
        fake_ev = seed_eval(conn, "fakebatch", 40, True, {"top5": 0.92},
                            index_release="irx_verifyfake0000001",
                            llm_name="deepseek", judge_name="deepseek:combo")

    check(
        "索引钉的数据版本与当前数据不一致 → 拒绝（data_index_mismatch）",
        refused(
            rel.make_manifest, fake_ev, GOOD_REDLINES, release_id=REL_PREFIX + "bad",
            index_release_id="irx_verifyfake0000001",
        )
        == "data_index_mismatch",
    )
    # 反事实：把同一个函数对准真实的 ready 批次，它必须能过 ——
    # 否则上一条的「拒绝」就可能是「这个函数对任何输入都拒」。
    check(
        f"反事实：对准真实的 ready 批次（{real_snapshot[:10]}）能过",
        refused(rel.make_manifest, good_id, GOOD_REDLINES, release_id=REL_PREFIX + "c")
        == "<没拒绝>",
    )

    # ── ⑨ 证据必须为「这一批 + 这次真跑」作证 ──────────────────────
    print("\n⑨ 证据的两个新问题：评的是哪批（对象）、有没有真跑（尺子）")
    #
    # 这两条是 2026-12-09 查回滚漂移时顺带发现的，当时都**不报错**：
    #   ① 回放报告能当发布证据 —— `baseline()` 靠后缀把回放和真实隔开，
    #      但发布门那条路没堵，三个旧条件全过；
    #   ② 报告不记它评的是哪个索引批次 —— 于是「用 A 批次的证据发 B 批次」
    #      查不出来，`checklist` 还判「评测证据 ✓」。
    # 这一组把两条都钉死，并且**反事实必须真造一次**（不靠注释声明）。
    #
    # 17:05 收紧：判据从「拒绝 `:replay`」改成「只认 live」。上午我以为
    # `:record` 是真跑了顺手写盘，所以放它过；实际 `record` 是**增量补缺**
    # —— 已有的键读盘、只有缺的才真调，报告的数字是混合来源。
    # 下面 `recorded` 那条从「必须放行」翻成「必须拒绝」，就是这个纠正的落点。
    with lx.pg_conn() as conn:
        replay_llm = seed_eval(conn, "replay_llm", 40, True, {"top5": 0.92},
                               index_release=cur_ready, llm_name="deepseek:replay",
                               judge_name="deepseek:combo")
        replay_judge = seed_eval(conn, "replay_judge", 40, True, {"top5": 0.92},
                                 index_release=cur_ready, llm_name="deepseek",
                                 judge_name="deepseek:combo:replay")
        unversioned = seed_eval(conn, "unversioned", 40, True, {"top5": 0.92},
                                llm_name="deepseek", judge_name="deepseek:combo")
        stale = seed_eval(conn, "stale", 40, True, {"top5": 0.92},
                          index_release="irx_verifyfake0000001",
                          llm_name="deepseek", judge_name="deepseek:combo")
        recorded = seed_eval(conn, "recorded", 40, True, {"top5": 0.92},
                             index_release=cur_ready, llm_name="deepseek:record",
                             judge_name="deepseek:record:combo")

    check(
        "回放报告（生成侧带 :replay）被拒 —— 它证明的是夹具那次，不是此刻的系统",
        refused(rel.make_manifest, replay_llm, GOOD_REDLINES) == "eval_report_not_live",
    )
    check(
        "回放报告（判定侧带 :replay）同样被拒 —— 两个字段都得看，只查一个等于没查",
        refused(rel.make_manifest, replay_judge, GOOD_REDLINES) == "eval_report_not_live",
    )
    check(
        "不知道评的是哪批（index_release=NULL）被拒 —— 「不知道」不是「没问题」",
        refused(rel.make_manifest, unversioned, GOOD_REDLINES) == "eval_report_unversioned",
    )
    check(
        "评的是别的批次被拒（eval_report_stale）—— 尺子没变、对象变了",
        refused(rel.make_manifest, stale, GOOD_REDLINES) == "eval_report_stale",
    )
    # `:record` 必须拒 —— 这条上午写反了，现在翻过来。
    #
    # 上午的理由「它真调用了模型，只是同时写了盘」，对**空夹具目录的首次录制**
    # 成立，对增量补缺不成立：`record` 模式下已有的键直接读盘，只有缺的才真调。
    # 于是第二次 `RECORD=1` 的报告，数字是混合来源，而名字上看不出哪条是哪种。
    # 「是不是首次录制」取决于跑之前目录空不空 —— 那是环境状态，不是报告属性。
    check(
        "`:record` 也被拒（增量补缺 = 部分读盘，数字是混合来源）",
        refused(rel.make_manifest, recorded, GOOD_REDLINES, release_id=REL_PREFIX + "rec")
        == "eval_report_not_live",
    )
    # 反事实的另一半必须还在：`live` 产出的报告能过。
    # 没有这一条，上面五条「拒绝」都可能只是「这个函数对任何输入都拒」。
    # 直接调 `check_eval_evidence` 而不是 `make_manifest` —— 只为验证判定，
    # 不该顺手多插一行 manifest（测试自己制造的副作用，下一个用例会替它背锅）。
    try:
        with lx.pg_conn() as conn:
            ev_live = rel.check_eval_evidence(conn, good_id, cur_ready)
        check("反事实：无后缀（live）的报告能过 —— 否则上面五条可能只是恒拒",
              ev_live.get("index_release") == cur_ready)
    except rel.ManifestRefused as e:
        check("反事实：无后缀（live）的报告能过 —— 否则上面五条可能只是恒拒",
              False, f"{e.reason}: {e.detail}")

    # ── ⑧ 指针切换 ─────────────────────────────────────────────────
    print("\n⑧ 指针：发布和回滚走同一条路")
    with lx.pg_conn() as conn:
        conn.execute("DELETE FROM ops.release_pointer WHERE env = %s", (ENV,))
        conn.commit()
    check("切之前没有指针", rel.current_pointer(ENV) is None)

    p1 = rel.switch_pointer(REL_PREFIX + "a", "verify-bot", ENV)
    check("切到 A 之后读得到", (p1 or {}).get("release_id") == REL_PREFIX + "a", str(p1 and p1["release_id"]))
    check("指针里带着 digest（能一眼看出组件有没有变）", bool((p1 or {}).get("digest")))
    check("指针里记了谁切的（回滚是人的决定，必须留名）", (p1 or {}).get("updated_by") == "verify-bot")

    p2 = rel.switch_pointer(REL_PREFIX + "b", "verify-bot", ENV)
    check("切到 B 之后立刻反映", (p2 or {}).get("release_id") == REL_PREFIX + "b")
    p3 = rel.switch_pointer(REL_PREFIX + "a", "verify-bot", ENV)
    check("切回 A（回滚走的是同一个函数）", (p3 or {}).get("release_id") == REL_PREFIX + "a")
    check(
        "回滚不需要重建任何东西 —— 指针是唯一的开关",
        rel.current_pointer(ENV)["release_id"] == REL_PREFIX + "a",
    )

    check(
        "切到不存在的 manifest → 拒绝（release_not_found）",
        refused(rel.switch_pointer, REL_PREFIX + "ghost", "verify-bot", ENV) == "release_not_found",
    )

    # ── ⑩ 不重启就生效 ─────────────────────────────────────────────
    print("\n⑩ 真的不重启就生效（起一个服务，改指针，两次请求必须不同）")
    env = dict(os.environ, CONTEXTA_API_PORT=str(API_PORT), CONTEXTA_RELEASE_ENV=ENV)
    proc = subprocess.Popen(
        [sys.executable, "-m", "serve.api"],
        cwd=str(PLATFORM),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        if not wait_ready(proc):
            check("API 服务起来了", False, (proc.stdout.read()[-400:] if proc.stdout else ""))
            cleanup()
            return 3
        check("API 服务起来了", True)

        before = get_json("/release/current")["pointer"]
        check("服务读到的是 A", (before or {}).get("release_id") == REL_PREFIX + "a", str(before))

        rel.switch_pointer(REL_PREFIX + "b", "verify-bot", ENV)

        after = get_json("/release/current")["pointer"]
        check(
            "改指针之后下一次请求看到 B —— 进程没重启",
            (after or {}).get("release_id") == REL_PREFIX + "b",
            f"before={before and before['release_id']} after={after and after['release_id']}",
        )
        check(
            "两次响应确实不同（否则上一条在『启动时读一次』的实现下也会绿）",
            (before or {}).get("release_id") != (after or {}).get("release_id"),
        )
        hz = get_json("/healthz")
        check(
            "healthz 也带 published_release_id（运维看一个端点就够了）",
            hz.get("published_release_id") == REL_PREFIX + "b",
            str(hz.get("published_release_id")),
        )
    finally:
        proc.terminate()
        with contextlib.suppress(subprocess.TimeoutExpired):
            proc.wait(timeout=10)
        if proc.poll() is None:
            proc.kill()
        cleanup()

    total = len(results)
    passed = sum(1 for _, ok, _ in results if ok)
    print("\n" + "=" * 78)
    print(f"{passed}/{total} 通过")
    if passed != total:
        print("\n未通过：")
        for label, ok, detail in results:
            if not ok:
                print(f"  ✗ {label}")
                if detail:
                    print(f"    {detail}")
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

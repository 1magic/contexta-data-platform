"""DoD：退役清单真的能让资产退出服务视图，而且退得回来。

要验的不是「有个函数能写表」，是六件会被证伪的事：

  ① 注册表      —— serving 必填、必须是布尔值（"false" 字符串会被当真值）
  ② 过滤         —— read_chunks 默认不收已退役资产；include_retired 时能看到
  ③ 服务视图    —— 退役一个资产 + 重建索引 → 它真的不在 ready 批次里，块数真的少了
  ④ 可逆         —— 撤销 + 重建 → 回到原样（回滚不是「理论上可以」，是跑得出来的）
  ⑤ 作用域      —— suggest / prune 只扫 serving: false 的源，真语料一个字节都不碰
  ⑥ gc          —— 只清空转记录（作用在 serving:false 源上的），有效的一条不许碰
  ⑦ 体检口径    —— 差额拆成 serving / 退役两笔，而不是把 serving 的功劳记给退役

第 ③ 条是重点。只验「表里多了一行」的话，这个 DoD 会在过滤逻辑被改坏时保持全绿 ——
而那正是它唯一该红的时刻。

第 ⑥ 条验的是「清理的判据」而不是「清理本身」：清错一条有效记录，后果不是少删一行，
而是真语料悄悄回到索引里，而那时没有任何断言会红（坑 90）。
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
for p in (str(PLATFORM), str(DATA_MODEL)):
    if p not in sys.path:
        sys.path.insert(0, p)

from ingest import registry  # noqa: E402
from serve import corpus  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import retire as rt  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def ready_chunks(rid: str) -> int:
    with lx.pg_conn() as conn:
        return conn.execute(
            "SELECT count(*) FROM idx.chunk_lexical WHERE index_release_id = %s", (rid,)
        ).fetchone()[0]


def main() -> int:
    # ---------- ① 注册表 ----------
    print("① serving 必填且必须是布尔值")
    check("seed_verify 声明为 serving: false（探针源不进服务视图的前提）",
          registry.load("seed_verify").serving is False,
          str(registry.load("seed_verify").serving))
    prod = registry.serving_sources()
    check("生产源列表不含 seed_verify", "seed_verify" not in prod, str(prod))
    check("test_sources() 恰好就是 seed_verify", registry.test_sources() == ["seed_verify"],
          str(registry.test_sources()))

    tmp = registry.SOURCES_DIR / "_probe_serving.yaml"
    try:
        tmp.write_text("source_id: _probe_serving\ncontract: doc_asset@1.0.0\n"
                       "s3:\n  bucket: b\n  prefix: p/\n", encoding="utf-8")
        try:
            registry.load("_probe_serving")
            check("缺 serving 直接报错（不给默认值）", False, "居然加载成功了")
        except registry.SourceSpecError as e:
            check("缺 serving 直接报错（不给默认值）", "serving" in str(e), str(e)[:60])

        tmp.write_text('source_id: _probe_serving\ncontract: doc_asset@1.0.0\n'
                       'serving: "false"\ns3:\n  bucket: b\n  prefix: p/\n', encoding="utf-8")
        try:
            registry.load("_probe_serving")
            check('serving 写成字符串 "false" 会报错', False, "居然当成了真值放行")
        except registry.SourceSpecError as e:
            check('serving 写成字符串 "false" 会报错', "布尔" in str(e), str(e)[:60])
    finally:
        tmp.unlink(missing_ok=True)

    # ---------- ② 过滤 ----------
    print("\n② read_chunks 读退役集")
    with lx.pg_conn() as conn:
        rid = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready' LIMIT 1"
        ).fetchone()[0]
        n_retired = conn.execute("SELECT count(*) FROM idx.retired_asset").fetchone()[0]
    # 这里原来断言 `n_retired > 0`（「这一轮已经把探针副本退掉了」）。
    # 改成「分类必须自洽」，因为空清单是**合法状态**：`make retire-gc` 之后它就该是空的，
    # 而 prune-verify 每轮还会再写一批。用「有行」当断言，等于把「有人刚跑过回归」
    # 当成健康指标 —— 它会在最该绿的时候红（坑 90）。
    info = rt.inert()
    check(
        "退役清单分类自洽（inert + effective + unknown == 总行数）",
        len(info["inert"]) + len(info["effective"]) + len(info["unknown"]) == n_retired,
        f"{n_retired} 行 → 空转 {len(info['inert'])} / 有效 {len(info['effective'])}"
        f" / 查不到源 {len(info['unknown'])}",
    )
    check(
        "清单为空也算通过（gc 之后本来就该空）",
        n_retired == 0 or len(info["inert"]) + len(info["effective"]) + len(info["unknown"]) > 0,
        f"{n_retired} 行",
    )

    rows = lx.read_chunks()
    retired_set = {r["asset_id"] for r in rt.list_retired()}
    leak = [r["asset_id"] for r in rows if r["asset_id"] in retired_set]
    check("默认读到的块里没有一个已退役资产", not leak, f"漏进来 {len(leak)} 个：{leak[:3]}")

    # 「全量」要把**两道闸都打开**：退役（retired_asset）+ 服务声明（serving）。
    # 只开 include_retired 时差集是 0 —— 不是退役失效了，是这轮被退役的 71 个资产
    # 全部属于 seed_verify，而它整源就被 serving 白名单挡在外面（m13 ⑩ / m24 ①）。
    # 两道闸语义不同，任何一个没开，另一个的差集都会被前一个吃掉。
    rows_all = lx.read_chunks(include_retired=True, include_test_sources=True)
    check("两道闸都打开时能看到全量（差集就是退役 + serving 挡掉的）",
          len(rows_all) > len(rows), f"{len(rows)} → {len(rows_all)}")

    # ---------- ③ 服务视图 ----------
    print("\n③ 退役一个资产 + 重建 → 它真的离开 ready 批次")
    before_n = ready_chunks(rid)
    victim = rows[0]["asset_id"]
    victim_chunks = sum(1 for r in rows if r["asset_id"] == victim)
    added = rt.retire([victim], "m24 DoD 临时退役用于验证服务视图变更，跑完立刻撤销")
    check("退役写入 1 行", added == 1, f"{added} 行")
    # 关键反事实：victim 来自 serving: true 的源，所以这是一条**有效**退役。
    # gc 的判据必须把它留下 —— 判错的后果不是「少删一条」，是「把真语料悄悄放回索引」。
    _info = rt.inert()
    check(
        "gc 不把有效退役当空转（victim 来自 serving:true 的源）",
        victim in set(_info["effective"]) and victim not in set(_info["inert"]),
        f"空转 {len(_info['inert'])} / 有效 {len(_info['effective'])}",
    )
    again = rt.retire([victim], "重复写一次应该被主键挡住而不是报错")
    check("重复退役是幂等的（0 行）", again == 0, f"{again} 行")

    try:
        built = lx.build(force=True)
        after_n = ready_chunks(built.release_id)
        check("重建后批次号变了（退役进 fingerprint，不额外记账）",
              built.release_id != rid, f"{rid} → {built.release_id}")
        check(f"块数少了被退役资产的那 {victim_chunks} 块",
              after_n == before_n - victim_chunks, f"{before_n} → {after_n}")
        with lx.pg_conn() as conn:
            left = conn.execute(
                "SELECT count(*) FROM idx.chunk_lexical "
                "WHERE index_release_id = %s AND asset_id = %s",
                (built.release_id, victim),
            ).fetchone()[0]
        check("这个资产在 ready 批次里一块都不剩", left == 0, f"{left} 块")
        with lx.pg_conn() as conn:
            n_ready = conn.execute(
                "SELECT count(*) FROM idx.index_release WHERE state = 'ready'"
            ).fetchone()[0]
        check("切换之后 ready 仍然恰好一个", n_ready == 1, f"{n_ready} 个")
    finally:
        # ---------- ④ 可逆 ----------
        print("\n④ 撤销退役 + 重建 → 回到原样")
        undone = rt.unretire(victim)
        check("撤销真的删了一行", undone is True, str(undone))
        check("再撤销一次返回 False（不是『成功』，是『本来就没有』）",
              rt.unretire(victim) is False)
        back = lx.build(force=True)
        back_n = ready_chunks(back.release_id)
        check(f"块数回到 {before_n}", back_n == before_n, f"{back_n} vs {before_n}")
        with lx.pg_conn() as conn:
            n_back = conn.execute(
                "SELECT count(*) FROM idx.chunk_lexical "
                "WHERE index_release_id = %s AND asset_id = %s",
                (back.release_id, victim),
            ).fetchone()[0]
        check("这个资产回来了", n_back > 0, f"{n_back} 块")

    # ---------- ⑤ 作用域 ----------
    print("\n⑤ suggest 只扫测试源")
    res = rt.suggest()
    testing = set(registry.test_sources())
    if res["retire"]:
        from trino.dbapi import connect
        conn = connect(host=os.environ.get("TRINO_HOST", "localhost"), port=int(os.environ.get("TRINO_PORT", "8080")), user="contexta",
                       catalog="iceberg", schema="silver")
        cur = conn.cursor()
        ids = ", ".join(f"'{a}'" for a in res["retire"][:200])
        cur.execute(f"SELECT DISTINCT source_id FROM iceberg.silver.doc_chunk "
                    f"WHERE asset_id IN ({ids})")
        srcs = {r[0] for r in cur.fetchall()}
        check("建议退役的资产全部来自测试源", srcs <= testing, f"涉及源 {srcs}")
        check("保留集与退役集不相交（一个资产不能既留又退）",
              not (set(res["keep"]) & set(res["retire"])),
              f"交集 {sorted(set(res['keep']) & set(res['retire']))[:3]}")
        empty = [g for g in res["groups"] if not g["keep"]]
        check("每个重复组至少留了 1 个资产（否则那条 case 一个锚点都填不了）",
              not empty, f"{len(empty)} 组一个都没留")
    else:
        check("当前没有待退役的同文副本（体检已收敛）", True, "suggest 返回空")

    # ---------- ⑤b 按批次退役 ----------
    print("\n⑤b prune：按批次目录退，只碰测试源")
    st = rt.stale_batches(keep_batches=3)
    check("批次目录能按源 root 正切成多个（切错会全归成一批，一个都不退）",
          st["batches"] > 3, f"{st['batches']} 个批次目录")
    testing = set(registry.test_sources())

    from trino.dbapi import connect
    _c = connect(host=os.environ.get("TRINO_HOST", "localhost"), port=int(os.environ.get("TRINO_PORT", "8080")), user="contexta",
                 catalog="iceberg", schema="silver")
    _cur = _c.cursor()
    if st["retire"]:
        ids = ", ".join(f"'{a}'" for a in st["retire"][:300])
        _cur.execute(f"SELECT DISTINCT source_id FROM iceberg.silver.doc_chunk "
                     f"WHERE asset_id IN ({ids})")
        srcs = {r[0] for r in _cur.fetchall()}
        check("prune 要退的资产全部来自测试源", srcs <= testing, f"涉及源 {srcs}")
    else:
        check("prune 没有可退的（上一轮刚收过）", True, "空集")
    check("prune 的保留集与退役集不相交（一个资产不能既留又退）",
          not (set(st["keep"]) & set(st["retire"])),
          f"留 {len(st['keep'])} / 退 {len(st['retire'])}")

    # 理由必填：太短的拒绝
    try:
        rt.retire(["doc_deadbeefdeadbeef"], "清理")
        check("短理由被拒绝", False, "居然写进去了")
    except ValueError as e:
        check("短理由被拒绝（写不出理由 = 还没想清楚）", "太短" in str(e), str(e)[:50])

    # ---------- ⑥ gc：只清空转记录 ----------
    print("\n⑥ gc 只清空转记录（serving:false 源上的那些）")
    # 造两条记录：一条注定空转（探针源），一条有效（真语料源）。
    # 判据必须能**分开**它们 —— 分不开的后果不是「少删一条」，是把真语料悄悄放回索引。
    testing = set(registry.test_sources())
    src_list = ", ".join(f"'{s}'" for s in testing) or "''"
    _cur.execute(
        f"SELECT asset_id FROM iceberg.silver.doc_chunk "
        f"WHERE source_id IN ({src_list}) LIMIT 1"
    )
    _r = _cur.fetchone()
    if not _r:
        check("探针源里有一个资产可以造空转记录", False, "查不到，本组没跑")
    else:
        import tempfile

        probe_asset = _r[0]
        live_asset = lx.read_chunks()[0]["asset_id"]
        rt.retire([probe_asset], "m24 DoD 临时造一条空转记录，本组由 gc 清掉")
        rt.retire([live_asset], "m24 DoD 临时造一条有效记录，本组跑完撤销")
        try:
            before_rows = len(rt.list_retired())
            preview = rt.gc()
            check("预览不删（行数不变）", len(rt.list_retired()) == before_rows,
                  f"{before_rows} 行")
            check("预览把空转的挑出来了", probe_asset in set(preview["inert"]),
                  f"空转 {len(preview['inert'])} 条")
            check("预览没把有效的挑进去", live_asset not in set(preview["inert"]),
                  f"有效 {len(preview['effective'])} 条")

            n_before = len(lx.read_chunks())
            with tempfile.TemporaryDirectory() as td:
                out = rt.gc(apply=True, out=Path(td) / "gc.json")
            left = {x["asset_id"] for x in rt.list_retired()}
            check("apply 删掉了空转那条", probe_asset not in left, f"删了 {out['deleted']} 行")
            check("apply 没动有效那条（它真的在挡块）", live_asset in left,
                  f"还在 {len(left)} 行里")
            check("删完服务视图块数不变（这些记录本来一块也没挡）",
                  len(lx.read_chunks()) == n_before, f"{n_before} 块")
        finally:
            rt.unretire(live_asset)
            rt.unretire(probe_asset)

    # ---------- ⑦ 体检口径 ----------
    print("\n⑦ 体检报的数与库里对得上")
    lines, code = corpus.report()
    with lx.pg_conn() as conn:
        rid2 = conn.execute(
            "SELECT index_release_id FROM idx.index_release WHERE state = 'ready' LIMIT 1"
        ).fetchone()[0]
        db_n = conn.execute(
            "SELECT count(*) FROM idx.chunk_lexical WHERE index_release_id = %s", (rid2,)
        ).fetchone()[0]
    head = "\n".join(lines)
    check("体检报的块数 == 库里 ready 批次的块数", f"（{db_n} 块）" in head,
          f"库里 {db_n}，报告：{head.splitlines()[1] if len(lines) > 1 else '—'}")
    check("体检有明确结论（不是只打表不说话）",
          any(k in head for k in ("✓ 没有需要处理的事", "⚠ 需要人看一眼")), head.splitlines()[-1][:40])
    # 差额必须拆成两笔。混成一句「退役挡了 N 块」时，serving 的功劳会记在退役头上，
    # 而这两笔的处置恰好相反（见坑 90）。
    check(
        "差额拆成 serving / 退役两笔（不混成一句「退役挡了 N 块」）",
        "＝ serving 闸挡掉" in head and "退役闸挡掉" in head,
        next((ln for ln in lines if ln.startswith("差额")), "—"),
    )
    check(
        "体检报出了空转记录数（否则那 119 行只能靠人去数）",
        "空转" in head, next((ln for ln in lines if ln.startswith("退役清单")), "—"),
    )

    total = len(results)
    bad = [r for r in results if not r[1]]
    print("\n" + "=" * 62)
    print(f"{total - len(bad)}/{total} 通过")
    if bad:
        print("\n未通过：")
        for label, _, detail in bad:
            print(f"  · {label}" + (f"\n    {detail}" if detail else ""))
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

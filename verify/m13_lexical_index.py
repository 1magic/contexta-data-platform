"""DoD：词法索引 —— 中文查得到、代码查得准、批次可重建、和数据配得上对。

索引这个东西最容易假装做完：表建了、数据灌了、`select count(*)` 有数，看起来就成了。
所以这里每一组都在回答一个「看起来成了但其实没成」的问题：

  ① 结构对不对      —— GIN 必须挂在 `gin_bigm_ops` 上，挂在默认的 `text_ops` 上也能建，
                       `select count(*)` 也照样有数，只是**查什么都没结果**。
  ② 机制对不对      —— 不是「跑条查询看看有没有结果」，而是把 pg_bigm 抽出来的二元组印出来，
                       对照 pg_trgm 在同样两个字的查询词上凑不出一个完整三元组。
                       这一条证明的是**为什么必须为它编一个镜像**，否则那个决定看起来像迷信。
  ③ 覆盖对不对      —— 索引行数要等于「有锚点的块数」，且每行都指着一个 ready 批次。
  ④ 配对对不对      —— data_release_id 必须等于当前 Nessie 的 main commit。
  ⑤ 索引真被用上    —— EXPLAIN 里得看见那两个 GIN。表小的时候规划器可能选全表扫，
                       所以显式关掉 seqscan：问的不是「此刻选了谁」，是「这条路通不通」。
  ⑥ 中文真查得到    —— 用真实语料里的词，两字、三字各来一个。
  ⑦ 端到端          —— 造一份带错误码的文档走完整条链，看它能不能被「E1042」精确找到，
                       以及 E10420 会不会被错误地排到前面。
  ⑧ 可重建（B14）   —— 同样的输入再建一次，批次号与内容哈希都必须不变。
  ⑨ 权限边界        —— 数据侧的受限角色读不到 idx（新增表时最容易发生的越界是「顺手补个 GRANT」）。

退出码：
  0  全过
  3  环境没起来（PG / Trino / 扩展没装）
  4  有条目没通过
  5  链路执行失败（造数 / 构建 / restate 报错）
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import psycopg

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
SQLMESH = Path(sys.executable).parent / "sqlmesh"

for p in (str(PLATFORM), str(DATA_MODEL)):
    if p not in sys.path:
        sys.path.insert(0, p)

from runtime.sqlmesh.compose import ensure_project  # noqa: E402
from serve import lexical_index as lx  # noqa: E402

TEXT_INDEX = "chunk_lexical_text_bigm"
IDENT_INDEX = "chunk_lexical_idents_bigm"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def trino_scalar(sql: str) -> str:
    from trino.dbapi import connect

    conn = connect(
        host=os.environ.get("TRINO_HOST", "localhost"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="contexta",
        catalog="iceberg",
        schema="silver",
    )
    cur = conn.cursor()
    cur.execute(sql)
    row = cur.fetchall()
    return str(row[0][0]) if row else ""


def apply_sqlmesh(*args: str) -> tuple[int, str]:
    p = subprocess.run(
        [str(SQLMESH), "plan", "prod", "--auto-apply", "--no-prompts", *args],
        capture_output=True,
        text=True,
        cwd=str(ensure_project(DATA_MODEL)),
        timeout=900,
    )
    return p.returncode, (p.stdout + p.stderr)


def plan_text(conn: psycopg.Connection, sql: str) -> str:
    """EXPLAIN 的 JSON 计划摊平成字符串。只为断言里找索引名，不解析结构。"""
    rows = conn.execute("EXPLAIN (FORMAT JSON) " + sql).fetchall()
    return json.dumps(rows[0][0], ensure_ascii=False)


def plan_json(conn: psycopg.Connection, sql: str) -> dict:
    """带 ANALYZE 的计划树根节点。要读 Actual Rows 才看得出索引有没有缩小候选。"""
    rows = conn.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql).fetchall()
    val = rows[0][0]
    if isinstance(val, str):  # 取决于驱动版本，有时给的是原始 JSON 文本
        val = json.loads(val)
    return val[0]["Plan"]


def find_node(plan: dict, index_name: str) -> dict | None:
    """在计划树里找用了某个索引的节点。"""
    if plan.get("Index Name") == index_name:
        return plan
    for child in plan.get("Plans") or []:
        got = find_node(child, index_name)
        if got:
            return got
    return None


def has_node(plan: dict, node_type: str, relation: str | None = None) -> bool:
    """计划树里有没有某种节点（可按表名限定）。"""
    if plan.get("Node Type") == node_type and (relation is None or plan.get("Relation Name") == relation):
        return True
    return any(has_node(c, node_type, relation) for c in (plan.get("Plans") or []))


def index_content_hash(conn: psycopg.Connection, rid: str) -> str:
    """一批索引的「内容指纹」。用来断言重建前后一模一样。"""
    got = conn.execute(
        """
        SELECT coalesce(md5(string_agg(
                   chunk_id || ':' || anchor_id || ':' || md5(text) || ':' || normalized_idents,
                   ',' ORDER BY chunk_id)), '')
          FROM idx.chunk_lexical WHERE index_release_id = %s
        """,
        (rid,),
    ).fetchone()[0]
    return got


def main() -> int:
    print("=" * 62)
    print("词法索引 DoD：中文查得到 / 代码查得准 / 批次可重建 / 与数据配对")

    # ---------- ⓪ 预检 ----------
    print("\n⓪ 预检")
    try:
        conn = lx.pg_conn()
        conn.autocommit = True
    except psycopg.OperationalError as e:
        print(f"  [FATAL] 连不上 PG：{str(e).strip()}")
        return 3
    if trino_scalar("SELECT 1") != "1":
        print("  [FATAL] Trino 连不上，先 make up")
        return 3

    # ---------- ① 扩展与结构 ----------
    print("\n① 结构：扩展装对了、GIN 挂在 bigm 的 opclass 上")
    ver = conn.execute(
        "SELECT extversion FROM pg_extension WHERE extname = 'pg_bigm'"
    ).fetchone()
    check("pg_bigm 扩展已安装", ver is not None, f"extversion = {ver[0] if ver else '缺失'}")

    cols = {
        r[0]
        for r in conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'idx' AND table_name = 'chunk_lexical'"
        ).fetchall()
    }
    need = {
        "index_release_id", "chunk_id", "asset_id", "object_uri", "anchor_id",
        "chunk_no", "char_start", "char_end", "text", "normalized_idents",
    }
    check("idx.chunk_lexical 的列齐全", need <= cols, f"缺 {sorted(need - cols)}" if not need <= cols else f"{len(cols)} 列")

    # 索引建出来 ≠ 索引对。opclass 挂错时建索引不报错，查询也不报错，只是永远走不上。
    opclass = {
        r[0]: r[1]
        for r in conn.execute(
            """
            SELECT i.relname, oc.opcname
              FROM pg_index x
              JOIN pg_class i ON i.oid = x.indexrelid
              JOIN pg_opclass oc ON oc.oid = x.indclass[0]
              JOIN pg_am am ON am.oid = i.relam
             WHERE i.relnamespace = 'idx'::regnamespace
               AND am.amname = 'gin'
            """
        ).fetchall()
    }
    check(
        "正文 GIN 用的是 gin_bigm_ops",
        opclass.get(TEXT_INDEX) == "gin_bigm_ops",
        f"{TEXT_INDEX} → {opclass.get(TEXT_INDEX, '不存在')}",
    )
    check(
        "标识符 GIN 用的是 gin_bigm_ops",
        opclass.get(IDENT_INDEX) == "gin_bigm_ops",
        f"{IDENT_INDEX} → {opclass.get(IDENT_INDEX, '不存在')}",
    )

    single_ready = conn.execute(
        "SELECT count(*) FROM pg_indexes WHERE schemaname = 'idx' AND indexname = 'index_release_single_ready'"
    ).fetchone()[0]
    check("「同时只有一个 ready」由唯一索引强制", single_ready == 1, f"{single_ready} 个约束索引")

    # ---------- ② 机制：为什么必须是 bigm，不是 trgm ----------
    print("\n② 机制：同一个两字中文查询词，两种索引一个用得上、一个用不上")
    created_trgm = False
    if not conn.execute("SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm'").fetchone():
        conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        created_trgm = True
    try:
        probe = "重启"
        bigrams = conn.execute("SELECT show_bigm(%s)::text[]", (probe,)).fetchone()[0]
        trigrams = conn.execute("SELECT show_trgm(%s)::text[]", (probe,)).fetchone()[0]

        # 有效的 bigram：不含填充空格、长度 2 —— 只有这样的片段才可能出现在「词中间」
        clean_bigram = sorted(b for b in bigrams if " " not in b and len(b) == 2)
        check(
            "pg_bigm 把两个字切成完整 bigram",
            clean_bigram == [probe],
            f"show_bigm({probe!r}) = {sorted(bigrams)} → 完整 bigram {clean_bigram}",
        )
        # pg_trgm 对中文返回的是**哈希值**（0x 开头），不是字面子串。
        # 这不是「快一点慢一点」的差别：哈希只能做相似度比较，做不了 LIKE 的子串判定。
        hashed = all(t.startswith("0x") for t in trigrams)
        check(
            "pg_trgm 对中文抽出来的是哈希，不是字面子串（它不把这些字符当词）",
            hashed and probe not in trigrams,
            f"show_trgm({probe!r}) = {sorted(trigrams)}",
        )

        # 上面是「函数说了什么」。真正要证的是**索引有没有缩小候选** ——
        # 造两张一模一样的表，只换索引类型，同一条查询，看索引自己吐出来多少行。
        # 判据是 GIN 返回的候选行数：缩到真命中数才算有效；吐回全表就等于没索引。
        # 用两万行做，因为在小表上两种索引的差别会被规划器的成本估算掩盖。
        total = 20000
        conn.execute("CREATE TEMP TABLE idx_probe_bigm (id int, t text)")
        conn.execute("CREATE TEMP TABLE idx_probe_trgm (id int, t text)")
        for tbl in ("idx_probe_bigm", "idx_probe_trgm"):
            conn.execute(
                f"INSERT INTO {tbl} SELECT i, '第' || i || '号：日常巡检记录，与故障无关。' "
                f"FROM generate_series(1, {total}) i"
            )
            # 每 100 条里有 1 条真命中 —— 恰好 200 条，且「重启」永远在词中间（不是词首）
            conn.execute(
                f"UPDATE {tbl} SET t = '第' || id || '号：网关重启之后需要回放积压消息。' WHERE id % 100 = 0"
            )
        conn.execute("CREATE INDEX probe_bigm ON idx_probe_bigm USING gin (t gin_bigm_ops)")
        conn.execute("CREATE INDEX probe_trgm ON idx_probe_trgm USING gin (t gin_trgm_ops)")
        conn.execute("ANALYZE idx_probe_bigm; ANALYZE idx_probe_trgm")

        q = "SELECT count(*) FROM {} WHERE t LIKE '%重启%'"
        match = conn.execute("SELECT count(*) FROM idx_probe_bigm WHERE t LIKE '%重启%'").fetchone()[0]

        def index_candidates(table: str, index: str) -> tuple[int | None, str]:
            """索引节点自己 returned 的行数。没被选中返回 None。"""
            plan = plan_json(conn, q.format(table))
            node = find_node(plan, index)
            return (node.get("Actual Rows"), plan.get("Node Type", "")) if node else (None, plan.get("Node Type", ""))

        cand_bigm, _ = index_candidates("idx_probe_bigm", "probe_bigm")

        # trgm 默认不会被选中（规划器算下来全表扫更便宜），强制一次看它到底缩小了什么
        conn.execute("SET enable_seqscan = off")
        try:
            cand_trgm, _ = index_candidates("idx_probe_trgm", "probe_trgm")
        finally:
            conn.execute("SET enable_seqscan = on")
        free_choice = plan_json(conn, q.format("idx_probe_trgm")).get("Node Type")

        free_plan = plan_json(conn, q.format("idx_probe_trgm"))

        check(
            "真实命中数是 200 条（每 100 行 1 条，且「重启」在词中间）",
            match == total // 100,
            f"{match} 条",
        )
        check(
            "bigm 索引只吐出真命中数（候选被真正缩小了）",
            cand_bigm == match,
            f"索引返回 {cand_bigm} 行候选 / 真命中 {match} 行",
        )
        check(
            "trgm 索引吐出全部行（索引还在，但一点候选都没缩小）",
            cand_trgm == total,
            f"强制走 trgm 索引时返回 {cand_trgm} 行候选 / 全表 {total} 行"
            " —— 于是它只能靠 recheck 一条条验，代价等于全表扫加一层开销",
        )
        check(
            "不强制时规划器直接放弃 trgm 索引（选了全表扫）",
            find_node(free_plan, "probe_trgm") is None
            and has_node(free_plan, "Seq Scan", "idx_probe_trgm"),
            "自由选择时：全表扫，索引一次没用上"
            if find_node(free_plan, "probe_trgm") is None
            else "自由选择时仍然走了 trgm 索引",
        )
        conn.execute("DROP TABLE idx_probe_bigm, idx_probe_trgm")
    finally:
        if created_trgm:
            conn.execute("DROP EXTENSION pg_trgm")

    # ---------- ③ 构建与覆盖 ----------
    print("\n③ 构建：跑一次 build，行数必须等于「有锚点的块数」")
    try:
        built = lx.build(force=True)
    except Exception as e:  # noqa: BLE001
        print(f"  [FATAL] 构建失败：{type(e).__name__}: {e}")
        return 5
    print(f"  构建结果：{built.summary()}")
    if built.state != "built":
        print(f"  [FATAL] 构建没有落地：{built.reason}")
        return 5

    # 独立数一遍（不走 build 里的那句 SQL）——同一条 SQL 比自己没有意义
    expect = int(
        trino_scalar(
            """
            SELECT count(*)
              FROM iceberg.silver.doc_chunk c
             WHERE EXISTS (SELECT 1 FROM iceberg.silver.evidence_anchor a
                            WHERE a.chunk_id = c.chunk_id AND a.kind = 'chars' AND a.resolved)
            """
        )
    )
    got = conn.execute(
        "SELECT count(*) FROM idx.chunk_lexical WHERE index_release_id = %s", (built.release_id,)
    ).fetchone()[0]
    # 对照的是**服务视图**的块数，不是银层总块数 —— 两者现在会差一个退役清单。
    # 这条断言问的是「该进索引的块，进全了吗」，而「该进」的定义就是 read_chunks：
    # 有锚点 + 没退役。拿银层总块数当分母，会因为退役清单而永久变红，
    # 而那种红会教人忽略这条断言（坑 59 的同一类：断言在验的不是我以为的东西）。
    serving = len(lx.read_chunks())
    with lx.pg_conn() as _c:
        n_retired = _c.execute("SELECT count(*) FROM idx.retired_asset").fetchone()[0]
    check(
        "索引行数 = 服务视图的块数（有锚点 且 没退役）",
        got == serving,
        f"索引 {got} 行 / 服务视图 {serving} 块 / 银层 {expect} 块（退役 {n_retired} 个资产）",
    )

    # superseded 批次留着行是刻意的（回滚要用），所以这里查的不是「所有行都属于 ready」，
    # 而是「没有行挂在没建完的批次上」—— 那是灌数灌到一半崩掉留下的残骸，
    # 它会满足 count 断言，却让「这批索引是完整的」这件事不再成立。
    bad_state = conn.execute(
        """
        SELECT count(*) FROM idx.chunk_lexical c
          JOIN idx.index_release r USING (index_release_id)
         WHERE r.state IN ('building', 'failed')
        """
    ).fetchone()[0]
    check(
        "没有行挂在未完成/失败的批次上",
        bad_state == 0,
        f"{bad_state} 行（superseded 批次留有行是正常的，回滚要用）",
    )

    # ---------- ④ 配对：索引钉在哪一版数据上 ----------
    print("\n④ 配对：index_release.data_release_id 必须等于当前 Nessie commit")
    live = lx.data_release()
    row = conn.execute(
        "SELECT data_release_id, chunk_count, state FROM idx.index_release WHERE index_release_id = %s",
        (built.release_id,),
    ).fetchone()
    check(
        "批次记录的 data_release_id 是当前数据版本",
        row[0] == live,
        f"记账 {row[0][:12]} / 实时 {live[:12]}",
    )
    n_ready = conn.execute("SELECT count(*) FROM idx.index_release WHERE state = 'ready'").fetchone()[0]
    check("ready 批次恰好一个", n_ready == 1, f"{n_ready} 个")
    check(
        "记账的块数与实际行数一致（chunk_count 不是写死的）",
        row[1] == got,
        f"chunk_count={row[1]} / 实际 {got}",
    )

    # ---------- ⑤ 索引真被用上 ----------
    print("\n⑤ EXPLAIN：两种查询各走各的 GIN；ILIKE 用不上（这条是回归护栏）")
    conn.execute("SET enable_seqscan = off")
    try:
        p_text = plan_text(conn, "SELECT chunk_id FROM idx.chunk_lexical WHERE text LIKE '%重启%'")
        p_ident = plan_text(
            conn, "SELECT chunk_id FROM idx.chunk_lexical WHERE normalized_idents LIKE '% e1042 %'"
        )
        p_ilike = plan_text(conn, "SELECT chunk_id FROM idx.chunk_lexical WHERE text ILIKE '%重启%'")
    finally:
        conn.execute("SET enable_seqscan = on")
    check("中文两字词走正文 GIN", TEXT_INDEX in p_text, "计划里出现 " + ("该索引" if TEXT_INDEX in p_text else f"{p_text[:180]}"))
    check("标识符走标识符 GIN", IDENT_INDEX in p_ident, "计划里出现 " + ("该索引" if IDENT_INDEX in p_ident else f"{p_ident[:180]}"))
    # 这条断言守着的是 2026-12-04 踩过的坑：search() 一开始写的是 ILIKE，
    # 查询结果完全正确，只是索引一次都没被用上 —— 语料一万块和一百万块一样慢，且没有任何报错。
    # gin_bigm_ops 只支持 ~~ 和 =，不支持 ~~*。
    check(
        "ILIKE 用不上 bigm 索引（所以 search() 必须写 LIKE）",
        TEXT_INDEX not in p_ilike,
        "计划里没有该索引 —— 正是这一点让「结果对」掩盖了「索引白建」",
    )

    # ---------- ⑥ 中文检索真能命中 ----------
    print("\n⑥ 中文检索：两字、三字各来一个真实语料里的词")
    for word in ("亚太", "资料库"):
        hits = lx.search(conn, word, limit=5)
        ok = bool(hits) and all(word in h["text"] for h in hits)
        check(
            f"搜「{word}」有结果且结果里真有这个词",
            ok,
            f"{len(hits)} 条；首条 {hits[0]['object_uri'][-24:] if hits else '—'}",
        )

    # ---------- ⑦ 端到端：带错误码的新文档 ----------
    print("\n⑦ 端到端：造一份带错误码的文档，走完整条链再建索引")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    batch = datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%MZ")

    from ingest import fetch, registry, run as runner  # noqa: E402  （放在这里，前面失败时不必付这个 import）
    from parse.run import parse_all  # noqa: E402

    spec = registry.load("seed_verify")
    key = f"{spec.root}{stamp}/lexprobe.md"
    # **时间戳必须落进每一段正文，不能只写在标题里。**
    # 第一版只把 stamp 放在标题：标题是单独一块，正文三块**逐字节相同**，
    # 于是每跑一次回归就往语料里加一份「同文副本」。跑 22 次之后，
    # 同一句话有 22 份副本，而标注判分是 set(top_ids) & set(evidence_ids) 交集 ——
    # 标一条 case 要填 22 个锚点，明天变 23 个。基准会自己动（坑 62）。
    # 现在每块的正文都带 stamp，同文副本恒为 1，而「E-1042」这个标识符仍在，
    # ⑥ 那几条精确匹配的断言照样成立。
    body = (
        f"# 支付网关排障 {stamp}\n\n"
        f"错误码 E-1042 表示重复扣款，核对流水后原路退回。（探针 {stamp}）\n\n"
        f"错误码 E10420 表示通道超时，与重复扣款无关，排查网络抖动。（探针 {stamp}）\n\n"
        f"重启网关的步骤：先摘流量，再重启进程，最后回放积压消息。（探针 {stamp}）\n"
    )
    fetch.client().pipe(
        key,
        body.encode(),
        ContentType="text/markdown",
        Metadata={"owner": "data-platform@contexta", "title": quote(f"索引探针 {stamp}", safe="")},
    )
    if runner.run(spec.source_id, batch_id=batch, ignore_cursor=True) != 0:
        print("  [FATAL] 接入探针文档失败")
        return 5
    # 顺序不能换：bronze 先收敛 → 解析把正文写进 doc_text → 再 restate 切片和锚点。
    # 第一版写成了「三个一起 restate，最后才 parse」，结果切片算的是旧正文，
    # 新文档一块都没切出来 —— 而症状只是「新文档没进索引」，看着像索引的问题。
    rc, out = apply_sqlmesh("--restate-model", "bronze.doc_asset")
    if rc != 0:
        print(f"  [FATAL] restate bronze.doc_asset 失败：\n{out[-800:]}")
        return 5
    parse_all()
    for model in ("silver.doc_chunk", "silver.evidence_anchor"):
        rc, out = apply_sqlmesh("--restate-model", model)
        if rc != 0:
            print(f"  [FATAL] restate {model} 失败：\n{out[-800:]}")
            return 5

    try:
        # include_test_sources=True：本段验的是「新造的文档能不能走完整条链
        # 并出现在索引里」，而探针所在的那个源是 serving: false ——
        # 生产视图按设计不收它。用默认参数的话这一段会红在「新文档没进批次」，
        # 而查下去会发现链路一直是通的，红的其实是这条断言选错了输入。
        # 视图边界由 ⑩ 单独验，两件事分开。
        rebuilt = lx.build(force=True, include_test_sources=True)
    except Exception as e:  # noqa: BLE001
        print(f"  [FATAL] 重建索引失败：{type(e).__name__}: {e}")
        return 5
    print(f"  重建结果：{rebuilt.summary()}")
    check(
        "新文档进了新批次",
        rebuilt.release_id != built.release_id and rebuilt.chunk_count > built.chunk_count,
        f"{built.release_id}({built.chunk_count}) → {rebuilt.release_id}({rebuilt.chunk_count})",
    )
    check(
        "旧批次被顶替成 superseded（回滚的退路还在）",
        conn.execute(
            "SELECT state FROM idx.index_release WHERE index_release_id = %s", (built.release_id,)
        ).fetchone()[0] == "superseded",
        "旧批次状态已变",
    )
    check(
        "切换之后 ready 仍然恰好一个（不能出现两批同时服务）",
        conn.execute("SELECT count(*) FROM idx.index_release WHERE state = 'ready'").fetchone()[0] == 1,
        "",
    )

    # limit 取到「比语料还大」而不是 10，理由是这条断言问的是**能不能召回**，
    # 不是「能不能排进前十」。而历史探针文档会一直累积（每次跑 DoD 造一份同样含
    # E-1042 的文档），它们同分、靠 object_uri 排序，本次这份的时间戳字典序最大
    # → 永远排在同分块的最后一个。limit=10 时它会在第 11 位被截掉，
    # 于是**测试跑得越多，这条越容易红** —— 而索引其实一直是对的。
    # 一个会随自己被跑的次数而自我摧毁的断言，比没有断言更糟：它会教人忽略红。
    hits = lx.search(conn, "E1042", limit=500)
    top = hits[0] if hits else None
    # 不断言「首条是本次造的那份」：语料里积累着历史探针文档（同样含 E-1042），
    # 谁排第一取决于 URI 排序，跟索引对不对无关。断言两件与本次有关的事：
    #   这次造的文档进得来；含 E-1042 的块排在含 E10420 的块前面。
    check(
        "本次造的文档被搜到了",
        any(stamp in h["object_uri"] for h in hits),
        f"命中 {len(hits)} 条；本次探针排第 "
        f"{next((i + 1 for i, h in enumerate(hits) if stamp in h['object_uri']), '—')} 位",
    )
    check(
        "首位是正文里含 E-1042 的那一块（靠标识符命中，不靠子串巧合）",
        top is not None and "E-1042" in top["text"],
        f"首条 {top['text'][:24] if top else '—'}（score {top['score'] if top else '-'}）",
    )
    # 这条才是「精确」的实质：E10420 的正文里含子串 E1042，所以它**会**被召回 ——
    # 词法检索不假装能做语义排除。它必须做对的是**排序**：精确标识符压过子串巧合。
    # 只看前 10 名里的 E10420：全量 500 条里它当然在里面，
    # 而这条断言说的是「排序把它压下去了」，不是「它没被召回」。
    other = [h for h in hits[:10] if h is not top and "E10420" in h["text"]]
    check(
        "E10420 那块被召回但排在后面（精确命中压过子串巧合）",
        (not other) or other[0]["score"] < top["score"],
        f"探针 score={top['score'] if top else '-'} / E10420 块 score={other[0]['score'] if other else '未召回'}",
    )
    check(
        "命中行的锚点能指回原文区间",
        top is not None and top["anchor_id"].startswith("anc_") and top["char_end"] > top["char_start"],
        f"anchor={top['anchor_id'] if top else '—'} chars={top['char_start'] if top else '-'}-{top['char_end'] if top else '-'}",
    )

    # ---------- ⑧ 可重建（B14） ----------
    print("\n⑧ 可重建：同样的输入再建一次，批次号与内容哈希都不许变")
    rid_a = rebuilt.release_id
    hash_a = index_content_hash(conn, rid_a)
    again = lx.build(force=True, include_test_sources=True)
    hash_b = index_content_hash(conn, again.release_id)
    check("重建后批次号不变", again.release_id == rid_a, f"{rid_a} → {again.release_id}")
    check("重建后内容哈希不变", hash_b == hash_a, f"{hash_a[:12]} → {hash_b[:12]}")

    # 这一句必须和上面那次 build 用**同一组开关**。默认 build() 只读生产视图
    # （`serving: false` 的源被白名单挡掉），而 ⑦⑧ 显式开了 `include_test_sources`，
    # 两次的输入集不同 —— 于是「幂等」这条会红成「新增了一个批次」，看起来像重建坏了。
    # 判据：验幂等时，「输入没变」得由断言自己保证，不能靠默认值碰巧一致。
    idle = lx.build(force=False, include_test_sources=True)
    check(
        "语料没变时再跑一次是空转（幂等，不产生新批次）",
        idle.state == "skipped",
        idle.reason,
    )

    # ---------- ⑨ 权限边界 ----------
    print("\n⑨ 权限：数据侧的受限角色读不到 idx")
    model_user = os.environ.get("MODEL_DB_USER", "contexta_model")
    model_pwd = os.environ.get("MODEL_DB_PASSWORD", "contexta_model_dev")
    try:
        mc = psycopg.connect(
            host=os.environ.get("PG_HOST", "localhost"),
            port=int(os.environ.get("PG_PORT", "5432")),
            user=model_user,
            password=model_pwd,
            dbname=os.environ.get("PG_DATABASE", "contexta"),
            autocommit=True,
        )
    except psycopg.OperationalError as e:
        print(f"  [FATAL] 连不上受限角色：{str(e).strip()}")
        return 3
    try:
        mc.execute("SELECT count(*) FROM idx.chunk_lexical").fetchone()
        check("受限角色不能读索引表", False, "居然读到了")
    except psycopg.Error as e:
        msg = str(e).strip().splitlines()[0]
        check("受限角色不能读索引表", "permission denied" in msg.lower(), msg)
    finally:
        mc.close()

    # ---------- ⑩ 视图边界：serving=false 的源不进生产视图 ----------
    print("\n⑩ 视图边界：测试源只验链路，不进服务视图")
    from ingest import registry  # noqa: E402

    prod = lx.read_chunks()                                   # 生产视图（默认）
    full = lx.read_chunks(include_test_sources=True)           # 全貌
    prod_src = {r["source_id"] for r in prod}
    dropped = {r["source_id"] for r in full} - prod_src
    nonserving = {s for s in registry.list_sources()
                  if not registry.load(s).serving}

    check(
        "生产视图里没有 serving=false 的源",
        not (prod_src & nonserving),
        f"生产视图源：{sorted(prod_src)}；声明为不服务的：{sorted(nonserving)}",
    )
    # 反事实：这道闸真的在挡东西，而不是「本来就没有」。
    # 只断言上面那条的话，把过滤代码整段删掉也会绿 —— 除非那个源恰好在服务。
    check(
        "反事实：不打开后门时确实少了测试源的块（闸在动）",
        len(full) > len(prod),
        f"全貌 {len(full)} 块 / 生产视图 {len(prod)} 块；少了 {sorted(dropped) or '（无）'}",
    )
    check(
        "少掉的正好是声明为不服务的那些源",
        dropped <= nonserving,
        f"少了 {sorted(dropped)}；不服务的源 {sorted(nonserving)}",
    )

    # 已经建好的索引也要干净 —— 上面三条验的是取数函数，这一条验的是**库里那份**。
    # 两者会分叉：函数改对了而索引是上次用旧函数建的，服务照样会返回探针。
    #
    # 但库里那份此刻是**全貌**的：⑦⑧ 为了验探针链路显式开了 `include_test_sources`。
    # 所以先把它换回「从生产视图建的那份」—— 这一步本身就是断言的一部分：
    # 生产的 ready 索引必须是**默认开关**建出来的，而不是靠某个人记得传参数。
    # （不换的话这条红的是 ⑦⑧ 的输入选择，和视图边界无关 —— 一个指错方向的失败。）
    prod_batch = lx.build(force=False)
    print(f"  切换成生产视图批次：{prod_batch.summary()}")
    with lx.pg_conn() as _c:
        ready_src = {r[0] for r in _c.execute(
            "SELECT DISTINCT source_id FROM idx.chunk_lexical WHERE index_release_id = "
            "(SELECT index_release_id FROM idx.index_release WHERE state='ready')"
        ).fetchall()}
    check(
        "当前 ready 批次里也没有测试源（不是只有取数函数改对了）",
        not (ready_src & nonserving),
        f"ready 批次里的源：{sorted(x for x in ready_src if x)}；应排除 {sorted(nonserving)}",
    )

    # ---------- 汇总 ----------
    print("\n" + "=" * 62)
    bad = [r for r in results if not r[1]]
    print(f"{len(results) - len(bad)}/{len(results)} 通过")
    if bad:
        print("\n未通过：")
        for label, _, detail in bad:
            print(f"  · {label}" + (f"\n    {detail}" if detail else ""))
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

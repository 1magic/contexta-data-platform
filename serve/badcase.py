"""请求台账 + 坏例回捞（计划 C8 的取数源、C10 的落点）。

    answer() ──▶ ops.chat_log ──┬──▶ 指标：P95 / 成本 / 覆盖率（按 origin / 天 / 批次聚合）
                                └──▶ sweep() ──▶ ops.bad_case ──▶ replay()

## 为什么台账要进表，明明已经有 stdout 日志

日志回答「现在正在发生什么」，表回答「过去发生过什么、有多少、和谁比」。
后一类问题的形状是聚合（GROUP BY release_id / 按天算 P95），而 grep 不是聚合工具。
更实际的一条：日志没有状态。**「这条差评谁在处理、处理到哪一步了」不是一个查询能算出来的**，
它是待办，必须落地。这就是 `ops.bad_case` 和 `ops.chat_log` 分开的理由 ——
一个是事实，一个是待办，事实 append-only，待办可以改状态。

## 为什么快照要在这里，而不是只存问句

「用 trace_id 复现当次检索结果」是 C10 的 DoD。如果台账里只有问句，
"复现"能做到的极限是**再跑一遍**；而再跑一遍证明的是「现在是这个结果」，
证明不了「当时是那个结果」。这两件事在排障时完全不同：

    当时命中 5 条 → 现在命中 5 条且 chunk_id 逐条相同   → 检索没变，问题在别处（生成层 / 数据本身）
    当时命中 5 条 → 现在命中 0 条                        → 索引换了 / 文档被删了 / 查询切词改了
    当时命中 5 条 → 现在命中 5 条但顺序变了              → 有东西破坏了确定性（m17 已钉死这条不该发生）

三条结论指向三个不同的人。没有快照，它们全都只剩下「和以前不一样」这一句。

## 快照只留六个键，不留正文

正文一条几百字，存下来台账的体积就由**语料大小**决定，而台账该由**请求数**决定。
需要正文时用 chunk_id 回索引表查 —— 那也是同一批数据；查不到本身就是信息
（「这块被重建掉了」）。同理，`retrieved` 里不塞整行 hit：那里面有
`index_release_id`，而批次号已经作为列存在了，塞两遍就一定会有一天对不上。

## 关于 `origin`

评测跑 60 条、DoD 跑 20 条、线上跑 200 条 —— 全在一张表里。
**混着算 P95 得到的是三者的加权平均，而它既不是线上的延迟，也不是评测的延迟。**
所以 origin 是必填的，且没有默认值：调用方必须表态这条记录算哪一类。
"""

from __future__ import annotations

import json
import secrets
import sys
from datetime import datetime, timezone
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

from serve import lexical_index as lx  # noqa: E402
from serve import rag  # noqa: E402

ORIGINS = ("api", "cli", "eval", "verify")

# 自动捞取的规则。**每条规则只回答「这一行该不该进待办」，不回答「谁该修」** ——
# 后者要人看，而规则看得懂的东西人一秒就能看完。
RULES = {
    # 拒答是系统自己说的「我没答案」。它有两种真相：语料里真没有（正常），
    # 或者有而没检索到（坏的）。**规则区分不了**，所以两类都进待办，
    # 由人的 severity 判断决定优先级。
    "rule:refused": {"severity": 2, "where": "refused"},
    # 降级 = 证据在、生成挂了。这是基础设施问题，不是数据问题，优先度高：
    # 它意味着用户此刻拿到的是一段没有结论的原文。
    "rule:degraded": {"severity": 3, "where": "degraded"},
    # 答了但一条引用都没有。计划 B7 的五字段要求「假数据也必须带引用」，
    # 所以这个组合在正常路径上**不该出现** —— 出现就是有个分支绕过了引用校验。
    "rule:no_citation": {"severity": 3, "where": "NOT refused AND n_citations = 0"},
}


# ------------------------------------------------------------------ 写台账


def record(
    question: str,
    result: rag.AnswerResult,
    origin: str,
    mode: str = "hybrid",
    top_k: int = 10,
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
) -> str:
    """把一次问答写进 `ops.chat_log`，返回 trace_id。

    幂等靠主键：同一个 trace_id 重复记只留第一条（`ON CONFLICT DO NOTHING`）。
    不更新是因为**第一份记录才是事实** —— 事后补记的版本会带上「已经知道错了」的视角。

    `top_k` 和 `mode` 塞进 `retrieval` 这个 jsonb，不单独开列：
    它们的构成以后还会变（rerank 之后要加门槛值、候选数），
    而 jsonb 加一个键不用迁移。这与 0010 里「components 用 jsonb」是同一个判断。
    """
    if origin not in ORIGINS:
        raise ValueError(f"未知 origin={origin!r}（可选：{', '.join(ORIGINS)}）")

    retrieval = {
        "top_k": top_k,
        "mode": mode,
        "strategy": result.query_strategy,
        "hits": result.retrieved,
    }
    with lx.pg_conn() as conn:
        conn.execute(
            """
            INSERT INTO ops.chat_log (
                trace_id, question, answer, refused, refusal_reason,
                degraded, degraded_reason, n_citations, cited_ids,
                retrieval, mode, release_id, origin, elapsed_ms,
                prompt_tokens, completion_tokens
            ) VALUES (
                %(trace_id)s, %(question)s, %(answer)s, %(refused)s, %(refusal_reason)s,
                %(degraded)s, %(degraded_reason)s, %(n_citations)s, %(cited_ids)s::jsonb,
                %(retrieval)s::jsonb, %(mode)s, %(release_id)s, %(origin)s, %(elapsed_ms)s,
                %(prompt_tokens)s, %(completion_tokens)s
            )
            ON CONFLICT (trace_id) DO NOTHING
            """,
            {
                "trace_id": result.trace_id,
                "question": question,
                "answer": result.answer,
                "refused": result.refused,
                "refusal_reason": result.refusal_reason,
                "degraded": result.degraded,
                "degraded_reason": result.degraded_reason,
                "n_citations": len(result.citations),
                "cited_ids": json.dumps([c.evidence_id for c in result.citations], ensure_ascii=False),
                "retrieval": json.dumps(retrieval, ensure_ascii=False, default=str),
                # 空索引时 release_id 是空串，但列是 NOT NULL —— 存 "none" 而留空串：
                # 空串在 GROUP BY 里和「真有一个叫空串的批次」分不开。
                "release_id": result.release_id or "none",
                "mode": mode,
                "origin": origin,
                "elapsed_ms": int(result.elapsed_ms),
                "prompt_tokens": int(prompt_tokens),
                "completion_tokens": int(completion_tokens),
            },
        )
        conn.commit()
    return result.trace_id


def get(trace_id: str) -> dict | None:
    with lx.pg_conn() as conn:
        cur = conn.execute(
            "SELECT * FROM ops.chat_log WHERE trace_id = %s", (trace_id,)
        )
        row = cur.fetchone()
        if not row:
            return None
        cols = [d[0] for d in cur.description]
    return dict(zip(cols, row))


# ------------------------------------------------------------------ 捞坏例


def capture(trace_id: str, source: str, severity: int = 2, note: str = "") -> dict:
    """手工捞一条（差评 / 值班顺手记）。**没有 trace_id 就捞不了** ——
    这是设计：捞不动的那条坏例，本来也没法复现，记下来只是记了个情绪。

    返回 `{"bad_case_id", "created"}`：`created=False` 表示这条（同 trace 同来源）
    已经在待办里了。幂等不是方便，是必须 —— 规则每天扫一遍，
    没有去重第二天表里就是十条同一个问题。
    """
    if severity not in (1, 2, 3):
        raise ValueError(f"severity 只能是 1/2/3，收到 {severity}")
    with lx.pg_conn() as conn:
        exists = conn.execute(
            "SELECT 1 FROM ops.chat_log WHERE trace_id = %s", (trace_id,)
        ).fetchone()
        if not exists:
            # 台账里没有这个 trace，说明它没被记过（或者已经被清理）。
            # 这时候仍然允许捞 —— 但要把话说清楚：这条待办**没法回放**。
            raise ValueError(f"trace_id {trace_id!r} 不在 ops.chat_log 里，无法挂坏例")
        bc_id = "bc_" + secrets.token_hex(6)
        cur = conn.execute(
            """
            INSERT INTO ops.bad_case (bad_case_id, trace_id, source, severity, note)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (trace_id, source) DO NOTHING
            RETURNING bad_case_id
            """,
            (bc_id, trace_id, source, severity, note),
        )
        row = cur.fetchone()
        conn.commit()
    return {"bad_case_id": row[0] if row else None, "created": bool(row)}


def sweep(origin: str | None = None) -> dict:
    """按规则扫一遍台账，把该处理的写进待办。

    `origin` 不给就扫全部。给 `'api'` 只扫线上 —— 评测和 DoD 造的坏例是**预期的**
    （它们本来就在测拒答），扫进来只会把真待办淹掉。

    为什么用 SQL 里的 WHERE 而不是把行取回 Python 判断：
    规则会变多，而每加一条就多一次全表读。让 PG 做筛选，
    Python 只负责「捞出来之后怎么记账」。
    """
    where_origin = "AND origin = %(origin)s" if origin else ""
    created = {}
    with lx.pg_conn() as conn:
        for source, rule in RULES.items():
            sql = f"""
                INSERT INTO ops.bad_case (bad_case_id, trace_id, source, severity, note)
                SELECT 'bc_' || substr(md5(random()::text || c.trace_id), 1, 12),
                       c.trace_id, %(source)s, %(severity)s, ''
                  FROM ops.chat_log c
                 WHERE {rule['where']}
                   {where_origin}
                ON CONFLICT (trace_id, source) DO NOTHING
                RETURNING bad_case_id
            """
            params = {"source": source, "severity": rule["severity"]}
            if origin:
                params["origin"] = origin
            rows = conn.execute(sql, params).fetchall()
            created[source] = len(rows)
        conn.commit()
    return {"created": created, "total": sum(created.values())}


def open_cases(limit: int = 50) -> list[dict]:
    with lx.pg_conn() as conn:
        cur = conn.execute(
            """
            SELECT b.bad_case_id, b.trace_id, b.source, b.severity, b.status, b.note,
                   b.created_at, c.question, c.refused, c.degraded, c.origin
              FROM ops.bad_case b JOIN ops.chat_log c USING (trace_id)
             WHERE b.status = 'open'
             ORDER BY b.severity DESC, b.created_at DESC
             LIMIT %s
            """,
            (limit,),
        )
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def set_status(bad_case_id: str, status: str) -> bool:
    if status not in ("open", "triaged", "fixed", "wontfix"):
        raise ValueError(f"未知状态 {status!r}")
    with lx.pg_conn() as conn:
        cur = conn.execute(
            "UPDATE ops.bad_case SET status = %s, updated_at = now() WHERE bad_case_id = %s",
            (status, bad_case_id),
        )
        conn.commit()
        return cur.rowcount > 0


def purge(origin: str) -> dict:
    """删掉某个 origin 的全部台账。**只允许清非 api 的** ——

    理由很硬：`origin='api'` 是线上流量，它是这个表存在的意义，删了就没法追。
    `verify` / `eval` / `cli` 是测试与自测流量，它们该被标出来（否则 P95 被拉偏），
    也该能被一键清掉（否则表会涨到没法看）。

    这条限制不是「谨慎」，是**把「危险操作」变成「不可能的操作」**：
    一个能删线上台账的按钮，迟早会被按下去，而按下去那一刻没有人会觉得危险 ——
    因为它的名字看起来只是「清理」。
    """
    if origin == "api":
        raise ValueError("拒绝清理 origin='api'（线上台账是证据，不是缓存）")
    if origin not in ORIGINS:
        raise ValueError(f"未知 origin={origin!r}")
    with lx.pg_conn() as conn:
        b = conn.execute("DELETE FROM ops.bad_case WHERE trace_id IN "
                         "(SELECT trace_id FROM ops.chat_log WHERE origin = %s)",
                         (origin,)).rowcount
        c = conn.execute("DELETE FROM ops.chat_log WHERE origin = %s", (origin,)).rowcount
        conn.commit()
    return {"origin": origin, "chat_log_deleted": c, "bad_case_deleted": b}


# ------------------------------------------------------------------ 回放


def replay(trace_id: str) -> dict:
    """用 trace_id 复现当次检索，并与快照逐条比对。

    这里的关键判断：**回放不是「再答一遍」**。再答一遍会引入生成层的噪声
    （这次模型说的话和上次不一样），而我们要定位的是检索这一层。
    所以回放只跑到 `retrieve()`，把 chunk_id 序列与原快照对齐比。

    四种结局，对应四种处置：

        same_release + same_order   检索没变 → 问题在生成层或数据本身
        same_release + diff_order   确定性被破坏（m17 钉死过这条不该发生）
        diff_release                索引换了批次 → 先问「谁重建的、为什么」
        original_refused            当时就拒答了 → 看现在是否还拒（变了 = 索引补上了）

    `limit` 取当时存的 `top_k`，不是现在的默认值 —— 否则「现在多召回 2 条」
    会被截断掩盖掉，而那正是要看的差异之一。
    """
    row = get(trace_id)
    if not row:
        raise KeyError(f"trace_id {trace_id!r} 不在 ops.chat_log 里")

    snapshot = row["retrieval"] or {}
    old_hits = snapshot.get("hits") or []
    old_ids = [h.get("chunk_id") for h in old_hits]
    top_k = int(snapshot.get("top_k") or 5)
    mode = snapshot.get("mode") or row["mode"]

    now_hits, now_release, now_strategy = rag.retrieve(row["question"], max(top_k, 1), mode=mode)
    now_ids = [h.get("chunk_id") for h in now_hits]

    now_release_id = now_release.get("index_release_id") or "none"
    same_release = now_release_id == row["release_id"]
    same_order = now_ids == old_ids

    return {
        "trace_id": trace_id,
        "mode": mode,
        "top_k": top_k,
        "old_release_id": row["release_id"],
        "now_release_id": now_release_id,
        "same_release": same_release,
        "same_order": same_order,
        "old_strategy": snapshot.get("strategy"),
        "now_strategy": now_strategy,
        "old_ids": old_ids,
        "now_ids": now_ids,
        "missing_now": [c for c in old_ids if c not in now_ids],
        "new_now": [c for c in now_ids if c not in old_ids],
        "verdict": _replay_verdict(row, same_release, same_order, old_ids, now_ids),
    }


def _replay_verdict(row: dict, same_release: bool, same_order: bool,
                    old_ids: list, now_ids: list) -> str:
    if not old_ids and not now_ids:
        return "both_empty"
    if not same_release:
        return "diff_release"
    if same_order:
        return "identical"
    # 同一批次、顺序不同 —— 这是最需要警惕的一种，因为「同一批数据」本该给出同一个顺序
    # （m17 已经把它钉成不变量）。它出现说明有一处排序缺 tie-break，或者门槛被改过。
    return "diff_order_same_release"


# ------------------------------------------------------------------ 取数（C8）


def p95_latency(origin: str = "api", window: str = "7 days") -> dict:
    """延迟 P95。**分母是这一窗口里的全部请求，包括拒答和降级的** ——
    只算成功的 P95 会把慢的那部分悄悄排除掉，而用户感知的正好是全部。"""
    with lx.pg_conn() as conn:
        row = conn.execute(
            """
            SELECT count(*) AS n,
                   percentile_cont(0.95) WITHIN GROUP (ORDER BY elapsed_ms) AS p95,
                   percentile_cont(0.50) WITHIN GROUP (ORDER BY elapsed_ms) AS p50,
                   max(elapsed_ms) AS worst
              FROM ops.chat_log
             WHERE origin = %s AND asked_at >= now() - %s::interval
            """,
            (origin, window),
        ).fetchone()
    return {"origin": origin, "window": window, "n": row[0],
            "p50_ms": float(row[2]) if row[2] is not None else None,
            "p95_ms": float(row[1]) if row[1] is not None else None,
            "worst_ms": row[3]}


def coverage(origin: str = "api", window: str = "7 days") -> dict:
    """覆盖率。分母是**这一窗口里的全部问答请求**，
    分子是其中真的给出了引用答案（`NOT refused AND n_citations > 0`）的那些。

    这个口径要写清楚它不是什么：它**不是**「语料被问到了多少」，
    而是「用户的问题有多少被答上了」。两者都叫覆盖率，但换一个定义就换一个数，
    而这种指标最容易在汇报里被悄悄换掉。
    """
    with lx.pg_conn() as conn:
        row = conn.execute(
            """
            SELECT count(*) AS n,
                   count(*) FILTER (WHERE NOT refused AND n_citations > 0) AS answered,
                   count(*) FILTER (WHERE refused) AS refused,
                   count(*) FILTER (WHERE degraded) AS degraded
              FROM ops.chat_log
             WHERE origin = %s AND asked_at >= now() - %s::interval
            """,
            (origin, window),
        ).fetchone()
    n = row[0] or 0
    return {"origin": origin, "window": window, "n": n, "answered": row[1],
            "refused": row[2], "degraded": row[3],
            "coverage_rate": round(row[1] / n, 4) if n else None}


def cost_per_1k(origin: str = "api", window: str = "7 days",
                price_in: float = 0.0, price_out: float = 0.0) -> dict:
    """单次成本口径：**每 1000 次请求花了多少钱**。

    分子 = Σ(prompt_tokens × 单价 + completion_tokens × 单价)，分母 = 请求数 / 1000。
    单价必须由调用方给 —— 写死在代码里的话，模型降价那天这个指标会静默地继续用旧价，
    而它看起来完全正常。给 0 就是「现在还不知道单价」，输出里的 `priced: false`
    就是这件事的明证，比一个编出来的数字诚实。
    """
    with lx.pg_conn() as conn:
        row = conn.execute(
            """
            SELECT count(*) AS n,
                   coalesce(sum(prompt_tokens), 0) AS tin,
                   coalesce(sum(completion_tokens), 0) AS tout
              FROM ops.chat_log
             WHERE origin = %s AND asked_at >= now() - %s::interval
            """,
            (origin, window),
        ).fetchone()
    n, tin, tout = row[0] or 0, int(row[1]), int(row[2])
    priced = price_in > 0 or price_out > 0
    total = tin / 1e6 * price_in + tout / 1e6 * price_out if priced else None
    return {"origin": origin, "window": window, "n": n,
            "prompt_tokens": tin, "completion_tokens": tout,
            "priced": priced,
            "cost_per_1k_queries": round(total * 1000 / n, 6) if (priced and n) else None}


def summary(origin: str = "api", window: str = "7 days") -> dict:
    """三个新指标一次拿全。给 CLI 和 DoD 用。"""
    return {
        "p95_latency_ms": p95_latency(origin, window),
        "coverage_rate": coverage(origin, window),
        "cost_per_1k_queries": cost_per_1k(origin, window),
    }


# ------------------------------------------------------------------ CLI


def main() -> int:  # pragma: no cover - CLI
    import argparse

    ap = argparse.ArgumentParser(description="请求台账 / 坏例回捞（C8 / C10）")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_conf = sub.add_parser("ask", help="问一句并记账（origin=cli）")
    p_conf.add_argument("question")
    p_conf.add_argument("--origin", default="cli", choices=ORIGINS)

    sub.add_parser("sweep", help="按规则扫一遍台账").add_argument(
        "--origin", default=None, choices=ORIGINS)

    sub.add_parser("purge", help="清掉某个非 api 来源的台账（DoD 跑之前清）").add_argument(
        "origin", choices=ORIGINS)

    p_rep = sub.add_parser("replay", help="用 trace_id 复现当次检索")
    p_rep.add_argument("trace_id")

    p_cap = sub.add_parser("capture", help="手工捞一条坏例")
    p_cap.add_argument("trace_id")
    p_cap.add_argument("--source", default="human:thumbs_down")
    p_cap.add_argument("--severity", type=int, default=3)
    p_cap.add_argument("--note", default="")

    sub.add_parser("open", help="看来处理的坏例")

    p_st = sub.add_parser("status", help="改坏例状态")
    p_st.add_argument("bad_case_id")
    p_st.add_argument("status", choices=("open", "triaged", "fixed", "wontfix"))

    p_sum = sub.add_parser("summary", help="P95 / 覆盖率 / 成本")
    p_sum.add_argument("--origin", default="api", choices=ORIGINS)
    p_sum.add_argument("--window", default="7 days")

    args = ap.parse_args()

    if args.cmd == "ask":
        # 一个变量管两处：`rag.answer()` 用的 k 和 `record()` 记下的 k 必须是同一个数。
        # 写死两个数（原来 answer 默认 5、record 也写 5）时它们恰好一致，
        # 但 2026-12-09 把默认抬到 10 的那天，record 还是 5 —— 台账里记的窗口
        # 和实际窗口就对不上了，而回放（`replay()`）正是按台账里那个数去重跑的，
        # 它会复现出一个不存在的现场。
        k = 10
        r = rag.answer(args.question, top_k=k)
        record(args.question, r, origin=args.origin, mode="hybrid", top_k=k)
        print(json.dumps({"trace_id": r.trace_id, "refused": r.refused,
                          "citations": len(r.citations)}, ensure_ascii=False))
    elif args.cmd == "sweep":
        print(json.dumps(sweep(args.origin), ensure_ascii=False))
    elif args.cmd == "purge":
        print(json.dumps(purge(args.origin), ensure_ascii=False))
    elif args.cmd == "replay":
        print(json.dumps(replay(args.trace_id), ensure_ascii=False, indent=2))
    elif args.cmd == "capture":
        print(json.dumps(capture(args.trace_id, args.source, args.severity, args.note),
                         ensure_ascii=False))
    elif args.cmd == "open":
        rows = open_cases()
        if not rows:
            print("没有待处理的坏例")
        for r in rows:
            print(f"[{r['severity']}] {r['bad_case_id']} {r['source']:22s} "
                  f"{r['trace_id']}  {r['question'][:40]}")
    elif args.cmd == "status":
        print("已更新" if set_status(args.bad_case_id, args.status) else "没找到")
    elif args.cmd == "summary":
        print(json.dumps(summary(args.origin, args.window), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

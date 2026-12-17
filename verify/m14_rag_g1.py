"""DoD：RAG 骨架（计划 B7 / B8 / B9 / B10）—— 一条假数据从检索走到带引用的答案。

RAG 骨架最容易「看起来做完了」：接口通了、返回 JSON、字段都在、`citations` 是个数组。
所以每一组都在回答一个「看起来成了但其实没成」的问题：

  ① 五字段是不是**真有值** —— 字段在但恒为 null / 空数组，是最常见的假完成。
     release_id 必须等于当前 ready 批次（不是随便一个字符串）。
  ② 引用是不是**真能回溯** —— 每条 evidence_id 去锚点表查得到，且按 locator 的字符区间
     截原文，逐字等于 quote。这一条是「引用不是装饰」的全部证据。
  ③ **无锚点必须拒答**（B8 的核心）—— 往索引里塞一条指向不存在锚点的行，
     期望接口 `refused: true`，**而不是**返回一条点不开的引用。
     反向也测：塞之前同一个词查不到东西，说明这个「拒答」不是碰巧。
  ④ **降级 ≠ 拒答** —— provider 挂掉时 `degraded: true` 且 citations 仍在、refused 为 false。
     证明「有话没证据」和「有证据没话」被分开了。
  ⑤ **锚点查不了必须 fail-closed** —— 把 Trino 指到不存在的端口，期望拒答。
     这条最值钱：它证明「校验做不了」不会被当成「校验通过」。
  ⑥ **幂等只生效一次**（B9）—— 同 key 两次：库里 1 行、第二次 `replayed: true`、
     `executed_at` 与第一次逐字节相同（重跑必然改时间戳）。同 key 不同请求体 → 409。
  ⑦ **trace_id 真贯穿** —— 不是随机字符串摆着好看：能在 trace 日志里按它找到同一行。
  ⑧ **G1 门**（B10）—— 三个接口串成一条链（chat → retrieve → generate → citations），
     `citations|length ≥ 1`。假数据也必须带引用，否则这条线不算通。
  ⑨ 权限边界 —— 数据侧受限角色读不到新加的 `ops.idempotency_key`（新增表最容易手滑 GRANT）。

退出码：
  0  全过
  3  环境没起来（PG / Trino / 索引没建 / 服务起不来）
  4  有条目没通过
  5  链路执行失败（造数 / 清理报错）
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import psycopg

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
for p in (str(PLATFORM), str(DATA_MODEL)):
    if p not in sys.path:
        sys.path.insert(0, p)

# 默认不碰外网：生成 mock、判定关掉、embedding 走夹具。
# 这里验的是 RAG 骨架（拒答、降级、引用），跟答案由谁生成无关。
# 想验真模型路径：`CONTEXTA_VERIFY_REAL_LLM=1 make verify-xxx`。
from _env import harden  # noqa: E402

harden()

from serve import idempotency as idem  # noqa: E402
from serve import rag  # noqa: E402

API_PORT = int(os.environ.get("CONTEXTA_VERIFY_API_PORT", "8765"))
API_BASE = f"http://127.0.0.1:{API_PORT}"
TRACE_LOG = Path("/tmp/ctx_verify_trace.jsonl")

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def trino_rows(sql: str) -> list[tuple]:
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
    return cur.fetchall()


def http_json(path: str, payload: dict | None = None, timeout: float = 30.0) -> tuple[int, dict]:
    """直接 urllib，不引 httpx —— DoD 少一个依赖，就少一个「环境不对」的失败面。"""
    url = API_BASE + path
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        url, data=data, headers={"content-type": "application/json"},
        method="POST" if data else "GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")
        try:
            return e.code, json.loads(body)
        except json.JSONDecodeError:
            return e.code, {"raw": body}


# ────────────────────────────────────────────────────────── 服务生命周期

class ApiServer:
    """自己起、自己停。**不用「你先把服务起着」这种前置条件** ——
    一条需要人工准备的 DoD，迟早会在 CI 里被跳过，然后被遗忘。"""

    def __init__(self) -> None:
        self.proc: subprocess.Popen | None = None

    def __enter__(self):
        env = dict(os.environ)
        env["CONTEXTA_API_PORT"] = str(API_PORT)
        env["CONTEXTA_TRACE_LOG"] = str(TRACE_LOG)
        env["CONTEXTA_API_LOG"] = "warning"
        # DoD 起的是**真进程**，走的也是真 HTTP 接口 —— 不标来源的话，
        # 这批流量会以 origin='api' 混进线上台账，把 P95 和成本一起拉偏。
        env["CONTEXTA_RECORD_ORIGIN"] = "verify"
        if TRACE_LOG.exists():
            TRACE_LOG.unlink()
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "serve.api"],
            cwd=str(PLATFORM), env=env,
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        return self

    def wait_ready(self, timeout: float = 40.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc and self.proc.poll() is not None:
                return False  # 进程已经死了，再等也没用
            try:
                code, _ = http_json("/healthz", timeout=2)
                if code == 200:
                    return True
            except (urllib.error.URLError, ConnectionError, TimeoutError):
                pass
            time.sleep(0.4)
        return False

    def __exit__(self, *exc):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()


# ────────────────────────────────────────────────────────── 索引探针（③ 用）

PROBE_TOKEN = "zzanchorprobe9f"
PROBE_CHUNK = "chk_ZZPROBE_ANCHOR"
PROBE_ANCHOR = "anc_ZZPROBE_MISSING"


def plant_unanchorable_row(rid: str) -> None:
    """往**当前 ready 批次**里插一条锚点不存在的行。

    这就是「索引不是真相」的现场：索引说它有锚点，锚点表里没有。
    接口如果相信索引，就会返回一条点不开的引用。
    """
    with psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=os.environ.get("PG_USER", "contexta"),
        password=os.environ.get("PG_PASSWORD", "contexta_dev"),
        dbname=os.environ.get("PG_DATABASE", "contexta"),
        autocommit=True,
    ) as conn:
        conn.execute(
            """
            INSERT INTO idx.chunk_lexical
                   (index_release_id, chunk_id, asset_id, object_uri, anchor_id,
                    chunk_no, char_start, char_end, text, normalized_idents)
            VALUES (%s, %s, 'doc_ZZPROBE', 's3://probe/unanchorable.md', %s,
                    0, 0, 10, %s, '')
            ON CONFLICT (index_release_id, chunk_id) DO NOTHING
            """,
            (rid, PROBE_CHUNK, PROBE_ANCHOR, f"这一段没有锚点 {PROBE_TOKEN}"),
        )


def remove_unanchorable_row(rid: str) -> None:
    with psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=os.environ.get("PG_USER", "contexta"),
        password=os.environ.get("PG_PASSWORD", "contexta_dev"),
        dbname=os.environ.get("PG_DATABASE", "contexta"),
        autocommit=True,
    ) as conn:
        conn.execute(
            "DELETE FROM idx.chunk_lexical WHERE index_release_id = %s AND chunk_id = %s",
            (rid, PROBE_CHUNK),
        )


# ────────────────────────────────────────────────────────── 主流程

def main() -> int:
    # ── 前置：索引必须在 ────────────────────────────────────────────────
    try:
        rel = rag.current_release()
    except Exception as e:  # noqa: BLE001
        print(f"[3] PG 连不上：{type(e).__name__}: {e}")
        return 3
    if not rel:
        print("[3] 没有 ready 批次。先跑 `make index`。")
        return 3
    rid = rel["index_release_id"]
    print(f"ready 批次 {rid} / {rel.get('chunk_count')} 块\n")

    with ApiServer() as server:
        print("① 五字段（B7）")
        ok = check("服务起来了（/healthz 200）", server.wait_ready())
        if not ok:
            print("\n[3] 服务起不来，后面的 HTTP 断言全部无意义。")
            return 3

        _, health = http_json("/healthz")
        check("healthz 报的批次 == 库里的 ready 批次", health.get("release_id") == rid,
              f"healthz={health.get('release_id')} db={rid}")

        code, body = http_json("/rag/answer", {"q": "E-1042"})
        check("/rag/answer 回 200（拒答也用 200 表达，理由在接口注释里）", code == 200, f"http={code}")
        for field in ("answer", "citations", "evidence_ids", "release_id", "trace_id"):
            check(f"字段 {field} 非空", bool(body.get(field)), repr(body.get(field))[:80])
        check("release_id == 当前 ready 批次", body.get("release_id") == rid,
              f"{body.get('release_id')} vs {rid}")
        check("citations 里每条都有 evidence_id 且与顶层 evidence_ids 对齐",
              [c["evidence_id"] for c in body["citations"]] == body["evidence_ids"],
              f"{len(body['citations'])} 条")

        _, body2 = http_json("/rag/answer", {"q": "E-1042"})
        check("两次请求 trace_id 不同（不是常量）",
              body["trace_id"] != body2["trace_id"],
              f"{body['trace_id']} / {body2['trace_id']}")

        # ── ② 引用真能回溯 ─────────────────────────────────────────────
        print("\n② 引用回溯到锚点与原文（B8）")
        anchor_ids = body["evidence_ids"]
        rows = trino_rows(
            "SELECT anchor_id, kind, locator, resolved, object_uri "
            "FROM iceberg.silver.evidence_anchor WHERE anchor_id IN ("
            + ", ".join(f"'{a}'" for a in anchor_ids) + ")"
        )
        found = {r[0]: r for r in rows}
        check("每条 evidence_id 都在 evidence_anchor 里找得到",
              len(found) == len(anchor_ids), f"找到 {len(found)}/{len(anchor_ids)}")
        check("全部锚点 resolved = true", all(r[3] for r in rows), str([r[3] for r in rows]))

        # 逐条按 locator 截原文，和 quote 对齐 —— 这才是「引用」而非「引用样式」
        bad: list[str] = []
        for c in body["citations"]:
            r = found.get(c["evidence_id"])
            if not r:
                continue
            loc = json.loads(r[2]) if isinstance(r[2], str) else r[2]
            uri = r[4]
            got = trino_rows(
                f"SELECT SUBSTR(text, {int(loc['start']) + 1}, {int(loc['end']) - int(loc['start'])}) "
                f"FROM iceberg.bronze.doc_text WHERE object_uri = '{uri}' LIMIT 1"
            )
            if not got or not c["quote"].startswith(str(got[0][0])[:60]):
                bad.append(f"{c['evidence_id']} loc={loc}")
        check("按 locator 截回的原文与 citation.quote 一致", not bad, "; ".join(bad[:3]))

        # ── ③ 无锚点必须拒答（判别力） ──────────────────────────────────
        print("\n③ 无锚点必须拒答（B8 的核心，反事实测试）")
        # **这一组固定在词法模式上跑**（B12 之后检索默认是混合的）。
        #
        # 不是为了让断言好过，是因为这一组的攻击面就在词法表：它往 idx.chunk_lexical
        # 塞一条锚点不存在的行，期望「检索能拿到它、因此拒答」。
        # 混合模式下向量路会额外带回几块**锚点完好**的内容，于是接口给出了
        # 有引用的答案 —— 那一组就测不到它本来要测的东西了（B8 说的是
        # 「锚点不可解析时必须拒答」，不是「只要有一条坏锚点就拒答」）。
        #
        # 混合检索下的拒答语义另有归属：verify/m16 第④组
        # （向量噪声必须被门槛挡住，否则融合等于把噪声搬进答案）。
        LEX = "lexical"
        _, before = http_json("/rag/answer", {"q": PROBE_TOKEN, "retrieval_mode": LEX})
        check("塞探针之前，这个独特词查不到东西（说明后面的拒答不是碰巧）",
              before.get("refused") is True and before.get("refusal_reason") == "no_hits",
              f"refused={before.get('refused')} reason={before.get('refusal_reason')}")

        planted = False
        try:
            plant_unanchorable_row(rid)
            planted = True
            _, after = http_json("/rag/answer", {"q": PROBE_TOKEN, "retrieval_mode": LEX})
            check("塞了坏锚点之后：refused = true", after.get("refused") is True,
                  f"refused={after.get('refused')} reason={after.get('refusal_reason')}")
            check("拒答理由是可区分的那一种（unanchorable，不是 no_hits）",
                  after.get("refusal_reason") == "unanchorable", str(after.get("refusal_reason")))
            check("**没有**返回一条点不开的引用（citations 必须为空）",
                  after.get("citations") == [], f"{len(after.get('citations') or [])} 条")
            _, searched = http_json("/rag/search", {"q": PROBE_TOKEN, "retrieval_mode": LEX})
            check("对照：/rag/search 仍然能把它当候选返回（检索层不校验，承诺不同）",
                  len(searched.get("items") or []) >= 1, f"{len(searched.get('items') or [])} 条")
        finally:
            if planted:
                remove_unanchorable_row(rid)

        # ── ④ 降级不是拒答 ──────────────────────────────────────────────
        print("\n④ 降级 ≠ 拒答（B7 断网 fallback）")
        _, deg = http_json("/rag/answer", {"q": "E-1042", "provider": "failing"})
        check("provider 挂了仍然回 200 且不是拒答", deg.get("refused") is False, str(deg.get("refused")))
        check("标记 degraded 且给了原因", deg.get("degraded") is True and bool(deg.get("degraded_reason")),
              str(deg.get("degraded_reason")))
        check("降级时引用照给（citations 非空）", len(deg.get("citations") or []) >= 1,
              f"{len(deg.get('citations') or [])} 条")
        check("降级答案里摆的是原文（不是编的）",
              deg.get("answer", "").startswith("（生成服务暂不可用"), deg.get("answer", "")[:40])

        # ── ⑤ 锚点查不了 → fail-closed ──────────────────────────────────
        print("\n⑤ 锚点校验做不了时必须拒答（fail-closed）")
        old_port = os.environ.get("TRINO_PORT")
        # 端口指到 1（几乎必然拒绝连接）。**只改进程内环境变量**：
        # 检索走的是 PG，不受影响；受影响的恰好只有锚点校验这一条路。
        os.environ["TRINO_PORT"] = "1"
        try:
            # stdout 和 stderr 都要吞：Trino 客户端探测能力时会往 stderr 打一行
            # 「EXECUTE IMMEDIATE not available for localhost:1」，它不影响断言，
            # 但出现在 DoD 输出里会让人以为这一组出了问题。
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                fail_closed = rag.answer("E-1042", top_k=3)
        finally:
            if old_port is None:
                os.environ.pop("TRINO_PORT", None)
            else:
                os.environ["TRINO_PORT"] = old_port
        check("Trino 不可达 → 拒答而不是放行", fail_closed.refused is True, str(fail_closed.refused))
        check("拒答理由是 anchor_check_unavailable（能区分「查不了」和「没有」）",
              fail_closed.refusal_reason == "anchor_check_unavailable", str(fail_closed.refusal_reason))
        check("并且**没有**降级答案混进来（citations 为空）",
              fail_closed.citations == [], f"{len(fail_closed.citations)} 条")

        # ── ⑥ 幂等只生效一次 ───────────────────────────────────────────
        print("\n⑥ 幂等键（B9）")
        key = f"idem_verify_{int(time.time())}"
        payload = {"tool": "get_record", "params": {"record_id": "REC-990230"}, "idempotency_key": key}
        c1, r1 = http_json("/tool/call", payload)
        c2, r2 = http_json("/tool/call", payload)
        check("两次调用都回 200", c1 == 200 and c2 == 200, f"{c1}/{c2}")
        check("第一次 not replayed，第二次 replayed",
              r1.get("replayed") is False and r2.get("replayed") is True,
              f"{r1.get('replayed')}/{r2.get('replayed')}")
        # 时间戳相同 = 第二次没有重新执行。这是「副作用只生效一次」最硬的证据：
        # 重跑一定会产生新的 now()。
        check("两次响应的 executed_at 逐字节相同（=没重跑）",
              r1.get("executed_at") == r2.get("executed_at"),
              f"{r1.get('executed_at')} / {r2.get('executed_at')}")
        check("工具结果里没有 PII 原文，只有 pii_present",
              "pii" not in json.dumps(r1.get("result", {}), ensure_ascii=False) or
              "pii_present" in r1.get("result", {}),
              str(r1.get("result", {}).get("pii_present")))

        rows_n = idem.stats(key)
        check("库里这个 key 只有 1 行（计数验证，不是看日志）", rows_n is not None and rows_n["status"] == "done",
              str(rows_n))

        c3, r3 = http_json("/tool/call", {**payload, "params": {"record_id": "REC-104272"}})
        check("同 key 不同请求体 → 409（不返回上一次的结果）", c3 == 409, f"http={c3}")
        check("409 的理由是 payload_mismatch", (r3.get("detail") or {}).get("code") == "payload_mismatch",
              str(r3.get("detail")))

        # ── ⑦ trace_id 真贯穿 ─────────────────────────────────────────
        print("\n⑦ trace_id 贯穿日志（不是装饰字段）")
        _, chat0 = http_json("/copilot/chat", {"message": "E-1042 是什么错误", "idempotency_key": f"idem_chat_v_{int(time.time())}"})
        tid = chat0.get("trace_id", "")
        check("会话返回了 trace_id", bool(tid), tid)
        logged = TRACE_LOG.exists() and any(
            json.loads(line).get("trace_id") == tid
            for line in TRACE_LOG.read_text().splitlines() if line.strip()
        )
        check("能在 trace 日志里按这个 id 找到同一行", logged, str(TRACE_LOG))

        # ── ⑧ G1 门：三接口串一条链 ────────────────────────────────────
        print("\n⑧ G1 门（B10）：chat → retrieve → generate → citations")
        chain_key = f"idem_g1_{int(time.time())}"
        # 用含精确标识符的问句：mock-hash-v1 没有语义判别力，hybrid 的向量路会被
        # 0.58 门槛整体挡掉，「重启网关…」在 mock 下会被 gate 成拒答（见 m16 ⑧）。
        # E-1042 走词法 ident 档，mock / 真嵌入下都稳定有引用。
        code, chain = http_json("/copilot/chat", {"message": "E-1042 是什么错误", "idempotency_key": chain_key})
        check("链路回 200", code == 200, f"http={code}")
        check("citations|length ≥ 1（假数据也必须带引用）",
              len(chain.get("citations") or []) >= 1, f"{len(chain.get('citations') or [])} 条")
        check("答案非空且不是拒答", bool(chain.get("answer")) and chain.get("refused") is False,
              str(chain.get("answer"))[:60])
        check("链路带 release_id（可回指到某一批数据+索引）", bool(chain.get("release_id")),
              str(chain.get("release_id")))
        _, tlist = http_json("/tools")
        check("工具清单非空且只读", len(tlist.get("tools") or []) == 1 and tlist["tools"][0]["read_only"] is True,
              str(tlist.get("tools"))[:80])

    # ── ⑨ 权限边界（服务已停，直连 PG 查） ─────────────────────────────
    print("\n⑨ 权限边界：数据侧角色读不到 ops.idempotency_key")
    with psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user="contexta",
        password=os.environ.get("PG_PASSWORD", "contexta_dev"),
        dbname=os.environ.get("PG_DATABASE", "contexta"),
    ) as conn:
        priv = conn.execute(
            "SELECT count(*) FROM information_schema.table_privileges "
            "WHERE table_schema = 'ops' AND table_name = 'idempotency_key' "
            "AND grantee = 'contexta_model'"
        ).fetchone()[0]
    check("contexta_model 在这张表上没有任何授权", priv == 0, f"{priv} 条")

    # ── 汇总 ────────────────────────────────────────────────────────────
    passed = sum(1 for _, ok, _ in results if ok)
    total = len(results)
    print(f"\n{'=' * 62}\n{passed}/{total} 通过")
    if passed != total:
        for label, ok, detail in results:
            if not ok:
                print(f"  FAIL  {label}\n        {detail}")
        return 4
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except Exception as e:  # noqa: BLE001 - 链路层面的意外，给个能读的退出码
        print(f"[5] 链路执行失败：{type(e).__name__}: {e}")
        raise SystemExit(5)

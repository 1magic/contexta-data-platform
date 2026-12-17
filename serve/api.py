"""对外 HTTP 接口：检索、问答、最小会话、只读工具。

四个接口的责任边界，按「承诺的重量」排：

    /healthz       不说业务，只说「我还活着、我看的是哪一批」
    /rag/search    给**候选**。不构成断言，所以不校验引用（理由见 citations.py）
    /rag/answer    给**结论**，每条带可点开的引用。证据不成立就拒答
    /copilot/chat  单轮会话：把 answer 包一层会话外壳。P1 不做多轮上下文
    /tool/call     结构化工具，有副作用概念 → **必须带幂等键**

## 为什么分成四个接口而不是一个「/ask」

因为它们失败的方式不一样，而运维要能根据失败方式判断该修哪里：
search 挂了是索引问题，answer 拒答是数据问题，chat 挂了是会话层，tool 挂了是上游系统。
合成一个接口，所有失败都长成 500。

## 为什么幂等键只对 tool/call 和 copilot/chat 是必填

读接口重放一次无害（最坏多算一次），强制带 key 只会让客户端多写一堆没用的字符串。
判据是**有没有副作用**，不是「接口重不重要」。
"""

from __future__ import annotations

import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

_PLATFORM = Path(__file__).resolve().parents[1]
if str(_PLATFORM) not in sys.path:
    sys.path.insert(0, str(_PLATFORM))

from fastapi import FastAPI, Header, HTTPException, Request  # noqa: E402
from fastapi.middleware.cors import CORSMiddleware  # noqa: E402
from fastapi.responses import JSONResponse, PlainTextResponse  # noqa: E402
from pydantic import BaseModel, Field  # noqa: E402
from slowapi import Limiter, _rate_limit_exceeded_handler  # noqa: E402
from slowapi.errors import RateLimitExceeded  # noqa: E402
from slowapi.util import get_remote_address  # noqa: E402

from serve import badcase as bc  # noqa: E402
from serve import idempotency as idem  # noqa: E402
from serve import rag
from serve import logging_json  # noqa: E402
from serve import metrics  # noqa: E402
from serve import query_service  # noqa: E402
from serve import release as rel_mod, tools  # noqa: E402
from serve import tracing  # noqa: E402

# 模块加载时就初始化（幂等）。没有 exporter 时它只是把结构备好，不产生 IO ——
# 真接 Tempo 那天只需在 `main()` 里多传一个 exporter，调用点一行不改。
TRACING_ON = tracing.setup()

# API 限流：默认按客户端 IP，60 次/分钟。
# 生产环境应换成 RedisStorage 以便多实例共享配额。
limiter = Limiter(key_func=get_remote_address, default_limits=["60/minute"])

app = FastAPI(
    title="Contexta API",
    version="0.1.0",
    description="P1 骨架：检索 → 引用校验 → 生成。mock provider 默认开启。",
)

# CORS：未配置时不允许任何跨域来源；通过 CONTEXTA_API_CORS_ORIGINS 覆盖。
_cors_origins = [o.strip() for o in (os.environ.get("CONTEXTA_API_CORS_ORIGINS") or "").split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
app.include_router(query_service.router)


@app.middleware("http")
async def _trace_middleware(request, call_next):
    """HTTP 入口开 span，并**在这里生成业务 trace_id**。

    为什么 id 要在入口生成、再往下传，而不是让 `rag.answer` 自己生成：
    后者会导致「HTTP 那一层的 span 上没有这个 id」—— 因为 span 在业务 id 产生之前
    就已经开着了。症状是：按 trace_id 去后端查，查得到三段业务 span，
    查不到那次请求的入口 —— 而排障时第一个要看的恰恰是入口。

    id 生成后放进 `request.state`，端点取它传给 `rag.*`。`X-Request-Id` 头优先
    （客户端带了自己的 id 就尊重它，这也让「用户报的 trace_id」和日志能对上）。

    框架自己也会产生 span（FastAPI/Starlette 的 endpoint span），所以 `rag.answer`
    的父不一定是这一层 —— 中间可能夹着 `fastapi.endpoint`。这不是问题，
    只要它们在**同一棵 trace** 上，面包屑就连得起来。
    """
    tid = request.headers.get("x-request-id") or rag.new_trace_id()
    request.state.trace_id = tid
    started = time.perf_counter()
    status = 500
    route = request.url.path
    with tracing.span("http.request", **{
        tracing.TRACE_ID_ATTR: tid,
        "http.method": request.method,
        "http.path": request.url.path,
    }) as sp:
        try:
            response = await call_next(request)
            status = response.status_code
            matched = request.scope.get("route")
            route = getattr(matched, "path", route) or route
            tracing.annotate(sp, **{"http.status_code": status})
            # 响应头里回写同一个 id：客户端拿着它来对日志/台账，这是回捞的入口。
            if "x-trace-id" not in {k.lower() for k in response.headers}:
                response.headers["X-Trace-Id"] = tid
            return response
        finally:
            elapsed = time.perf_counter() - started
            if request.url.path != "/metrics":
                metrics.record_http(request.method, route, status, elapsed)
                logging_json.log_event(
                    "http.request",
                    service="contexta-api",
                    component="http",
                    method=request.method,
                    path=request.url.path,
                    route=route,
                    status=status,
                    duration_ms=round(elapsed * 1000, 2),
                    trace_id=tid,
                )


def _tid(request) -> str | None:
    """取中间件生成的业务 trace_id。拿不到就返回 None，让下游自己生成 ——
    埋点挂了不该让请求答不出来。"""
    return getattr(getattr(request, "state", None), "trace_id", None)


# ────────────────────────────────────────────────────────── 请求模型

class SearchRequest(BaseModel):
    q: str = Field(min_length=1, max_length=500)
    top_k: int = Field(default=10, ge=1, le=50)
    # 检索模式（hybrid / lexical / vector）。默认 hybrid，三个接口都接受它。
    # 暴露成请求参数不是为了给终端用户用，是为了让「融合到底有没有用」这件事
    # 能在**同一个服务进程、同一份数据**上被对比出来 ——
    # 换个环境变量再重启服务，两次测的就不是同一时刻的数据了。
    retrieval_mode: str | None = None


class AnswerRequest(BaseModel):
    q: str = Field(min_length=1, max_length=500)
    top_k: int = Field(default=10, ge=1, le=50)
    # 检索模式（hybrid / lexical / vector）。默认 hybrid，三个接口都接受它。
    # 暴露成请求参数不是为了给终端用户用，是为了让「融合到底有没有用」这件事
    # 能在**同一个服务进程、同一份数据**上被对比出来 ——
    # 换个环境变量再重启服务，两次测的就不是同一时刻的数据了。
    retrieval_mode: str | None = None
    # 允许按请求切 provider。存在的理由不是给用户选，是让 DoD 能在**同一个服务进程**里
    # 造出「provider 挂了」这个状态，而不用重启服务换个环境变量。
    provider: str | None = None


class ChatRequest(BaseModel):
    message: str = Field(min_length=1, max_length=500)
    conversation_id: str | None = None
    top_k: int = Field(default=10, ge=1, le=50)
    # 检索模式（hybrid / lexical / vector）。默认 hybrid，三个接口都接受它。
    # 暴露成请求参数不是为了给终端用户用，是为了让「融合到底有没有用」这件事
    # 能在**同一个服务进程、同一份数据**上被对比出来 ——
    # 换个环境变量再重启服务，两次测的就不是同一时刻的数据了。
    retrieval_mode: str | None = None
    idempotency_key: str = Field(min_length=8, max_length=128)


class ToolCallRequest(BaseModel):
    tool: str
    params: dict = Field(default_factory=dict)
    idempotency_key: str = Field(min_length=8, max_length=128)


class FeedbackRequest(BaseModel):
    """对一个已经答过的请求表态。

    `trace_id` 必填 —— 这是整个回捞机制的入口。没有它，「这条答得不对」就只能变成
    一句口头抱怨：既定位不到当次检索，也没法在改完之后验证「是不是真的好了」。
    """
    trace_id: str = Field(min_length=8, max_length=64)
    helpful: bool
    note: str = Field(default="", max_length=1000)


# ────────────────────────────────────────────────────────── 健康与自述

@app.get("/healthz")
@limiter.limit("100/minute")
def healthz(request: Request):
    """**不返回 500**。一个健康检查在依赖挂掉时返回 500，会让编排器以为容器死了，
    然后重启一个本来好好的进程 —— 而真正的问题是它依赖的东西。

    所以这里永远 200，把「哪一项不健康」写在 body 里。
    """
    try:
        rel = rag.current_release()
    except Exception as e:  # noqa: BLE001
        return {"status": "degraded", "pg": f"error:{type(e).__name__}", "release_id": ""}
    if not rel:
        # 没索引不是「死了」，是「还没建」。这两种状态要分开：
        # 前者要修，后者跑一次 `make index` 就好。
        return {"status": "no_index", "pg": "ok", "release_id": "", "chunk_count": 0}
    return {
        "status": "ok",
        "pg": "ok",
        "release_id": rel["index_release_id"],
        "data_release_id": rel.get("data_release_id", ""),
        "chunk_count": rel.get("chunk_count", 0),
        # 发布指针（B15）。**每次请求现查** —— 这里不缓存是刻意的：
        # 「改了指针但服务还在用旧版」这个状态看起来和正常一模一样。
        "published_release_id": _published_release_id(),
        # 埋点状态（C9）。**没有这一行，运维要靠猜「到底有没有埋点」** ——
        # 而「日志里没看到 span」和「根本没装 SDK」在症状上一模一样。
        # 「on」本身还不够：装上了但没 exporter 时 span 会被丢弃，
        # 那种状态和「正常埋点」在外部观察上同样是「看不到 span」。所以连去处一起说。
        "tracing": _tracing_state(),
    }


def _tracing_state() -> str:
    """`off` / `on:discarded` / `on:<去处>`。三种说法对应三种处置，不该合成一个 `on`。"""
    if not TRACING_ON:
        return "off"
    kind = (os.environ.get("CONTEXTA_OTEL_EXPORT") or "").strip().lower()
    if kind in ("", "none", "off"):
        return "on:discarded"
    if kind == "file":
        return f"on:file:{os.environ.get('CONTEXTA_OTEL_FILE', '/tmp/contexta_spans.jsonl')}"
    return f"on:{kind}"


def _published_release_id() -> str:
    """当前发布版本。查不到就返回空串，不让它影响接口可用性 ——
    没有发布指针不等于服务坏了（P1 阶段本来就没发布过）。"""
    try:
        cur = rel_mod.current_pointer()
    except Exception:  # noqa: BLE001
        return ""
    return (cur or {}).get("release_id", "")


@app.get("/metrics")
@limiter.limit("100/minute")
def metrics_endpoint(request: Request):
    """Prometheus 文本暴露：进程内指标 + 从 PG/Nessie 缓存的业务 gauge（ADR 0015）。"""
    return PlainTextResponse(
        metrics.render(),
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )


@app.get("/release/current")
def release_current():
    """看服务此刻认为自己在跑哪一版。

    这个端点是「改指针即生效」的可观测面：回滚之后**调它一次**就能确认，
    而不是去看进程启动时间或者翻日志。
    """
    cur = rel_mod.current_pointer()
    return {"pointer": cur, "env": rel_mod.DEFAULT_ENV}


@app.get("/tools")
def list_tools():
    return {"tools": tools.list_tools()}


# ────────────────────────────────────────────────────────── 检索

@app.post("/rag/search")
@limiter.limit("30/minute")
def rag_search(req: SearchRequest, request: Request,
               x_request_id: str | None = Header(default=None)):
    """返回候选。**带 resolved 提示但不做校验** —— 见 citations.py 的「承诺越重，校验越严」。"""
    # trace_id 取中间件生成的那个（它已经挂在 http.request span 上了）。
    # 拿不到才自己生成 —— 埋点挂了不该让检索答不出来。
    trace_id = _tid(request) or x_request_id or rag.new_trace_id()
    try:
        hits, release, strategy = rag.retrieve(req.q, req.top_k, mode=req.retrieval_mode)
    except Exception as e:  # noqa: BLE001
        # 参数错和依赖挂掉必须分开：前者是调用方的问题（改请求就能好），
        # 后者是服务的问题（重试或看依赖）。都回 503 会让客户端对「模式名写错了」
        # 做重试——而重试一百次也不会好，只会把日志刷满。
        if isinstance(e, ValueError):
            raise HTTPException(status_code=400, detail=str(e)) from e
        raise HTTPException(status_code=503, detail=f"retrieve_failed:{type(e).__name__}") from e
    return {
        "items": [
            {
                "chunk_id": h["chunk_id"],
                "asset_id": h["asset_id"],
                "object_uri": h["object_uri"],
                "evidence_id": h["anchor_id"],
                "chunk_no": h["chunk_no"],
                "locator": {"kind": "chars", "start": h["char_start"], "end": h["char_end"]},
                "text": h["text"],
            }
            for h in hits
        ],
        "release_id": release.get("index_release_id", ""),
        "query_strategy": strategy,
        "trace_id": trace_id,
    }


# ────────────────────────────────────────────────────────── 问答

@app.post("/rag/answer")
@limiter.limit("30/minute")
def rag_answer(req: AnswerRequest, request: Request,
               x_request_id: str | None = Header(default=None)):
    """五字段回答。拒答也是 200 —— 它不是错误，是一个**有理由的结果**。

    用 4xx 表达拒答的后果：客户端要么把「没找到资料」当成 bug 报给用户，
    要么在 catch 里把它和服务故障混在一起重试，而重试对拒答毫无用处。
    """
    try:
        result = rag.answer(
            req.q,
            top_k=req.top_k,
            provider_name=req.provider,
            trace_id=_tid(request) or x_request_id,
            mode=req.retrieval_mode,
        )
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=f"answer_failed:{type(e).__name__}") from e
    _record(req.q, result, top_k=req.top_k, mode=req.retrieval_mode)
    return JSONResponse(content=result.as_dict(), headers={"X-Trace-Id": result.trace_id})


# ────────────────────────────────────────────────────────── 反馈 / 台账

@app.post("/feedback")
@limiter.limit("30/minute")
def feedback(req: FeedbackRequest, request: Request):
    """对一个 trace 表态。**只处理差评** —— 好评不产生待办。

    这不是偷懒。待办表的语义是「有人要动手」。一条好评要谁动手？没有人。
    把它也写进去的后果是待办列表里混进一堆不需要动作的行，
    而人看列表的习惯是「扫一眼、发现都是噪音、以后不看了」——
    那比没有待办表更坏。

    差评的 severity 直接给 3（最高）：规则捞的坏例有几百条，
    人报的可能只有一条，而**人报的那条一定是最疼的**。
    """
    if req.helpful:
        return {"recorded": False, "reason": "好评不进待办（待办的语义是有人要动手）"}
    try:
        out = bc.capture(req.trace_id, source="human:thumbs_down", severity=3, note=req.note)
    except ValueError as e:
        # 台账里没有这个 trace：可能这个请求根本没走本服务，或者已经被清理。
        # 404 而不是 500 —— 这是调用方的问题（trace_id 拿错了），不是服务坏了。
        raise HTTPException(status_code=404, detail=str(e)) from e
    return {"recorded": out["created"], "bad_case_id": out["bad_case_id"],
            "replay_hint": f"/replay/{req.trace_id}"}


@app.get("/replay/{trace_id}")
@limiter.limit("30/minute")
def replay(trace_id: str, request: Request):
    """用 trace_id 复现当次检索。四种结论见 badcase.replay 的 docstring。"""
    try:
        return bc.replay(trace_id)
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e


@app.get("/ops/summary")
@limiter.limit("30/minute")
def ops_summary(request: Request, origin: str = "api", window: str = "7 days"):
    """C8 要的三个新指标：延迟 P95 / 覆盖率 / 单次成本。"""
    if origin not in bc.ORIGINS:
        raise HTTPException(status_code=400, detail=f"unknown_origin:{origin}")
    return bc.summary(origin=origin, window=window)


# 台账的来源。默认 api；DoD 起服务时设成 verify。
#
# 为什么需要这个开关：DoD 走的是**真的 HTTP 接口**（m14 起真进程、m20/m22 用 TestClient），
# 它们产生的记录和线上流量长得一模一样。不区分的话，`ops.chat_log` 里会混进
# 几十条测试流量，而「线上 P95」这个数就被测试拉偏了 —— 偏偏它看起来完全正常。
#
# 不用请求头传：那是客户端能伪造的东西，而这一列要回答的是「这条记录是真是假」。
# 每次记账现读环境变量（不是模块级常量）：DoD 有时在同一进程里 import 本模块，
# 模块级常量会在 import 那一刻定住，之后再设就不生效 —— 而那种失效是静默的。


def _record(question: str, result, top_k: int, mode: str | None) -> None:
    """写台账。**失败不上抛** —— 观测坏掉不该让请求坏掉。

    但失败必须留下痕迹（stderr），否则「台账悄悄地不写了」这件事
    会一直到某天有人想查历史才发现，而那时历史已经断了一个月。
    这是观测类代码的通用形状：**不影响主流程，但不许静默**。
    """
    origin = os.environ.get("CONTEXTA_RECORD_ORIGIN", "api")
    if origin not in bc.ORIGINS:
        origin = "api"
    try:
        bc.record(question, result, origin=origin,
                  mode=(mode or rag.DEFAULT_MODE), top_k=top_k)
    except Exception as e:  # noqa: BLE001
        print(f"[warn] chat_log 写入失败 trace_id={getattr(result, 'trace_id', '?')}: "
              f"{type(e).__name__}: {e}", flush=True)


# ────────────────────────────────────────────────────────── 会话（单轮）

@app.post("/copilot/chat")
@limiter.limit("30/minute")
def copilot_chat(req: ChatRequest, request: Request):
    """最小会话：单轮。

    `conversation_id` 由客户端给（没给就按幂等键生成一个稳定的），**不落库** ——
    P1 没有会话表，也不该有：多轮上下文要的是消息序列 + 截断策略 + 引用累积，
    那是一个独立的设计，塞进幂等表只会让两边都变形。

    副作用 = 幂等表里那一行。同一 key 连发两次，落到表里的只有一行，
    且第二次返回的响应里 `executed_at` 与第一次**逐字节相同** —— 那就是「没重跑」的证据。
    """
    conv = req.conversation_id or f"conv_{req.idempotency_key[:12]}"

    def execute() -> dict:
        res = rag.answer(req.message, top_k=req.top_k, mode=req.retrieval_mode,
                         trace_id=_tid(request))
        # 记账放在 execute 里，所以**重放不会重复记** —— 幂等层在重放时压根不调它。
        # 这正是想要的：重放不是一次新请求，它没有产生新的观测事实。
        _record(req.message, res, top_k=req.top_k, mode=req.retrieval_mode)
        return {
            "conversation_id": conv,
            "turn": 1,
            "idempotency_key": req.idempotency_key,
            "answer": res.answer,
            "citations": [c.as_dict() for c in res.citations],
            "evidence_ids": res.evidence_ids,
            "release_id": res.release_id,
            "trace_id": res.trace_id,
            "refused": res.refused,
            "refusal_reason": res.refusal_reason,
            "degraded": res.degraded,
            # 这一列就是「副作用只生效一次」的证据：重放时它不变。
            "executed_at": datetime.now(timezone.utc).isoformat(),
        }

    return _idempotent("copilot.chat", req.idempotency_key, req.model_dump(), execute)


# ────────────────────────────────────────────────────────── 工具

@app.post("/tool/call")
@limiter.limit("30/minute")
def tool_call(req: ToolCallRequest, request: Request):
    """只读工具调用。**带幂等键** —— 现在它只读，但接口形状要能撑住以后写的那一天。

    先按读接口设计、以后再加 key 是行不通的：那意味着所有客户端都要改调用方式，
    而改的原因（「现在有副作用了」）恰恰是最不该被忽略的那一次。
    """
    spec = tools.TOOLS.get(req.tool)
    if spec is None:
        raise HTTPException(status_code=404, detail=f"unknown_tool:{req.tool}")

    missing = [p for p in spec.params if not req.params.get(p)]
    if missing:
        raise HTTPException(status_code=422, detail=f"missing_params:{','.join(missing)}")

    def execute() -> dict:
        try:
            out = tools.get_record(**{p: req.params[p] for p in spec.params})
        except tools.ToolUnavailable as e:
            # 降级成结构化错误而不是 500：调用方（copilot）要能继续对话，
            # 说「记录服务暂时不可用」比整轮失败好。
            out = {"found": False, "error": "tool_unavailable", "detail": str(e)}
        return {
            "tool": spec.name,
            "result": out,
            "executed_at": datetime.now(timezone.utc).isoformat(),
        }

    return _idempotent("tool.call", req.idempotency_key, req.model_dump(), execute)


# ────────────────────────────────────────────────────────── 公共

def _idempotent(scope: str, key: str, payload: dict, fn):
    try:
        outcome = idem.run_once(key, scope, payload, fn)
    except idem.IdempotencyConflict as e:
        # 409 而不是 200 + 空结果：同 key 不同请求是**客户端 bug**，
        # 悄悄返回旧结果会让它一直存在，直到某天它以「数据不对」的形式出现在别处。
        raise HTTPException(status_code=409, detail={"code": e.code, "detail": e.detail}) from e
    body = dict(outcome.response)
    body["replayed"] = outcome.replayed
    return body


def main() -> int:
    import os

    import uvicorn

    host = os.environ.get("CONTEXTA_API_HOST", "127.0.0.1")
    port = int(os.environ.get("CONTEXTA_API_PORT", "8000"))
    uvicorn.run(app, host=host, port=port, log_level=os.environ.get("CONTEXTA_API_LOG", "info"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

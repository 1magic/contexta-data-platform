"""埋点（计划 C9）：一次请求的三段 span + trace_id 全链路透传。

计划的 C9 原文：

    retrieve / rerank / generate 三段 span + trace_id 全链路透传（API → 检索 → LLM）
    python -m verify.m3_trace_spans → 一次请求能看到三段 span，trace_id 从入口贯穿到 LLM 调用

## 为什么要有这一层，明明已经有 `trace_id` 和 `ops.chat_log`

`chat_log` 记录的是**结果**（问句、答案、引用数、耗时）。它能回答
「这一次为什么慢」，但回答不了「慢在哪一段」—— 一次 answer 里检索、校验、生成三段串行，
台账只看见总耗时。

这不是「日志不够详细」，是**结构问题**：串行的三段，只有分段计时才能定位。
在总耗时里 1300ms 和 900ms 是同一件事（都很慢），在分段里是两件事
（检索 20ms + 生成 1280ms vs 检索 880ms + 生成 20ms），处置完全不同。

所以这一层的产出不是「更多日志」，是**父子关系**：同一 trace 下三段各自耗时，
且知道自己属于哪一次请求。

## 一个刻意的妥协：业务 trace_id 和 OTel trace_id 并存

OTel 的 trace_id 是 32 位十六进制（`4bf92f3577b34da6a3ce929d0e0e4736`）。
本项目从 P1 起用的业务 `trace_id` 是 **16 位**（`4bf92f3577b34da`）。

看起来该统一成 32 位，但没有这么做，理由是两者的消费者不同：

  · 16 位是**给人**的：日志里一行一条、`grep` 好打、电话里念得出来、写在工单里不烦。
    32 位 hex 在口头沟通里基本不可用（念到第 12 位对方就丢了）。
  · 32 位是**给系统**的：跨服务关联、采样决策、后端索引。

所以业务 id 作为 span 的 attribute（`contexta.trace_id`）挂在**每一个** span 上，
OTel 自己的 trace_id 同时存在。导出到 Tempo/Jaeger 之后按 attribute 检索即可，
而日志里仍然是那个短的。**两个 id 各干各的活，比统一成一个谁都不好用要好。**

## span 去哪了：默认丢弃，设一个环境变量就落地

没设 `CONTEXTA_OTEL_EXPORT` 时，`setup()` 之后 span 会生成、父子关系会对、
但**最后没人接收**（内存里组好、然后随进程消失）。这是默认值，不是故障。

要让它落地，加一个变量：

    CONTEXTA_OTEL_EXPORT=file     → 一行一条 JSONL 写进 CONTEXTA_OTEL_FILE（默认 /tmp/contexta_spans.jsonl）
    CONTEXTA_OTEL_EXPORT=console  → 打到 stderr，适合肉眼盯一次请求
    CONTEXTA_OTEL_EXPORT=otlp     → 发到 CONTEXTA_OTEL_ENDPOINT（默认 127.0.0.1:4318），需另装 exporter 包

为什么默认不导出：本机没有 collector，开了也只是往不存在的端口发，
而那种失败是静默的 —— 和「丢弃」在体感上没区别，却多了一层「我明明开了埋点」的错觉。

那这一层的核心产出是什么？**结构**：span 名字、边界、属性和父子关系。
将来接 Tempo 只需要换 exporter 取值，retrieve / validate / generate 三个函数一行不用改。

反过来先写「等有 collector 再埋点」的后果：那时候要改的是这三个函数，
而它们各自都有一批 DoD 断言钉着 —— 改它们的成本和风险比现在高一个量级。

## 观测不能成为单点故障

`span()` 在 SDK 缺失、provider 没配、导出器抛异常时**必须退化成 no-op**。
一条答不出问题的服务比一条没有埋点的服务坏得多。
这不是「防御性编程」的泛泛之谈 —— 埋点代码跑在每一次请求的热路径上，
它的任何异常都会变成 5xx。
"""

from __future__ import annotations

import json
import os
import sys
from contextlib import contextmanager
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

SERVICE_NAME = os.environ.get("CONTEXTA_SERVICE_NAME", "contexta-api")

# 业务 trace_id 在 span 上的键名。导出到后端之后就是按这个键检索。
TRACE_ID_ATTR = "contexta.trace_id"

_initialized = False
_tracer = None
# 最近一次请求里「当前 span 的业务 trace_id」。给不方便传参的深层调用用（比如 provider）。
# 用 contextvar 而不是全局变量：一次进程可能并发处理多个请求，全局变量会串。
try:
    from contextvars import ContextVar

    _current_trace: ContextVar[str] = ContextVar("contexta_trace_id", default="")
except Exception:  # pragma: no cover - contextvars 是 3.7+ 标准库，这里只是兜底
    _current_trace = None  # type: ignore[assignment]


class _JsonlFileExporter:
    """把 span 一行一条写进文件（JSONL）——**没装 collector 时的最小去处**。

    为什么不直接装 OTLP exporter：本地没有 collector，装了就是往一个
    不存在的端口发，失败还是静默的 —— 那和「span 被丢弃」在运维体感上没区别。
    先让 span **落地**：这个文件能被 grep、能被 DoD 读、也能事后喂给任何工具。
    「落在哪个文件」和「发到哪个后端」是两个决定，不该捆在一起做。
    """

    def __init__(self, path: str) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def export(self, spans):
        from opentelemetry.sdk.trace.export import SpanExportResult

        try:
            lines = []
            for sp in spans:
                ctx = sp.get_span_context()
                parent = sp.parent
                rec = {
                    "name": sp.name,
                    "trace_id": format(ctx.trace_id, "032x") if ctx else "",
                    "span_id": format(ctx.span_id, "016x") if ctx else "",
                    "parent_span_id": format(parent.span_id, "016x") if parent and parent.span_id else "",
                    "status": sp.status.status_code.name if sp.status else "",
                    "start_ns": sp.start_time,
                    "end_ns": sp.end_time,
                    "attributes": dict(sp.attributes or {}),
                }
                lines.append(json.dumps(rec, ensure_ascii=False))
            with self.path.open("a", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")
            return SpanExportResult.SUCCESS
        except Exception:  # noqa: BLE001 - 导出失败不抛，交回处理器记账
            return SpanExportResult.FAILURE

    def shutdown(self) -> None:
        return None

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return True


def _exporter_from_env():
    """按 `CONTEXTA_OTEL_EXPORT` 造 exporter。不设 = 不导出（和之前的现状一致）。

    这个开关存在的理由：**「不想导出」和「配置写错」是两件事**。
    前者静默是应该的；后者静默会让人以为埋点坏了，然后去查错地方。
    """
    kind = (os.environ.get("CONTEXTA_OTEL_EXPORT") or "").strip().lower()
    if kind in ("", "none", "off"):
        return None
    if kind == "console":
        from opentelemetry.sdk.trace.export import ConsoleSpanExporter

        return ConsoleSpanExporter()
    if kind == "file":
        return _JsonlFileExporter(
            os.environ.get("CONTEXTA_OTEL_FILE", "/tmp/contexta_spans.jsonl"))
    if kind == "otlp":
        # 这一档依赖 opentelemetry-exporter-otlp，**故意不放进 dev 依赖**：
        # 本地没有 collector 时装它只会多一个发不出去的依赖。
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

        return OTLPSpanExporter(
            endpoint=os.environ.get("CONTEXTA_OTEL_ENDPOINT",
                                    "http://127.0.0.1:4318/v1/traces"))
    print(f"[warn] CONTEXTA_OTEL_EXPORT={kind!r} 不认识（可选 none/console/file/otlp），按不导出处理",
          file=sys.stderr)
    return None


def setup(exporter=None, service_name: str | None = None) -> bool:
    """初始化 TracerProvider。**幂等** —— 重复调用不会叠加 provider。

    返回 True 表示真的装了（SDK 在、provider 是新的）；
    False 表示退化成了 no-op（没装 SDK / 已经初始化过）。

    为什么要返回布尔：`make api` 启动时打一行「埋点：已初始化 / 未启用（缺 SDK）」，
    比让运维去猜「到底有没有埋点」好。日志里没有这一行，往往意味着有人在裸跑。
    """
    global _initialized, _tracer
    if _initialized:
        return _tracer is not None

    _initialized = True
    try:
        from opentelemetry import trace
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    except Exception:  # noqa: BLE001 - SDK 不在就退化，不报警（P1 允许裸跑）
        _tracer = None
        return False

    provider = TracerProvider(resource=Resource.create({"service.name": service_name or SERVICE_NAME}))
    if exporter is None:
        # 显式传进来的 exporter 优先（DoD 用 InMemory 抓 span）。
        # 没传就看环境变量；这一步失败也不许上抛 —— 观测不能成为单点故障。
        try:
            exporter = _exporter_from_env()
        except Exception as e:  # noqa: BLE001
            print(f"[warn] 造 span exporter 失败，按不导出处理：{e}", file=sys.stderr)
            exporter = None
    if exporter is not None:
        # 用 SimpleSpanProcessor 而不是 Batch：单机低频服务，批量带来的
        # 「进程退出时最后一批丢了」比省下的那点开销更麻烦。
        # 真要上量再换 Batch，那是性能决定，不是正确性决定。
        provider.add_span_processor(SimpleSpanProcessor(exporter))

    # `set_tracer_provider` 全局只生效一次（OTel 的设计，防止库偷偷换掉别人的 provider）。
    # 已经有人设过就不再设 —— 这正是幂等要处理的情况。
    existing = trace.get_tracer_provider()
    if type(existing).__name__ != "ProxyTracerProvider" and not _is_ours(existing):
        _tracer = existing.get_tracer(SERVICE_NAME)
        return True

    trace.set_tracer_provider(provider)
    _tracer = provider.get_tracer(SERVICE_NAME)
    return True


def _is_ours(provider) -> bool:
    return getattr(provider, "_contexta", False)


def get_tracer():
    return _tracer


def current_trace() -> str:
    """当前请求的业务 trace_id。没在 span 里时返回空串。"""
    return _current_trace.get() if _current_trace is not None else ""


def current_otel_trace_id() -> str:
    """当前 OTel trace id（32 位 hex）；未启用 SDK/不在 span 中返回空串。
    用于日志与 Tempo trace 的联动（Grafana 派生字段）。"""
    try:
        from opentelemetry import trace as _otel_trace

        ctx = _otel_trace.get_current_span().get_span_context()
        if ctx is not None and getattr(ctx, "is_valid", False):
            return format(ctx.trace_id, "032x")
    except Exception:  # noqa: BLE001
        pass
    return ""


@contextmanager
def span(name: str, **attrs):
    """一段 span。**任何情况下都不抛异常**（观测不能成为单点故障）。

    用法刻意做成 contextmanager 而不是装饰器：埋点边界要能在函数中间画
    （比如 `retrieve()` 里「开连接」和「两路检索」是两段），装饰器只能包整个函数。

    属性值统一转成字符串 / 数字：OTel 不接受 `None`，而 `None` 在业务代码里到处都是
    （`degraded_reason` 正常时就是 None）。转成字符串 `"None"` 会把「没有」和
    「值是字符串 None」混起来，所以 None 直接**不挂这个属性**。
    """
    trace_id = current_trace()
    if _tracer is None:
        # 退化路径：不产 span，但**要保证上下文里的业务 trace_id 还能往下传**，
        # 否则没有 SDK 的环境里，深层调用拿不到 trace_id，日志就对不上了。
        token = _current_trace.set(attrs.get(TRACE_ID_ATTR) or trace_id) if _current_trace else None
        try:
            yield None
        finally:
            if _current_trace is not None and token is not None:
                _current_trace.reset(token)
        return

    clean = {}
    for k, v in attrs.items():
        if v is None:
            continue
        clean[k] = v if isinstance(v, (bool, int, float, str)) else str(v)

    # **每个 span 都挂业务 trace_id，不只是根 span。**
    # 只在根上挂的话，导出到后端之后按 `contexta.trace_id` 检索只能查到一条 ——
    # 而这一层的全部意义就是「这一次请求的三段各自多久」，那三段必须自己带着这个键。
    # （第一版漏了，症状是子 span 上 attr_tid=None，而父子关系完全正确。）
    if trace_id and TRACE_ID_ATTR not in clean:
        clean[TRACE_ID_ATTR] = trace_id

    token = None
    if _current_trace is not None:
        new_tid = clean.get(TRACE_ID_ATTR) or trace_id
        if new_tid:
            token = _current_trace.set(str(new_tid))

    try:
        with _tracer.start_as_current_span(name) as sp:
            for k, v in clean.items():
                sp.set_attribute(k, v)
            # span 自己的 id 也挂上：跨服务关联时后端给的是这个，日志里能对上
            ctx = sp.get_span_context()
            if ctx and ctx.trace_id:
                sp.set_attribute("contexta.otel_trace_id", format(ctx.trace_id, "032x"))
            yield sp
    except Exception:  # noqa: BLE001
        # 埋点自身出问题 → 当作没埋点，继续跑业务。
        # **绝不 re-raise**：这里吞掉的异常如果上抛，就会变成一次 5xx，
        # 而用户的问题本来是可以答的。
        yield None
    finally:
        if _current_trace is not None and token is not None:
            _current_trace.reset(token)


def annotate(sp, **attrs) -> None:
    """给已经开着的 span 补属性（span 为 None 时静默）。"""
    if sp is None:
        return
    try:
        for k, v in attrs.items():
            if v is None:
                continue
            sp.set_attribute(k, v if isinstance(v, (bool, int, float, str)) else str(v))
    except Exception:  # noqa: BLE001
        pass


def mark_error(sp, message: str) -> None:
    """把 span 标成出错。**只在真的出错时用** ——
    降级（生成挂了但有证据）不是错误，它有自己的一条路径（见 rag.py）。"""
    if sp is None:
        return
    try:
        from opentelemetry.trace import Status, StatusCode

        sp.set_status(Status(StatusCode.ERROR, message))
        sp.set_attribute("error.message", message)
    except Exception:  # noqa: BLE001
        pass

"""② gate：拿契约当门禁。**过了才允许谈落盘。**

这一阶段只做两件事，但两件都不能省：

  ① 把「源上的对象」翻译成契约规定的报文形状（八件套）；
  ② 拿 JSON Schema 逐条校验，坏的就地判死，**并把失败字段路径写进 gov.contract_violation**。

一个容易做错的细节：`owner` / `pii` 这类字段**不许给隐式缺省**。
    owner 必须由源侧逐个声明（每份文档归谁，只有源知道）；
    pii 允许源级策略（整个源同一敏感级别是常见的），但那条策略必须显式写在 YAML 的
    defaults 里 —— 写出来才是决策，藏在代码里的 `or "low"` 只是运气。
    「漏标按 high 处理」是消费侧的兜底，不是这里的默认值。

另一个细节：`content_type` 取 S3 的 Content-Type 头（事实），不取源侧元数据里的声明（说法）。
    事实和说法不一致的时候，事实优先 —— 这份对象到底是不是 PDF，字节说了算。
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from urllib.parse import unquote

from jsonschema import Draft202012Validator, FormatChecker

from ingest import fetch
from ingest.fetch import FetchedObject
from ingest.registry import SourceSpec

PLATFORM = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = PLATFORM / "contracts" / "data"


@dataclass(frozen=True)
class Violation:
    asset_ref: str
    failed_field: str
    message: str


@dataclass
class GateOutcome:
    accepted: list[dict] = field(default_factory=list)
    rejected: list[Violation] = field(default_factory=list)


def iso_utc(dt: datetime) -> str:
    """契约里所有时间都要求 UTC + Z，且不带微秒（不然两个序列化实现会产出两种字符串）。"""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@lru_cache(maxsize=4)
def validator(contract_name: str) -> Draft202012Validator:
    path = CONTRACTS_DIR / f"{contract_name}.schema.json"
    if not path.exists():
        raise FileNotFoundError(f"找不到契约：{path}")
    schema = json.loads(path.read_text())
    # FormatChecker 必须显式传：jsonschema 默认**不校验** format，
    # 不传的话 date-time 写错也能过，等于这条约束白写。
    return Draft202012Validator(schema, format_checker=FormatChecker())


def _field_of(error) -> str:
    """把 jsonschema 的 error 变成「字段路径」—— 契约违规表里存的是路径，不是整份报文。"""
    path = ".".join(str(p) for p in error.absolute_path)
    if error.validator == "required":
        matched = re.search(r"'([^']+)'", error.message)
        name = matched.group(1) if matched else "?"
        return f"{path}.{name}".lstrip(".")
    return path or "<root>"


def build_record(
    obj: FetchedObject,
    spec: SourceSpec,
    batch_id: str,
    ingested_at: datetime,
) -> dict:
    """把源对象翻译成契约报文 —— **按契约分发**。

    这里的 if 不是坏味道，是边界：源侧长什么样（S3 对象 + 元数据）和契约要什么
    （八件套）天然不是一回事，翻译必须发生在某一层，这一层就是 gate。
    但「每种契约一个函数」是最低成本了 —— 想做到零代码，只能要求所有源都产生同一种报文，
    那等于取消多契约。

    未知契约**当场报错**，不许退化成某个默认翻译器：
    加一张表时最容易犯的错就是忘了写这里的函数，而退化的后果是「表能写、字段全错」。
    """
    builder = _BUILDERS.get(spec.contract_name)
    if builder is None:
        raise KeyError(
            f"契约 {spec.contract_name!r} 没有报文翻译器（ingest/gate.py 的 _BUILDERS）。"
            f"加表四步里的「契约 → 行」这一步漏了。"
        )
    return builder(obj, spec, batch_id, ingested_at)


def _build_doc_asset(
    obj: FetchedObject,
    spec: SourceSpec,
    batch_id: str,
    ingested_at: datetime,
) -> dict:
    """doc_asset：从「对象 + 元数据」拼报文，**不读正文**。

    只放契约里有的键（`additionalProperties: false`），缺的键直接不放 ——
    让「缺字段」由 schema 的 required 报出来，而不是被我们填空成 None 蒙过去。
    """
    owner = obj.meta.get("owner") or spec.defaults.get("owner")
    pii = obj.meta.get("pii") or spec.defaults.get("pii")
    lang = obj.meta.get("lang") or spec.defaults.get("lang")
    # S3 自定义元数据只能是 ASCII，中文标题在源侧一定是百分号编码过的 —— 这里解回来。
    # 顺带说明：这条链路里「源侧怎么写」和「契约要什么」不是同一件事，翻译发生在 gate。
    title = unquote(obj.meta["title"]) if obj.meta.get("title") else None

    record: dict = {
        "schema_version": spec.contract_version,
        # 内容指纹派生 id：同一份文件重复接入必须得到同一个 id，这样「重复接入」是幂等的
        "asset_id": f"doc_{obj.sha256[:16]}",
        "source_id": spec.source_id,
        "ingest_batch_id": batch_id,
        "object": {
            "uri": obj.uri,
            "sha256": obj.sha256,
            "size_bytes": obj.size,
            "content_type": obj.content_type,
        },
        "ingested_at": iso_utc(ingested_at),
    }
    if title:
        record["title"] = title
    if lang:
        record["lang"] = lang
    if pii:
        record["pii"] = pii
    if owner:
        record["owner"] = owner
    if obj.last_modified:
        record["source_updated_at"] = iso_utc(obj.last_modified)
    return record


def event_id_of(ticket_id: str, event_type: str, occurred_at: str | None) -> str:
    """事件 id = (工单号, 事件类型, 发生时间) 的指纹。

    **这是全链路唯一的派生处**：DoD 也 import 它来算「本批应该有哪些 event_id」。
    派生化比存储好 —— 上游说什么不重要，我们按业务键重算，重导出一次也不会漂。
    """
    identity = f"{ticket_id}|{event_type}|{occurred_at}"
    return "evt_" + hashlib.sha256(identity.encode()).hexdigest()[:16]


def _build_ticket_event(
    obj: FetchedObject,
    spec: SourceSpec,
    batch_id: str,
    ingested_at: datetime,
) -> dict:
    """ticket_event：事件本体在**对象正文**里，必须读一次。

    与文档契约的两处根本差别（这两条才是「加一张表」真正贵的地方）：

    ① **要读正文**。文档表靠元数据就能拼出八件套；事件表不行 —— 工单号、事件类型、
       发生时间都在 JSON 里。所以 fetch 多了 read_bytes()，也就多了「正文坏了怎么办」
       这条分支（由 decide 兜住，坏对象判违规，不许炸整批）。

    ② **id 用业务键派生，不用内容指纹**。上游重新导出同一批事件（换缩进、补个字段）
       时字节会变，sha 会变；但 (工单号, 事件类型, 发生时间) 不变。
       拿 sha 派生 id，同一事件会被落两遍，之后按天对账重复计数 —— 而且完全静默。
       所以这里**不采信**上游自带的 event_id（那不可复算），一律自己按业务键重算。

    时间格式：契约要求 UTC + Z 且不带微秒。这里统一走 iso_utc()，
    不直接透传上游字符串 —— 上游给 `+08:00` 或带微秒的写法都是合法的 date-time，
    但同一个事件在两个批次里落成两种字符串，下游按字符串比对就会误判成两次。
    """
    body = json.loads(fetch.read_bytes(obj).decode("utf-8"))
    if not isinstance(body, dict):
        raise ValueError("事件正文必须是 JSON 对象")

    owner = spec.defaults.get("owner")
    pii = spec.defaults.get("pii")

    # occurred_at 归一化后再派生 id：同一时刻的 `...T06:58:00Z` 和 `...T06:58:00.000Z`
    # 必须得到同一个 event_id，否则"同一事件不同写法"会变成两条。
    occurred_raw = body.get("occurred_at")
    occurred = iso_utc(datetime.fromisoformat(str(occurred_raw).replace("Z", "+00:00"))) if occurred_raw else None
    event_id = event_id_of(body.get("ticket_id"), body.get("event_type"), occurred)

    record: dict = {
        "schema_version": spec.contract_version,
        "event_id": event_id,
        "source_id": spec.source_id,
        "ingest_batch_id": batch_id,
        "ticket_id": body.get("ticket_id"),
        "event_type": body.get("event_type"),
        "tenant_id": body.get("tenant_id"),
        "occurred_at": occurred,
        "ingested_at": iso_utc(ingested_at),
    }
    if body.get("priority"):
        record["priority"] = body["priority"]
    if body.get("payload"):
        record["payload"] = body["payload"]
    if pii:
        record["pii"] = pii
    if owner:
        record["owner"] = owner
    return record


_BUILDERS = {
    "doc_asset": _build_doc_asset,
    "ticket_event": _build_ticket_event,
}


def _ref_of(record: dict, obj: FetchedObject) -> str:
    """违规记录里存「哪个对象」—— 文档用 object.uri，事件没有 object，退回对象自身的 uri。

    都要能一眼定位到源上那个文件：只记 event_id 的话，运维还得反查是哪次上传。
    """
    return (record.get("object") or {}).get("uri") or obj.uri


def decide(objects: list[FetchedObject], spec: SourceSpec, batch_id: str) -> GateOutcome:
    """批量判定。一次运行内 ingested_at 取同一个值 —— 这批就是这一刻接进来的。

    单个对象**翻译失败**（正文不是 JSON、编码坏了）不许让整批崩：
    那是「这个对象坏了」，不是「这批不能跑」。所以翻译也包在 try 里，
    失败就地判违规 —— 一条坏对象不该阻断另外 99 条好数据。
    """
    now = datetime.now(timezone.utc).replace(microsecond=0)
    check = validator(spec.contract_name)
    outcome = GateOutcome()

    for obj in objects:
        try:
            record = build_record(obj, spec, batch_id, now)
        except Exception as e:  # noqa: BLE001 - 正文坏了属于数据问题，不是代码问题
            outcome.rejected.append(
                Violation(
                    asset_ref=obj.uri,
                    failed_field="object",
                    message=f"报文翻译失败：{type(e).__name__}: {str(e)[:160]}",
                )
            )
            continue

        errors = sorted(
            check.iter_errors(record),
            key=lambda e: (".".join(str(p) for p in e.absolute_path), e.message),
        )
        if errors:
            first = errors[0]
            outcome.rejected.append(
                Violation(
                    asset_ref=_ref_of(record, obj),
                    failed_field=_field_of(first),
                    message=first.message,
                )
            )
        else:
            outcome.accepted.append(record)
    return outcome


def main(argv: list[str]) -> int:
    from ingest import fetch
    from ingest.registry import load

    if len(argv) < 2:
        print("用法：python -m ingest.gate <source_id> [batch_id]")
        return 1
    spec = load(argv[1])
    batch_id = argv[2] if len(argv) > 2 else f"batch_{datetime.now(timezone.utc):%Y%m%dT%H%MZ}"
    outcome = decide(fetch.discover(spec), spec, batch_id)
    print(f"过门 {len(outcome.accepted)} 条，拒 {len(outcome.rejected)} 条")
    for v in outcome.rejected:
        print(f"  REJECT  {v.failed_field:24} {v.message[:80]}")
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv))

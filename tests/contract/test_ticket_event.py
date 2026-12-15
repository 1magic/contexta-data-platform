"""ticket_event 契约测试：1 正 5 反。

和 doc_asset 的测试刻意长得不一样的地方，是这条契约真正难的那一点：

    **event_id 是业务键派生，不是文件指纹。**

所以反例里专门有一条「event_id 长得像文件指纹（64 位 hex 前缀、没加 evt_）」——
那种写法不是格式问题，是**语义**问题：拿字节当事件身份，上游重新导出一次就会
把同一批事件再接一遍。这条测试拦的是设计走偏，不是拦一个笔误。

反例同样必须断言「拦在哪个字段」，否则以后 schema 被改松了，测试照样全绿。
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "contracts" / "data" / "ticket_event.schema.json"
FIXTURES = Path(__file__).parents[1] / "fixtures"


@pytest.fixture(scope="module")
def schema() -> dict:
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def validator(schema: dict) -> Draft202012Validator:
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=FormatChecker())


def load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def failed_fields(validator: Draft202012Validator, doc: dict) -> set[str]:
    out: set[str] = set()
    for err in validator.iter_errors(doc):
        path = "/".join(str(p) for p in err.absolute_path)
        if err.validator == "required":
            out.update(re.findall(r"'([^']+)' is a required property", err.message))
        elif err.validator == "additionalProperties":
            # 嵌套的多余字段要带上父路径（payload/debug），只报 debug 分不清是哪一层的
            out.update(f"{path}/{n}" if path else n for n in re.findall(r"'([^']+)'", err.message))
        else:
            out.add(path or "<root>")
    return out


# --------------------------------------------------------------------------- 正例


def test_schema_itself_is_valid(schema: dict) -> None:
    Draft202012Validator.check_schema(schema)


def test_good_fixture_is_valid(validator: Draft202012Validator) -> None:
    problems = failed_fields(validator, load("ticket_event.good.json"))
    assert not problems, f"正例不该报错，实际拦在：{problems}"


# --------------------------------------------------------------------------- 反例


def test_missing_tenant_is_rejected(validator: Draft202012Validator) -> None:
    """缺 tenant：必须卡在 tenant_id。跨租户串数是最贵的事故，不许缺省成某个租户。"""
    got = failed_fields(validator, load("ticket_event.bad_missing_tenant.json"))
    assert "tenant_id" in got, f"缺 tenant 却没拦在 tenant_id 上，实际：{got}"


def test_unknown_event_type_is_rejected(validator: Draft202012Validator) -> None:
    """event_type 不在白名单：必须卡在 event_type。下游按它分流，自由文本等于没有口径。"""
    got = failed_fields(validator, load("ticket_event.bad_event_type.json"))
    assert "event_type" in got, f"非白名单事件类型没被拦住，实际：{got}"


def test_content_fingerprint_as_event_id_is_rejected(validator: Draft202012Validator) -> None:
    """把 event_id 写成文件指纹（裸 16 位 hex，没有 evt_ 前缀）→ 必须拦。

    这条是契约的语义护栏：事件身份来自业务键 (ticket_id, event_type, occurred_at)，
    不是字节。用字节当身份，上游重新导出一次就会把同一事件算两遍。
    """
    doc = load("ticket_event.good.json")
    doc["event_id"] = "75d1f170a473a785"
    got = failed_fields(validator, doc)
    assert "event_id" in got, f"裸 hex 当事件 id 没被拦住，实际：{got}"


def test_payload_with_surprise_field_is_rejected(validator: Draft202012Validator) -> None:
    """payload 里多塞字段也要拦：允许「随便塞」就等于没有 schema，下游拿不到稳定口径。"""
    doc = load("ticket_event.good.json")
    doc["payload"]["debug"] = "oops"
    got = failed_fields(validator, doc)
    assert "payload/debug" in got, f"payload 多余字段没被拦住，实际：{got}"


def test_pii_has_no_default(validator: Draft202012Validator) -> None:
    """pii 缺失必须报错。工单正文常带客户信息，这里给默认值等于把隐私当不需要管的事。"""
    doc = load("ticket_event.good.json")
    doc.pop("pii")
    got = failed_fields(validator, doc)
    assert "pii" in got, f"pii 缺失没被拦住，实际：{got}"

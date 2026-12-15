"""doc_asset 契约测试：1 正 3 反。

反例比正例重要——正例只证明"能过"，反例证明"会拦"。
反例还必须断言**拦在哪个字段**：否则以后把 schema 改松了，测试照样全绿，等于没有。
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "contracts" / "data" / "doc_asset.schema.json"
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
    """把校验错误摊平成"哪个字段出事"，required / additionalProperties 也归到具体字段名。"""
    out: set[str] = set()
    for err in validator.iter_errors(doc):
        if err.validator == "required":
            out.update(re.findall(r"'([^']+)' is a required property", err.message))
        elif err.validator == "additionalProperties":
            out.update(re.findall(r"'([^']+)'", err.message))
        else:
            out.add("/".join(str(p) for p in err.absolute_path) or "<root>")
    return out


# --------------------------------------------------------------------------- 正例


def test_schema_itself_is_valid(schema: dict) -> None:
    """schema 写坏了得在这儿拦住，而不是等接入时才发现。"""
    Draft202012Validator.check_schema(schema)


def test_good_fixture_is_valid(validator: Draft202012Validator) -> None:
    problems = failed_fields(validator, load("doc_asset.good.json"))
    assert not problems, f"正例不该报错，实际拦在：{problems}"


# --------------------------------------------------------------------------- 反例


def test_missing_owner_is_rejected(validator: Draft202012Validator) -> None:
    """缺 owner：必须卡在 owner 上。没有归属的资产，出事没人认领。"""
    doc = load("doc_asset.bad_missing_owner.json")
    got = failed_fields(validator, doc)
    assert "owner" in got, f"缺 owner 却没拦在 owner 上，实际：{got}"


def test_unsupported_content_type_is_rejected(validator: Draft202012Validator) -> None:
    """content_type 不在白名单：必须卡在 object/content_type（接了 .doc 老格式要当场拦）。"""
    doc = load("doc_asset.bad_content_type.json")
    got = failed_fields(validator, doc)
    assert "object/content_type" in got, f"非白名单类型没被拦住，实际：{got}"


def test_unknown_field_is_rejected(validator: Draft202012Validator) -> None:
    """多一个字段也要拦：一旦允许"随手加字段"，下游就会静默忽略它。"""
    doc = load("doc_asset.good.json")
    doc["surprise"] = "oops"
    got = failed_fields(validator, doc)
    assert "surprise" in got, f"多余字段没被拦住，实际：{got}"


def test_pii_has_no_default(validator: Draft202012Validator) -> None:
    """pii 缺失必须报错——默认成 none，等于把隐私当成不需要管的东西。"""
    doc = load("doc_asset.good.json")
    doc.pop("pii")
    got = failed_fields(validator, doc)
    assert "pii" in got, f"pii 缺失没被拦住，实际：{got}"


def test_bad_sha256_is_rejected(validator: Draft202012Validator) -> None:
    """sha256 长度不对：必须在落 raw 前拦住，否则完整性三元组是摆设。"""
    doc = load("doc_asset.good.json")
    doc["object"]["sha256"] = "deadbeef"
    got = failed_fields(validator, doc)
    assert "object/sha256" in got, f"坏 sha256 没被拦住，实际：{got}"

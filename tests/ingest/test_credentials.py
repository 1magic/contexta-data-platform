"""凭据解析：YAML 只写引用名，值从环境变量来。"""

from __future__ import annotations

import pytest

from ingest import credentials


def test_slug_normalizes() -> None:
    assert credentials.slug("biz-docs.api") == "BIZ_DOCS_API"


def test_resolve_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONTEXTA_CRED_BIZ_PG_TOKEN", "t")
    assert credentials.resolve("biz_pg") == {"token": "t"}


def test_resolve_json_blob(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONTEXTA_CRED_BIZ_PG", '{"dsn": "postgresql://x"}')
    assert credentials.resolve("biz_pg") == {"dsn": "postgresql://x"}


def test_missing_ref_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CONTEXTA_CRED_NOPE", raising=False)
    monkeypatch.delenv("CONTEXTA_CRED_NOPE_TOKEN", raising=False)
    with pytest.raises(credentials.CredentialError):
        credentials.resolve("nope")


def test_require_reports_missing_field(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONTEXTA_CRED_BIZ_PG_HOST", "h")
    with pytest.raises(credentials.CredentialError):
        credentials.require("biz_pg", "password")


def test_no_ref_returns_empty() -> None:
    assert credentials.resolve(None) == {}

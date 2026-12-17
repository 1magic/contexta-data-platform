"""注册表：连接器类型、必填字段、以及「不许把凭据写进 YAML」。"""

from __future__ import annotations

import pytest

from ingest.registry import SourceSpecError, parse_spec

BASE = {"source_id": "biz", "contract": "record_event@1.0.0", "serving": True}


def test_s3_spec() -> None:
    spec = parse_spec(
        "biz",
        {**BASE, "connector": {"type": "s3", "bucket": "b", "prefix": "p/"}},
    )
    assert spec.bucket == "b"
    assert spec.root == "b/p/"
    assert spec.location == "s3://b/p/"


def test_s3_bucket_env_substitution(monkeypatch) -> None:
    monkeypatch.setenv("S3_LANDING_BUCKET", "contexta-test-landing")
    spec = parse_spec(
        "biz",
        {**BASE, "connector": {"type": "s3", "bucket": "${S3_LANDING_BUCKET:-contexta-landing}", "prefix": "p/"}},
    )
    assert spec.bucket == "contexta-test-landing"
    assert spec.root == "contexta-test-landing/p/"


def test_s3_bucket_env_default(monkeypatch) -> None:
    monkeypatch.delenv("S3_LANDING_BUCKET", raising=False)
    spec = parse_spec(
        "biz",
        {**BASE, "connector": {"type": "s3", "bucket": "${S3_LANDING_BUCKET:-contexta-landing}", "prefix": "p/"}},
    )
    assert spec.bucket == "contexta-landing"


def test_postgres_spec() -> None:
    spec = parse_spec(
        "biz",
        {
            **BASE,
            "connector": {
                "type": "postgres",
                "credential_ref": "c",
                "query": "select 1",
                "fields": {"id": "id", "updated_at": "updated_at"},
            },
        },
    )
    assert spec.connector["type"] == "postgres"
    assert spec.location == "postgres://c"


def test_mysql_spec() -> None:
    spec = parse_spec(
        "biz",
        {
            **BASE,
            "connector": {
                "type": "mysql",
                "credential_ref": "c",
                "query": "select 1",
                "fields": {"id": "id", "updated_at": "updated_at"},
            },
        },
    )
    assert spec.connector["type"] == "mysql"


def test_db_requires_credential_ref() -> None:
    with pytest.raises(SourceSpecError):
        parse_spec(
            "biz",
            {
                **BASE,
                "connector": {
                    "type": "postgres",
                    "query": "q",
                    "fields": {"id": "id", "updated_at": "updated_at"},
                },
            },
        )


def test_db_requires_fields() -> None:
    with pytest.raises(SourceSpecError):
        parse_spec(
            "biz",
            {
                **BASE,
                "connector": {
                    "type": "postgres",
                    "credential_ref": "c",
                    "query": "q",
                    "fields": {"id": "id"},
                },
            },
        )


def test_inline_secret_is_rejected() -> None:
    with pytest.raises(SourceSpecError):
        parse_spec(
            "biz",
            {
                **BASE,
                "connector": {
                    "type": "postgres",
                    "credential_ref": "c",
                    "password": "oops",
                    "query": "q",
                    "fields": {"id": "id", "updated_at": "updated_at"},
                },
            },
        )


def test_unknown_connector_type() -> None:
    with pytest.raises(SourceSpecError):
        parse_spec("biz", {**BASE, "connector": {"type": "oracle"}})


def test_serving_is_required() -> None:
    with pytest.raises(SourceSpecError):
        parse_spec(
            "biz",
            {
                "source_id": "biz",
                "contract": "record_event@1.0.0",
                "connector": {"type": "s3", "bucket": "b", "prefix": ""},
            },
        )

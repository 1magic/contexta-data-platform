from __future__ import annotations

import pytest

from cli import ctx


@pytest.mark.parametrize(
    "uri,flag,expected_refused",
    [
        ("http://localhost:19121/iceberg/", "", False),
        ("http://127.0.0.1:19121/iceberg/", "", False),
        ("http://host.docker.internal:19121/iceberg/", "", False),
        ("http://nessie.internal:19121/iceberg/", "", True),
        ("https://lakehouse.example.com/iceberg/", "", True),
        # 共享标志优先于 URI（端口转发/隧道场景）
        ("http://localhost:19121/iceberg/", "1", True),
        ("https://lakehouse.example.com/iceberg/", "0", False),
        ("", "", False),
    ],
)
def test_shared_lakehouse_detection(monkeypatch, uri, flag, expected_refused):
    if uri:
        monkeypatch.setenv("CONTEXTA_CATALOG_URI", uri)
    else:
        monkeypatch.delenv("CONTEXTA_CATALOG_URI", raising=False)
    if flag:
        monkeypatch.setenv("CONTEXTA_SHARED_LAKEHOUSE", flag)
    else:
        monkeypatch.delenv("CONTEXTA_SHARED_LAKEHOUSE", raising=False)
    assert ctx._is_shared_lakehouse() is expected_refused
    rc = ctx._dev_write_guard("ingest")
    assert (rc != 0) is expected_refused


def test_dev_ingest_refuses_shared_lakehouse(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("CONTEXTA_CONFIG_DIR", str(tmp_path / "ctx-config"))
    monkeypatch.setenv("CONTEXTA_SHARED_LAKEHOUSE", "1")
    rc = ctx.main(["dev", "ingest", "--source", "seed_s3_apac"])
    assert rc == 5
    err = capsys.readouterr().err
    assert "共享湖仓" in err
    assert "ADR 0014 D7" in err


def test_dev_parse_refuses_shared_lakehouse(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("CONTEXTA_CONFIG_DIR", str(tmp_path / "ctx-config"))
    monkeypatch.delenv("CONTEXTA_SHARED_LAKEHOUSE", raising=False)
    monkeypatch.setenv("CONTEXTA_CATALOG_URI", "http://nessie.internal:19121/iceberg/")
    rc = ctx.main(["dev", "parse"])
    assert rc == 5
    assert "共享湖仓" in capsys.readouterr().err

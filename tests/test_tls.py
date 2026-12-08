"""HTTPS 的信任：Windows 上只信任憑證庫的 ROOT 區（CA 區是順手存下來的中繼憑證，不當成信任的起點）。"""

from __future__ import annotations

import ssl
import sys

import pytest

from arthur_drive import tls


def test_non_windows_uses_python_default(monkeypatch):
    monkeypatch.setattr(tls.sys, "platform", "linux")
    context = tls.default_context()
    assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname


def test_only_root_store_server_auth_certificates_are_trusted(monkeypatch):
    seen = []

    def fake_enum(store):
        seen.append(store)
        return [
            (b"root-any", "x509_asn", True),
            (b"root-tls", "x509_asn", {tls.SERVER_AUTH}),
            (b"root-mail", "x509_asn", {"1.3.6.1.5.5.7.3.4"}),
            (b"crl", "pkcs_7_asn", True),
        ]

    monkeypatch.setattr(tls.ssl, "enum_certificates", fake_enum, raising=False)
    assert tls.root_certificates() == b"root-anyroot-tls"
    assert seen == ["ROOT"], "中繼憑證（CA 區）不當成信任的起點"


def _pretend_windows(monkeypatch):
    """讓 tls 走 Windows 那條路，並記下它怎麼呼叫 ssl.create_default_context。

    tls.sys 就是全域的 sys：改了 sys.platform，標準函式庫的 create_default_context 也會以為在 Windows 上，
    在 Mac 上去讀不存在的 Windows 憑證庫。所以連 create_default_context 一起換掉，只檢查 tls 傳了什麼給它。
    """
    calls = []

    def fake_create_default_context(*args, **kwargs):
        calls.append(kwargs)
        return "context"

    monkeypatch.setattr(tls.sys, "platform", "win32")
    monkeypatch.setattr(tls.ssl, "create_default_context", fake_create_default_context)
    return calls


def test_windows_trusts_only_root_store(monkeypatch):
    calls = _pretend_windows(monkeypatch)
    monkeypatch.setattr(tls, "root_certificates", lambda: b"roots")
    assert tls.default_context() == "context"
    assert calls == [{"cadata": b"roots"}]


@pytest.mark.parametrize("failure", [lambda: b"", OSError("denied"), ssl.SSLError("bad store")])
def test_falls_back_when_root_store_is_unreadable(monkeypatch, failure):
    calls = _pretend_windows(monkeypatch)

    def root_certificates():
        if isinstance(failure, Exception):
            raise failure
        return failure()

    monkeypatch.setattr(tls, "root_certificates", root_certificates)
    assert tls.default_context() == "context"
    assert calls == [{}], "讀不到 ROOT 區就退回 Python 的預設，不帶 cadata"


@pytest.mark.skipif(sys.platform != "win32", reason="只在 Windows 上跑")
def test_windows_context_loads_real_root_certificates():
    context = tls.default_context()
    assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
    assert context.cert_store_stats()["x509_ca"] > 0
    assert sys.platform == "win32"

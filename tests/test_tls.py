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


def test_falls_back_when_root_store_is_unreadable(monkeypatch):
    monkeypatch.setattr(tls.sys, "platform", "win32")
    monkeypatch.setattr(tls, "root_certificates", lambda: b"")
    assert tls.default_context().verify_mode == ssl.CERT_REQUIRED


@pytest.mark.skipif(sys.platform != "win32", reason="只在 Windows 上跑")
def test_windows_context_loads_real_root_certificates():
    context = tls.default_context()
    assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
    assert context.cert_store_stats()["x509_ca"] > 0
    assert sys.platform == "win32"

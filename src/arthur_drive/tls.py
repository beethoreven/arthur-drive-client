"""HTTPS 連線要信任哪些憑證。

Windows 上 `ssl.create_default_context()` 會把憑證庫的「受信任的根憑證授權單位」（ROOT）與
「中繼憑證授權單位」（CA）兩區都當成信任的起點。CA 區是 Windows 順手存下來的中繼憑證：某個根憑證
被移除或不再信任之後，它底下存過的中繼憑證在 Python 裡仍然被信任；那裡也常留著過期的交互簽署憑證
（例如由 ISRG Root X1 簽發、2025-09 到期的 ISRG Root X2），OpenSSL 選到它就回「certificate has expired」。
所以在 Windows 上只信任 ROOT 區裡能用來驗證伺服器的憑證，信任範圍跟 Windows 的根憑證清單一致；
代價是沒附上中繼憑證的伺服器會連不上。其他系統照 Python 的預設。
"""

from __future__ import annotations

import ssl
import sys

SERVER_AUTH = "1.3.6.1.5.5.7.3.1"


def root_certificates() -> bytes:
    """Windows 的 ROOT 區裡可以驗證伺服器的憑證（DER，接在一起）。"""
    found = []
    for certificate, encoding, trust in ssl.enum_certificates("ROOT"):  # type: ignore[attr-defined]
        if encoding == "x509_asn" and (trust is True or SERVER_AUTH in trust):
            found.append(certificate)
    return b"".join(found)


def default_context() -> ssl.SSLContext:
    if sys.platform != "win32":
        return ssl.create_default_context()
    try:
        roots = root_certificates()
    except (OSError, ssl.SSLError):
        roots = b""
    if not roots:  # 讀不到 ROOT 區：退回 Python 的預設，總比完全連不上好
        return ssl.create_default_context()
    return ssl.create_default_context(cadata=roots)

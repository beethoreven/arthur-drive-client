"""連線設定：網址、金鑰，以及本機佇列放在哪裡。

來源，前面的優先：
1. 程式直接給：Drive(url, key, ...)。
2. 環境變數 ARTHUR_DRIVE_URL、ARTHUR_DRIVE_KEY（Drive.from_env）。
3. 具名設定檔 <HOME>/<設定名稱>/profile.json（Drive.from_profile；from_env 找不到環境變數時也會用）。

ARTHUR_DRIVE_PROFILE：設定名稱，預設 default。ARTHUR_DRIVE_HOME：放設定與佇列的資料夾，預設 ~/.arthur-drive。
每個設定名稱有自己的本機佇列（<HOME>/<設定名稱>/spool/），不同的程式請用不同的設定名稱。
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional, Union
from urllib.parse import urlsplit

from arthur_drive.errors import ConfigError

ENV_URL = "ARTHUR_DRIVE_URL"
ENV_KEY = "ARTHUR_DRIVE_KEY"
ENV_PROFILE = "ARTHUR_DRIVE_PROFILE"
ENV_HOME = "ARTHUR_DRIVE_HOME"
DEFAULT_PROFILE = "default"
PROFILE_FILE = "profile.json"

_PROFILE_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,39}$")
_KEY_PATTERN = re.compile(r"^[A-Za-z0-9_-]{16,200}$")
_THIS_COMPUTER = ("localhost", "127.0.0.1", "::1")

PathLike = Union[str, "os.PathLike[str]"]


@dataclass(frozen=True)
class Profile:
    url: str
    key: str = field(repr=False)


def home_dir(home: Optional[PathLike] = None) -> Path:
    if home:
        return Path(home)
    env = os.environ.get(ENV_HOME)
    if env:
        return Path(env)
    return Path.home() / ".arthur-drive"


def check_profile(name: str) -> str:
    if not isinstance(name, str) or not _PROFILE_PATTERN.match(name):
        raise ConfigError(f"設定名稱只能用英數字、- 與 _，最多 40 個字：{name!r}")
    return name


def profile_dir(name: str, home: Optional[PathLike] = None) -> Path:
    return home_dir(home) / check_profile(name)


def spool_dir(name: str, home: Optional[PathLike] = None) -> Path:
    return profile_dir(name, home) / "spool"


def check_url(url: str) -> str:
    """網址要像 https://主機名稱.tailnet.ts.net（公開入口）或 https://主機名稱.tailnet.ts.net:8443（私人入口）；去掉結尾的斜線。"""
    if not isinstance(url, str):
        raise ConfigError("網址要是字串")
    url = url.strip().rstrip("/")
    try:
        parts = urlsplit(url)
        parts.port  # noqa: B018 - 埠號不對時這裡就會丟 ValueError
    except ValueError:
        raise ConfigError(f"網址的格式不對：{url!r}") from None
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ConfigError(f"網址要像 https://主機名稱.tailnet.ts.net 這樣：{url!r}")
    if parts.scheme == "http" and parts.hostname not in _THIS_COMPUTER:
        raise ConfigError(
            f"網址要用 https://：金鑰會跟著每個請求送出去，http:// 沒有加密，也確認不了對方是誰"
            f"（只有連到這台電腦自己，例如 http://localhost，才可以用）：{url!r}"
        )
    if parts.query or parts.fragment or parts.username or parts.password:
        raise ConfigError("網址裡不要放帳號密碼、? 或 # 後面的東西（金鑰另外給）")
    return url


def check_key(key: str) -> str:
    if not isinstance(key, str) or not _KEY_PATTERN.match(key.strip()):
        raise ConfigError("金鑰的格式不對：請貼上建立程式時顯示的那一整串（ad_ 開頭）")
    return key.strip()


def fingerprint(key: str) -> str:
    """金鑰的指紋：用來判斷金鑰換了沒，不會洩漏金鑰本身。"""
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


def load_profile(name: str, home: Optional[PathLike] = None) -> Optional[Profile]:
    path = profile_dir(name, home) / PROFILE_FILE
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        raise ConfigError(f"讀不了設定檔 {path}：{exc}") from None
    if not isinstance(data, dict) or not isinstance(data.get("url"), str) or not isinstance(data.get("key"), str):
        raise ConfigError(f"設定檔 {path} 的內容不完整（要有 url 與 key）")
    return Profile(url=check_url(data["url"]), key=check_key(data["key"]))


def save_profile(name: str, url: str, key: str, home: Optional[PathLike] = None) -> Path:
    """寫入設定檔（先寫暫存檔再換名）。POSIX 上權限設成只有自己讀得到。"""
    directory = profile_dir(name, home)
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / PROFILE_FILE
    temporary = directory / (PROFILE_FILE + ".tmp")
    content = json.dumps({"url": check_url(url), "key": check_key(key)}, ensure_ascii=False, indent=2) + "\n"
    with contextlib.suppress(FileNotFoundError):
        temporary.unlink()
    fd = os.open(str(temporary), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
    except BaseException:
        with contextlib.suppress(OSError):
            temporary.unlink()
        raise
    return target

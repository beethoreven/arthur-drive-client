"""時間的寫法：一律用帶時區的 UTC；存檔與比較用固定格式的 ISO 字串（字串順序＝時間順序）。"""

from __future__ import annotations

import datetime as dt
from typing import Optional

UTC = dt.timezone.utc


def utcnow() -> dt.datetime:
    return dt.datetime.now(UTC)


def to_iso(value: Optional[dt.datetime]) -> Optional[str]:
    if value is None:
        return None
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def from_iso(text: Optional[str]) -> Optional[dt.datetime]:
    """接受 host 給的「…Z」與本模組自己寫的格式。Python 3.9／3.10 的 fromisoformat 不認得 Z，先換掉。"""
    if not text:
        return None
    value = dt.datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def format_local(value: Optional[dt.datetime]) -> str:
    """給人看的本地時間，例如 12/05 09:00。"""
    if value is None:
        return "未知"
    local = value.astimezone()
    today = dt.datetime.now(local.tzinfo).date()
    if local.date() == today:
        return local.strftime("今天 %H:%M")
    if local.date() == today + dt.timedelta(days=1):
        return local.strftime("明天 %H:%M")
    return local.strftime("%m/%d %H:%M")


def format_duration(delta: dt.timedelta) -> str:
    seconds = max(0, int(delta.total_seconds()))
    if seconds < 60:
        return f"{seconds} 秒"
    if seconds < 3600:
        return f"{seconds // 60} 分鐘"
    if seconds < 86400:
        return f"{seconds // 3600} 小時 {seconds % 3600 // 60} 分"
    return f"{seconds // 86400} 天 {seconds % 86400 // 3600} 小時"

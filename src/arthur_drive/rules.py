"""用戶端的規則：逾時、什麼時候再試、重試的間隔、回應怎麼分類、路徑怎麼檢查。

純計算，不碰網路與磁碟。數字集中在這裡，調整時只改這一處。

參考：
- 重試拉長間隔並加抖動：AWS Architecture Blog「Exponential Backoff And Jitter」。
- 對方不通時先停止嘗試、隔一段時間再探：Martin Fowler「CircuitBreaker」。
"""

from __future__ import annotations

import datetime as dt
import random
import unicodedata
from typing import Callable, List, Optional, Sequence, Tuple

Span = Tuple[dt.datetime, dt.datetime]

# ---------------------------------------------------------------- 逾時

CONNECT_TIMEOUT = 5.0
"""連線（含 TLS 握手）多久沒成功就放棄。host 睡著時就是在這裡等到逾時。"""
STALL_TIMEOUT = 30.0
"""連上之後，多久沒有任何進度（送出或收到資料）就放棄，退回佇列。"""

# ---------------------------------------------------------------- 什麼時候再試

PROBE_AFTER_WINDOW_START = dt.timedelta(seconds=45)
"""時段開始後等多久再試（給電腦被叫醒、網路連上的時間）。"""
PROBE_IN_WINDOW = dt.timedelta(seconds=120)
PROBE_OUTSIDE_WINDOW = dt.timedelta(seconds=600)
PROBE_UNKNOWN_SCHEDULE = dt.timedelta(seconds=300)
JITTER = 0.2
"""每次間隔隨機 ±20%，免得好幾台裝置同時湧進來。"""

BACKOFF_BASE = dt.timedelta(seconds=30)
BACKOFF_MAX = dt.timedelta(seconds=3600)
"""host 有回應但暫時做不到（空間已滿、內部錯誤）時，同一筆的重試間隔：30 秒起，每次加倍，最多 1 小時。"""

HELLO_MAX_AGE = dt.timedelta(hours=1)
"""多久重新問一次 host 的時段與狀態。"""

# ---------------------------------------------------------------- 本機佇列

SPOOL_LIMIT = 5 * 1024**3
"""本機佇列最多放多少（bytes）。滿了就丟 SpoolFull，不會默默丟掉。"""
STALE_WARNING = dt.timedelta(hours=48)
"""最久的一筆等超過這麼久，status 提出警告。"""
LEASE_TTL = dt.timedelta(seconds=120)
"""同一個佇列同時只有一個行程在送；送的行程當掉，這麼久之後別人可以接手。"""
DONE_RETENTION = dt.timedelta(days=1)
"""送達的紀錄留多久（讓同時在等的其他行程查得到結果）。"""
ORPHAN_AGE = dt.timedelta(hours=1)
"""佇列資料夾裡沒有對應紀錄的檔案，放多久以上才清掉。"""

# ---------------------------------------------------------------- 送件的節奏

DEFAULT_WAIT = 60.0
"""put／delete 預設最多等幾秒，讓排在前面的寫入送完、輪到這一筆。正在傳的那一筆不會被這個時間打斷（只受逾時限制）。"""
WAIT_POLL = dt.timedelta(seconds=1)
"""另一個行程正在送佇列時，多久看一次自己那一筆送到了沒。"""
AGENT_POLL = dt.timedelta(seconds=30)
"""agent 沒事做（佇列空著）時，多久看一次本機佇列（只讀一次本機資料庫：不寫入、不拿租約、不連 host）。
別的行程排進來卻沒有自己送出的寫入（例如 put(wait=0)、或送到一半結束），最晚這麼久之後由 agent 接手。
有要送的但 host 不在時不照這個間隔：睡到下一次再試的時間。"""
AGENT_MAX_SLEEP = dt.timedelta(minutes=10)
"""agent 一次最多睡多久（電腦睡眠、時鐘調整之後，不會睡過頭太久）。"""
LEASE_RENEW = dt.timedelta(seconds=30)
"""送件中最多多久延長一次租約（每次都是一次寫入磁碟，所以不是每送一筆就延長）；要明顯短於 LEASE_TTL。"""
COLLECT_EVERY = dt.timedelta(minutes=10)
"""多久整理一次佇列資料夾（沒有紀錄的檔案、過期的紀錄）。"""
DOWNLOAD_RESUMES = 3
"""下載中斷時，同一次 get 最多從斷點接續幾次。"""


def format_bytes(value: int) -> str:
    for unit, size in (("GB", 1024**3), ("MB", 1024**2), ("KB", 1024)):
        if value >= size:
            return f"{value / size:.1f} {unit}"
    return f"{value} bytes"


# ---------------------------------------------------------------- 時段


def jittered(delay: dt.timedelta, rng: Callable[[], float] = random.random) -> dt.timedelta:
    return delay * (1 + JITTER * (2 * rng() - 1))


def schedule_known(now: dt.datetime, windows: Optional[Sequence[Span]]) -> bool:
    """手上的時段資料還涵蓋現在嗎（hello 只給接下來 14 天）。"""
    return bool(windows) and now < windows[-1][1]  # type: ignore[index]


def current_window(now: dt.datetime, windows: Optional[Sequence[Span]]) -> Optional[Span]:
    for start, end in windows or ():
        if start <= now < end:
            return (start, end)
    return None


def next_window(now: dt.datetime, windows: Optional[Sequence[Span]]) -> Optional[Span]:
    """現在所在的時段，或下一個時段。"""
    for start, end in windows or ():
        if end > now:
            return (start, end)
    return None


def next_probe(
    now: dt.datetime, windows: Optional[Sequence[Span]], rng: Callable[[], float] = random.random
) -> dt.datetime:
    """連不上之後，下一次什麼時候再試。now 與 windows 都是 host 的時間（UTC）。"""
    if not schedule_known(now, windows):
        return now + jittered(PROBE_UNKNOWN_SCHEDULE, rng)
    if current_window(now, windows) is not None:
        return now + jittered(PROBE_IN_WINDOW, rng)
    candidate = now + jittered(PROBE_OUTSIDE_WINDOW, rng)
    upcoming = next((start for start, _ in windows or () if start > now), None)
    if upcoming is not None:
        candidate = min(candidate, upcoming + jittered(PROBE_AFTER_WINDOW_START, rng))
    return candidate


def backoff(
    attempts: int, retry_after: Optional[float] = None, rng: Callable[[], float] = random.random
) -> dt.timedelta:
    """同一筆第 attempts 次失敗後要等多久。retry_after 是 host 建議的秒數。"""
    base = min(BACKOFF_MAX, BACKOFF_BASE * (2 ** max(0, attempts - 1)))
    delay = jittered(base, rng)
    if retry_after is not None:
        delay = max(delay, dt.timedelta(seconds=retry_after))
    return min(delay, BACKOFF_MAX)


# ---------------------------------------------------------------- 回應分類

OK, AUTH, OFFLINE, RETRY, REJECT = "ok", "auth", "offline", "retry", "reject"


def classify(status: int, code: Optional[str], *, method: str) -> str:
    """HTTP 回應 → ok、auth、offline、retry、reject。

    code 是阿舍雲服務回的錯誤代碼；None 代表這個回應不是阿舍雲服務給的（例如
    Tailscale 有連上那台電腦，但服務沒開，回 502），當成「連不上」。公開入口關閉中
    （public_disabled）也當成連不上：留在佇列，打開後送達。這個程式沒被允許從網際網路連
    （public_not_allowed）跟金鑰被拒絕一樣，要人處理。
    """
    if 200 <= status < 300:
        return OK
    if status == 404 and method == "DELETE" and code == "not_found":
        return OK  # 要刪的東西本來就不在：結果相同
    if code is None or code in ("no_route", "public_disabled"):
        # 不是阿舍雲服務的回應，或網址的路徑不對：都不是這一筆的問題，先留在佇列。
        return OFFLINE
    if status == 401 or code == "public_not_allowed":
        return AUTH
    if status in (408, 429) or status >= 500:
        return RETRY
    return REJECT


# ---------------------------------------------------------------- 路徑

_INVALID_CHARS = frozenset('<>:"/\\|?*') | frozenset(chr(code) for code in range(32))
_DEVICE_NAMES = frozenset(
    ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$", "CLOCK$"]
    + ["COM" + suffix for suffix in "0123456789¹²³"]
    + ["LPT" + suffix for suffix in "0123456789¹²³"]
)


def normalize_path(raw: str, *, allow_root: bool = False) -> str:
    """把程式給的遠端路徑整理成 host 接受的寫法，不合規則就丟 ValueError。

    規則跟 host 的路徑安全層相同（host 是 Windows，檔名規則照 Windows），在這裡先擋，
    免得不可能成功的寫入進了佇列才被拒絕。名稱一律轉成 Unicode NFC：macOS 給的
    檔名常是 NFD，不轉的話會在 host 上變成看起來一樣、其實不同的兩個檔案。
    """
    if not isinstance(raw, str):
        raise ValueError(f"遠端路徑要是字串：{raw!r}")
    if "\\" in raw:
        raise ValueError(f"遠端路徑請用 / 分隔，不能有反斜線：{raw!r}")
    text = unicodedata.normalize("NFC", raw).strip("/")
    if not text:
        if allow_root:
            return ""
        raise ValueError("要指定遠端的檔案位置")
    segments = text.split("/")
    for segment in segments:
        _check_segment(segment, raw)
    return "/".join(segments)


def _check_segment(segment: str, raw: str) -> None:
    if segment == "":
        raise ValueError(f"路徑裡不能有空的段落（連續的斜線）：{raw!r}")
    if segment in (".", ".."):
        raise ValueError(f"路徑裡不能有 . 或 ..：{raw!r}")
    if len(segment) > 255:
        raise ValueError(f"名稱太長，最多 255 個字元：{segment[:40]}…")
    bad = sorted({char for char in segment if char in _INVALID_CHARS})
    if bad:
        raise ValueError(f"名稱裡有不允許的字元 {' '.join(repr(char) for char in bad)}：{raw!r}")
    if segment[-1] in ". ":
        raise ValueError(f"名稱不能以句點或空白結尾：{segment!r}")
    stem = segment.split(".", 1)[0].rstrip(" ").upper()
    if stem in _DEVICE_NAMES or segment.upper() in _DEVICE_NAMES:
        raise ValueError(f"「{segment}」是 Windows 保留給裝置的名稱")


def ancestors(path: str) -> List[str]:
    """a/b/c → [a, a/b]"""
    parts = path.split("/")
    return ["/".join(parts[:index]) for index in range(1, len(parts))]


def parent_of(path: str) -> str:
    return path.rsplit("/", 1)[0] if "/" in path else ""

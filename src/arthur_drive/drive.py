"""給程式用的入口：Drive。

    from arthur_drive import Drive

    drive = Drive.from_env()                      # 或 Drive.from_profile("diary")
    result = drive.put("report.pdf", "2026/report.pdf")
    result.state     # "stored"：host 收妥並核對過；"queued"：先存在本機佇列，host 回來後送達

寫入（put、delete）一律先落地到本機佇列，再照順序送；送到一半斷線、程式當掉都不會丟。host 不在時
不丟例外，回 queued，附上原因與 host 下一次上線的時段。讀取（get、read、list、stat）要 host 在線，
不在時丟 HostOffline；自己還在排隊的寫入讀得到（先看本機佇列）。

連不上之後，在下一次預定再試的時間之前不再連線（Martin Fowler 的 CircuitBreaker）：寫入直接排隊、
讀取直接丟 HostOffline，不會每次都等逾時。下一次再試的時間照 host 的清醒時段排（rules.next_probe）；
flush() 與 status(probe=True) 會立刻再試一次。

host 回來時誰負責送？呼叫 put、delete、flush 的當下會順便把排在前面的一起送；程式一直開著的話
可以 start_agent() 在背景送；或另外跑 `python -m arthur_drive agent`。
"""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import itertools
import json
import logging
import os
import random
import shutil
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Callable, Dict, List, Optional, Set, Tuple, Union
from urllib.parse import quote

from arthur_drive import PROTOCOL_VERSION, __version__, config, rules
from arthur_drive.errors import (
    ConfigError,
    DriveError,
    DriveRejected,
    HostBusy,
    HostOffline,
    IntegrityError,
    KeyRejected,
    NotFound,
)
from arthur_drive.spool import BLOCKED, DONE, DROPPED, OPEN_STATES, PENDING, SUPERSEDED, Op, Source, Spool
from arthur_drive.timeutil import format_duration, format_local, from_iso, to_iso, utcnow
from arthur_drive.transport import HttpTransport, NetworkError, Response, StreamResponse, Transport

log = logging.getLogger("arthur_drive")

SERVICE_NAME = "arthur-drive"
USER_AGENT = f"arthur-drive-client/{__version__}"
CONTACT_NOTE_EVERY = dt.timedelta(seconds=60)
ERROR_BODY_LIMIT = 64 * 1024
COPY_CHUNK = 1024 * 1024
SIGNAL_SLICE = 1.0
"""在 Windows 的主執行緒上等待時，每段最多幾秒（見 _wait）。"""

Span = Tuple[dt.datetime, dt.datetime]
PathLike = Union[str, "os.PathLike[str]"]

ATTENTION = ("auth", "public_not_allowed", "mismatch", "incompatible")
"""要人處理的問題：不照時段排再試，固定每 PROBE_OUTSIDE_WINDOW 試一次；換了金鑰就立刻再試。"""

REASONS = {
    "dns": "找不到 host 的名稱：網址打錯、這台裝置沒有網路，或（走私人入口時）這台裝置的 Tailscale 沒開、沒登入",
    "refused": "host 拒絕連線：網址的埠號不對，或阿舍雲的入口沒有在聽（服務沒開，或 tailscale serve／funnel 沒設定）",
    "timeout": "連線逾時：host 可能睡著、關機或斷線",
    "stalled": "傳輸中太久沒有進度：網路不穩，或 host 剛好睡著",
    "dropped": "連線中斷",
    "tls_verify": "HTTPS 憑證驗證失敗：網址的主機名稱可能不對",
    "tls": "加密連線失敗",
    "network": "網路錯誤",
    "not_service": "連到了，但回應的不是阿舍雲服務：host 醒著但服務沒開，或網址不對",
    "host_error": "host 回報內部錯誤",
    "auth": "金鑰被拒絕：金鑰打錯、已更換，或這個程式在 host 上被停用了",
    "public_not_allowed": "這個程式沒有被允許從網際網路連：在阿舍雲管理的「程式」頁打開「允許從網際網路連」，或改用私人入口的網址",
    "public_disabled": "阿舍雲的公開入口關閉中：在阿舍雲管理的「設定」頁打開，或改用私人入口的網址",
    "mismatch": "本機佇列屬於另一個程式",
    "incompatible": "host 的協定版本跟這個模組不相容，請更新 arthur-drive",
}


# ---------------------------------------------------------------- 回傳給程式的結果


@dataclass(frozen=True)
class PutResult:
    state: str
    """stored：host 收妥並核對過；queued：在本機佇列等著送；superseded：同一位置有更新的寫入，這筆不用送；dropped：被手動丟掉。"""
    path: str
    size: int
    sha256: str
    op_id: int
    change: Optional[str] = None
    """stored 時 host 做了什麼：created（新檔）、replaced（覆蓋，舊檔進垃圾桶）、unchanged（內容相同）。"""
    reason: Optional[str] = None
    """queued 時為什麼還沒送到：連不上的原因代碼（timeout、dns…）、host 回的錯誤代碼（quota_exceeded…）、或 waiting。"""
    message: str = ""
    next_window: Optional[Span] = None
    """host 現在或下一個上線時段（UTC）。"""
    retry_at: Optional[dt.datetime] = None
    """queued 時，預定什麼時候再試。"""


@dataclass(frozen=True)
class DeleteResult:
    state: str
    """deleted：host 上已經刪掉（進垃圾桶），或本來就不在；queued、superseded、dropped 同 PutResult。"""
    path: str
    op_id: int
    existed: Optional[bool] = None
    reason: Optional[str] = None
    message: str = ""
    next_window: Optional[Span] = None
    retry_at: Optional[dt.datetime] = None


@dataclass(frozen=True)
class Entry:
    name: str
    path: str
    type: str
    """file 或 dir。"""
    size: Optional[int] = None
    mtime: Optional[dt.datetime] = None
    sha256: Optional[str] = None
    pending: bool = False
    """還在本機佇列、還沒送到 host 的寫入（host 上還沒有，或還是舊的）。"""


@dataclass(frozen=True)
class Status:
    online: Optional[bool]
    """最後一次連線的結果；None 是還沒連過。要現在確認，用 status(probe=True)。"""
    reason: Optional[str]
    message: str
    pending: int
    blocked: int
    queued_bytes: int
    oldest_pending_at: Optional[dt.datetime]
    stale: bool
    """最久的一筆等超過 STALE_WARNING。"""
    next_window: Optional[Span]
    retry_at: Optional[dt.datetime]
    head_error: Optional[str]
    last_contact_at: Optional[dt.datetime]
    app: Optional[str]
    root: Optional[str]
    usage: Optional[Dict[str, Any]]


@dataclass(frozen=True)
class FlushResult:
    delivered: int
    pending: int
    blocked: int
    reason: Optional[str]
    message: str


# ---------------------------------------------------------------- 內部用


class _Unreachable(Exception):
    """這次沒辦法跟 host 說話（連不上、不是阿舍雲服務、金鑰被拒絕…）。連線狀態已經記下來了。"""

    def __init__(self, reason: str, message: str) -> None:
        super().__init__(message)
        self.reason = reason
        self.message = message


class _Interrupted(Exception):
    """送件中途要停：租約被別的行程接手（lease_lost），或 Drive 正在關閉（stopped）。"""

    def __init__(self, why: str) -> None:
        super().__init__(why)
        self.why = why


@dataclass
class _Run:
    """一輪送件的結果。stop：empty、target、offline、backoff、deadline、busy、lease_lost、stopped。"""

    stop: str = "empty"
    reason: Optional[str] = None
    delivered: int = 0
    blocked: int = 0
    head: Optional[Op] = None


def _wait(event: threading.Event, seconds: float) -> bool:
    """等到 event 被設定或時間到，回傳 event 有沒有被設定。

    Windows 上 Event.wait() 等待中收到 Ctrl+C 或 Ctrl+Break，要等它自己醒來才會處理（CPython
    gh-74157：Lock.acquire() 在 Windows 上不能被打斷；time.sleep() 可以，但 event 叫不醒它）。
    所以在 Windows 的主執行緒上分段等，每段最多 SIGNAL_SLICE 秒。訊號只送到主執行緒，其他執行緒
    與其他系統照常一次等完。
    """
    if os.name != "nt" or threading.current_thread() is not threading.main_thread():
        return event.wait(seconds)
    deadline = time.monotonic() + seconds
    while not event.is_set():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        event.wait(min(remaining, SIGNAL_SLICE))
    return True


def _quote(path: str) -> str:
    return quote(path, safe="/")


def _entries_url(path: str) -> str:
    return "/api/v1/entries" + (f"/{_quote(path)}" if path else "")


def _content_url(path: str) -> str:
    return f"/api/v1/content/{_quote(path)}"


def _basename(path: str) -> str:
    return path.rsplit("/", 1)[-1]


def _parse_windows(value: Any) -> List[Span]:
    spans: List[Span] = []
    for item in value or []:
        try:
            start, end = from_iso(item["start"]), from_iso(item["end"])
        except (KeyError, TypeError, ValueError):
            continue
        if start is not None and end is not None and start < end:
            spans.append((start, end))
    return sorted(spans)


def _entry(item: Dict[str, Any], parent: str) -> Entry:
    name = str(item.get("name") or "")
    try:
        mtime = from_iso(item.get("mtime"))
    except ValueError:
        mtime = None
    return Entry(
        name=name,
        path=f"{parent}/{name}" if parent else name,
        type=str(item.get("type") or "file"),
        size=item.get("size"),
        mtime=mtime,
        sha256=item.get("sha256"),
    )


def _apply_pending(base: str, entries: Dict[str, Entry], ops: List[Op], exists: bool) -> bool:
    """把還沒送出的寫入照順序疊到 host 的清單上。entries 以不分大小寫的名稱為鍵（只影響顯示）。"""
    prefix = f"{base}/" if base else ""
    for op in ops:
        if op.kind == "delete" and (op.path == base or base.startswith(op.path + "/")):
            entries.clear()
            exists = False
            continue
        if not op.path.startswith(prefix):
            continue
        name, _, deeper = op.path[len(prefix) :].partition("/")
        key = name.casefold()
        if op.kind == "delete":
            if not deeper:
                entries.pop(key, None)
            continue
        exists = True
        if deeper:
            entries.setdefault(key, Entry(name=name, path=prefix + name, type="dir", pending=True))
        else:
            entries[key] = Entry(name=name, path=op.path, type="file", size=op.size, sha256=op.sha256, pending=True)
    return exists


def _drain_error(stream: StreamResponse) -> Response:
    """下載拿到錯誤回應：讀出（不大的）錯誤內容，好判斷是誰回的。"""
    data = bytearray()
    try:
        for chunk in stream.iter_chunks():
            data += chunk
            if len(data) > ERROR_BODY_LIMIT:
                break
    except NetworkError:
        pass
    return Response(stream.status, stream.headers, bytes(data[:ERROR_BODY_LIMIT]))


def _content_span(stream: StreamResponse) -> Tuple[int, Optional[int]]:
    """這個回應從第幾個 byte 開始、整個檔案多大。"""
    if stream.status == 206:
        value = stream.header("Content-Range") or ""
        try:
            unit, _, rest = value.partition(" ")
            span, _, total = rest.partition("/")
            start = int(span.split("-", 1)[0])
            if unit != "bytes":
                raise ValueError(value)
            return start, (int(total) if total != "*" else None)
        except ValueError:
            raise IntegrityError(f"host 給的範圍看不懂：{value!r}") from None
    length = stream.header("Content-Length")
    return 0, (int(length) if length and length.isdigit() else None)


def _stored_message(path: str, change: Optional[str]) -> str:
    detail = {"created": "新檔", "replaced": "覆蓋了舊檔，舊檔在阿舍雲的垃圾桶", "unchanged": "內容相同，沒有變動"}
    return f"已存到阿舍雲：{path}" + (f"（{detail[change]}）" if change in detail else "")


def _rejection(op: Op) -> DriveRejected:
    status = op.error_status or 0
    code = op.error_code or "rejected"
    message = (
        f"host 拒絕了這一筆寫入（{op.kind} {op.path}）：{op.error_message or code}。"
        f"它留在本機佇列（第 {op.id} 筆），可以用 python -m arthur_drive queue 重試或丟掉"
    )
    if status == 404 and code == "not_found":
        return NotFound(message, status=status, code=code)
    return DriveRejected(message, status=status, code=code)


# ---------------------------------------------------------------- Drive


class Drive:
    """阿舍雲的用戶端。同一個 Drive 可以給多個執行緒共用；用完 close()（或用 with）。"""

    def __init__(
        self,
        url: str,
        key: str,
        *,
        profile: str = config.DEFAULT_PROFILE,
        home: Optional[PathLike] = None,
        spool_dir: Optional[PathLike] = None,
        spool_limit: int = rules.SPOOL_LIMIT,
        transport: Optional[Transport] = None,
        user_agent: Optional[str] = None,
        clock: Callable[[], dt.datetime] = utcnow,
        sleep: Callable[[float], None] = time.sleep,
        rng: Callable[[], float] = random.random,
    ) -> None:
        self.url = config.check_url(url)
        key = config.check_key(key)
        self.profile = config.check_profile(profile)
        self._key_fp = config.fingerprint(key)
        self._clock = clock
        self._sleep = sleep
        self._rng = rng
        directory = Path(spool_dir) if spool_dir else config.spool_dir(self.profile, home)
        self._spool = Spool(directory, clock=clock, limit=spool_limit)
        self._transport: Transport = transport or HttpTransport(self.url, key, user_agent=user_agent or USER_AGENT)
        self._owner = f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
        # 請求開始與跟 host 說上話的先後（見 _mark_down）。用遞增的序號，不用時鐘：時鐘的解析度不夠分先後。
        self._ticks = itertools.count(1)
        self._contact_tick = 0
        self._deliver_lock = threading.Lock()
        self._lease_at: Optional[dt.datetime] = None  # 上一次拿到或延長租約的時間；拿著 _deliver_lock 時才用
        self._tidied_at: Optional[dt.datetime] = None
        self._closing = threading.Event()
        self._agent: Optional[threading.Thread] = None
        self._agent_stop = threading.Event()
        self._agent_wakers: Set[threading.Event] = set()  # 沒給 stop 的 run_agent 在等的事件

    @classmethod
    def from_env(cls, **options: Any) -> Drive:
        """網址與金鑰來自 ARTHUR_DRIVE_URL、ARTHUR_DRIVE_KEY；沒有的話用具名設定檔（ARTHUR_DRIVE_PROFILE，預設 default）。"""
        url, key = os.environ.get(config.ENV_URL), os.environ.get(config.ENV_KEY)
        profile = options.pop("profile", None) or os.environ.get(config.ENV_PROFILE) or config.DEFAULT_PROFILE
        if url and key:
            return cls(url, key, profile=profile, **options)
        if url or key:
            raise ConfigError(f"{config.ENV_URL} 與 {config.ENV_KEY} 要一起設定")
        return cls.from_profile(profile, **options)

    @classmethod
    def from_profile(cls, name: Optional[str] = None, **options: Any) -> Drive:
        name = name or os.environ.get(config.ENV_PROFILE) or config.DEFAULT_PROFILE
        saved = config.load_profile(name, options.get("home"))
        if saved is None:
            raise ConfigError(
                f"找不到設定「{name}」：先執行 python -m arthur_drive --profile {name} setup，"
                f"或設定環境變數 {config.ENV_URL} 與 {config.ENV_KEY}"
            )
        return cls(saved.url, saved.key, profile=name, **options)

    def close(self) -> None:
        """停止背景送件、關掉連線與佇列。還沒送出的寫入留在佇列，下次再送。"""
        if self._closing.is_set():
            return
        self._closing.set()
        self.stop_agent()
        for waker in list(self._agent_wakers):
            waker.set()
        with self._deliver_lock:  # 等正在送的那一筆停下來
            self._transport.close()
            self._spool.close()

    def __enter__(self) -> Drive:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    # ------------------------------------------------------------ 寫入

    def put(self, source: Source, remote: str, *, wait: Optional[float] = rules.DEFAULT_WAIT) -> PutResult:
        """把檔案存到阿舍雲的 remote（程式根資料夾底下的位置）。

        source：本機檔案路徑、bytes，或用 rb 開啟的檔案。內容先複製進本機佇列，再照順序送出。
        wait：最多花幾秒等排在前面的寫入送完；0 是只排進佇列就回來，None 是等到送達或確定送不出去。
        host 拒絕（例如位置跟資料夾衝突）時丟 DriveRejected，那一筆留在佇列等你處理。
        """
        path = rules.normalize_path(remote)
        op = self._spool.add_put(path, source)
        log.info("排進佇列：put %s（%s，第 %d 筆）", path, rules.format_bytes(op.size or 0), op.id)
        final, run = self._wait_for(op.id, wait)
        return self._put_result(final or op, run)

    def delete(self, remote: str, *, wait: Optional[float] = rules.DEFAULT_WAIT) -> DeleteResult:
        """刪除阿舍雲上的檔案或資料夾（進 host 的垃圾桶）。本來就不在也算成功。"""
        path = rules.normalize_path(remote)
        op = self._spool.add_delete(path)
        log.info("排進佇列：delete %s（第 %d 筆）", path, op.id)
        final, run = self._wait_for(op.id, wait)
        return self._delete_result(final or op, run)

    def flush(self, *, wait: Optional[float] = rules.DEFAULT_WAIT) -> FlushResult:
        """現在就試著把佇列送出去：不等原本排定的再試時間。"""
        self._spool.nudge()
        deadline = None if wait is None else self._clock() + dt.timedelta(seconds=max(0.0, wait))
        delivered = blocked = 0
        probe = True
        run = _Run()
        while True:
            run = self._deliver(probe=probe, deadline=deadline)
            delivered += run.delivered
            blocked += run.blocked
            if run.stop not in ("busy", "lease_lost"):
                break
            if deadline is not None and self._clock() >= deadline:
                break
            self._sleep(rules.WAIT_POLL.total_seconds())
        summary = self._spool.summary()
        reason: Optional[str] = None
        if summary["pending"]:
            reason, why, _ = self._why_waiting(run)
            message = f"送出 {delivered} 筆，還有 {summary['pending']} 筆沒送：{why}"
        else:
            message = f"佇列已經送完（這次送出 {delivered} 筆）"
        if summary["blocked"]:
            message += f"；{summary['blocked']} 筆被 host 拒絕，要處理（python -m arthur_drive queue）"
        return FlushResult(delivered, summary["pending"], summary["blocked"], reason, message)

    # ------------------------------------------------------------ 讀取

    def stat(self, remote: str, *, checksum: bool = False) -> Entry:
        """一個檔案或資料夾的資訊。checksum=True 時另外要 host 算出檔案的 SHA-256。"""
        path = rules.normalize_path(remote, allow_root=True)
        if path:
            op = self._spool.overlay(path)
            if op is not None and op.kind == "put":
                return Entry(name=_basename(path), path=path, type="file", size=op.size, sha256=op.sha256, pending=True)
            if op is not None:
                raise NotFound(f"找不到：{path}（本機佇列裡有一筆還沒送出的刪除）", status=404, code="not_found")
        query = "?sha256=1" if checksum else ""
        try:
            response = self._read("GET", _entries_url(path) + query)
        except NotFound:
            if path and _apply_pending(path, {}, self._spool.pending_for_listing(path), False):
                return Entry(name=_basename(path), path=path, type="dir", pending=True)
            raise
        body = response.json() or {}
        if body.get("type") == "dir":
            return Entry(name=_basename(path), path=path, type="dir")
        return _entry(body, path.rpartition("/")[0])

    def list(self, remote: str = "") -> List[Entry]:
        """列出資料夾（預設是程式的根資料夾）。資料夾在前，名稱不分大小寫排序。"""
        path = rules.normalize_path(remote, allow_root=True)
        entries: Dict[str, Entry] = {}
        exists = True
        try:
            response = self._read("GET", _entries_url(path))
        except NotFound:
            exists = False
        else:
            body = response.json() or {}
            if body.get("type") != "dir":
                raise DriveRejected(f"{path} 是檔案，不是資料夾", status=409, code="conflict")
            for item in body.get("entries") or []:
                entry = _entry(item, path)
                entries[entry.name.casefold()] = entry
        if not _apply_pending(path, entries, self._spool.pending_for_listing(path), exists):
            raise NotFound(f"找不到資料夾：{path or '/'}", status=404, code="not_found")
        return sorted(entries.values(), key=lambda entry: (entry.type != "dir", entry.name.casefold()))

    def get(self, remote: str, dest: PathLike) -> Path:
        """下載到 dest（檔案路徑，或已存在的資料夾）。先寫成暫存檔，完整收到才換名。

        暫存檔的名稱每次不同（`<檔名>.<隨機>.arthur-part`）：同時有兩個下載到同一個目的地時，
        不會互相截斷對方寫到一半的暫存檔；最後換名的那一個留下。
        """
        path = rules.normalize_path(remote)
        target = Path(dest)
        if target.is_dir():
            target = target / _basename(path)
        part = target.with_name(f"{target.name}.{uuid.uuid4().hex[:12]}.arthur-part")
        try:
            with open(part, "xb") as out:
                self._fetch(path, out)
                out.flush()
                os.fsync(out.fileno())
            os.replace(part, target)
        except BaseException:
            with contextlib.suppress(OSError):
                part.unlink()
            raise
        return target

    def read(self, remote: str) -> bytes:
        """把檔案內容讀進記憶體。"""
        buffer = io.BytesIO()
        self._fetch(rules.normalize_path(remote), buffer)
        return buffer.getvalue()

    # ------------------------------------------------------------ 狀態與佇列

    def status(self, *, probe: bool = False) -> Status:
        """在不在線、為什麼不在、幾筆在等、最久等了多久、下一個時段。probe=True 會先實際連一次。"""
        if probe:
            with contextlib.suppress(_Unreachable):
                self._gate(force=True)
        link = self._link()
        host = self._host()
        summary = self._spool.summary()
        now = self._clock()
        reason = link.get("reason")
        online = None if not link else reason is None
        oldest = summary["oldest_pending_at"]
        stale = oldest is not None and now - oldest > rules.STALE_WARNING
        head = self._spool.head()
        waiting = head is not None and head.next_attempt_at is not None and head.next_attempt_at > now
        head_error = head.error_message if waiting and head is not None else None
        retry_at = from_iso(link.get("next_probe_at")) if reason else None

        parts: List[str] = []
        if online is None:
            parts.append("還沒連過 host")
        elif online:
            parts.append("host 在線")
        else:
            parts.append(f"{link.get('message') or REASONS.get(reason, reason)}；{self._comeback_text(retry_at)}")
        if summary["pending"]:
            parts.append(f"{summary['pending']} 筆等著送（{rules.format_bytes(summary['open_bytes'])}）")
        if head is not None and head_error:
            parts.append(f"最前面那一筆 host 暫時無法寫入：{head_error}，{format_local(head.next_attempt_at)} 再試")
        if summary["blocked"]:
            parts.append(f"{summary['blocked']} 筆被 host 拒絕，要處理（python -m arthur_drive queue）")
        if stale and oldest is not None:
            parts.append(f"最久的一筆已經等了 {format_duration(now - oldest)}")
        return Status(
            online=online,
            reason=reason,
            message="；".join(parts),
            pending=summary["pending"],
            blocked=summary["blocked"],
            queued_bytes=summary["open_bytes"],
            oldest_pending_at=oldest,
            stale=stale,
            next_window=self._next_window(),
            retry_at=retry_at,
            head_error=head_error,
            last_contact_at=from_iso(link.get("last_contact_at")),
            app=host.get("app"),
            root=host.get("root"),
            usage=host.get("usage"),
        )

    def queue(self) -> List[Op]:
        """還沒送出（pending）與被拒絕（blocked）的寫入，照送出的順序。"""
        return self._spool.ops(OPEN_STATES)

    def retry(self, op_id: Optional[int] = None) -> int:
        """被拒絕的寫入重新排回去（保留原本的順序）；不給 op_id 就是全部。回傳改了幾筆。"""
        return self._spool.retry(op_id)

    def drop(self, op_id: int) -> bool:
        """丟掉一筆還沒送出或被拒絕的寫入。"""
        return self._spool.drop(op_id)

    # ------------------------------------------------------------ 背景送件

    def run_agent(self, stop: Optional[threading.Event] = None) -> None:
        """一直送佇列，直到 stop 被設定、或 Drive 關閉。host 不在時睡到下一次再試的時間。

        stop 被設定時馬上停：正在送的那一筆中止、留在佇列，下次再送。沒給 stop 時，close() 也會
        馬上叫醒它；給了 stop 卻只呼叫 close() 的話，要等它這一次睡醒才停（最多 AGENT_MAX_SLEEP）。
        在主執行緒上跑時，Ctrl+C 會丟 KeyboardInterrupt。
        """
        own = stop is None
        stop = stop or threading.Event()
        if own:
            self._agent_wakers.add(stop)  # 這個事件只有這裡在等，close() 可以放心設定它
        log.info("開始在背景送佇列")
        try:
            while not (stop.is_set() or self._closing.is_set()):
                try:
                    delay = self._agent_delay(self._deliver(stop=stop))
                except Exception:  # noqa: BLE001 - 背景送件不能因為一次意外就停掉
                    log.exception("送佇列時發生錯誤，稍後再試")
                    delay = rules.AGENT_POLL.total_seconds()
                _wait(stop, delay)
        finally:
            self._agent_wakers.discard(stop)
        log.info("停止在背景送佇列")

    def start_agent(self) -> None:
        """開一個背景執行緒送佇列（程式一直開著時用）。close() 會停掉它。"""
        if self._agent is not None and self._agent.is_alive():
            return
        self._agent_stop.clear()
        self._agent = threading.Thread(
            target=self.run_agent, args=(self._agent_stop,), name="arthur-drive-agent", daemon=True
        )
        self._agent.start()

    def stop_agent(self, timeout: Optional[float] = None) -> None:
        self._agent_stop.set()
        if self._agent is not None:
            self._agent.join(timeout)
            self._agent = None

    def _agent_delay(self, run: _Run) -> float:
        now = self._clock()
        when: Optional[dt.datetime]
        if run.stop == "offline":
            when = from_iso(self._link().get("next_probe_at"))
        elif run.stop == "backoff" and run.head is not None:
            when = run.head.next_attempt_at
        else:
            when = now + rules.AGENT_POLL
        delay = (when - now).total_seconds() if when is not None else rules.AGENT_POLL.total_seconds()
        return min(max(delay, 1.0), rules.AGENT_MAX_SLEEP.total_seconds())

    # ------------------------------------------------------------ 送件

    def _wait_for(self, op_id: int, wait: Optional[float]) -> Tuple[Optional[Op], Optional[_Run]]:
        deadline = None if wait is None else self._clock() + dt.timedelta(seconds=max(0.0, wait))
        run: Optional[_Run] = None
        while True:
            op = self._spool.get(op_id)
            if op is None or op.state != PENDING:
                return op, run
            if deadline is not None and self._clock() >= deadline:
                return op, run
            run = self._deliver(target=op_id, deadline=deadline)
            if run.stop in ("target", "empty"):
                continue
            if run.stop in ("busy", "lease_lost"):
                self._sleep(rules.WAIT_POLL.total_seconds())
                continue
            return self._spool.get(op_id), run

    def _halted(self, stop: Optional[threading.Event]) -> bool:
        """Drive 正在關閉，或背景送件被要求停下來。"""
        return self._closing.is_set() or (stop is not None and stop.is_set())

    def _deliver(
        self,
        *,
        target: Optional[int] = None,
        deadline: Optional[dt.datetime] = None,
        probe: bool = False,
        stop: Optional[threading.Event] = None,
    ) -> _Run:
        """拿到租約就照順序送，直到佇列空了、連不上、最前面那一筆要等、時間到、或被要求停下來。"""
        run = _Run()
        if not self._deliver_lock.acquire(blocking=False):
            run.stop = "stopped" if self._halted(stop) else "busy"  # busy：這個行程的另一個執行緒正在送
            return run
        try:
            # 拿到鎖之後才看要不要停：close() 是拿著這把鎖關掉佇列的，這樣不會用到已經關掉的佇列。
            if self._halted(stop):
                run.stop = "stopped"
                return run
            if self._idle():
                # 背景送件大多數時候是閒著的：只讀一次佇列，沒事做就不拿租約（拿、放租約各是一次寫入磁碟）。
                run.stop = "empty"
                return run
            granted = self._clock()
            if not self._spool.acquire(self._owner):
                run.stop = "busy"  # 別的行程正在送
                return run
            self._lease_at = granted
            try:
                self._tidy()
                self._drain(run, target, deadline, probe, stop)
            finally:
                self._lease_at = None
                self._spool.release(self._owner)
        finally:
            self._deliver_lock.release()
        return run

    def _drain(
        self,
        run: _Run,
        target: Optional[int],
        deadline: Optional[dt.datetime],
        probe: bool,
        stop: Optional[threading.Event],
    ) -> None:
        while True:
            if self._halted(stop):
                run.stop = "stopped"
                return
            if target is not None:
                wanted = self._spool.get(target)
                if wanted is None or wanted.state != PENDING:
                    run.stop = "target"
                    return
            head = self._spool.head()
            if head is None:
                run.stop = "empty"
                return
            now = self._clock()
            if head.next_attempt_at is not None and head.next_attempt_at > now:
                # 照順序送：最前面那一筆還在等重試，後面的一起等（Workbox Background Sync 的做法）。
                run.stop, run.head = "backoff", head
                return
            if deadline is not None and now >= deadline:
                run.stop = "deadline"
                return
            try:
                self._gate(force=probe)
                probe = False
                if not self._keep_lease():
                    run.stop = "lease_lost"
                    return
                outcome = self._deliver_one(head, stop)
            except _Unreachable as exc:
                run.stop, run.reason = "offline", exc.reason
                return
            except _Interrupted as exc:
                run.stop = exc.why
                return
            if outcome == "done":
                run.delivered += 1
            elif outcome == "blocked":
                run.blocked += 1
            else:
                run.stop, run.head = "backoff", self._spool.get(head.id)
                return

    def _deliver_one(self, op: Op, stop: Optional[threading.Event] = None) -> str:
        """送一筆。回傳 done、blocked、deferred；連不上時丟 _Unreachable（這一筆留在佇列）。"""
        if op.kind == "delete":
            response = self._send("DELETE", _entries_url(op.path))
            return self._conclude(
                op, response, "DELETE", lambda r: {"state": "deleted", "path": op.path, "existed": r.status != 404}
            )
        try:
            blob = self._spool.blob_path(op)
            actual = blob.stat().st_size
        except FileNotFoundError:
            return self._block(op, None, "spool_missing", "本機佇列裡這一筆的內容複本不見了")
        if actual != op.size:
            return self._block(op, None, "spool_corrupt", "本機佇列裡這一筆的內容複本大小不對")
        body = json.dumps({"path": op.path, "size": op.size, "sha256": op.sha256}).encode("utf-8")
        precheck = self._send("POST", "/api/v1/uploads", body=body, headers={"Content-Type": "application/json"})
        if rules.classify(precheck.status, precheck.error_code, method="POST") != rules.OK:
            return self._conclude(op, precheck, "POST", lambda r: {})
        if (precheck.json() or {}).get("action") == "skip":
            return self._finish(op, {"state": "unchanged", "path": op.path, "size": op.size, "sha256": op.sha256})
        with open(blob, "rb") as handle:
            response = self._send(
                "PUT",
                _content_url(op.path),
                body=handle,
                body_size=op.size,
                headers={"X-Arthur-Sha256": op.sha256 or "", "Content-Type": "application/octet-stream"},
                on_progress=self._progress(stop),
            )

        def result(r: Response) -> Dict[str, Any]:
            data = r.json() or {}
            return {
                "state": data.get("state"),
                "path": op.path,
                "size": data.get("size", op.size),
                "sha256": data.get("sha256", op.sha256),
                "mtime": data.get("mtime"),
            }

        return self._conclude(op, response, "PUT", result)

    def _conclude(self, op: Op, response: Response, method: str, make_result: Callable[[Response], Dict[str, Any]]) -> str:
        verdict = rules.classify(response.status, response.error_code, method=method)
        if verdict == rules.OK:
            return self._finish(op, make_result(response))
        if verdict == rules.RETRY:
            delay = rules.backoff(op.attempts + 1, response.retry_after(), self._rng)
            self._spool.defer(
                op.id,
                until=self._clock() + delay,
                status=response.status,
                code=response.error_code,
                message=response.message,
            )
            log.warning("host 暫時無法處理 %s %s：%s；%s後再試", op.kind, op.path, response.message, format_duration(delay))
            return "deferred"
        return self._block(op, response.status, response.error_code, response.message)

    def _finish(self, op: Op, result: Dict[str, Any]) -> str:
        self._spool.complete(op.id, result)
        self._spool.discard_blob(op.id)
        log.info("已送達：%s %s", op.kind, op.path)
        return "done"

    def _block(self, op: Op, status: Optional[int], code: Optional[str], message: str) -> str:
        self._spool.block(op.id, status=status, code=code, message=message)
        log.warning("host 拒絕了 %s %s（%s）：%s", op.kind, op.path, code, message)
        return "blocked"

    def _progress(self, stop: Optional[threading.Event]) -> Callable[[int], None]:
        """上傳中的進度回呼：定期延長租約；租約被接手、Drive 要關閉、或背景送件被要求停下來時，
        中止這次上傳（那一筆留在佇列）。"""

        def on_progress(_sent: int) -> None:
            if self._halted(stop):
                raise _Interrupted("stopped")
            if not self._keep_lease():
                raise _Interrupted("lease_lost")

        return on_progress

    def _keep_lease(self) -> bool:
        """送件途中延長租約，最多每 LEASE_RENEW 一次（每次都是一次寫入磁碟）；已經被別的行程接手就回 False。

        租約要整整 LEASE_TTL 沒延長才會被接手，所以送一筆前不必每次都延長。用的是跟租約同一個時鐘：
        電腦睡了一段時間醒來，這裡一定會延長一次，被接手了就會發現。
        """
        now = self._clock()
        if self._lease_at is not None and now - self._lease_at < rules.LEASE_RENEW:
            return True
        if not self._spool.renew(self._owner):
            return False
        self._lease_at = now
        return True

    def _idle(self) -> bool:
        """沒有要送的、沒有可以刪掉的內容複本，也還不到整理佇列的時間。"""
        tidy_due = self._tidied_at is None or self._clock() - self._tidied_at >= rules.COLLECT_EVERY
        return not tidy_due and not self._spool.has_work()

    def _tidy(self) -> None:
        now = self._clock()
        full = self._tidied_at is None or now - self._tidied_at >= rules.COLLECT_EVERY
        try:
            self._spool.collect(full=full)
        except OSError as exc:
            log.warning("整理本機佇列時發生錯誤：%s", exc)
            return
        if full:
            self._tidied_at = now

    # ------------------------------------------------------------ 跟 host 說話

    def _send(self, method: str, path: str, **kwargs: Any) -> Response:
        started = next(self._ticks)
        try:
            response = self._transport.request(method, path, **kwargs)
        except NetworkError as exc:
            log.info("連不上 host（%s %s）：%s", method, path, exc)
            raise self._mark_down(exc.kind, started=started) from exc
        return self._screen(response, method)

    def _screen(self, response: Response, method: str) -> Response:
        """回應不是阿舍雲服務給的、或金鑰被拒絕：記下來並丟 _Unreachable。其他的交給呼叫端判斷。"""
        verdict = rules.classify(response.status, response.error_code, method=method)
        if verdict == rules.OFFLINE:
            raise self._mark_down("public_disabled" if response.error_code == "public_disabled" else "not_service")
        if verdict == rules.AUTH:
            raise self._mark_down("public_not_allowed" if response.error_code == "public_not_allowed" else "auth")
        self._mark_up()
        return response

    def _gate(self, *, force: bool = False) -> None:
        """現在可以跟 host 說話嗎？還在等下一次再試的時間就直接丟 _Unreachable；需要時先問 hello。"""
        link = self._link()
        reason = link.get("reason")
        if reason is not None and not force:
            next_probe = from_iso(link.get("next_probe_at"))
            key_changed = reason in ATTENTION and link.get("key_fp") != self._key_fp
            if not key_changed and next_probe is not None and self._clock() < next_probe:
                raise _Unreachable(reason, link.get("message") or REASONS.get(reason, reason))
        host = self._host()
        hello_at = from_iso(host.get("hello_at"))
        if (
            force
            or reason is not None
            or host.get("key_fp") != self._key_fp
            or hello_at is None
            or self._clock() - hello_at > rules.HELLO_MAX_AGE
        ):
            self._hello()

    def _hello(self) -> None:
        response = self._send("GET", "/api/v1/hello")
        body = response.json() or {}
        if response.status != 200:
            reason = "host_error" if response.status >= 500 else "not_service"
            raise self._mark_down(reason, f"{REASONS[reason]}（HTTP {response.status}：{response.message}）")
        if body.get("service") != SERVICE_NAME:
            raise self._mark_down("not_service")
        protocol = body.get("protocol")
        if protocol != PROTOCOL_VERSION:
            raise self._mark_down(
                "incompatible", f"host 的協定版本是 {protocol}，這個模組是 {PROTOCOL_VERSION}：請更新 arthur-drive"
            )
        app = str(body.get("app") or "")
        owner = self._spool.get_value("app")
        if owner and owner != app and self._spool.has_open():
            raise self._mark_down(
                "mismatch",
                f"本機佇列裡有程式「{owner}」還沒送出的寫入，但現在的金鑰屬於程式「{app}」。"
                "不同的程式請用不同的設定名稱（profile），或先用 queue 指令處理掉那些寫入",
            )
        if owner != app:
            self._spool.set_value("app", app)
        now = self._clock()
        try:
            host_now = from_iso(body.get("now"))
        except ValueError:
            host_now = None
        windows = _parse_windows(body.get("windows"))
        self._spool.set_value(
            "host",
            {
                "app": app,
                "root": body.get("root"),
                "host_version": body.get("host_version"),
                "windows": [[to_iso(start), to_iso(end)] for start, end in windows],
                "awake_until": body.get("awake_until"),
                "usage": body.get("usage"),
                "skew": (host_now - now).total_seconds() if host_now is not None else 0.0,
                "hello_at": to_iso(now),
                "key_fp": self._key_fp,
            },
        )
        self._mark_up(force=True)

    # ------------------------------------------------------------ 連線狀態（存在佇列裡，各行程共用）

    def _link(self) -> Dict[str, Any]:
        return self._spool.get_value("link") or {}

    def _host(self) -> Dict[str, Any]:
        return self._spool.get_value("host") or {}

    def _skew(self) -> dt.timedelta:
        return dt.timedelta(seconds=float(self._host().get("skew") or 0.0))

    def _host_now(self) -> dt.datetime:
        return self._clock() + self._skew()

    def _windows(self) -> List[Span]:
        spans: List[Span] = []
        for start, end in self._host().get("windows") or []:
            first, last = from_iso(start), from_iso(end)
            if first is not None and last is not None:
                spans.append((first, last))
        return spans

    def _next_window(self) -> Optional[Span]:
        return rules.next_window(self._host_now(), self._windows())

    def _mark_down(self, reason: str, message: Optional[str] = None, *, started: Optional[int] = None) -> _Unreachable:
        """記下連不上，回傳要丟出去的 _Unreachable。

        started 是失敗的那個請求開始時的序號。它開始之後，這個 Drive 的別的請求已經跟 host 說上話了
        （例如另一個執行緒的請求剛成功）：這次失敗是這條連線自己的問題，不代表 host 不在，不把連線狀態
        蓋成「連不上」（較晚才失敗的舊請求不能蓋掉比它新的成功），下一次送件會再確認。
        """
        text = message or REASONS.get(reason, reason)
        if started is not None and self._contact_tick > started:
            return _Unreachable(reason, text)
        now = self._clock()
        link = self._link()
        if reason in ATTENTION:
            next_probe = now + rules.jittered(rules.PROBE_OUTSIDE_WINDOW, self._rng)
        else:
            skew = self._skew()
            next_probe = rules.next_probe(now + skew, self._windows(), self._rng) - skew
        self._spool.set_value(
            "link",
            {
                "reason": reason,
                "message": text,
                "since": link.get("since") if link.get("reason") == reason else to_iso(now),
                "next_probe_at": to_iso(next_probe),
                "failures": int(link.get("failures") or 0) + 1,
                "key_fp": self._key_fp,
                "last_contact_at": link.get("last_contact_at"),
            },
        )
        if link.get("reason") != reason:
            log.warning("阿舍雲連不上：%s；%s 再試", text, format_local(next_probe))
        return _Unreachable(reason, text)

    def _mark_up(self, *, force: bool = False) -> None:
        self._contact_tick = next(self._ticks)
        now = self._clock()
        link = self._link()
        was_up = bool(link) and link.get("reason") is None
        last = from_iso(link.get("last_contact_at"))
        if was_up and not force and last is not None and now - last < CONTACT_NOTE_EVERY:
            return
        if link and not was_up:
            log.info("阿舍雲恢復連線")
        self._spool.set_value(
            "link",
            {
                "reason": None,
                "message": "",
                "since": link.get("since") if was_up and link.get("since") else to_iso(now),
                "next_probe_at": None,
                "failures": 0,
                "key_fp": self._key_fp,
                "last_contact_at": to_iso(now),
            },
        )

    # ------------------------------------------------------------ 讀取的細節

    def _reader_error(self, exc: _Unreachable) -> DriveError:
        if exc.reason == "auth":
            return KeyRejected(exc.message, status=401, code="unauthorized")
        if exc.reason == "public_not_allowed":
            return KeyRejected(exc.message, status=403, code="public_not_allowed")
        if exc.reason in ("mismatch", "incompatible"):
            return ConfigError(exc.message)
        link = self._link()
        retry_at = from_iso(link.get("next_probe_at"))
        return HostOffline(
            f"{exc.message}；{self._comeback_text(retry_at)}",
            reason=exc.reason,
            next_window=self._next_window(),
            next_probe_at=retry_at,
        )

    def _read_failure(self, response: Response) -> DriveError:
        code = response.error_code or ""
        if rules.classify(response.status, response.error_code, method="GET") == rules.RETRY:
            return HostBusy(response.message, status=response.status, code=code)
        if response.status == 404 and code == "not_found":
            return NotFound(response.message, status=404, code=code)
        return DriveRejected(response.message, status=response.status, code=code)

    def _read(self, method: str, path: str) -> Response:
        try:
            self._gate()
            response = self._send(method, path)
        except _Unreachable as exc:
            raise self._reader_error(exc) from None
        if rules.classify(response.status, response.error_code, method=method) != rules.OK:
            raise self._read_failure(response)
        return response

    def _fetch(self, path: str, out: BinaryIO) -> None:
        op = self._spool.overlay(path)
        if op is not None and op.kind == "delete":
            raise NotFound(f"找不到：{path}（本機佇列裡有一筆還沒送出的刪除）", status=404, code="not_found")
        if op is not None:
            try:
                with open(self._spool.blob_path(op), "rb") as blob:
                    shutil.copyfileobj(blob, out, COPY_CHUNK)
                return
            except FileNotFoundError:
                pass  # 剛好送達、內容複本已經清掉：改向 host 拿
        try:
            self._gate()
        except _Unreachable as exc:
            raise self._reader_error(exc) from None
        url = _content_url(path)
        received = 0
        etag: Optional[str] = None
        resumes = 0
        while True:
            headers = {"Range": f"bytes={received}-", "If-Range": etag} if received and etag else {}
            started = next(self._ticks)
            try:
                stream = self._transport.stream("GET", url, headers=headers)
            except NetworkError as exc:
                raise self._reader_error(self._mark_down(exc.kind, started=started)) from exc
            with stream:
                if stream.status not in (200, 206):
                    response = _drain_error(stream)
                    try:
                        self._screen(response, "GET")
                    except _Unreachable as exc:
                        raise self._reader_error(exc) from None
                    raise self._read_failure(response)
                self._mark_up()
                start, total = _content_span(stream)
                if start != received:
                    if start != 0:
                        raise IntegrityError(f"host 給的範圍從 {start} 開始，要的是 {received}")
                    out.seek(0)  # 檔案在中斷期間換了，host 從頭給：從頭寫
                    out.truncate()
                    received = 0
                etag = stream.header("ETag") or etag
                try:
                    for chunk in stream.iter_chunks():
                        out.write(chunk)
                        received += len(chunk)
                except NetworkError as exc:
                    if resumes >= rules.DOWNLOAD_RESUMES or not etag:
                        raise self._reader_error(self._mark_down(exc.kind)) from exc
                    resumes += 1
                    log.info("下載 %s 中斷（%s），從第 %d 個 byte 接續", path, exc.kind, received)
                    continue
            if total is not None and received != total:
                raise IntegrityError(f"下載的大小不對：應該是 {total} bytes，收到 {received} bytes")
            return

    # ------------------------------------------------------------ 結果與說明

    def _put_result(self, op: Op, run: Optional[_Run]) -> PutResult:
        common = {"path": op.path, "size": op.size or 0, "sha256": op.sha256 or "", "op_id": op.id}
        if op.state == DONE:
            change = (op.result or {}).get("state")
            return PutResult("stored", change=change, message=_stored_message(op.path, change), **common)
        if op.state == BLOCKED:
            raise _rejection(op)
        if op.state in (SUPERSEDED, DROPPED):
            text = "同一個位置有更新的寫入，這一筆不用送了" if op.state == SUPERSEDED else "這一筆已經被手動丟掉"
            return PutResult(op.state, message=text, **common)
        reason, why, retry_at = self._why_waiting(run, op.id)
        return PutResult(
            "queued",
            reason=reason,
            message=f"已存進本機佇列：{why}",
            next_window=self._next_window(),
            retry_at=retry_at,
            **common,
        )

    def _delete_result(self, op: Op, run: Optional[_Run]) -> DeleteResult:
        if op.state == DONE:
            existed = (op.result or {}).get("existed")
            text = f"已刪除：{op.path}（在阿舍雲的垃圾桶）" if existed else f"本來就不在：{op.path}"
            return DeleteResult("deleted", op.path, op.id, existed=existed, message=text)
        if op.state == BLOCKED:
            raise _rejection(op)
        if op.state in (SUPERSEDED, DROPPED):
            text = "同一個位置有更新的寫入，這一筆不用送了" if op.state == SUPERSEDED else "這一筆已經被手動丟掉"
            return DeleteResult(op.state, op.path, op.id, message=text)
        reason, why, retry_at = self._why_waiting(run, op.id)
        return DeleteResult(
            "queued",
            op.path,
            op.id,
            reason=reason,
            message=f"刪除已排進本機佇列：{why}",
            next_window=self._next_window(),
            retry_at=retry_at,
        )

    def _why_waiting(
        self, run: Optional[_Run], op_id: Optional[int] = None
    ) -> Tuple[str, str, Optional[dt.datetime]]:
        """還沒送到的原因：（原因代碼、說明、預定再試的時間）。"""
        link = self._link()
        if (run is not None and run.stop == "offline") or (run is None and link.get("reason")):
            reason = (run.reason if run is not None else None) or link.get("reason") or "network"
            retry_at = from_iso(link.get("next_probe_at"))
            text = link.get("message") or REASONS.get(reason, reason)
            return reason, f"{text}；{self._comeback_text(retry_at)}", retry_at
        if run is not None and run.stop == "backoff" and run.head is not None:
            head = run.head
            code = head.error_code or "host_busy"
            who = "" if op_id is None or head.id == op_id else "排在前面的一筆："
            text = f"{who}host 暫時無法寫入（{head.error_message or code}），{format_local(head.next_attempt_at)} 再試"
            return code, text, head.next_attempt_at
        ahead = self._spool.pending_before(op_id) if op_id is not None else 0
        if ahead:
            return "waiting", f"排在前面的 {ahead} 筆送完就輪到它", None
        return "waiting", "稍後送出", None

    def _comeback_text(self, retry_at: Optional[dt.datetime]) -> str:
        # retry_at 是 None：這次失敗沒有改變連線狀態（見 _mark_down），沒有排定的再試時間，下一次送件就會再試。
        later = f"{format_local(retry_at)} 再試" if retry_at is not None else "稍後再試"
        window = self._next_window()
        if window is not None and window[0] > self._host_now():
            return f"host 下一次上線：{format_local(window[0])}"
        if window is not None:
            return f"現在應該是 host 的上線時段（到 {format_local(window[1])}），{later}"
        return later

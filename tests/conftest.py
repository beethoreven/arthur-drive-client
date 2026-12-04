"""共用的測試替身：假的時鐘、假的 host（在記憶體裡模擬私人入口的 API），以及接上它的 Drive。

假的 host 可以製造故障：整個連不上（down）、下一個符合條件的請求回指定的錯誤或斷線
（fail_next）、上傳或下載傳到一半斷掉（drop_upload_after、drop_download_after）。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from typing import Any, Callable, Dict, List, Optional, Tuple, Union
from urllib.parse import unquote

import pytest

from arthur_drive import Drive
from arthur_drive.timeutil import UTC, to_iso
from arthur_drive.transport import CHUNK, NetworkError, Response, StreamResponse

KEY = "ad_" + "k" * 43
OTHER_KEY = "ad_" + "z" * 43
URL = "https://host.example.ts.net:8443"


class FakeClock:
    def __init__(self, now: dt.datetime) -> None:
        self.now = now

    def __call__(self) -> dt.datetime:
        return self.now

    def advance(self, **delta: float) -> None:
        self.now += dt.timedelta(**delta)

    def sleep(self, seconds: float) -> None:
        self.now += dt.timedelta(seconds=seconds)


def json_response(status: int, body: Dict[str, Any], headers: Optional[Dict[str, str]] = None) -> Response:
    merged = {"content-type": "application/json"}
    merged.update({name.lower(): value for name, value in (headers or {}).items()})
    return Response(status, merged, json.dumps(body, ensure_ascii=False).encode("utf-8"))


def error(status: int, code: str, message: str = "錯誤", headers: Optional[Dict[str, str]] = None) -> Response:
    return json_response(status, {"error": code, "message": message}, headers)


Fault = Union[Response, NetworkError]


class FakeHost:
    """私人入口 API 的記憶體版。路徑是程式根資料夾底下的相對路徑。"""

    def __init__(self, clock: FakeClock) -> None:
        self.clock = clock
        self.files: Dict[str, bytes] = {}
        self.versions: Dict[str, int] = {}
        self.app = "diary"
        self.protocol = 1
        self.valid_keys = {KEY}
        self.down: Optional[str] = None
        self.not_service = False
        self.refuse: Optional[Response] = None
        """有金鑰的請求一律回這個（模擬公開入口關閉中、程式沒被允許從網際網路連）。"""
        self.quota_full = False
        self.windows: List[Tuple[dt.datetime, dt.datetime]] = []
        self.calls: List[Tuple[str, str]] = []
        self.faults: List[Tuple[str, str, Fault]] = []
        self.drop_upload_after: Optional[int] = None
        self.drop_download_after: Optional[int] = None
        self.after_download_drop: Optional[Callable[[], None]] = None
        self.stream_headers: List[Dict[str, str]] = []
        self.skew = dt.timedelta(0)
        """host 的時鐘比用戶端快多少。"""

    # ------------------------------------------------------------ 故障

    def fail_next(self, method: str, prefix: str, fault: Fault) -> None:
        self.faults.append((method, prefix, fault))

    def _fault(self, method: str, path: str) -> Optional[Fault]:
        for index, (want_method, prefix, fault) in enumerate(self.faults):
            if want_method == method and path.startswith(prefix):
                del self.faults[index]
                return fault
        return None

    def calls_to(self, method: str, prefix: str = "") -> int:
        return sum(1 for m, p in self.calls if m == method and p.startswith(prefix))

    # ------------------------------------------------------------ 檔案

    def is_dir(self, path: str) -> bool:
        return path == "" or any(name.startswith(path + "/") for name in self.files)

    def write(self, path: str, data: bytes) -> None:
        self.files[path] = data
        self.versions[path] = self.versions.get(path, 0) + 1

    def etag(self, path: str) -> str:
        return f'"{len(self.files[path]):x}-{self.versions[path]:x}"'

    # ------------------------------------------------------------ 請求

    def gate(self, method: str, url: str, key: str) -> Optional[Response]:
        path = url.partition("?")[0]
        self.calls.append((method, path))
        if self.down:
            raise NetworkError(self.down, "模擬的故障")
        fault = self._fault(method, path)
        if isinstance(fault, NetworkError):
            raise fault
        if fault is not None:
            return fault
        if self.not_service:
            return Response(502, {"content-type": "text/html"}, b"<html>502 Bad Gateway</html>")
        if key not in self.valid_keys:
            return error(401, "unauthorized", "金鑰無效或已停用")
        if self.refuse is not None:
            return self.refuse
        return None

    def handle(self, method: str, url: str, body: bytes, headers: Dict[str, str]) -> Response:
        path, _, query = url.partition("?")
        if method == "GET" and path == "/api/v1/hello":
            return json_response(
                200,
                {
                    "service": "arthur-drive",
                    "protocol": self.protocol,
                    "host_version": "0.1.0",
                    "app": self.app,
                    "root": f"apps/{self.app}",
                    "now": to_iso(self.clock() + self.skew),
                    "windows": [{"start": to_iso(s), "end": to_iso(e)} for s, e in self.windows],
                    "awake_until": None,
                    "usage": {"used": 0, "quota": 500 * 1024**3, "over_quota": self.quota_full},
                },
            )
        if path.startswith("/api/v1/entries"):
            rel = unquote(path[len("/api/v1/entries") :].lstrip("/"))
            if method == "GET":
                return self._entries(rel, query)
            if method == "DELETE":
                return self._delete(rel)
        if method == "POST" and path == "/api/v1/uploads":
            request = json.loads(body.decode("utf-8"))
            if self.quota_full:
                return error(507, "quota_exceeded", "阿舍雲空間已滿")
            current = self.files.get(request["path"])
            if current is not None and hashlib.sha256(current).hexdigest() == request["sha256"]:
                return json_response(200, {"action": "skip", "reason": "identical"})
            return json_response(200, {"action": "upload"})
        if method == "PUT" and path.startswith("/api/v1/content/"):
            return self._put(unquote(path[len("/api/v1/content/") :]), body, headers)
        return error(404, "no_route", "沒有這個 API")

    def _entries(self, rel: str, query: str) -> Response:
        if rel in self.files:
            data = self.files[rel]
            entry = {"name": rel.rsplit("/", 1)[-1], "path": rel, "type": "file", "mtime": to_iso(self.clock()), "size": len(data)}
            if query == "sha256=1":
                entry["sha256"] = hashlib.sha256(data).hexdigest()
            return json_response(200, entry)
        if not self.is_dir(rel):
            return error(404, "not_found", f"找不到：{rel}")
        prefix = f"{rel}/" if rel else ""
        names: Dict[str, Dict[str, Any]] = {}
        for name, data in self.files.items():
            if not name.startswith(prefix):
                continue
            first, _, deeper = name[len(prefix) :].partition("/")
            if deeper:
                names[first] = {"name": first, "type": "dir", "mtime": to_iso(self.clock())}
            else:
                names[first] = {"name": first, "type": "file", "size": len(data), "mtime": to_iso(self.clock())}
        return json_response(200, {"type": "dir", "path": rel, "entries": list(names.values())})

    def _delete(self, rel: str) -> Response:
        if rel in self.files:
            del self.files[rel]
            return json_response(200, {"path": rel, "kind": "file", "size": 0, "trashed": True})
        if rel and self.is_dir(rel):
            for name in [name for name in self.files if name.startswith(rel + "/")]:
                del self.files[name]
            return json_response(200, {"path": rel, "kind": "dir", "size": 0, "trashed": True})
        return error(404, "not_found", f"找不到：{rel}")

    def _put(self, rel: str, body: bytes, headers: Dict[str, str]) -> Response:
        if self.quota_full:
            return error(507, "quota_exceeded", "阿舍雲空間已滿")
        parts = rel.split("/")
        for index in range(1, len(parts)):
            if "/".join(parts[:index]) in self.files:
                return error(409, "conflict", "上層是檔案，不是資料夾")
        if self.is_dir(rel):
            return error(409, "conflict", "這個位置是資料夾")
        digest = hashlib.sha256(body).hexdigest()
        if digest != headers.get("X-Arthur-Sha256"):
            return error(422, "checksum_mismatch", "檢查碼不符")
        before = self.files.get(rel)
        state = "created" if before is None else ("unchanged" if before == body else "replaced")
        if state != "unchanged":
            self.write(rel, body)
        status = 201 if state == "created" else 200
        return json_response(
            status, {"path": rel, "size": len(body), "sha256": digest, "mtime": to_iso(self.clock()), "state": state}
        )


class FakeTransport:
    """把 Drive 的請求交給 FakeHost。上傳時會一段一段讀檔案並呼叫進度回呼，跟真的一樣。"""

    def __init__(self, host: FakeHost, key: str = KEY) -> None:
        self.host = host
        self.key = key
        self.closed = False

    def request(
        self,
        method: str,
        path: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        body: Any = None,
        body_size: Optional[int] = None,
        on_progress: Optional[Callable[[int], None]] = None,
    ) -> Response:
        headers = dict(headers or {})
        rejected = self.host.gate(method, path, self.key)
        data = b""
        if body is not None:
            data = self._read_body(body, on_progress)
        if rejected is not None:
            return rejected
        return self.host.handle(method, path, data, headers)

    def _read_body(self, body: Any, on_progress: Optional[Callable[[int], None]]) -> bytes:
        if isinstance(body, bytes):
            return body
        body.seek(0)
        received = bytearray()
        limit = self.host.drop_upload_after
        while True:
            chunk = body.read(CHUNK)
            if not chunk:
                return bytes(received)
            if limit is not None and len(received) + len(chunk) > limit:
                self.host.drop_upload_after = None
                raise NetworkError("dropped", "模擬：上傳到一半斷線")
            received += chunk
            if on_progress:
                on_progress(len(received))

    def stream(self, method: str, path: str, *, headers: Optional[Dict[str, str]] = None) -> StreamResponse:
        headers = dict(headers or {})
        self.host.stream_headers.append(headers)
        rejected = self.host.gate(method, path, self.key)
        if rejected is not None:
            return StreamResponse(rejected.status, rejected.headers, iter([rejected.body]), lambda: None)
        rel = unquote(path[len("/api/v1/content/") :])
        if rel not in self.host.files:
            failure = error(404, "not_found", f"找不到：{rel}")
            return StreamResponse(failure.status, failure.headers, iter([failure.body]), lambda: None)
        data = self.host.files[rel]
        etag = self.host.etag(rel)
        status, start = 200, 0
        range_header = headers.get("Range")
        if range_header and headers.get("If-Range") == etag:
            start = int(range_header.split("=", 1)[1].rstrip("-"))
            status = 206
        out = {"content-type": "application/octet-stream", "etag": etag}
        if status == 206:
            out["content-range"] = f"bytes {start}-{len(data) - 1}/{len(data)}"
            out["content-length"] = str(len(data) - start)
        else:
            out["content-length"] = str(len(data))
        payload = data[start:]
        limit = self.host.drop_download_after

        def chunks():  # type: ignore[no-untyped-def]
            if limit is not None and limit < len(payload):
                self.host.drop_download_after = None
                yield payload[:limit]
                if self.host.after_download_drop is not None:
                    self.host.after_download_drop()
                raise NetworkError("dropped", "模擬：下載到一半斷線")
            for offset in range(0, len(payload), 3):
                yield payload[offset : offset + 3]

        return StreamResponse(status, out, chunks(), lambda: None)

    def close(self) -> None:
        self.closed = True


# ---------------------------------------------------------------- fixtures


@pytest.fixture
def clock() -> FakeClock:
    # 台灣時間 2026-12-04 11:00（UTC 03:00）
    return FakeClock(dt.datetime(2026, 12, 4, 3, 0, tzinfo=UTC))


@pytest.fixture
def host(clock: FakeClock) -> FakeHost:
    fake = FakeHost(clock)
    day = dt.datetime(2026, 12, 4, tzinfo=UTC)
    # 時段：每天 UTC 01:00–16:00（台灣 09:00–24:00），14 天
    fake.windows = [
        (day + dt.timedelta(days=offset, hours=1), day + dt.timedelta(days=offset, hours=16)) for offset in range(14)
    ]
    return fake


@pytest.fixture
def make_drive(tmp_path, clock, host):  # type: ignore[no-untyped-def]
    drives: List[Drive] = []

    def build(key: str = KEY, **options: Any) -> Drive:
        options.setdefault("spool_dir", tmp_path / "spool")
        drive = Drive(
            URL,
            key,
            transport=FakeTransport(host, key),
            clock=clock,
            sleep=clock.sleep,
            rng=lambda: 0.5,  # 抖動歸零，時間可以算準
            **options,
        )
        drives.append(drive)
        return drive

    yield build
    for drive in drives:
        drive.close()


@pytest.fixture
def drive(make_drive) -> Drive:  # type: ignore[no-untyped-def]
    return make_drive()

"""跟 host 說話的那一層：HTTP 請求、逾時，以及把各種網路錯誤分成看得懂的類別。

Transport 是介面（測試用假的實作）；HttpTransport 是真的，只用標準函式庫的 http.client。

逾時分兩段：連線（含 TLS 握手）CONNECT_TIMEOUT 秒；連上之後，任何一次送出或接收
超過 STALL_TIMEOUT 秒沒有進度就放棄。host 睡著時，請求會在連線那一段等到逾時，
不會卡住。

同一個 HttpTransport 可以給好幾個執行緒同時用：每個請求各用一條連線，用完的閒置連線留著給下一個
請求重用。鎖只保護那份閒置連線的清單，持有時不做任何網路動作，所以背景上傳一個大檔時，同時進行的
讀取不用排在它後面。
"""

from __future__ import annotations

import http.client
import io
import json
import socket
import ssl
import threading
from typing import BinaryIO, Callable, Dict, Iterator, List, Optional, Protocol, Tuple, Union
from urllib.parse import urlsplit

from arthur_drive import rules
from arthur_drive.errors import ConfigError
from arthur_drive.tls import default_context

CHUNK = 256 * 1024
MAX_SMALL_BODY = 16 * 1024 * 1024
MAX_IDLE = 2
"""最多留幾條閒置連線給之後的請求重用；多的用完就關掉。"""

Body = Union[bytes, BinaryIO, None]


class NetworkError(Exception):
    """沒有拿到 host 的回應。kind：dns、refused、timeout、stalled、dropped、tls_verify、tls、network。"""

    def __init__(self, kind: str, detail: str) -> None:
        super().__init__(f"{kind}: {detail}")
        self.kind = kind
        self.detail = detail


class Response:
    def __init__(self, status: int, headers: Dict[str, str], body: bytes) -> None:
        self.status = status
        self.headers = headers
        self.body = body

    def header(self, name: str) -> Optional[str]:
        return self.headers.get(name.lower())

    def json(self) -> Optional[dict]:
        if "json" not in (self.header("Content-Type") or ""):
            return None
        try:
            value = json.loads(self.body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return None
        return value if isinstance(value, dict) else None

    @property
    def error_code(self) -> Optional[str]:
        """阿舍雲服務回的錯誤代碼；回應不是阿舍雲給的就是 None。"""
        body = self.json()
        if body and isinstance(body.get("error"), str) and isinstance(body.get("message"), str):
            return body["error"]
        return None

    @property
    def message(self) -> str:
        body = self.json() or {}
        return str(body.get("message") or f"HTTP {self.status}")

    def retry_after(self) -> Optional[float]:
        value = self.header("Retry-After")
        try:
            return float(value) if value else None
        except ValueError:
            return None


class StreamResponse:
    """下載用：一邊收一邊交給呼叫端，不整個放進記憶體。"""

    def __init__(self, status: int, headers: Dict[str, str], chunks: Iterator[bytes], close: Callable[[], None]):
        self.status = status
        self.headers = headers
        self._chunks = chunks
        self._close = close

    def header(self, name: str) -> Optional[str]:
        return self.headers.get(name.lower())

    def iter_chunks(self) -> Iterator[bytes]:
        return self._chunks

    def read_all(self) -> bytes:
        return b"".join(self._chunks)

    def close(self) -> None:
        self._close()

    def __enter__(self) -> StreamResponse:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


class Transport(Protocol):
    def request(
        self,
        method: str,
        path: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        body: Body = None,
        body_size: Optional[int] = None,
        on_progress: Optional[Callable[[int], None]] = None,
    ) -> Response: ...

    def stream(self, method: str, path: str, *, headers: Optional[Dict[str, str]] = None) -> StreamResponse: ...

    def close(self) -> None: ...


def connect_error(exc: BaseException) -> NetworkError:
    """連線階段的錯誤分類。"""
    if isinstance(exc, socket.gaierror):
        return NetworkError("dns", str(exc))
    if isinstance(exc, ConnectionRefusedError):
        return NetworkError("refused", str(exc))
    if isinstance(exc, socket.timeout):
        return NetworkError("timeout", "連線逾時")
    if isinstance(exc, ssl.SSLCertVerificationError):
        return NetworkError("tls_verify", str(exc))
    if isinstance(exc, ssl.SSLError):
        return NetworkError("tls", str(exc))
    if isinstance(exc, ConnectionError):
        return NetworkError("dropped", str(exc))
    return NetworkError("network", str(exc))


def transfer_error(exc: BaseException) -> NetworkError:
    """連上之後（送出或接收時）的錯誤分類。"""
    if isinstance(exc, socket.timeout):
        return NetworkError("stalled", "太久沒有進度")
    if isinstance(exc, ssl.SSLError):
        return NetworkError("tls", str(exc))
    if isinstance(exc, (ConnectionError, http.client.HTTPException)):
        return NetworkError("dropped", str(exc) or type(exc).__name__)
    return NetworkError("network", str(exc))


_TRANSFER_ERRORS = (OSError, http.client.HTTPException)


class HttpTransport:
    def __init__(
        self,
        base_url: str,
        key: str,
        *,
        user_agent: str,
        connect_timeout: float = rules.CONNECT_TIMEOUT,
        stall_timeout: float = rules.STALL_TIMEOUT,
        ssl_context: Optional[ssl.SSLContext] = None,
    ) -> None:
        parts = urlsplit(base_url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ConfigError(f"網址要像 https://主機名稱.tailnet.ts.net 這樣：{base_url!r}")
        self._https = parts.scheme == "https"
        self._host = parts.hostname
        try:
            self._port = parts.port or (443 if self._https else 80)
        except ValueError:
            raise ConfigError(f"網址的埠號不對：{base_url!r}") from None
        self._prefix = parts.path.rstrip("/")
        self._key = key
        self._user_agent = user_agent
        self._connect_timeout = connect_timeout
        self._stall_timeout = stall_timeout
        self._ssl = ssl_context or (default_context() if self._https else None)
        self._idle: List[http.client.HTTPConnection] = []
        self._guard = threading.Lock()
        self._closed = False

    # ------------------------------------------------------------ 連線

    def _checkout(self) -> Optional[http.client.HTTPConnection]:
        """拿一條閒置的連線來用；沒有就回 None（由呼叫端在鎖外面建立新連線）。"""
        with self._guard:
            return self._idle.pop() if self._idle else None

    def _checkin(self, conn: http.client.HTTPConnection) -> None:
        """用完、還能再用的連線放回去；已經關閉或閒置的夠多了就關掉。"""
        with self._guard:
            if not self._closed and len(self._idle) < MAX_IDLE:
                self._idle.append(conn)
                return
        conn.close()

    def _connect(self) -> http.client.HTTPConnection:
        if self._https:
            conn: http.client.HTTPConnection = http.client.HTTPSConnection(
                self._host, self._port, timeout=self._connect_timeout, context=self._ssl
            )
        else:
            conn = http.client.HTTPConnection(self._host, self._port, timeout=self._connect_timeout)
        try:
            conn.connect()
        except OSError as exc:
            conn.close()
            raise connect_error(exc) from exc
        assert conn.sock is not None
        conn.sock.settimeout(self._stall_timeout)
        return conn

    def close(self) -> None:
        """關掉閒置的連線。還在進行的請求照常做完，它們的連線用完就關，不再留下來。"""
        with self._guard:
            self._closed = True
            idle, self._idle = self._idle, []
        for conn in idle:
            conn.close()

    # ------------------------------------------------------------ 請求

    def _headers(self, extra: Optional[Dict[str, str]], body_size: Optional[int]) -> Dict[str, str]:
        host = f"[{self._host}]" if ":" in self._host else self._host
        headers = {
            "Host": host if self._port in (80, 443) else f"{host}:{self._port}",
            "Authorization": f"Bearer {self._key}",
            "User-Agent": self._user_agent,
            "Accept": "application/json",
        }
        if body_size is not None:
            headers["Content-Length"] = str(body_size)
        headers.update(extra or {})
        return headers

    def _open(
        self,
        method: str,
        path: str,
        headers: Optional[Dict[str, str]],
        body: Body,
        body_size: Optional[int],
        on_progress: Optional[Callable[[int], None]],
    ) -> Tuple[http.client.HTTPConnection, http.client.HTTPResponse]:
        """送出請求、拿到回應的標頭，回傳（這次用的連線, 回應）；連線用完要交給 _finish。

        重用的閒置連線已經被對方關掉時，換一條新連線重送一次（請求都可以安全重送）。
        """
        if body is not None and body_size is None:
            body_size = len(body) if isinstance(body, bytes) else None
            if body_size is None:
                raise ValueError("檔案內容要給 body_size")
        all_headers = self._headers(headers, body_size if body is not None else (0 if method in ("PUT", "POST") else None))
        for attempt in (0, 1):
            conn = self._checkout() if attempt == 0 else None
            reused = conn is not None
            if conn is None:
                conn = self._connect()
            try:
                try:
                    conn.putrequest(method, self._prefix + path, skip_host=True, skip_accept_encoding=True)
                    for name, value in all_headers.items():
                        conn.putheader(name, value)
                    conn.endheaders()
                    if body is not None:
                        self._send_body(conn, body, on_progress)
                except _TRANSFER_ERRORS as exc:
                    if isinstance(exc, socket.timeout):
                        # 送不出去是因為太久沒進度：再等回應只會多等一輪，直接放棄。
                        conn.close()
                        raise transfer_error(exc) from exc
                    # 送到一半被對方關掉：可能是 host 先回了拒絕（例如空間已滿）再關連線，先試著讀回應。
                    try:
                        return conn, conn.getresponse()
                    except _TRANSFER_ERRORS:
                        conn.close()
                        if reused and attempt == 0:
                            continue
                        raise transfer_error(exc) from exc
                try:
                    return conn, conn.getresponse()
                except _TRANSFER_ERRORS as exc:
                    conn.close()
                    if reused and attempt == 0 and not isinstance(exc, socket.timeout):
                        continue
                    raise transfer_error(exc) from exc
            except BaseException:
                # 例如進度回呼要求中止：這條連線停在送到一半的狀態，不能再用。
                conn.close()
                raise
        raise NetworkError("dropped", "重送後仍然中斷")  # pragma: no cover - 上面的迴圈一定會 return 或 raise

    @staticmethod
    def _send_body(conn: http.client.HTTPConnection, body: Body, on_progress: Optional[Callable[[int], None]]) -> None:
        """一次送一段。socket 的 sendall 逾時算的是整次呼叫的總時間，分段送，逾時才等於「這麼久沒有進度」。"""
        if isinstance(body, bytes):
            body = io.BytesIO(body)
        assert body is not None
        body.seek(0)
        sent = 0
        while True:
            chunk = body.read(CHUNK)
            if not chunk:
                break
            conn.send(chunk)
            sent += len(chunk)
            if on_progress:
                on_progress(sent)

    def _finish(self, conn: http.client.HTTPConnection, response: http.client.HTTPResponse, complete: bool) -> None:
        if complete and not response.will_close:
            self._checkin(conn)
        else:
            conn.close()

    def request(
        self,
        method: str,
        path: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        body: Body = None,
        body_size: Optional[int] = None,
        on_progress: Optional[Callable[[int], None]] = None,
    ) -> Response:
        conn, response = self._open(method, path, headers, body, body_size, on_progress)
        complete = False
        try:
            data = response.read(MAX_SMALL_BODY + 1)
            if len(data) > MAX_SMALL_BODY:
                raise NetworkError("network", "回應內容太大")
            _check_complete(response)
            complete = True
        except _TRANSFER_ERRORS as exc:
            raise transfer_error(exc) from exc
        finally:
            self._finish(conn, response, complete)
        return Response(response.status, _lower_headers(response), data)

    def stream(self, method: str, path: str, *, headers: Optional[Dict[str, str]] = None) -> StreamResponse:
        conn, response = self._open(method, path, headers, None, None, None)
        state = {"complete": False, "closed": False}

        def chunks() -> Iterator[bytes]:
            try:
                while True:
                    chunk = response.read(CHUNK)
                    if not chunk:
                        break
                    yield chunk
            except _TRANSFER_ERRORS as exc:
                raise transfer_error(exc) from exc
            _check_complete(response)
            state["complete"] = True

        def close() -> None:
            if state["closed"]:
                return
            state["closed"] = True
            self._finish(conn, response, state["complete"])

        return StreamResponse(response.status, _lower_headers(response), chunks(), close)


def _lower_headers(response: http.client.HTTPResponse) -> Dict[str, str]:
    return {name.lower(): value for name, value in response.getheaders()}


def _check_complete(response: http.client.HTTPResponse) -> None:
    """http.client 分段讀取時，連線提早斷掉只會回空的內容、不會丟例外，要自己檢查還差多少。"""
    if response.length:
        raise NetworkError("dropped", f"內容還差 {response.length} bytes 連線就斷了")

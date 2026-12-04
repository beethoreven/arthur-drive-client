"""真的 HTTP 連線：本機的小伺服器照劇本回應或故意出錯，確認傳輸層把各種網路問題分成正確的類別、
不會卡住、也不會把壞掉的連線拿來重用。"""

from __future__ import annotations

import json
import socket
import threading
import time
from typing import Callable, Dict, List, Tuple

import pytest

from arthur_drive.transport import HttpTransport, NetworkError

KEY = "ad_" + "t" * 43


class ScriptedServer:
    """每條連線交給 handler(server, conn) 處理。"""

    def __init__(self, handler: Callable[["ScriptedServer", socket.socket], None]) -> None:
        self.handler = handler
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(8)
        self.port = self.sock.getsockname()[1]
        self.connections = 0
        self.requests: List[Tuple[str, Dict[str, str], bytes]] = []
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            self.connections += 1
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        with conn:
            try:
                self.handler(self, conn)
            except OSError:
                pass

    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def close(self) -> None:
        self.sock.close()


def read_head(conn: socket.socket) -> Tuple[str, Dict[str, str], bytes]:
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = conn.recv(65536)
        if not chunk:
            raise ConnectionError("對方關掉了")
        data += chunk
    head, _, rest = data.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    headers = {}
    for line in lines[1:]:
        name, _, value = line.partition(":")
        headers[name.strip().lower()] = value.strip()
    return lines[0], headers, rest


def read_request(server: ScriptedServer, conn: socket.socket) -> Tuple[str, Dict[str, str], bytes]:
    line, headers, body = read_head(conn)
    length = int(headers.get("content-length", "0"))
    while len(body) < length:
        chunk = conn.recv(65536)
        if not chunk:
            break
        body += chunk
    server.requests.append((line, headers, body))
    return line, headers, body


def respond(conn: socket.socket, status: int = 200, body: bytes = b'{"ok": true}', extra: str = "") -> None:
    head = f"HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n{extra}\r\n"
    conn.sendall(head.encode("latin-1") + body)


class ZeroStream:
    """很大的上傳內容，但不佔記憶體。"""

    def __init__(self, size: int) -> None:
        self.size = size
        self.position = 0

    def seek(self, offset: int) -> None:
        self.position = offset

    def read(self, amount: int) -> bytes:
        amount = min(amount, self.size - self.position)
        self.position += amount
        return b"\0" * amount


@pytest.fixture
def make_server():
    servers: List[ScriptedServer] = []

    def build(handler: Callable[[ScriptedServer, socket.socket], None]) -> ScriptedServer:
        server = ScriptedServer(handler)
        servers.append(server)
        return server

    yield build
    for server in servers:
        server.close()


def transport_for(server: ScriptedServer, **options) -> HttpTransport:  # type: ignore[no-untyped-def]
    options.setdefault("stall_timeout", 0.5)
    options.setdefault("connect_timeout", 2.0)
    return HttpTransport(server.url(), KEY, user_agent="arthur-drive-client/test", **options)


def test_request_headers_and_keep_alive(make_server):
    def handler(server: ScriptedServer, conn: socket.socket) -> None:
        while True:
            read_request(server, conn)
            respond(conn, body=json.dumps({"n": len(server.requests)}).encode())

    server = make_server(handler)
    transport = transport_for(server)
    first = transport.request("GET", "/api/v1/hello")
    second = transport.request("PUT", "/api/v1/content/a.txt", body=b"abc", headers={"X-Arthur-Sha256": "0" * 64})
    assert first.json() == {"n": 1} and second.json() == {"n": 2}
    assert server.connections == 1, "同一條連線重用"
    line, headers, body = server.requests[1]
    assert line.startswith("PUT /api/v1/content/a.txt ")
    assert headers["authorization"] == f"Bearer {KEY}" and headers["host"] == f"127.0.0.1:{server.port}"
    assert headers["content-length"] == "3" and body == b"abc"
    assert headers["user-agent"] == "arthur-drive-client/test"
    transport.close()


def test_server_closing_idle_connection_is_retried_once(make_server):
    def handler(server: ScriptedServer, conn: socket.socket) -> None:
        read_request(server, conn)
        respond(conn)  # 沒說要關，回完卻直接關掉（像閒置逾時）

    server = make_server(handler)
    transport = transport_for(server)
    assert transport.request("GET", "/a").status == 200
    time.sleep(0.1)
    assert transport.request("GET", "/b").status == 200, "重用的連線已經被關掉：換新連線重送一次"
    assert server.connections == 2
    transport.close()


def test_response_body_cut_short_is_dropped(make_server):
    def handler(server: ScriptedServer, conn: socket.socket) -> None:
        read_request(server, conn)
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + b"x" * 10)

    server = make_server(handler)
    transport = transport_for(server)
    with pytest.raises(NetworkError) as info:
        transport.request("GET", "/a")
    assert info.value.kind == "dropped"
    with transport.stream("GET", "/a") as stream, pytest.raises(NetworkError) as info:
        stream.read_all()
    assert info.value.kind == "dropped", "下載到一半斷線不能當成下載完成"
    transport.close()


def test_stalled_response_gives_up(make_server):
    def handler(server: ScriptedServer, conn: socket.socket) -> None:
        read_request(server, conn)
        time.sleep(3)  # 收了請求，不回應

    server = make_server(handler)
    transport = transport_for(server)
    started = time.monotonic()
    with pytest.raises(NetworkError) as info:
        transport.request("GET", "/a")
    assert info.value.kind == "stalled" and time.monotonic() - started < 2
    transport.close()


def test_stalled_upload_gives_up_without_waiting_twice(make_server):
    def handler(server: ScriptedServer, conn: socket.socket) -> None:
        read_head(conn)
        time.sleep(5)  # 不再讀內容：送的一方會卡在送出

    server = make_server(handler)
    transport = transport_for(server)
    started = time.monotonic()
    with pytest.raises(NetworkError) as info:
        transport.request("PUT", "/api/v1/content/big.bin", body=ZeroStream(512 * 1024 * 1024), body_size=512 * 1024 * 1024)
    elapsed = time.monotonic() - started
    assert info.value.kind == "stalled" and elapsed < 3, f"花了 {elapsed:.1f} 秒"
    transport.close()


def test_early_reject_during_upload_is_read(make_server):
    def handler(server: ScriptedServer, conn: socket.socket) -> None:
        read_head(conn)
        respond(conn, 507, json.dumps({"error": "quota_exceeded", "message": "滿了"}).encode(), "Connection: close\r\n")
        conn.shutdown(socket.SHUT_WR)
        conn.settimeout(2)
        while conn.recv(1024 * 1024):  # 收掉剩下的內容再關（不然對方會收到 RST）
            pass

    server = make_server(handler)
    transport = transport_for(server, stall_timeout=5)
    size = 8 * 1024 * 1024
    response = transport.request("PUT", "/api/v1/content/big.bin", body=ZeroStream(size), body_size=size)
    assert response.status == 507 and response.error_code == "quota_exceeded"
    transport.close()


def test_progress_callback_can_abort(make_server):
    class Abort(Exception):
        pass

    def handler(server: ScriptedServer, conn: socket.socket) -> None:
        while True:
            read_request(server, conn)
            respond(conn)

    server = make_server(handler)
    transport = transport_for(server)

    def on_progress(sent: int) -> None:
        raise Abort()

    with pytest.raises(Abort):
        transport.request("PUT", "/a", body=ZeroStream(1024 * 1024), body_size=1024 * 1024, on_progress=on_progress)
    assert transport.request("GET", "/b").status == 200, "中止後換新連線，不重用送到一半的那條"
    assert server.connections == 2
    transport.close()


def test_slow_request_does_not_hold_up_other_threads(make_server):
    release = threading.Event()

    def handler(server: ScriptedServer, conn: socket.socket) -> None:
        while True:
            line, _, _ = read_request(server, conn)
            if " /slow " in line:
                release.wait(5)  # 像一個還在傳的大檔
            respond(conn)

    server = make_server(handler)
    transport = transport_for(server, stall_timeout=10)
    results: Dict[str, int] = {}

    def slow() -> None:
        results["slow"] = transport.request("GET", "/slow").status

    worker = threading.Thread(target=slow)
    worker.start()
    deadline = time.monotonic() + 5
    while not any(" /slow " in line for line, _, _ in server.requests) and time.monotonic() < deadline:
        time.sleep(0.01)
    started = time.monotonic()
    assert transport.request("GET", "/fast").status == 200
    assert time.monotonic() - started < 1, "另一個執行緒的請求還沒結束，這一個不用排在它後面"
    release.set()
    worker.join(5)
    assert results == {"slow": 200}
    assert transport.request("GET", "/again").status == 200
    assert server.connections == 2, "同時進行時各用一條連線；之後重用閒置的，不再開新的"
    transport.close()


@pytest.mark.slow
def test_refused(make_server):
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    transport = HttpTransport(f"http://127.0.0.1:{port}", KEY, user_agent="t", connect_timeout=5)
    with pytest.raises(NetworkError) as info:
        transport.request("GET", "/a")
    assert info.value.kind in ("refused", "timeout")


@pytest.mark.slow
def test_unknown_host_name():
    transport = HttpTransport("https://no-such-host.invalid:8443", KEY, user_agent="t", connect_timeout=5)
    with pytest.raises(NetworkError) as info:
        transport.request("GET", "/a")
    assert info.value.kind == "dns"

"""Drive 的行為：先落地再送、照順序、斷路器、各種故障時的結果。用假的 host 與假的時鐘。"""

from __future__ import annotations

import dataclasses
import datetime as dt
import hashlib
import threading

import pytest

from arthur_drive import ConfigError, DriveRejected, HostBusy, HostOffline, KeyRejected, NotFound, SpoolFull
from arthur_drive.drive import _Run
from arthur_drive.spool import Spool
from arthur_drive.timeutil import UTC
from arthur_drive.transport import NetworkError

from conftest import KEY, OTHER_KEY, error


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def blobs(tmp_path) -> list:  # type: ignore[no-untyped-def]
    return sorted(path.name for path in (tmp_path / "spool" / "blobs").iterdir())


# ---------------------------------------------------------------- 在線


def test_put_online_is_stored_and_verified(drive, host, tmp_path):
    result = drive.put(b"hello", "2026/a.txt")
    assert result.state == "stored" and result.change == "created", result.message
    assert result.sha256 == sha(b"hello") and result.size == 5
    assert host.files["2026/a.txt"] == b"hello"
    assert drive.queue() == [], "送達後佇列是空的"
    assert blobs(tmp_path) == [], "送達後內容複本已刪掉"


def test_put_from_file_path_and_file_object(drive, host, tmp_path):
    source = tmp_path / "report.pdf"
    source.write_bytes(b"%PDF-1.7")
    assert drive.put(source, "docs/report.pdf").state == "stored"
    with open(source, "rb") as handle:
        assert drive.put(handle, "docs/copy.pdf").state == "stored"
    assert host.files["docs/report.pdf"] == host.files["docs/copy.pdf"] == b"%PDF-1.7"


def test_identical_upload_is_skipped(drive, host):
    host.write("a.txt", b"same")
    result = drive.put(b"same", "a.txt")
    assert result.state == "stored" and result.change == "unchanged"
    assert host.calls_to("PUT") == 0, "host 已經有一樣的內容，不再傳一次"


def test_overwrite_reports_replaced(drive, host):
    host.write("a.txt", b"old")
    assert drive.put(b"new", "a.txt").change == "replaced"


def test_delete_of_missing_path_counts_as_done(drive, host):
    result = drive.delete("nothing.txt")
    assert result.state == "deleted" and result.existed is False, result.message
    host.write("there.txt", b"x")
    result = drive.delete("there.txt")
    assert result.state == "deleted" and result.existed is True and "there.txt" not in host.files


def test_bad_paths_are_rejected_before_queueing(drive):
    for bad in ["../x.txt", "a\\b.txt", "CON.txt", "a/./b.txt", "", "x:y.txt", "trailing.", "a//b.txt"]:
        with pytest.raises(ValueError):
            drive.put(b"x", bad)
    assert drive.queue() == []


def test_nfd_names_are_normalized(drive, host):
    drive.put(b"x", "café.txt")
    assert "café.txt" in host.files, "macOS 的 NFD 檔名轉成 NFC"


# ---------------------------------------------------------------- 不在線


def test_put_offline_is_queued_with_reason_and_next_window(drive, host, clock):
    drive.status(probe=True)  # 先連上一次，記下時段
    host.down = "timeout"
    result = drive.put(b"data", "a.txt")
    assert result.state == "queued" and result.reason == "timeout", result.message
    assert result.next_window == host.windows[0], "現在在時段內：給的是現在這個時段"
    assert result.retry_at == clock() + dt.timedelta(seconds=120), "時段內每 2 分鐘再試"
    assert "連線逾時" in result.message
    assert [op.path for op in drive.queue()] == ["a.txt"]


def test_outside_window_reports_next_window(drive, host, clock):
    drive.status(probe=True)
    clock.now = dt.datetime(2026, 12, 4, 20, 0, tzinfo=UTC)  # 台灣 04:00，時段外
    host.down = "timeout"
    result = drive.put(b"data", "a.txt")
    assert result.next_window == host.windows[1]
    assert result.retry_at == clock() + dt.timedelta(seconds=600), "時段外每 10 分鐘"
    assert "host 下一次上線" in result.message


def test_retry_right_after_window_starts(drive, host, clock):
    drive.status(probe=True)
    clock.now = dt.datetime(2026, 12, 5, 0, 55, tzinfo=UTC)  # 時段 01:00 開始前 5 分鐘
    host.down = "timeout"
    result = drive.put(b"data", "a.txt")
    assert result.retry_at == host.windows[1][0] + dt.timedelta(seconds=45), "時段開始後 45 秒再試"


def test_circuit_open_skips_network_until_retry_time(drive, host, clock):
    host.down = "timeout"
    drive.put(b"1", "a.txt")
    calls = len(host.calls)
    assert drive.put(b"2", "b.txt").state == "queued"
    with pytest.raises(HostOffline):
        drive.read("other.txt")
    assert len(host.calls) == calls, "還沒到再試的時間：寫入直接排隊、讀取直接失敗，不再等逾時"
    clock.advance(seconds=301)  # 還不知道時段：每 5 分鐘
    drive.put(b"3", "c.txt")
    assert len(host.calls) > calls


def test_failure_that_started_before_a_newer_success_does_not_mark_host_down(drive, host):
    """一個請求還在路上時，另一個請求已經跟 host 說上話；舊的那個之後才失敗，不能把連線狀態蓋成「連不上」。"""
    drive.status(probe=True)
    transport = drive._transport
    original = transport.request

    def request(method, path, **kwargs):  # type: ignore[no-untyped-def]
        if method == "PUT":
            host.write("other.txt", b"x")
            assert "other.txt" in [entry.name for entry in drive.list()]  # 這期間另一個請求成功了
            raise NetworkError("timeout", "模擬：這條連線逾時")
        return original(method, path, **kwargs)

    transport.request = request
    result = drive.put(b"hello", "a.txt")
    assert result.state == "queued", "這一筆沒送到：留在佇列"
    assert result.retry_at is None and "稍後再試" in result.message, result.message
    assert drive.status().online is True, "比它晚開始的請求成功了：host 在，不記成連不上"
    transport.request = original
    assert drive.flush().delivered == 1 and host.files["a.txt"] == b"hello"


def test_flush_delivers_after_host_returns(drive, host):
    host.down = "refused"
    drive.put(b"one", "a.txt")
    drive.put(b"two", "b.txt")
    host.down = None
    result = drive.flush()
    assert result.delivered == 2 and result.pending == 0, result.message
    assert host.files == {"a.txt": b"one", "b.txt": b"two"}


def test_pending_writes_go_out_with_the_next_put(drive, host, clock):
    host.down = "timeout"
    drive.put(b"one", "a.txt")
    host.down = None
    clock.advance(seconds=301)
    assert drive.put(b"two", "b.txt").state == "stored"
    assert host.files == {"a.txt": b"one", "b.txt": b"two"}, "排在前面的一起送，照順序"


def test_newer_put_supersedes_older_unsent_put(drive, host, tmp_path):
    host.down = "timeout"
    drive.put(b"v1", "a.txt")
    second = drive.put(b"v2", "a.txt")
    assert [op.id for op in drive.queue()] == [second.op_id]
    host.down = None
    drive.flush()
    assert host.files["a.txt"] == b"v2"
    assert host.calls_to("PUT") == 1, "舊版本沒有送"
    assert blobs(tmp_path) == []


def test_queue_replays_in_order_with_deletes(drive, host):
    host.write("dir/old.txt", b"old")
    host.down = "timeout"
    drive.put(b"a", "dir/a.txt")
    drive.delete("dir")
    drive.put(b"b", "dir/b.txt")
    host.down = None
    drive.flush()
    assert host.files == {"dir/b.txt": b"b"}


def test_upload_dropped_midway_stays_queued(drive, host, clock):
    host.drop_upload_after = 0
    result = drive.put(b"abc", "a.txt")
    assert result.state == "queued" and result.reason == "dropped", result.message
    assert "a.txt" not in host.files
    clock.advance(seconds=121)
    assert drive.put(b"z", "z.txt").state == "stored"
    assert host.files["a.txt"] == b"abc"


def test_put_wait_zero_only_enqueues(drive, host):
    result = drive.put(b"x", "a.txt", wait=0)
    assert result.state == "queued" and result.reason == "waiting"
    assert host.calls == []


def test_close_leaves_pending_for_next_time(make_drive, host):
    first = make_drive()
    host.down = "timeout"
    first.put(b"x", "a.txt")
    first.close()
    host.down = None
    assert make_drive().flush().delivered == 1
    assert host.files["a.txt"] == b"x"


# ---------------------------------------------------------------- host 有回應但做不到


def test_rejected_write_raises_keeps_op_and_queue_moves_on(drive, host):
    host.write("a.txt", b"file")
    with pytest.raises(DriveRejected) as info:
        drive.put(b"x", "a.txt/inner.txt")
    assert info.value.code == "conflict" and "留在本機佇列" in info.value.message
    [op] = drive.queue()
    assert op.state == "blocked" and op.error_code == "conflict"
    assert drive.put(b"ok", "b.txt").state == "stored", "被拒絕的那一筆不擋後面的"
    del host.files["a.txt"]
    assert drive.retry() == 1
    assert drive.flush().delivered == 1
    assert host.files["a.txt/inner.txt"] == b"x"


def test_rejected_write_can_be_dropped(drive, host, tmp_path):
    host.write("a.txt", b"file")
    with pytest.raises(DriveRejected):
        drive.put(b"x", "a.txt/inner.txt")
    [op] = drive.queue()
    assert drive.drop(op.id) is True
    assert drive.queue() == []
    drive.flush()
    assert blobs(tmp_path) == [], "丟掉的內容在下次送件時清掉"


def test_quota_full_backs_off_and_holds_later_writes(drive, host, clock):
    host.quota_full = True
    first = drive.put(b"big", "big.bin")
    assert first.state == "queued" and first.reason == "quota_exceeded", first.message
    assert first.retry_at == clock() + dt.timedelta(seconds=30)
    second = drive.put(b"small", "small.txt")
    assert second.reason == "quota_exceeded" and "排在前面的一筆" in second.message
    assert host.calls_to("POST", "/api/v1/uploads") == 1, "照順序：後面的不插隊，也不重試前面那一筆"
    assert "空間已滿" in (drive.status().head_error or "")
    clock.advance(seconds=31)
    drive.put(b"third", "third.txt", wait=0)
    drive.flush()  # 還是滿的：間隔加倍
    assert drive.queue()[0].next_attempt_at == clock() + dt.timedelta(seconds=60)
    host.quota_full = False
    clock.advance(seconds=61)
    assert drive.put(b"fourth", "fourth.txt").state == "stored"
    assert set(host.files) == {"big.bin", "small.txt", "third.txt", "fourth.txt"}


def test_busy_host_retry_after_is_respected(drive, host, clock):
    host.fail_next("PUT", "/api/v1/content/", error(503, "busy", "檔案正被使用", {"Retry-After": "90"}))
    result = drive.put(b"x", "a.txt")
    assert result.reason == "busy" and result.retry_at == clock() + dt.timedelta(seconds=90)


def test_key_rejected_stops_until_key_changes(make_drive, host, clock):
    drive = make_drive()
    host.valid_keys = set()
    result = drive.put(b"x", "a.txt")
    assert result.state == "queued" and result.reason == "auth", result.message
    with pytest.raises(KeyRejected):
        drive.read("other.txt")
    calls = len(host.calls)
    drive.put(b"y", "b.txt")
    assert len(host.calls) == calls, "金鑰被拒絕：不一直重試"
    host.valid_keys = {OTHER_KEY}
    replaced = make_drive(OTHER_KEY)
    assert replaced.flush().delivered == 2, "換了金鑰就立刻再試"


def test_program_not_allowed_on_the_public_entrance_waits_for_you(drive, host, clock):
    """走公開入口、但這個程式沒被允許從網際網路連：檔案留在佇列，跟金鑰問題一樣十分鐘試一次。"""
    host.refuse = error(403, "public_not_allowed", "這個程式沒有被允許從網際網路連")
    result = drive.put(b"x", "a.txt")
    assert result.state == "queued" and result.reason == "public_not_allowed", result.message
    assert "允許從網際網路連" in result.message
    with pytest.raises(KeyRejected) as caught:
        drive.read("other.txt")  # a.txt 還在自己的佇列裡，讀得到
    assert caught.value.code == "public_not_allowed"
    host.refuse = None
    clock.advance(seconds=601)
    assert drive.flush().delivered == 1, "在阿舍雲管理打開之後，最晚十分鐘自己送達"


def test_public_entrance_closed_keeps_files_queued(drive, host):
    host.refuse = error(503, "public_disabled", "阿舍雲的公開入口目前關閉中")
    result = drive.put(b"x", "a.txt")
    assert result.state == "queued" and result.reason == "public_disabled", result.message
    host.refuse = None
    assert drive.flush().delivered == 1, "打開公開入口之後，flush 就送得到"


def test_key_problem_is_retried_every_ten_minutes(drive, host, clock):
    host.valid_keys = set()
    drive.put(b"x", "a.txt")
    host.valid_keys = {KEY}
    clock.advance(seconds=601)
    assert drive.put(b"y", "b.txt").state == "stored", "在 host 上重新啟用程式之後，最晚十分鐘自己恢復"


def test_not_service_response_is_treated_as_offline(drive, host):
    host.not_service = True
    result = drive.put(b"x", "a.txt")
    assert result.state == "queued" and result.reason == "not_service", result.message


def test_unknown_route_is_not_mistaken_for_deleted(drive, host):
    drive.status(probe=True)
    host.fail_next("DELETE", "/api/v1/entries", error(404, "no_route", "沒有這個 API"))
    result = drive.delete("a.txt")
    assert result.state == "queued" and result.reason == "not_service"
    assert drive.queue()[0].state == "pending", "網址不對不能當成刪除成功"


def test_incompatible_protocol(drive, host):
    host.protocol = 2
    result = drive.put(b"x", "a.txt")
    assert result.reason == "incompatible" and "更新" in result.message


def test_queue_owned_by_another_app_is_not_sent(make_drive, host):
    first = make_drive()
    first.status(probe=True)
    host.down = "timeout"
    first.put(b"x", "a.txt")
    host.down = None
    host.app = "other"
    host.valid_keys.add(OTHER_KEY)
    second = make_drive(OTHER_KEY)
    result = second.flush()
    assert result.delivered == 0 and result.reason == "mismatch", result.message
    with pytest.raises(ConfigError):
        second.read("zzz.txt")
    assert "a.txt" not in host.files


# ---------------------------------------------------------------- 讀取


def test_reads_see_own_pending_writes(drive, host, clock):
    host.write("dir/keep.txt", b"keep")
    host.write("dir/gone.txt", b"gone")
    host.down = "timeout"
    drive.put(b"new", "dir/new.txt")
    drive.delete("dir/gone.txt")
    drive.put(b"deep", "dir/sub/deep.txt")
    assert drive.read("dir/new.txt") == b"new", "自己排隊中的寫入讀得到，不用連線"
    with pytest.raises(NotFound):
        drive.read("dir/gone.txt")
    entry = drive.stat("dir/new.txt")
    assert entry.pending and entry.size == 3
    with pytest.raises(HostOffline):
        drive.list("dir")
    host.down = None
    clock.advance(seconds=301)
    names = {entry.name: entry for entry in drive.list("dir")}
    assert set(names) == {"keep.txt", "new.txt", "sub"}
    assert names["new.txt"].pending and names["sub"].pending and not names["keep.txt"].pending
    assert drive.stat("dir/sub").type == "dir"


def test_reads_offline_raise_host_offline_without_waiting(drive, host):
    drive.status(probe=True)
    host.down = "timeout"
    with pytest.raises(HostOffline) as info:
        drive.read("a.txt")
    assert info.value.reason == "timeout" and info.value.next_window == host.windows[0]
    calls = len(host.calls)
    with pytest.raises(HostOffline):
        drive.list()
    assert len(host.calls) == calls, "斷路器打開時不再等逾時"


def test_list_and_stat(drive, host):
    host.write("2026/a.txt", b"abc")
    host.write("2026/q1/b.txt", b"b")
    entries = drive.list("2026")
    assert [(entry.name, entry.type) for entry in entries] == [("q1", "dir"), ("a.txt", "file")], "資料夾在前"
    entry = drive.stat("2026/a.txt", checksum=True)
    assert entry.size == 3 and entry.sha256 == sha(b"abc") and entry.path == "2026/a.txt"
    assert drive.stat("2026").type == "dir"
    with pytest.raises(NotFound):
        drive.stat("nope.txt")
    with pytest.raises(NotFound):
        drive.list("nope")
    assert [entry.name for entry in drive.list()] == ["2026"]


def test_download_resumes_after_drop(drive, host, tmp_path):
    data = bytes(range(256)) * 10
    host.write("f.bin", data)
    host.drop_download_after = 1000
    target = drive.get("f.bin", tmp_path)
    assert target == tmp_path / "f.bin" and target.read_bytes() == data
    assert not list(tmp_path.glob("*.arthur-part")), "暫存檔換名後就不在了"
    resumed = host.stream_headers[-1]
    assert resumed["Range"] == "bytes=1000-" and resumed["If-Range"] == host.etag("f.bin"), "從斷點接續，並確認檔案沒換"


def test_download_restarts_when_file_changed(drive, host):
    host.write("f.bin", b"A" * 100)
    host.drop_download_after = 50
    host.after_download_drop = lambda: host.write("f.bin", b"B" * 80)
    assert drive.read("f.bin") == b"B" * 80, "中斷期間檔案換了：從頭拿新的，不能接成兩半"


def test_download_failure_leaves_no_partial_file(drive, host, tmp_path):
    host.write("f.bin", b"x" * 100)
    host.fail_next("GET", "/api/v1/content/", error(500, "internal", "服務內部錯誤"))
    with pytest.raises(HostBusy):
        drive.get("f.bin", tmp_path / "out.bin")
    assert list(tmp_path.glob("out.bin*")) == []


# ---------------------------------------------------------------- 多個行程共用佇列


def test_lease_held_by_another_process(drive, host, tmp_path, clock):
    other = Spool(tmp_path / "spool", clock=clock)
    assert other.acquire("someone-else")
    result = drive.put(b"x", "a.txt", wait=3)
    assert result.state == "queued" and result.reason == "waiting", result.message
    assert host.calls_to("PUT") == 0
    other.release("someone-else")
    other.close()
    assert drive.flush().delivered == 1


def test_lease_of_crashed_process_expires(drive, host, tmp_path, clock):
    other = Spool(tmp_path / "spool", clock=clock)
    assert other.acquire("crashed")
    other.close()
    clock.advance(seconds=121)
    assert drive.put(b"x", "a.txt").state == "stored", "當掉的行程的租約過期後可以接手"


def test_idle_queue_is_checked_without_writing_to_disk(drive, host, clock, monkeypatch):
    drive.put(b"x", "a.txt")  # 第一次送件時已經整理過佇列
    writes = []
    original = drive._spool._write

    def counting_write():  # type: ignore[no-untyped-def]
        writes.append(clock())
        return original()

    monkeypatch.setattr(drive._spool, "_write", counting_write)
    assert drive._deliver().stop == "empty"
    assert writes == [], "佇列空著：只讀一次，不拿租約"
    drive.put(b"y", "b.txt", wait=0)  # 像別的程式排進來、留給背景送件的
    assert drive._deliver().delivered == 1 and host.files["b.txt"] == b"y"
    clock.advance(minutes=10)
    writes.clear()
    assert drive._deliver().stop == "empty"
    assert writes, "每 10 分鐘照樣拿租約整理一次佇列"


def test_lease_is_renewed_at_most_every_30_seconds(drive, host, clock, monkeypatch):
    for name in "abcd":
        drive.put(name.encode(), f"{name}.txt", wait=0)
    renewals = []
    renew = drive._spool.renew

    def counting_renew(owner, **options):  # type: ignore[no-untyped-def]
        renewals.append(clock())
        return renew(owner, **options)

    monkeypatch.setattr(drive._spool, "renew", counting_renew)
    transport = drive._transport
    original = transport.request

    def request(method, path, **kwargs):  # type: ignore[no-untyped-def]
        if method == "PUT":
            clock.advance(seconds=20)  # 每一筆傳 20 秒
        return original(method, path, **kwargs)

    monkeypatch.setattr(transport, "request", request)
    start = clock()
    assert drive._deliver().delivered == 4
    expected = [start + dt.timedelta(seconds=40), start + dt.timedelta(seconds=80)]
    assert renewals == expected, "送 4 筆花 80 秒：延長 2 次，不是每一筆都延長"


def test_delivery_stops_when_another_process_took_over_during_a_pause(drive, host, tmp_path, clock, monkeypatch):
    for name in "abc":
        drive.put(name.encode(), f"{name}.txt", wait=0)
    other = Spool(tmp_path / "spool", clock=clock)
    transport = drive._transport
    original = transport.request

    def request(method, path, **kwargs):  # type: ignore[no-untyped-def]
        response = original(method, path, **kwargs)
        if method == "PUT" and path.endswith("/a.txt"):
            clock.advance(seconds=121)  # 送完第一筆，電腦睡了兩分鐘
            assert other.acquire("someone-else"), "租約過期，別的行程接手"
        return response

    monkeypatch.setattr(transport, "request", request)
    run = drive._deliver()
    assert run.stop == "lease_lost" and run.delivered == 1, run
    assert [op.path for op in drive.queue()] == ["b.txt", "c.txt"], "被接手之後就不再送，剩下的留給接手的行程"
    assert host.calls_to("PUT") == 1
    other.close()


# ---------------------------------------------------------------- 佇列上限與狀態


def test_spool_full_raises_and_keeps_nothing(make_drive, tmp_path):
    small = make_drive(spool_limit=10)
    with pytest.raises(SpoolFull):
        small.put(b"x" * 11, "a.txt")
    assert small.queue() == []
    assert blobs(tmp_path) == []


def test_status_reports_queue_and_staleness(drive, host, clock):
    status = drive.status()
    assert status.online is None and status.pending == 0 and "還沒連過" in status.message
    host.down = "timeout"
    drive.put(b"x", "a.txt")
    clock.advance(hours=49)
    status = drive.status()
    assert status.online is False and status.reason == "timeout" and status.pending == 1 and status.stale
    assert "等了 2 天" in status.message
    host.down = None
    status = drive.status(probe=True)
    assert status.online is True and status.app == "diary" and status.root == "apps/diary"


def test_hello_is_refreshed_after_max_age(drive, host, clock):
    drive.status(probe=True)
    hellos = host.calls_to("GET", "/api/v1/hello")
    drive.put(b"x", "a.txt")
    assert host.calls_to("GET", "/api/v1/hello") == hellos
    clock.advance(hours=1, seconds=1)
    drive.put(b"y", "b.txt")
    assert host.calls_to("GET", "/api/v1/hello") == hellos + 1


def test_clock_skew_shifts_retry_time(drive, host, clock):
    host.skew = dt.timedelta(minutes=5)  # host 的時鐘快 5 分鐘；時段照 host 的時間
    clock.now = dt.datetime(2026, 12, 5, 0, 50, tzinfo=UTC)
    drive.status(probe=True)
    host.down = "timeout"
    result = drive.put(b"x", "a.txt")
    expected = host.windows[1][0] + dt.timedelta(seconds=45) - host.skew
    assert result.retry_at == expected, "換算回自己的時鐘：host 一進時段就會再試"


def test_agent_sleeps_until_next_event(drive, host, clock):
    assert drive._agent_delay(_Run(stop="empty")) == 30, "在線、佇列空：每 30 秒看一下本機佇列"
    host.down = "timeout"
    drive.put(b"x", "a.txt")
    run = drive._deliver()
    assert run.stop == "offline" and drive._agent_delay(run) == 300, "不在線：睡到下一次再試"
    host.down = None
    host.quota_full = True
    clock.advance(seconds=301)
    run = drive._deliver()
    assert run.stop == "backoff" and drive._agent_delay(run) == 30, "前面那一筆要等：睡到它可以重試"
    far = dataclasses.replace(run.head, next_attempt_at=clock() + dt.timedelta(hours=1))
    assert drive._agent_delay(_Run(stop="backoff", head=far)) == 600, "最多睡 10 分鐘"


def test_close_stops_an_agent_running_on_its_own_thread(drive, host):
    thread = threading.Thread(target=drive.run_agent)  # 不給 stop：佇列空著，會睡 30 秒
    thread.start()
    while not drive._agent_wakers:  # 等它開始睡
        thread.join(0.01)
    drive.close()
    thread.join(5)
    assert not thread.is_alive(), "close() 要馬上叫醒在別的執行緒跑的 run_agent，不是等它睡醒"


def test_agent_stop_interrupts_the_upload_in_progress(drive, host, monkeypatch):
    drive.put(b"x" * 10, "big.bin", wait=0)
    stop = threading.Event()
    transport = drive._transport
    original = transport.request

    def request(method, path, **kwargs):  # type: ignore[no-untyped-def]
        if method == "PUT":
            inner = kwargs["on_progress"]

            def on_progress(sent: int) -> None:
                stop.set()  # 上傳途中按了 Ctrl+C
                inner(sent)

            kwargs["on_progress"] = on_progress
        return original(method, path, **kwargs)

    monkeypatch.setattr(transport, "request", request)
    drive.run_agent(stop)
    [op] = drive.queue()
    assert op.state == "pending" and op.attempts == 0, "中止的那一筆留在佇列，下次再送"
    assert "big.bin" not in host.files
    assert drive.flush().delivered == 1 and host.files["big.bin"] == b"x" * 10, "停的只有背景送件"


def test_two_downloads_to_the_same_target_use_separate_temporary_files(drive, host, tmp_path, monkeypatch):
    """同時下載到同一個目的地：各自寫自己的暫存檔，不會把對方寫到一半的截斷。"""
    host.write("f.bin", b"a" * 100)
    opened = []
    real_open = open

    def spy(file, mode="r", *args, **kwargs):
        if str(file).endswith(".arthur-part"):
            opened.append(str(file))
        return real_open(file, mode, *args, **kwargs)

    monkeypatch.setattr("builtins.open", spy)
    drive.get("f.bin", tmp_path)
    drive.get("f.bin", tmp_path)
    assert len(opened) == 2 and opened[0] != opened[1]
    assert (tmp_path / "f.bin").read_bytes() == b"a" * 100

"""本機佇列：落地、取代規則、租約、整理、上限。"""

from __future__ import annotations

import datetime as dt
import hashlib
import os
import sqlite3
import threading
import time

import pytest

from arthur_drive import SpoolFull
from arthur_drive.spool import Spool


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def spool(tmp_path, clock):
    opened = Spool(tmp_path / "spool", clock=clock)
    yield opened
    opened.close()


def pending_ids(spool: Spool) -> list:
    return [op.id for op in spool.ops(("pending",))]


def test_put_is_durable_and_survives_reopen(tmp_path, clock):
    first = Spool(tmp_path / "spool", clock=clock)
    first.add_put("a.txt", b"abc")
    first.close()
    again = Spool(tmp_path / "spool", clock=clock)
    [loaded] = again.ops()
    assert loaded.path == "a.txt" and loaded.size == 3 and loaded.sha256 == sha(b"abc")
    assert again.blob_path(loaded).read_bytes() == b"abc"
    again.close()


def test_first_open_waits_while_another_process_is_writing(tmp_path, clock):
    """新的佇列正被別的行程寫入時，切換 WAL 會直接回「database is locked」，不照等待時間等。
    要自己重試，你的程式和 agent 同時啟動時才不會有一邊打不開佇列。"""
    directory = tmp_path / "spool"
    directory.mkdir()
    other = sqlite3.connect(str(directory / "spool.db"), isolation_level=None, check_same_thread=False)
    other.execute("BEGIN IMMEDIATE")
    threading.Timer(0.5, lambda: other.execute("ROLLBACK")).start()
    started = time.monotonic()
    opened = Spool(directory, clock=clock)
    elapsed = time.monotonic() - started
    assert 0.3 < elapsed < 5, f"要等對方放開寫入鎖再繼續；花了 {elapsed:.2f} 秒"
    opened.close()
    other.close()


def test_spool_from_a_newer_version_is_refused(tmp_path, clock):
    Spool(tmp_path / "spool", clock=clock).close()
    conn = sqlite3.connect(str(tmp_path / "spool" / "spool.db"), isolation_level=None)
    conn.execute("PRAGMA user_version = 99")
    conn.close()
    with pytest.raises(RuntimeError, match="較新版"):
        Spool(tmp_path / "spool", clock=clock)


def test_two_handles_share_the_queue(tmp_path, clock):
    first, second = Spool(tmp_path / "spool", clock=clock), Spool(tmp_path / "spool", clock=clock)
    op = first.add_put("a.txt", b"x")
    assert second.head().id == op.id, "另一個行程看得到"
    second.set_value("link", {"reason": None})
    assert first.get_value("link") == {"reason": None}
    first.close()
    second.close()


def test_sources(spool, tmp_path):
    path = tmp_path / "f.bin"
    path.write_bytes(b"file")
    assert spool.add_put("a", str(path)).size == 4
    assert spool.add_put("b", path).size == 4
    with open(path, "rb") as handle:
        assert spool.add_put("c", handle).size == 4
    assert spool.add_put("d", bytearray(b"xy")).size == 2
    assert spool.add_put("e", b"").size == 0
    with open(path, "r", encoding="utf-8") as text, pytest.raises(TypeError):
        spool.add_put("f", text)
    with pytest.raises(TypeError):
        spool.add_put("g", 123)  # type: ignore[arg-type]
    assert not list(spool.blobs.glob("*.part")), "失敗的複製不留暫存檔"


def test_put_supersedes_only_the_exact_same_path(spool):
    old = spool.add_put("a.txt", b"1")
    other_case = spool.add_put("A.txt", b"2")
    lookalike = spool.add_put("a.txt.bak", b"3")
    new = spool.add_put("a.txt", b"4")
    assert spool.get(old.id).state == "superseded"
    assert pending_ids(spool) == [other_case.id, lookalike.id, new.id], "大小寫不同的寧可兩筆都送"


def test_put_does_not_supersede_a_delete(spool):
    deleted = spool.add_delete("a")
    put = spool.add_put("a", b"x")
    assert pending_ids(spool) == [deleted.id, put.id], "先刪資料夾 a 再放檔案 a：刪除還是要先送"


def test_delete_supersedes_the_path_and_its_children_only(spool):
    spool.add_put("dir/a.txt", b"1")
    spool.add_put("dir/sub/b.txt", b"2")
    lookalike = spool.add_put("dir2/c.txt", b"3")
    spool.add_delete("dir/sub")
    delete = spool.add_delete("dir")
    assert pending_ids(spool) == [lookalike.id, delete.id]


def test_blocked_ops_are_superseded_too(spool):
    op = spool.add_put("a", b"1")
    spool.block(op.id, status=409, code="conflict", message="衝突")
    spool.add_put("a", b"2")
    assert spool.get(op.id).state == "superseded"


def test_overlay(spool):
    assert spool.overlay("dir/a.txt") is None
    put = spool.add_put("dir/a.txt", b"1")
    assert spool.overlay("dir/a.txt").id == put.id
    gone = spool.add_delete("dir")
    assert spool.overlay("dir/a.txt").id == gone.id, "上層資料夾的刪除也算"
    again = spool.add_put("dir/a.txt", b"2")
    assert spool.overlay("dir/a.txt").id == again.id
    assert spool.overlay("dir/other.txt").id == gone.id, "同一個資料夾裡沒有重新放回的，還是被刪"
    assert spool.overlay("di") is None and spool.overlay("dirx/a.txt") is None, "名稱開頭相同的不算"


def test_pending_for_listing(spool):
    inside = spool.add_put("dir/a.txt", b"1")
    spool.add_put("other/b.txt", b"2")
    spool.add_delete("dirx")
    assert [op.id for op in spool.pending_for_listing("dir")] == [inside.id]
    assert len(spool.pending_for_listing("")) == 3
    top = spool.add_delete("top")
    assert [op.id for op in spool.pending_for_listing("top/sub")] == [top.id], "上層被刪也要知道"


def test_state_changes_only_from_pending(spool, clock):
    op = spool.add_put("a", b"1")
    assert spool.defer(op.id, until=clock() + dt.timedelta(seconds=30), status=507, code="quota_exceeded", message="滿了")
    deferred = spool.get(op.id)
    assert deferred.attempts == 1 and deferred.next_attempt_at == clock() + dt.timedelta(seconds=30)
    assert spool.nudge() == 1 and spool.get(op.id).next_attempt_at is None
    assert spool.complete(op.id, {"state": "created"})
    assert not spool.block(op.id, status=409, code="conflict", message="x"), "已送達的不會再變成被拒絕"
    done = spool.get(op.id)
    assert done.state == "done" and done.result == {"state": "created"} and done.error_code is None


def test_retry_and_drop(spool):
    op = spool.add_put("a", b"1")
    spool.block(op.id, status=409, code="conflict", message="衝突")
    assert spool.retry(op.id) == 1
    retried = spool.get(op.id)
    assert retried.state == "pending" and retried.attempts == 0 and retried.error_code is None
    assert spool.drop(op.id) and spool.get(op.id).state == "dropped"
    assert not spool.drop(op.id)


def test_limit_counts_blobs_and_rejects_without_leftovers(tmp_path, clock):
    spool = Spool(tmp_path / "spool", clock=clock, limit=10)
    spool.add_put("a", b"x" * 6)
    with pytest.raises(SpoolFull):
        spool.add_put("b", b"y" * 5)
    assert len(list(spool.blobs.iterdir())) == 1 and spool.used_bytes() == 6
    assert [op.path for op in spool.ops()] == ["a"]
    spool.close()


def test_limit_holds_when_two_writers_counted_before_either_saved(tmp_path, clock, monkeypatch):
    """兩個行程（或執行緒）同時排寫入：各自開始時數的用量都還沒算到對方，存進來時要再數一次（tells_check 2026-12-18）。"""
    first = Spool(tmp_path / "spool", clock=clock, limit=10)
    second = Spool(tmp_path / "spool", clock=clock, limit=10)
    first.add_put("a", b"x" * 6)
    monkeypatch.setattr(second, "used_bytes", lambda: 0)  # 開始時數到的是 first 存進來之前的用量
    with pytest.raises(SpoolFull):
        second.add_put("b", b"y" * 5)
    assert len(list(second.blobs.iterdir())) == 1 and first.used_bytes() == 6, "被擋下的內容沒有留下來"
    first.close()
    second.close()


def test_lease(spool, clock):
    assert spool.acquire("A")
    assert not spool.acquire("B"), "A 拿著時 B 拿不到"
    assert spool.acquire("A"), "自己可以再拿"
    assert spool.renew("A") and not spool.renew("B")
    clock.advance(seconds=121)
    assert spool.acquire("B"), "過期後別人可以接手"
    assert not spool.renew("A"), "被接手之後 A 要停下來"
    spool.release("A")
    assert not spool.acquire("C"), "放掉的不是自己的租約，不會刪"
    spool.release("B")
    assert spool.acquire("C")


def test_has_work_means_something_to_send_or_a_blob_to_delete(spool):
    assert not spool.has_work(), "空的佇列"
    op = spool.add_put("a", b"1")
    assert spool.has_work(), "有要送的"
    spool.block(op.id, status=409, code="conflict", message="衝突")
    assert not spool.has_work(), "被拒絕的等人處理，送件這邊沒事做"
    spool.drop(op.id)
    assert spool.has_work(), "丟掉的那一筆還有內容複本要刪"
    spool.collect(full=False)
    assert not spool.has_work()


def test_collect(spool, clock):
    done = spool.add_put("a", b"1")
    spool.complete(done.id, {})
    spool.add_put("b", b"2")
    spool.add_put("b", b"3")
    keep = spool.ops()[-1]
    orphan, part = spool.blobs / "orphan", spool.blobs / "x.part"
    for path in (orphan, part):
        path.write_bytes(b"x")
        fresh = (clock() - dt.timedelta(minutes=10)).timestamp()
        os.utime(path, (fresh, fresh))
    stats = spool.collect(full=True)
    assert stats["blobs"] == 2, "已送達與被取代的內容複本清掉"
    assert orphan.exists() and part.exists(), "沒有紀錄但還新的檔案可能正在寫，先不動"
    for path in (orphan, part):
        old = (clock() - dt.timedelta(hours=2)).timestamp()
        os.utime(path, (old, old))
    clock.advance(days=1, seconds=1)
    stats = spool.collect(full=True)
    assert stats["orphans"] == 2 and not orphan.exists() and not part.exists()
    assert stats["rows"] == 2, "送達與被取代超過一天的紀錄刪掉"
    assert spool.blob_path(spool.get(keep.id)).exists(), "還沒送的不動"


def test_a_rejected_delete_is_not_replayed_over_newer_writes(spool):
    """被拒絕的「刪除資料夾」之後，又有新的檔案放進那個資料夾而且送到了：舊的刪除不再送，不然會把新檔一起刪掉。"""
    old_delete = spool.add_delete("D")
    spool.block(old_delete.id, status=409, code="conflict", message="衝突")
    newer = spool.add_put("D/x.txt", b"new")
    assert spool.head().id == newer.id, "被拒絕的那一筆不擋後面的寫入"
    assert spool.complete(newer.id, {"state": "created"})
    assert spool.get(old_delete.id).state == "superseded"
    assert spool.retry() == 0
    assert spool.head() is None


def test_retry_keeps_the_order_when_newer_writes_have_not_been_sent(spool):
    """新的寫入還沒送到時，舊的照原本的順序排回去：先刪、再放，結果跟原本的意圖一樣。"""
    old_delete = spool.add_delete("D")
    spool.block(old_delete.id, status=409, code="conflict", message="衝突")
    newer = spool.add_put("D/x.txt", b"new")
    assert spool.retry() == 1
    assert [op.id for op in spool.ops()] == [old_delete.id, newer.id]
    assert spool.head().id == old_delete.id


def test_retry_also_skips_writes_already_overtaken(spool):
    """這個規則之前就送到的新寫入：retry 時再查一次。"""
    old_delete = spool.add_delete("D")
    spool.block(old_delete.id, status=409, code="conflict", message="衝突")
    newer = spool.add_put("D/x.txt", b"new")
    with spool._write() as conn:
        conn.execute("UPDATE ops SET state = 'done' WHERE id = ?", (newer.id,))
    other = spool.add_put("E", b"e")
    spool.block(other.id, status=409, code="conflict", message="衝突")
    assert spool.retry() == 1
    assert spool.get(old_delete.id).state == "superseded" and spool.get(other.id).state == "pending"


@pytest.mark.skipif(os.name == "nt", reason="Windows 靠家目錄本身的權限")
def test_queued_content_is_readable_only_by_its_owner(tmp_path):
    def mode(path):
        return path.stat().st_mode & 0o777

    old_umask = os.umask(0o022)  # 一般的設定：不特別指定的話，別人都讀得到
    try:
        directory = tmp_path / "spool"
        spool = Spool(directory)
        op = spool.add_put("a.txt", b"secret")
        assert mode(directory) == 0o700 and mode(spool.blobs) == 0o700
        assert mode(spool.blob_path(op)) == 0o600
        assert {mode(path) for path in directory.glob("spool.db*")} == {0o600}
        spool.close()

        # 舊版建的佇列：再打開時一起改；呼叫的人給的資料夾本身不動。
        os.chmod(directory, 0o755)
        os.chmod(directory / "blobs", 0o755)
        os.chmod(directory / "spool.db", 0o644)
        spool = Spool(directory)
        assert mode(directory) == 0o755 and mode(spool.blobs) == 0o700 and mode(directory / "spool.db") == 0o600
        assert spool.blob_path(op).read_bytes() == b"secret"
        spool.close()
    finally:
        os.umask(old_umask)

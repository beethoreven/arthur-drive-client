"""本機佇列：寫入先落地在這台裝置上，再照順序送到 host。

參考：
- persist-queue、Fluent Bit 的檔案緩衝、OpenTelemetry Collector 的持久佇列：取出→處理→確認才移除；
  斷線時落地到磁碟並設上限。它們滿了會丟掉資料；這裡滿了直接拒絕新的寫入（SpoolFull），不丟舊的。
- Workbox Background Sync：照順序重送，前面那一筆還沒成功，後面的就等著。

結構（放在設定名稱底下的 spool 資料夾）：
- spool.db：SQLite（WAL）。ops 表一筆寫入一列，照 id 順序送；kv 表放租約、連線狀態、host 的資訊。
- blobs/：每一筆 put 的內容複本。先寫成 .part、fsync、改名，再寫進資料庫，
  所以資料庫裡有的一筆，內容一定是完整的。
macOS、Linux 上，這些檔案與 blobs 資料夾都只有自己讀得到：裡面是還沒送出的檔案內容。

一筆寫入的狀態：pending（等著送）→ done（host 收妥）；blocked（host 拒絕，要人處理：重試或丟掉）；
superseded（同一路徑有更新的寫入，這筆不用送了）；dropped（人工丟掉）。

「同一路徑」用完全相同的字串比對。host 的檔名雖然不分大小寫，但兩邊判斷大小寫的規則不完全一樣，
寧可兩筆都照順序送（結果相同），也不要把不同的檔案誤當成同一個而少送一筆。

多個行程可以共用同一個佇列（例如你的程式和 agent）：要送的行程先拿租約，同時只有一個行程在送；
拿著租約的行程當掉，LEASE_TTL 之後別人可以接手。內容複本只由拿著租約的行程刪除。
"""

from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, BinaryIO, Callable, Dict, Iterator, List, Optional, Sequence, Tuple, Union

from arthur_drive import rules
from arthur_drive.errors import SpoolFull
from arthur_drive.timeutil import from_iso, to_iso, utcnow

CHUNK = 1024 * 1024

LOCK_TIMEOUT = 30.0
"""好幾個行程同時用同一個佇列時，等別的行程放開資料庫最多等幾秒。"""

PENDING, BLOCKED, DONE, SUPERSEDED, DROPPED = "pending", "blocked", "done", "superseded", "dropped"
OPEN_STATES = (PENDING, BLOCKED)

Source = Union[str, "os.PathLike[str]", bytes, bytearray, memoryview, BinaryIO]

SCHEMA_VERSION = 1
SCHEMA = """
CREATE TABLE IF NOT EXISTS ops (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL CHECK (kind IN ('put', 'delete')),
    path TEXT NOT NULL,
    blob TEXT,
    size INTEGER,
    sha256 TEXT,
    created_at TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TEXT,
    error_status INTEGER,
    error_code TEXT,
    error_message TEXT,
    finished_at TEXT,
    result TEXT
);
CREATE INDEX IF NOT EXISTS ops_by_state ON ops(state, id);
CREATE INDEX IF NOT EXISTS ops_by_path ON ops(path);
CREATE TABLE IF NOT EXISTS kv (
    name TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


@dataclass(frozen=True)
class Op:
    """佇列裡的一筆寫入。"""

    id: int
    kind: str
    path: str
    blob: Optional[str]
    size: Optional[int]
    sha256: Optional[str]
    created_at: dt.datetime
    state: str
    attempts: int
    next_attempt_at: Optional[dt.datetime]
    error_status: Optional[int]
    error_code: Optional[str]
    error_message: Optional[str]
    finished_at: Optional[dt.datetime]
    result: Optional[Dict[str, Any]]

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> Op:
        return cls(
            id=row["id"],
            kind=row["kind"],
            path=row["path"],
            blob=row["blob"],
            size=row["size"],
            sha256=row["sha256"],
            created_at=from_iso(row["created_at"]),  # type: ignore[arg-type]
            state=row["state"],
            attempts=row["attempts"],
            next_attempt_at=from_iso(row["next_attempt_at"]),
            error_status=row["error_status"],
            error_code=row["error_code"],
            error_message=row["error_message"],
            finished_at=from_iso(row["finished_at"]),
            result=json.loads(row["result"]) if row["result"] else None,
        )

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        for name in ("created_at", "next_attempt_at", "finished_at"):
            data[name] = to_iso(data[name])
        data.pop("blob")
        return data


def _chunks(source: Source) -> Iterator[bytes]:
    """把 put 的來源（檔案路徑、bytes、或用 rb 開啟的檔案）分段讀出來。"""
    if isinstance(source, (bytes, bytearray, memoryview)):
        view = memoryview(source).cast("B")
        for start in range(0, len(view), CHUNK):
            yield bytes(view[start : start + CHUNK])
        return
    if isinstance(source, (str, os.PathLike)):
        with open(source, "rb") as handle:
            yield from iter(lambda: handle.read(CHUNK), b"")
        return
    if hasattr(source, "read"):
        while True:
            chunk = source.read(CHUNK)
            if not chunk:
                return
            if isinstance(chunk, str):
                raise TypeError("檔案要用二進位模式開啟，例如 open(path, 'rb')")
            yield bytes(chunk)
    raise TypeError(f"不認得的來源：{type(source).__name__}（要給檔案路徑、bytes，或用 rb 開啟的檔案）")


def _set_wal(conn: sqlite3.Connection, timeout: float) -> None:
    """把資料庫切成 WAL。

    新的佇列被好幾個行程同時第一次打開時（例如你的程式和 agent 一起啟動），切換 WAL 的那一步拿不到鎖會
    直接回「database is locked」，不會照連線設定的時間等（實測：6 個行程同時打開，120 次裡失敗 12 次）。
    所以這一步自己重試，最多等 timeout 秒。
    """
    deadline = time.monotonic() + timeout
    while True:
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc) or time.monotonic() >= deadline:
                raise
            time.sleep(0.05)


def _fsync_dir(path: Path) -> None:
    """改名之後把資料夾也寫回磁碟（POSIX 才需要；Windows 打不開資料夾，也不需要）。"""
    if os.name == "nt":
        return
    with contextlib.suppress(OSError):
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _only_me(path: Path, mode: int) -> None:
    """權限改成只有自己能用（舊版建的也一起改）。Windows 靠家目錄本身的權限；改不了（例如不是自己的）就算了。"""
    if os.name != "nt":
        with contextlib.suppress(OSError):
            os.chmod(path, mode)


def _open_private(path: Path, flags: int) -> int:
    """建立只有自己讀得到的檔案（一建立就是，不是建好才改）。"""
    return os.open(str(path), flags | os.O_CREAT | getattr(os, "O_BINARY", 0), 0o600)


class Spool:
    def __init__(
        self,
        directory: Union[str, os.PathLike],
        *,
        clock: Callable[[], dt.datetime] = utcnow,
        limit: int = rules.SPOOL_LIMIT,
    ) -> None:
        self.directory = Path(directory)
        self.blobs = self.directory / "blobs"
        # 這個資料夾可能是呼叫的人給的、裡面還有別的東西：已經在的不改它的權限，只改自己的檔案與 blobs。
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.blobs.mkdir(mode=0o700, exist_ok=True)
        _only_me(self.blobs, 0o700)
        database = self.directory / "spool.db"
        os.close(_open_private(database, os.O_RDWR))  # 空的檔案就是新的資料庫；-wal、-shm 跟著它的權限
        for name in ("spool.db", "spool.db-wal", "spool.db-shm"):
            _only_me(self.directory / name, 0o600)
        self.limit = limit
        self._clock = clock
        self._lock = threading.RLock()
        self._conn: Optional[sqlite3.Connection] = sqlite3.connect(
            str(database), timeout=LOCK_TIMEOUT, isolation_level=None, check_same_thread=False
        )
        self._conn.row_factory = sqlite3.Row
        try:
            _set_wal(self._conn, LOCK_TIMEOUT)
            self._conn.execute("PRAGMA synchronous=FULL")
            self._initialize()
        except BaseException:
            self.close()
            raise

    def _initialize(self) -> None:
        """建表、核對版本。整段在同一個寫入交易裡：好幾個行程同時第一次打開時，一次只有一個在建，其他的等它建完。"""
        with self._write() as conn:
            for statement in SCHEMA.split(";"):
                if statement.strip():
                    conn.execute(statement)
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            if version > SCHEMA_VERSION:
                raise RuntimeError(f"這個佇列是較新版的模組建立的（版本 {version}），請更新 arthur-drive")
            if version < SCHEMA_VERSION:
                conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    # ------------------------------------------------------------ 資料庫

    def _db(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("佇列已經關閉")
        return self._conn

    @contextlib.contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = self._db()
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise

    def _rows(self, sql: str, params: Sequence[Any] = ()) -> List[sqlite3.Row]:
        with self._lock:
            return self._db().execute(sql, params).fetchall()

    def _now(self) -> str:
        return to_iso(self._clock())  # type: ignore[return-value]

    # ------------------------------------------------------------ 排進佇列

    def used_bytes(self) -> int:
        """佇列資料夾裡還在的內容複本總大小（包括已送達、還沒清掉的）。"""
        return int(self._rows("SELECT COALESCE(SUM(size), 0) FROM ops WHERE blob IS NOT NULL")[0][0])

    def _store(self, source: Source) -> Tuple[str, int, str]:
        name = uuid.uuid4().hex
        part = self.blobs / f"{name}.part"
        used = self.used_bytes()
        digest = hashlib.sha256()
        size = 0
        try:
            with os.fdopen(_open_private(part, os.O_WRONLY | os.O_EXCL), "wb") as out:
                for chunk in _chunks(source):
                    size += len(chunk)
                    if used + size > self.limit:
                        raise SpoolFull(
                            f"本機佇列已滿（上限 {rules.format_bytes(self.limit)}，已用 {rules.format_bytes(used)}），"
                            "這次的寫入沒有存進來。等 host 上線把佇列送出去，或用 queue 指令清掉不要的寫入"
                        )
                    digest.update(chunk)
                    out.write(chunk)
                out.flush()
                os.fsync(out.fileno())
            os.replace(part, self.blobs / name)
        except BaseException:
            with contextlib.suppress(OSError):
                part.unlink()
            raise
        _fsync_dir(self.blobs)
        return name, size, digest.hexdigest()

    def add_put(self, path: str, source: Source) -> Op:
        """把內容複製進佇列。同一路徑還沒送出（或被拒絕）的舊內容不用再送。"""
        blob, size, digest = self._store(source)
        try:
            with self._write() as conn:
                # 寫進來之前數的用量，跟別的行程或執行緒同時排的寫入互相看不到：在寫入的交易裡（行程之間也互斥）
                # 再數一次，超過就不收（tells_check 2026-12-18：同時排可以稍微超過上限）。
                used = int(conn.execute("SELECT COALESCE(SUM(size), 0) FROM ops WHERE blob IS NOT NULL").fetchone()[0])
                if used + size > self.limit:
                    raise SpoolFull(
                        f"本機佇列已滿（上限 {rules.format_bytes(self.limit)}，已用 {rules.format_bytes(used)}），"
                        "這次的寫入沒有存進來。等 host 上線把佇列送出去，或用 queue 指令清掉不要的寫入"
                    )
                now = self._now()
                conn.execute(
                    "UPDATE ops SET state = 'superseded', finished_at = ? "
                    "WHERE kind = 'put' AND path = ? AND state IN ('pending', 'blocked')",
                    (now, path),
                )
                cursor = conn.execute(
                    "INSERT INTO ops(kind, path, blob, size, sha256, created_at) VALUES ('put', ?, ?, ?, ?, ?)",
                    (path, blob, size, digest, now),
                )
                op_id = int(cursor.lastrowid)  # type: ignore[arg-type]
        except BaseException:
            with contextlib.suppress(OSError):
                (self.blobs / blob).unlink()
            raise
        return self.get(op_id)  # type: ignore[return-value]

    def add_delete(self, path: str) -> Op:
        """排一筆刪除。這個路徑與底下還沒送出的寫入都不用再送（反正會被刪掉）。"""
        with self._write() as conn:
            now = self._now()
            conn.execute(
                "UPDATE ops SET state = 'superseded', finished_at = ? "
                "WHERE state IN ('pending', 'blocked') AND (path = ? OR substr(path, 1, ?) = ?)",
                (now, path, len(path) + 1, path + "/"),
            )
            cursor = conn.execute("INSERT INTO ops(kind, path, created_at) VALUES ('delete', ?, ?)", (path, now))
            op_id = int(cursor.lastrowid)  # type: ignore[arg-type]
        return self.get(op_id)  # type: ignore[return-value]

    # ------------------------------------------------------------ 查詢

    def get(self, op_id: int) -> Optional[Op]:
        rows = self._rows("SELECT * FROM ops WHERE id = ?", (op_id,))
        return Op.from_row(rows[0]) if rows else None

    def head(self) -> Optional[Op]:
        """下一筆要送的：id 最小的 pending。"""
        rows = self._rows("SELECT * FROM ops WHERE state = 'pending' ORDER BY id LIMIT 1")
        return Op.from_row(rows[0]) if rows else None

    def ops(self, states: Sequence[str] = OPEN_STATES, *, limit: int = 1000) -> List[Op]:
        marks = ",".join("?" for _ in states)
        rows = self._rows(f"SELECT * FROM ops WHERE state IN ({marks}) ORDER BY id LIMIT ?", (*states, limit))
        return [Op.from_row(row) for row in rows]

    def summary(self) -> Dict[str, Any]:
        counts = {state: 0 for state in OPEN_STATES}
        for row in self._rows("SELECT state, COUNT(*) FROM ops WHERE state IN ('pending', 'blocked') GROUP BY state"):
            counts[row[0]] = row[1]
        oldest = self._rows("SELECT MIN(created_at) FROM ops WHERE state = 'pending'")[0][0]
        open_bytes = self._rows(
            "SELECT COALESCE(SUM(size), 0) FROM ops WHERE kind = 'put' AND state IN ('pending', 'blocked')"
        )[0][0]
        return {
            "pending": counts[PENDING],
            "blocked": counts[BLOCKED],
            "oldest_pending_at": from_iso(oldest),
            "open_bytes": int(open_bytes),
        }

    def pending_before(self, op_id: int) -> int:
        return int(self._rows("SELECT COUNT(*) FROM ops WHERE state = 'pending' AND id < ?", (op_id,))[0][0])

    def has_open(self) -> bool:
        return bool(self._rows("SELECT 1 FROM ops WHERE state IN ('pending', 'blocked') LIMIT 1"))

    def has_work(self) -> bool:
        """拿著租約的行程現在有沒有事做：有要送的，或有可以刪掉的內容複本（collect(full=False) 做的事）。"""
        return bool(
            self._rows(
                "SELECT 1 FROM ops WHERE state = 'pending'"
                " OR (blob IS NOT NULL AND state IN ('done', 'superseded', 'dropped')) LIMIT 1"
            )
        )

    def overlay(self, path: str) -> Optional[Op]:
        """還沒送出、會影響這個路徑的最新一筆：這個路徑的 put 或 delete，或上層資料夾的 delete。"""
        rows = self._rows(
            "SELECT * FROM ops WHERE state = 'pending' AND ("
            "  path = :path"
            "  OR (kind = 'delete' AND substr(:path, 1, length(path) + 1) = path || '/')"
            ") ORDER BY id DESC LIMIT 1",
            {"path": path},
        )
        return Op.from_row(rows[0]) if rows else None

    def pending_for_listing(self, directory: str) -> List[Op]:
        """列出資料夾時要疊上去的還沒送出的寫入：資料夾底下的，以及刪掉這個資料夾（或上層）的。"""
        rows = self._rows(
            "SELECT * FROM ops WHERE state = 'pending' AND ("
            "  :dir = '' OR substr(path, 1, length(:dir) + 1) = :dir || '/'"
            "  OR (kind = 'delete' AND (path = :dir OR substr(:dir, 1, length(path) + 1) = path || '/'))"
            ") ORDER BY id",
            {"dir": directory},
        )
        return [Op.from_row(row) for row in rows]

    def blob_path(self, op: Op) -> Path:
        if not op.blob:
            raise FileNotFoundError(f"第 {op.id} 筆沒有內容複本")
        return self.blobs / op.blob

    # ------------------------------------------------------------ 送件的結果

    def complete(self, op_id: int, result: Dict[str, Any]) -> bool:
        with self._write() as conn:
            now = self._now()
            changed = conn.execute(
                "UPDATE ops SET state = 'done', finished_at = ?, result = ?, next_attempt_at = NULL, "
                "error_status = NULL, error_code = NULL, error_message = NULL WHERE id = ? AND state = 'pending'",
                (now, json.dumps(result, ensure_ascii=False), op_id),
            ).rowcount
            if changed == 1:
                # 比它舊、被拒絕的寫入（同一個位置、它底下或它的上層）之後重送會蓋掉這一筆：不再送（見 retry）。
                row = conn.execute("SELECT path FROM ops WHERE id = ?", (op_id,)).fetchone()
                path = row[0]
                conn.execute(
                    "UPDATE ops SET state = 'superseded', finished_at = ? WHERE id < ? AND state = 'blocked' AND ("
                    "path = ? OR substr(path, 1, ?) = ? OR substr(?, 1, length(path) + 1) = path || '/')",
                    (now, op_id, path, len(path) + 1, path + "/", path),
                )
        return changed == 1

    def block(self, op_id: int, *, status: Optional[int], code: Optional[str], message: str) -> bool:
        with self._write() as conn:
            changed = conn.execute(
                "UPDATE ops SET state = 'blocked', attempts = attempts + 1, finished_at = ?, next_attempt_at = NULL, "
                "error_status = ?, error_code = ?, error_message = ? WHERE id = ? AND state = 'pending'",
                (self._now(), status, code, message, op_id),
            ).rowcount
        return changed == 1

    def defer(
        self, op_id: int, *, until: dt.datetime, status: Optional[int], code: Optional[str], message: str
    ) -> bool:
        with self._write() as conn:
            changed = conn.execute(
                "UPDATE ops SET attempts = attempts + 1, next_attempt_at = ?, "
                "error_status = ?, error_code = ?, error_message = ? WHERE id = ? AND state = 'pending'",
                (to_iso(until), status, code, message, op_id),
            ).rowcount
        return changed == 1

    def nudge(self) -> int:
        """取消等待中的重試間隔（flush 用：現在就試）。"""
        with self._write() as conn:
            return conn.execute(
                "UPDATE ops SET next_attempt_at = NULL WHERE state = 'pending' AND next_attempt_at IS NOT NULL"
            ).rowcount

    def retry(self, op_id: Optional[int] = None) -> int:
        """被拒絕的寫入重新排回去（保留原本的順序）；不給 op_id 就是全部。回傳排回去幾筆。

        被拒絕的那一筆不擋後面的寫入：它被拒絕之後，同一個位置（或它底下、它的上層）可能又有新的寫入，
        而且已經送到了。這時舊的那一筆照原本的順序重送，會蓋掉比它新的意圖（例如舊的「刪除資料夾」
        把之後才放進去的檔案一起刪掉），所以改標成 superseded（被後來的寫入取代），不再送。
        新的寫入送到時（complete）就會這樣標；這裡再查一次，涵蓋這個規則之前就送到的。
        還沒送到的新寫入不算：排回去之後舊的先送、新的後送，順序本來就對。
        """
        with self._write() as conn:
            if op_id is None:
                rows = conn.execute("SELECT id, path FROM ops WHERE state = 'blocked'").fetchall()
            else:
                rows = conn.execute("SELECT id, path FROM ops WHERE state = 'blocked' AND id = ?", (op_id,)).fetchall()
            now = self._now()
            reset = 0
            for row in rows:
                path = row[1]
                newer = conn.execute(
                    "SELECT 1 FROM ops WHERE id > ? AND state = 'done' AND ("
                    "path = ? OR substr(path, 1, ?) = ? OR substr(?, 1, length(path) + 1) = path || '/') LIMIT 1",
                    (row[0], path, len(path) + 1, path + "/", path),
                ).fetchone()
                if newer is not None:
                    conn.execute(
                        "UPDATE ops SET state = 'superseded', finished_at = ? WHERE id = ?", (now, row[0])
                    )
                    continue
                reset += conn.execute(
                    "UPDATE ops SET state = 'pending', attempts = 0, next_attempt_at = NULL, finished_at = NULL, "
                    "error_status = NULL, error_code = NULL, error_message = NULL WHERE id = ?",
                    (row[0],),
                ).rowcount
            return reset

    def drop(self, op_id: int) -> bool:
        with self._write() as conn:
            changed = conn.execute(
                "UPDATE ops SET state = 'dropped', finished_at = ? WHERE id = ? AND state IN ('pending', 'blocked')",
                (self._now(), op_id),
            ).rowcount
        return changed == 1

    # ------------------------------------------------------------ 共用的小資料

    def get_value(self, name: str) -> Any:
        rows = self._rows("SELECT value FROM kv WHERE name = ?", (name,))
        return json.loads(rows[0][0]) if rows else None

    def set_value(self, name: str, value: Any) -> None:
        with self._write() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO kv(name, value) VALUES (?, ?)", (name, json.dumps(value, ensure_ascii=False))
            )

    # ------------------------------------------------------------ 租約

    def _lease(self, conn: sqlite3.Connection) -> Optional[Dict[str, Any]]:
        row = conn.execute("SELECT value FROM kv WHERE name = 'lease'").fetchone()
        return json.loads(row[0]) if row else None

    def _grant(self, conn: sqlite3.Connection, owner: str, ttl: dt.timedelta) -> None:
        value = {"owner": owner, "expires": to_iso(self._clock() + ttl)}
        conn.execute("INSERT OR REPLACE INTO kv(name, value) VALUES ('lease', ?)", (json.dumps(value),))

    def acquire(self, owner: str, *, ttl: dt.timedelta = rules.LEASE_TTL) -> bool:
        with self._write() as conn:
            lease = self._lease(conn)
            if lease and lease["owner"] != owner and from_iso(lease["expires"]) > self._clock():  # type: ignore[operator]
                return False
            self._grant(conn, owner, ttl)
            return True

    def renew(self, owner: str, *, ttl: dt.timedelta = rules.LEASE_TTL) -> bool:
        """延長自己的租約；已經被別人接手就回 False（這時要停止送件）。"""
        with self._write() as conn:
            lease = self._lease(conn)
            if not lease or lease["owner"] != owner:
                return False
            self._grant(conn, owner, ttl)
            return True

    def release(self, owner: str) -> None:
        with self._write() as conn:
            lease = self._lease(conn)
            if lease and lease["owner"] == owner:
                conn.execute("DELETE FROM kv WHERE name = 'lease'")

    # ------------------------------------------------------------ 整理（拿著租約時呼叫）

    def _remove_file(self, name: str) -> bool:
        try:
            (self.blobs / name).unlink()
        except FileNotFoundError:
            return True
        except OSError:
            return False  # 例如 Windows 上別的行程還開著：下次再清
        return True

    def discard_blob(self, op_id: int) -> None:
        """已送達或不用送的那一筆，刪掉它的內容複本。"""
        rows = self._rows(
            "SELECT blob FROM ops WHERE id = ? AND blob IS NOT NULL AND state IN ('done', 'superseded', 'dropped')",
            (op_id,),
        )
        if rows and self._remove_file(rows[0][0]):
            with self._write() as conn:
                conn.execute("UPDATE ops SET blob = NULL WHERE id = ?", (op_id,))

    def collect(self, *, full: bool = True) -> Dict[str, int]:
        """刪掉不用再送的內容複本；full 時另外清掉過期的紀錄與沒有紀錄的殘檔。"""
        stats = {"blobs": 0, "rows": 0, "orphans": 0}
        for row in self._rows(
            "SELECT id, blob FROM ops WHERE blob IS NOT NULL AND state IN ('done', 'superseded', 'dropped')"
        ):
            if self._remove_file(row["blob"]):
                with self._write() as conn:
                    conn.execute("UPDATE ops SET blob = NULL WHERE id = ?", (row["id"],))
                stats["blobs"] += 1
        if not full:
            return stats
        now = self._clock()
        with self._write() as conn:
            stats["rows"] = conn.execute(
                "DELETE FROM ops WHERE state IN ('done', 'superseded', 'dropped') AND blob IS NULL AND finished_at < ?",
                (to_iso(now - rules.DONE_RETENTION),),
            ).rowcount
        referenced = {row[0] for row in self._rows("SELECT blob FROM ops WHERE blob IS NOT NULL")}
        cutoff = (now - rules.ORPHAN_AGE).timestamp()
        with os.scandir(self.blobs) as entries:
            for entry in entries:
                if entry.name in referenced or not entry.is_file(follow_symlinks=False):
                    continue
                try:
                    old = entry.stat(follow_symlinks=False).st_mtime < cutoff
                except OSError:
                    continue
                # 還沒寫進資料庫的新檔（正在複製、或剛改名）一定是新的；放超過 ORPHAN_AGE 的才是殘檔。
                if old and self._remove_file(entry.name):
                    stats["orphans"] += 1
        return stats

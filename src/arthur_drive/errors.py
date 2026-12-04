"""模組會丟出的例外。訊息一律是可以直接給人看的中文。"""

from __future__ import annotations

import datetime as dt
from typing import Optional, Tuple

Span = Tuple[dt.datetime, dt.datetime]


class DriveError(Exception):
    """阿舍雲模組所有例外的共同上層。"""


class ConfigError(DriveError):
    """設定不完整或不正確（網址、金鑰、設定檔）。"""


class HostOffline(DriveError):
    """host 現在連不上。寫入不會丟這個（會排進佇列）；讀取（get、list、stat）才會。

    reason：連不上的原因代碼（dns、refused、timeout、stalled、dropped、tls_verify、tls、
    network、not_service、host_error）。next_window：host 下一次預計上線的時段（UTC）。
    金鑰被拒絕丟的是 KeyRejected；佇列屬於別的程式、協定版本不合丟的是 ConfigError。
    """

    def __init__(
        self,
        message: str,
        *,
        reason: str,
        next_window: Optional[Span] = None,
        next_probe_at: Optional[dt.datetime] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.reason = reason
        self.next_window = next_window
        self.next_probe_at = next_probe_at


class DriveRejected(DriveError):
    """host 收到了，但拒絕這個請求（例如路徑不合規則、位置衝突）。重送也不會成功。"""

    def __init__(self, message: str, *, status: int, code: str) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code


class KeyRejected(DriveRejected):
    """金鑰被拒絕：金鑰打錯、被換掉，或這個程式在 host 上被停用了。"""


class NotFound(DriveRejected):
    """要讀的檔案或資料夾不存在（或本機佇列裡有一筆還沒送出的刪除）。"""


class HostBusy(DriveError):
    """host 在線，但暫時做不到（空間已滿、檔案正被使用、內部錯誤）。寫入會留在佇列稍後再送。"""

    def __init__(self, message: str, *, status: int, code: str) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code


class SpoolFull(DriveError):
    """本機佇列已經滿了，這次的寫入沒有存進來（不會默默丟掉）。"""


class IntegrityError(DriveError):
    """收到的內容跟預期的不符（大小或檢查碼）。"""

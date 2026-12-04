"""阿舍雲的用戶端模組。

    from arthur_drive import Drive

    drive = Drive.from_env()
    result = drive.put("report.pdf", "2026/report.pdf")
    print(result.state, result.message)
"""

__version__ = "0.1.0"
PROTOCOL_VERSION = 1

from arthur_drive.drive import DeleteResult, Drive, Entry, FlushResult, PutResult, Status  # noqa: E402
from arthur_drive.errors import (  # noqa: E402
    ConfigError,
    DriveError,
    DriveRejected,
    HostBusy,
    HostOffline,
    IntegrityError,
    KeyRejected,
    NotFound,
    SpoolFull,
)
from arthur_drive.spool import Op  # noqa: E402

__all__ = [
    "PROTOCOL_VERSION",
    "ConfigError",
    "DeleteResult",
    "Drive",
    "DriveError",
    "DriveRejected",
    "Entry",
    "FlushResult",
    "HostBusy",
    "HostOffline",
    "IntegrityError",
    "KeyRejected",
    "NotFound",
    "Op",
    "PutResult",
    "SpoolFull",
    "Status",
    "__version__",
]

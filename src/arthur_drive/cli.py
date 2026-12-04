"""命令列：python -m arthur_drive …（安裝後也可以直接打 arthur-drive …）。

    setup --url https://主機名稱.tailnet.ts.net  第一次設定。金鑰另外輸入（或 --key-file），不放在指令裡
    status [--probe]                       在不在線、幾筆在等、下一個時段
    put 本機檔案 遠端位置                   存檔（遠端位置以 / 結尾時沿用本機檔名）
    get 遠端位置 [本機位置]                 下載
    ls [遠端資料夾]                         列出
    stat 遠端位置                           看一個檔案或資料夾
    rm 遠端位置                             刪除（進 host 的垃圾桶）
    flush                                   現在就把佇列送出去
    agent                                   一直開著，在背景送佇列（Ctrl+C 結束）
    queue [list | retry ID | retry --all | drop ID --yes]   看與處理佇列

全域選項：--profile 設定名稱（預設 default，或環境變數 ARTHUR_DRIVE_PROFILE）；
--home 放設定與佇列的資料夾（預設 ~/.arthur-drive，或環境變數 ARTHUR_DRIVE_HOME）。
沒給 --profile 而且設了 ARTHUR_DRIVE_URL 與 ARTHUR_DRIVE_KEY 時，用環境變數的網址與金鑰。
"""

from __future__ import annotations

import argparse
import datetime as dt
import getpass
import logging
import os
import signal
import sys
import threading
from pathlib import Path
from typing import Callable, Optional, Sequence, Tuple

from arthur_drive import __version__, config, rules
from arthur_drive.drive import Drive, Entry
from arthur_drive.errors import ConfigError, DriveError, DriveRejected, HostOffline
from arthur_drive.timeutil import format_duration, format_local, utcnow


def _configure_stdio() -> None:
    """輸出被導到管線或檔案時一律用 UTF-8（Windows 預設的舊編碼印不出部分中文字）。"""
    for stream in (sys.stdout, sys.stderr):
        if stream is None or stream.isatty() or not hasattr(stream, "reconfigure"):
            continue
        if (getattr(stream, "encoding", "") or "").lower().replace("-", "") != "utf8":
            stream.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)


def _open_drive(args: argparse.Namespace) -> Drive:
    if args.profile:
        return Drive.from_profile(args.profile, home=args.home)
    return Drive.from_env(home=args.home)


def _window_text(window: Optional[Tuple[dt.datetime, dt.datetime]]) -> str:
    if window is None:
        return "未知"
    start, end = window
    return f"{format_local(start)}–{format_local(end)}"


# ---------------------------------------------------------------- 指令


def cmd_setup(args: argparse.Namespace) -> int:
    profile = args.profile or os.environ.get(config.ENV_PROFILE) or config.DEFAULT_PROFILE
    url = config.check_url(args.url)
    if args.key_file:
        key = Path(args.key_file).read_text(encoding="utf-8").strip()
    elif os.environ.get(config.ENV_KEY):
        key = os.environ[config.ENV_KEY]
    elif sys.stdin.isatty():
        key = getpass.getpass("貼上這個程式的金鑰（畫面上不會顯示）：")
    else:
        key = sys.stdin.readline()
    key = config.check_key(key)
    existed = config.load_profile(profile, args.home) is not None
    path = config.save_profile(profile, url, key, args.home)
    print(f"{'已更新' if existed else '已建立'}設定「{profile}」：{path}")
    with Drive(url, key, profile=profile, home=args.home) as drive:
        status = drive.status(probe=True)
    if status.online:
        print(f"連線成功：程式「{status.app}」，根資料夾 {status.root}")
    else:
        print(f"設定已存好，但現在連不上：{status.message}")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    with _open_drive(args) as drive:
        status = drive.status(probe=args.probe)
        print(f"阿舍雲（設定 {drive.profile}）：{drive.url}")
    print(f"  狀態：{status.message}")
    if status.app:
        print(f"  程式：{status.app}（根資料夾 {status.root}）")
    print(f"  時段：{_window_text(status.next_window)}")
    if status.retry_at is not None:
        print(f"  下次再試：{format_local(status.retry_at)}")
    if status.last_contact_at is not None:
        print(f"  最後連上：{format_local(status.last_contact_at)}")
    if status.oldest_pending_at is not None:
        print(f"  最久的一筆：等了 {format_duration(utcnow() - status.oldest_pending_at)}")
    if status.usage:
        used, quota = status.usage.get("used"), status.usage.get("quota")
        if isinstance(used, int) and isinstance(quota, int):
            flag = "（已超過上限）" if status.usage.get("over_quota") else ""
            print(f"  空間：{rules.format_bytes(used)} / {rules.format_bytes(quota)}{flag}")
    return 0


def cmd_put(args: argparse.Namespace) -> int:
    local = Path(args.local)
    remote = args.remote + local.name if args.remote.endswith("/") else args.remote
    with _open_drive(args) as drive:
        result = drive.put(local, remote, wait=args.wait)
    print(result.message)
    return 0


def cmd_get(args: argparse.Namespace) -> int:
    dest = Path(args.local) if args.local else Path.cwd()
    with _open_drive(args) as drive:
        target = drive.get(args.remote, dest)
    print(f"已下載：{target}（{rules.format_bytes(target.stat().st_size)}）")
    return 0


def _entry_line(entry: Entry) -> str:
    kind = "資料夾" if entry.type == "dir" else "檔案  "
    size = "-" if entry.size is None else rules.format_bytes(entry.size)
    when = "（排隊中）" if entry.pending else (entry.mtime.astimezone().strftime("%Y-%m-%d %H:%M") if entry.mtime else "")
    name = entry.name + ("/" if entry.type == "dir" else "")
    return f"{kind}  {size:>10}  {when:<16}  {name}"


def cmd_ls(args: argparse.Namespace) -> int:
    with _open_drive(args) as drive:
        entries = drive.list(args.remote or "")
    for entry in entries:
        print(_entry_line(entry))
    if not entries:
        print("（空的）")
    return 0


def cmd_stat(args: argparse.Namespace) -> int:
    with _open_drive(args) as drive:
        entry = drive.stat(args.remote, checksum=args.checksum)
    print(f"位置：{entry.path or '/'}")
    print(f"類型：{'資料夾' if entry.type == 'dir' else '檔案'}{'（還在本機佇列）' if entry.pending else ''}")
    if entry.size is not None:
        print(f"大小：{rules.format_bytes(entry.size)}（{entry.size} bytes）")
    if entry.mtime is not None:
        print(f"修改：{entry.mtime.astimezone().strftime('%Y-%m-%d %H:%M:%S')}")
    if entry.sha256:
        print(f"SHA-256：{entry.sha256}")
    return 0


def cmd_rm(args: argparse.Namespace) -> int:
    with _open_drive(args) as drive:
        result = drive.delete(args.remote, wait=args.wait)
    print(result.message)
    return 0


def cmd_flush(args: argparse.Namespace) -> int:
    with _open_drive(args) as drive:
        result = drive.flush(wait=args.wait)
    print(result.message)
    return 0


def cmd_agent(args: argparse.Namespace) -> int:
    stop = threading.Event()

    def request_stop(*_args: object) -> None:
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, request_stop)  # type: ignore[attr-defined]
    with _open_drive(args) as drive:
        print(f"在背景送佇列（設定 {drive.profile}），按 Ctrl+C 結束")
        drive.run_agent(stop)
    return 0


def cmd_queue(args: argparse.Namespace) -> int:
    with _open_drive(args) as drive:
        if args.action in (None, "list"):
            ops = drive.queue()
            if not ops:
                print("佇列是空的")
            for op in ops:
                state = "等著送" if op.state == "pending" else "被拒絕"
                size = f"  {rules.format_bytes(op.size)}" if op.size is not None else ""
                print(f"#{op.id}  {state}  {op.kind:<6}  {op.path}{size}  （{format_local(op.created_at)} 排入）")
                if op.error_message:
                    print(f"      host：{op.error_message}")
            return 0
        if args.action == "retry":
            if args.all:
                print(f"已重新排回 {drive.retry()} 筆")
                return 0
            if args.id is None:
                raise ConfigError("要給第幾筆（queue retry 12），或 --all")
            changed = drive.retry(args.id)
            print(f"第 {args.id} 筆已重新排回" if changed else f"第 {args.id} 筆不是被拒絕的寫入")
            return 0 if changed else 1
        if args.action == "drop":
            if args.id is None:
                raise ConfigError("要給第幾筆（queue drop 12 --yes）")
            if not args.yes:
                raise ConfigError("丟掉之後這筆寫入就不會送出，內容也會清掉；確定的話加上 --yes")
            dropped = drive.drop(args.id)
            print(f"第 {args.id} 筆已丟掉" if dropped else f"第 {args.id} 筆不在佇列裡")
            return 0 if dropped else 1
    raise ConfigError(f"不認得的動作：{args.action}")


# ---------------------------------------------------------------- 解析


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="arthur-drive", description="阿舍雲的用戶端")
    parser.add_argument("--version", action="version", version=f"arthur-drive {__version__}")
    parser.add_argument("--profile", help="設定名稱（預設 default）")
    parser.add_argument("--home", help="放設定與佇列的資料夾（預設 ~/.arthur-drive）")
    parser.add_argument("-v", "--verbose", action="store_true", help="顯示每一步的紀錄")
    commands = parser.add_subparsers(dest="command", required=True, metavar="指令")

    def add(name: str, handler: Callable[[argparse.Namespace], int], text: str) -> argparse.ArgumentParser:
        sub = commands.add_parser(name, help=text, description=text)
        sub.set_defaults(handler=handler)
        return sub

    setup = add("setup", cmd_setup, "第一次設定：網址與金鑰")
    setup.add_argument("--url", required=True, help="阿舍雲的網址：公開入口 https://主機名稱.tailnet.ts.net（不必裝 Tailscale），或私人入口 https://主機名稱.tailnet.ts.net:8443")
    setup.add_argument("--key-file", help="從檔案讀金鑰（不給就從畫面輸入）")

    status = add("status", cmd_status, "在不在線、幾筆在等")
    status.add_argument("--probe", action="store_true", help="現在實際連一次")

    put = add("put", cmd_put, "存檔")
    put.add_argument("local", help="本機檔案")
    put.add_argument("remote", help="遠端位置（以 / 結尾時沿用本機檔名）")
    put.add_argument("--wait", type=float, default=rules.DEFAULT_WAIT, help="最多等幾秒輪到這一筆（預設 %(default)s）")

    get = add("get", cmd_get, "下載")
    get.add_argument("remote", help="遠端位置")
    get.add_argument("local", nargs="?", help="本機位置（檔案或資料夾，預設目前的資料夾）")

    ls = add("ls", cmd_ls, "列出資料夾")
    ls.add_argument("remote", nargs="?", default="", help="遠端資料夾（預設程式的根資料夾）")

    stat = add("stat", cmd_stat, "看一個檔案或資料夾")
    stat.add_argument("remote", help="遠端位置")
    stat.add_argument("--checksum", action="store_true", help="另外顯示 SHA-256")

    rm = add("rm", cmd_rm, "刪除（進 host 的垃圾桶）")
    rm.add_argument("remote", help="遠端位置")
    rm.add_argument("--wait", type=float, default=rules.DEFAULT_WAIT, help="最多等幾秒輪到這一筆（預設 %(default)s）")

    flush = add("flush", cmd_flush, "現在就把佇列送出去")
    flush.add_argument("--wait", type=float, default=None, help="最多等幾秒（預設等到送完或確定送不出去）")

    add("agent", cmd_agent, "一直開著，在背景送佇列")

    queue = add("queue", cmd_queue, "看與處理佇列")
    queue.add_argument("action", nargs="?", choices=["list", "retry", "drop"], help="預設 list")
    queue.add_argument("id", nargs="?", type=int, help="第幾筆")
    queue.add_argument("--all", action="store_true", help="retry 全部被拒絕的寫入")
    queue.add_argument("--yes", action="store_true", help="drop 時確認")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    _configure_stdio()
    args = build_parser().parse_args(argv)
    level = logging.INFO if args.verbose or args.command == "agent" else logging.WARNING
    logging.basicConfig(level=level, format="%(asctime)s %(message)s", datefmt="%H:%M:%S", stream=sys.stderr)
    try:
        return int(args.handler(args))
    except HostOffline as exc:
        print(f"連不上阿舍雲：{exc.message}", file=sys.stderr)
        return 1
    except DriveRejected as exc:
        print(f"錯誤：{exc.message}", file=sys.stderr)
        return 1
    except (DriveError, ValueError, OSError) as exc:
        print(f"錯誤：{exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

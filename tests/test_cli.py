"""命令列：接上假的 host，走一次常用的指令。"""

from __future__ import annotations

import pytest

from arthur_drive import Drive, cli, config

from conftest import KEY, URL, FakeTransport


@pytest.fixture
def home(tmp_path):
    return tmp_path / "home"


@pytest.fixture
def run(monkeypatch, home, host, clock):  # type: ignore[no-untyped-def]
    class TestDrive(Drive):
        def __init__(self, url: str, key: str, **options) -> None:  # type: ignore[no-untyped-def]
            options.setdefault("transport", FakeTransport(host, key))
            super().__init__(url, key, clock=clock, sleep=clock.sleep, rng=lambda: 0.5, **options)

    monkeypatch.setattr(cli, "Drive", TestDrive)
    for name in (config.ENV_URL, config.ENV_KEY, config.ENV_PROFILE, config.ENV_HOME):
        monkeypatch.delenv(name, raising=False)

    def invoke(*args: str) -> int:
        return cli.main(["--home", str(home), *args])

    return invoke


@pytest.fixture
def profile(home):
    config.save_profile("diary", URL, KEY, home)
    return "diary"


def test_setup_saves_profile_and_checks_connection(run, home, tmp_path, capsys):
    key_file = tmp_path / "key.txt"
    key_file.write_text(KEY + "\n", encoding="utf-8")
    assert run("--profile", "diary", "setup", "--url", URL, "--key-file", str(key_file)) == 0
    out = capsys.readouterr().out
    assert "已建立設定「diary」" in out and "連線成功：程式「diary」" in out
    assert KEY not in out, "金鑰不會印在畫面上"
    assert config.load_profile("diary", home).key == KEY


def test_put_ls_get_stat_rm(run, profile, host, tmp_path, capsys):
    local = tmp_path / "report.txt"
    local.write_bytes(b"hello")
    assert run("--profile", profile, "put", str(local), "docs/") == 0
    assert host.files["docs/report.txt"] == b"hello"
    assert "已存到阿舍雲：docs/report.txt" in capsys.readouterr().out
    assert run("--profile", profile, "ls", "docs") == 0
    assert "report.txt" in capsys.readouterr().out
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    assert run("--profile", profile, "get", "docs/report.txt", str(out_dir)) == 0
    assert (out_dir / "report.txt").read_bytes() == b"hello"
    capsys.readouterr()
    assert run("--profile", profile, "stat", "docs/report.txt", "--checksum") == 0
    assert "SHA-256" in capsys.readouterr().out
    assert run("--profile", profile, "rm", "docs/report.txt") == 0
    assert "已刪除" in capsys.readouterr().out and "docs/report.txt" not in host.files


def test_offline_put_is_queued_then_flushed(run, profile, host, tmp_path, capsys):
    local = tmp_path / "a.txt"
    local.write_bytes(b"a")
    host.down = "timeout"
    assert run("--profile", profile, "put", str(local), "a.txt") == 0, "排進佇列也算成功：內容已經安全存在本機"
    assert "已存進本機佇列" in capsys.readouterr().out
    assert run("--profile", profile, "status") == 0
    assert "1 筆等著送" in capsys.readouterr().out
    assert run("--profile", profile, "queue") == 0
    assert "#1  等著送  put" in capsys.readouterr().out
    host.down = None
    assert run("--profile", profile, "flush") == 0
    assert "佇列已經送完（這次送出 1 筆）" in capsys.readouterr().out
    assert host.files["a.txt"] == b"a"


def test_queue_drop_needs_confirmation(run, profile, host, tmp_path, capsys):
    host.down = "timeout"
    local = tmp_path / "a.txt"
    local.write_bytes(b"a")
    run("--profile", profile, "put", str(local), "a.txt")
    capsys.readouterr()
    assert run("--profile", profile, "queue", "drop", "1") == 1
    assert "--yes" in capsys.readouterr().err
    assert run("--profile", profile, "queue", "drop", "1", "--yes") == 0
    assert "已丟掉" in capsys.readouterr().out


def test_errors_exit_nonzero(run, profile, host, capsys):
    assert run("--profile", profile, "get", "missing.txt") == 1
    assert "錯誤" in capsys.readouterr().err
    host.down = "timeout"
    assert run("--profile", profile, "ls") == 1
    assert "連不上阿舍雲" in capsys.readouterr().err


def test_missing_profile_says_how_to_set_up(run, capsys):
    assert run("--profile", "nope", "status") == 1
    assert "setup" in capsys.readouterr().err

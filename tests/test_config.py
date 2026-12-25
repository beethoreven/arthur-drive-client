"""連線設定：設定檔、環境變數、格式檢查。"""

from __future__ import annotations

import os

import pytest

from arthur_drive import ConfigError, Drive, config

from conftest import KEY, URL


@pytest.fixture
def clean_env(monkeypatch, tmp_path):
    for name in (config.ENV_URL, config.ENV_KEY, config.ENV_PROFILE, config.ENV_HOME):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(config.ENV_HOME, str(tmp_path / "home"))
    return tmp_path / "home"


def test_profile_roundtrip(clean_env):
    path = config.save_profile("diary", URL + "/", KEY)
    assert path == clean_env / "diary" / "profile.json"
    loaded = config.load_profile("diary")
    assert loaded.url == URL and loaded.key == KEY, "網址結尾的斜線拿掉"
    assert KEY not in repr(loaded), "印出設定時不會露出金鑰"
    if os.name != "nt":
        assert path.stat().st_mode & 0o077 == 0, "只有自己讀得到"
    assert config.load_profile("missing") is None


@pytest.mark.parametrize(
    "url",
    ["host:8443", "ftp://host", "https://", "https://u:p@host", "https://host/?a=1", "https://host:99999",
     "http://host.tailnet.ts.net", "http://192.168.43.20:47421", "http://localhost.example.com"],
)
def test_bad_urls(url):
    with pytest.raises(ConfigError):
        config.check_url(url)


@pytest.mark.parametrize("url", ["http://localhost:47421", "http://127.0.0.1:47421", "http://[::1]:47421"])
def test_unencrypted_urls_are_only_for_this_computer(url):
    assert config.check_url(url + "/") == url


@pytest.mark.parametrize("key", ["", "short", "has space in it 12345", "ad_" + "x" * 300])
def test_bad_keys(key):
    with pytest.raises(ConfigError):
        config.check_key(key)


@pytest.mark.parametrize("name", ["", "../x", "a/b", "-lead", "x" * 41, "中文"])
def test_bad_profile_names(name):
    with pytest.raises(ConfigError):
        config.check_profile(name)


def test_from_env_prefers_environment(clean_env, monkeypatch):
    monkeypatch.setenv(config.ENV_URL, URL)
    monkeypatch.setenv(config.ENV_KEY, KEY)
    monkeypatch.setenv(config.ENV_PROFILE, "diary")
    with Drive.from_env() as drive:
        assert drive.url == URL and drive.profile == "diary"
    assert (clean_env / "diary" / "spool" / "spool.db").exists(), "佇列放在設定名稱底下"


def test_from_env_falls_back_to_profile(clean_env):
    config.save_profile("default", URL, KEY)
    with Drive.from_env() as drive:
        assert drive.url == URL and drive.profile == "default"


def test_half_configured_environment_is_an_error(clean_env, monkeypatch):
    monkeypatch.setenv(config.ENV_URL, URL)
    with pytest.raises(ConfigError):
        Drive.from_env()


def test_missing_profile_says_how_to_set_up(clean_env):
    with pytest.raises(ConfigError) as info:
        Drive.from_profile("diary")
    assert "setup" in str(info.value)

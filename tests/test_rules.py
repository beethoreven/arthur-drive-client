"""純規則：回應分類、路徑、再試的時間、重試間隔。"""

from __future__ import annotations

import datetime as dt

import pytest

from arthur_drive import rules
from arthur_drive.rules import AUTH, OFFLINE, OK, REJECT, RETRY
from arthur_drive.timeutil import UTC

HALF = lambda: 0.5  # noqa: E731 - 抖動歸零


@pytest.mark.parametrize(
    "status, code, method, expected",
    [
        (200, None, "GET", OK),
        (201, None, "PUT", OK),
        (404, "not_found", "DELETE", OK),
        (404, "not_found", "GET", REJECT),
        (404, "no_route", "DELETE", OFFLINE),
        (502, None, "PUT", OFFLINE),
        (404, None, "GET", OFFLINE),
        (401, "unauthorized", "GET", AUTH),
        (503, "busy", "PUT", RETRY),
        (507, "quota_exceeded", "PUT", RETRY),
        (507, "disk_full", "POST", RETRY),
        (500, "internal", "GET", RETRY),
        (429, "slow_down", "GET", RETRY),
        (408, "timeout", "PUT", RETRY),
        (409, "conflict", "PUT", REJECT),
        (400, "bad_path", "PUT", REJECT),
        (422, "checksum_mismatch", "PUT", REJECT),
        (403, "forbidden", "GET", REJECT),
        (503, "public_disabled", "PUT", OFFLINE),
        (403, "public_not_allowed", "PUT", AUTH),
        (403, "public_not_allowed", "GET", AUTH),
    ],
)
def test_classify(status, code, method, expected):
    assert rules.classify(status, code, method=method) == expected


def test_normalize_path():
    assert rules.normalize_path("/a/b.txt/") == "a/b.txt"
    assert rules.normalize_path("café.txt") == "café.txt"
    assert rules.normalize_path("", allow_root=True) == ""
    assert rules.normalize_path("報告/2026 年.pdf") == "報告/2026 年.pdf"


@pytest.mark.parametrize(
    "bad",
    ["", "a\\b", "a//b", "../a", "a/..", ".", "CON", "con.txt", "COM1.log", "lpt²", "aux .txt",
     "a:b", "a*b", "a?b", "a<b", "a|b", 'a"b', "end.", "end ", "tab\tname", "x" * 256],
)
def test_normalize_path_rejects(bad):
    with pytest.raises(ValueError):
        rules.normalize_path(bad)


def test_next_probe():
    day = dt.datetime(2026, 12, 4, tzinfo=UTC)
    windows = [(day + dt.timedelta(days=n, hours=1), day + dt.timedelta(days=n, hours=16)) for n in range(2)]
    unknown = day + dt.timedelta(hours=3)
    assert rules.next_probe(unknown, None, HALF) == unknown + dt.timedelta(seconds=300), "還不知道時段"
    inside = day + dt.timedelta(hours=3)
    assert rules.next_probe(inside, windows, HALF) == inside + dt.timedelta(seconds=120), "時段內"
    outside = day + dt.timedelta(hours=20)
    assert rules.next_probe(outside, windows, HALF) == outside + dt.timedelta(seconds=600), "時段外"
    before = day + dt.timedelta(days=1, minutes=55)
    assert rules.next_probe(before, windows, HALF) == windows[1][0] + dt.timedelta(seconds=45), "時段快開始了"
    after_all = day + dt.timedelta(days=3)
    assert rules.next_probe(after_all, windows, HALF) == after_all + dt.timedelta(seconds=300), "時段資料過期＝不知道"


def test_jitter_bounds():
    base = dt.timedelta(seconds=100)
    assert rules.jittered(base, lambda: 0.0) == dt.timedelta(seconds=80)
    assert rules.jittered(base, lambda: 1.0) == dt.timedelta(seconds=120)


def test_backoff():
    assert rules.backoff(1, rng=HALF) == dt.timedelta(seconds=30)
    assert rules.backoff(2, rng=HALF) == dt.timedelta(seconds=60)
    assert rules.backoff(20, rng=HALF) == dt.timedelta(hours=1), "最多 1 小時"
    assert rules.backoff(1, 90, HALF) == dt.timedelta(seconds=90), "host 建議等更久就照它"
    assert rules.backoff(1, 99999, HALF) == dt.timedelta(hours=1)


def test_path_helpers():
    assert rules.ancestors("a/b/c") == ["a", "a/b"]
    assert rules.parent_of("a/b/c") == "a/b" and rules.parent_of("a") == ""
    assert rules.format_bytes(512) == "512 bytes" and rules.format_bytes(5 * 1024**3) == "5.0 GB"

"""data_source.sync()/_download() — the cron-driven artifact fetch.

Covers the 404-tolerance fix (2026-07-30 production incident): `dashboard_filings` was added
to `ARTIFACT_NAMES` in this package a run before the pipeline actually published it to the
GitHub Release, and an unconditional `raise_for_status()` on that one missing artifact crashed
the whole `sync_fundamentals_data --force` cron job via a bare exception, which killed the
consumer's deploy script (`set -e`) after code was already installed but before the site's
media/health-check steps ran. `_download` now treats a 404 as "not published yet" (skip, don't
raise) — any other HTTP/network error still raises.

Offline throughout, same isolation style as the (now-removed) test_data_source.py: no real
Django settings are touched (this package's suite runs with no Django configuration at all).
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from fundamentals_screener import data_source


class _Resp:
    def __init__(self, status_code=200, content=b""):
        self.status_code = status_code
        self.content = content

    def raise_for_status(self):
        if self.status_code >= 400:
            raise data_source.requests.exceptions.HTTPError(f"{self.status_code} error")


@pytest.fixture
def isolated(monkeypatch, tmp_path):
    monkeypatch.setattr(data_source, "data_dir", lambda: tmp_path)
    monkeypatch.setattr(data_source, "settings", SimpleNamespace())
    return tmp_path


def test_download_returns_false_and_leaves_dest_untouched_on_404(isolated, monkeypatch):
    monkeypatch.setattr(data_source.requests, "get", lambda url, **kw: _Resp(status_code=404))
    dest = isolated / "dashboard_filings.parquet"
    assert data_source._download("dashboard_filings.parquet", dest) is False
    assert not dest.exists()


def test_download_writes_bytes_and_returns_true_on_success(isolated, monkeypatch):
    monkeypatch.setattr(data_source.requests, "get", lambda url, **kw: _Resp(status_code=200, content=b"data"))
    dest = isolated / "dashboard_data.parquet"
    assert data_source._download("dashboard_data.parquet", dest) is True
    assert dest.read_bytes() == b"data"


def test_download_raises_on_non_404_error(isolated, monkeypatch):
    monkeypatch.setattr(data_source.requests, "get", lambda url, **kw: _Resp(status_code=500))
    with pytest.raises(data_source.requests.exceptions.HTTPError):
        data_source._download("dashboard_data.parquet", isolated / "dashboard_data.parquet")


def test_sync_skips_a_missing_artifact_but_still_downloads_the_rest(isolated, monkeypatch):
    def _get(url, **kw):
        if "dashboard_filings" in url:
            return _Resp(status_code=404)
        return _Resp(status_code=200, content=b"ok")

    monkeypatch.setattr(data_source.requests, "get", _get)
    updated = data_source.sync(force=True)
    assert "dashboard_filings.parquet" not in updated
    assert "dashboard_data.parquet" in updated
    assert not (isolated / "dashboard_filings.parquet").exists()
    assert (isolated / "dashboard_data.parquet").exists()


# ── refresh when the release is newer (plain/cron form, no --force) ──────────────────────────
# Before 0.20.1 the plain form only fetched MISSING files, so a cron without --force never
# refreshed anything and the site served months-old data (2026-12).

_ARTIFACTS = [f"{name}.parquet" for name in data_source.ARTIFACT_NAMES]


def _meta(ts):
    return json.dumps({"build_timestamp": ts, "tickers": []}).encode("utf-8")


def _seed(directory, ts="2026-12-01T00:00:00+00:00", content=b"old"):
    for f in _ARTIFACTS:
        (directory / f).write_bytes(content)
    (directory / data_source.META_FILE).write_bytes(_meta(ts))


def _release(meta_bytes, fail_on=None):
    calls = []

    def _get(url, **kw):
        name = url.rsplit("/", 1)[-1]
        calls.append(name)
        if name == data_source.META_FILE:
            return _Resp(404) if meta_bytes is None else _Resp(200, meta_bytes)
        if fail_on and fail_on in name:
            return _Resp(500)
        return _Resp(200, b"new")

    return _get, calls


def test_newer_release_redownloads_everything_and_meta(isolated, monkeypatch):
    _seed(isolated)
    get, _ = _release(_meta("2026-12-08T08:13:35+00:00"))
    monkeypatch.setattr(data_source.requests, "get", get)

    updated = data_source.sync()

    assert set(updated) == set(_ARTIFACTS) | {data_source.META_FILE}
    assert all((isolated / f).read_bytes() == b"new" for f in _ARTIFACTS)
    assert json.loads((isolated / data_source.META_FILE).read_text())["build_timestamp"] == "2026-12-08T08:13:35+00:00"
    assert not list(isolated.glob("*.tmp"))


def test_same_build_timestamp_downloads_only_the_meta(isolated, monkeypatch):
    _seed(isolated)
    get, calls = _release(_meta("2026-12-01T00:00:00+00:00"))
    monkeypatch.setattr(data_source.requests, "get", get)

    assert data_source.sync() == []
    assert calls == [data_source.META_FILE]
    assert all((isolated / f).read_bytes() == b"old" for f in _ARTIFACTS)


def test_same_build_timestamp_still_fetches_a_missing_artifact(isolated, monkeypatch):
    _seed(isolated)
    (isolated / _ARTIFACTS[0]).unlink()
    get, _ = _release(_meta("2026-12-01T00:00:00+00:00"))
    monkeypatch.setattr(data_source.requests, "get", get)

    assert data_source.sync() == [_ARTIFACTS[0]]


def test_release_meta_unavailable_leaves_cache_untouched(isolated, monkeypatch):
    # e.g. the `latest` release regressed to a draft: every asset URL 404s.
    _seed(isolated)
    get, _ = _release(None)
    monkeypatch.setattr(data_source.requests, "get", get)

    assert data_source.sync() == []
    assert all((isolated / f).read_bytes() == b"old" for f in _ARTIFACTS)
    assert json.loads((isolated / data_source.META_FILE).read_text())["build_timestamp"] == "2026-12-01T00:00:00+00:00"


def test_failed_artifact_keeps_old_meta_so_next_run_retries(isolated, monkeypatch):
    _seed(isolated)
    get, _ = _release(_meta("2026-12-08T08:13:35+00:00"), fail_on=data_source.ARTIFACT_NAMES[-1])
    monkeypatch.setattr(data_source.requests, "get", get)

    with pytest.raises(data_source.requests.exceptions.HTTPError):
        data_source.sync()
    assert json.loads((isolated / data_source.META_FILE).read_text())["build_timestamp"] == "2026-12-01T00:00:00+00:00"


def test_empty_cache_downloads_everything(isolated, monkeypatch):
    get, _ = _release(_meta("2026-12-08T08:13:35+00:00"))
    monkeypatch.setattr(data_source.requests, "get", get)

    assert set(data_source.sync()) == set(_ARTIFACTS) | {data_source.META_FILE}

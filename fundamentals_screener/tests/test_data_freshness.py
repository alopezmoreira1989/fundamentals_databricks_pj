"""The General Screener hero's "Last data from …" marker (services.data_freshness() +
_screen_main.html). Added after the scheduled pipeline silently stopped publishing for three
months (2026-08-31 → 2026-12) with nothing on the page revealing the data was stale."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from django.template.loader import render_to_string

from fundamentals_screener import services

from .test_screen_main_render import _base_context

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)


def _with_meta(monkeypatch, meta):
    def fake_load_meta():
        if isinstance(meta, Exception):
            raise meta
        return meta

    monkeypatch.setattr(services, "load_meta", fake_load_meta)


def test_parses_pipeline_timestamp_and_formats_locale_independently(monkeypatch):
    _with_meta(monkeypatch, {"build_timestamp": "2026-12-08T08:13:35+00:00"})
    f = services.data_freshness(now=NOW)
    assert f is not None
    assert f.display == "8 Dec 2026, 08:13 UTC"
    assert f.iso == "2026-12-08T08:13:35+00:00"
    assert f.is_stale is False


def test_converts_non_utc_offsets_to_utc(monkeypatch):
    _with_meta(monkeypatch, {"build_timestamp": "2026-12-08T09:13:00+01:00"})
    assert services.data_freshness(now=NOW).display == "8 Dec 2026, 08:13 UTC"


def test_accepts_trailing_z_on_python_39(monkeypatch):
    _with_meta(monkeypatch, {"build_timestamp": "2026-12-08T08:13:00Z"})
    assert services.data_freshness(now=NOW).display == "8 Dec 2026, 08:13 UTC"


def test_stale_once_older_than_threshold(monkeypatch):
    built = NOW - services.STALE_AFTER - timedelta(minutes=1)
    _with_meta(monkeypatch, {"build_timestamp": built.isoformat()})
    assert services.data_freshness(now=NOW).is_stale is True


def test_weekly_publish_is_not_flagged_before_the_next_one_is_due(monkeypatch):
    # Published Monday; the following Monday's run is still in progress.
    _with_meta(monkeypatch, {"build_timestamp": "2026-12-07T08:15:00+00:00"})
    assert services.data_freshness(now=datetime(2026, 12, 14, 9, 0, tzinfo=timezone.utc)).is_stale is False
    # Two days after a missed Monday run it is flagged.
    assert services.data_freshness(now=datetime(2026, 12, 16, 9, 0, tzinfo=timezone.utc)).is_stale is True


def test_not_stale_exactly_at_threshold(monkeypatch):
    _with_meta(monkeypatch, {"build_timestamp": (NOW - services.STALE_AFTER).isoformat()})
    assert services.data_freshness(now=NOW).is_stale is False


@pytest.mark.parametrize(
    "meta",
    [
        {},
        {"build_timestamp": ""},
        {"build_timestamp": None},
        {"build_timestamp": "not-a-date"},
        FileNotFoundError("meta not cached yet"),
        ValueError("corrupt json"),
    ],
)
def test_returns_none_when_unavailable(monkeypatch, meta):
    _with_meta(monkeypatch, meta)
    assert services.data_freshness(now=NOW) is None


# ── template ─────────────────────────────────────────────────────────────────────────────────


def _render(freshness) -> str:
    return render_to_string("fundamentals_screener/_screen_main.html", _base_context(data_freshness=freshness))


@pytest.mark.django_db
def test_hero_shows_marker_when_fresh(monkeypatch):
    _with_meta(monkeypatch, {"build_timestamp": "2026-12-08T08:13:35+00:00"})
    html = _render(services.data_freshness(now=NOW))
    assert "Last data from" in html
    assert '<time datetime="2026-12-08T08:13:35+00:00">8 Dec 2026, 08:13 UTC</time>' in html
    assert "is-stale" not in html
    assert "stale</span>" not in html


@pytest.mark.django_db
def test_hero_flags_stale_data(monkeypatch):
    _with_meta(monkeypatch, {"build_timestamp": "2026-08-31T06:35:00+00:00"})
    html = _render(services.data_freshness(now=NOW))
    assert "scr-freshness is-stale" in html
    assert "&middot; stale</span>" in html


@pytest.mark.django_db
def test_hero_omits_marker_without_meta():
    html = _render(None)
    assert "Last data from" not in html

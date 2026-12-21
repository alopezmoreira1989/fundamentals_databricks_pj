"""Fetches and caches the fundamentals data export from fundamentals_databricks_pj.

That pipeline publishes one parquet artifact per ``fundamentals_pipeline.artifacts.
ARTIFACT_NAMES`` entry + a meta JSON to a GitHub Release tagged "latest" (a moving tag,
republished on every pipeline run). This module downloads and caches them locally under
``FUNDAMENTALS_DATA_PATH``, validated against the ``fundamentals_pipeline`` schema contract
— it never queries Databricks or the pipeline repo directly.

Deliberately cron-driven, not lazy-fetch-on-read: the target hosting for this package's
original consumer is plain CGI (mod_cgi, no persistent process between requests), so a
background-thread refresh-on-stale pattern would never survive from one request to the next.
Call :func:`sync` from a scheduled job (a cron running ``manage.py sync_fundamentals_data``,
see ``management/commands/``); the repository layer then only ever reads what's already on
disk, no network on the request path at all.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import requests
from django.conf import settings

# The lightweight, pandas-free sibling of `schemas` — sync()/get_meta()/list_tickers() (the
# request-path functions) never need pandas, only the plain ARTIFACT_NAMES string tuple.
# validate() below defers importing the full `schemas` module (which does need pandas, for its
# dtype-level DataFrame checks) since that function only ever runs from the cron-driven
# sync_fundamentals_data management command, never on a real request. See artifacts.py's own
# docstring for the full split rationale — this was costing every request ~400ms (pandas's
# cold-import time) under this package's no-persistent-process (CGI) deployment, just to read
# a constant that never needed pandas at all.
from fundamentals_pipeline.artifacts import ARTIFACT_NAMES

RELEASE_BASE_URL = (
    "https://github.com/alopezmoreira1989/fundamentals_databricks_pj/releases/download/latest"
)
META_FILE = "dashboard_meta.json"


def data_dir() -> Path:
    path = Path(settings.FUNDAMENTALS_DATA_PATH)
    path.mkdir(parents=True, exist_ok=True)
    return path


def _download(filename: str, dest: Path) -> bool:
    """Download `filename` to `dest`. Returns ``False`` (dest left untouched) if the release
    doesn't have this artifact yet (404) — e.g. an artifact just added to ``ARTIFACT_NAMES``
    before the next pipeline run has actually published it (confirmed necessary in production
    2026-07-30: ``dashboard_filings`` landed here a run before the pipeline first published it,
    and an unconditional ``raise_for_status()`` crashed the whole cron sync over one missing
    optional file). Any other HTTP/network error still raises — only "not published yet" is
    expected and safe to skip."""
    content = _fetch(filename)
    if content is None:
        return False
    _write_atomic(dest, content)
    return True


def _fetch(filename: str) -> bytes | None:
    """GET one release asset's bytes; ``None`` on 404 (see ``_download``), raise otherwise."""
    response = requests.get(f"{RELEASE_BASE_URL}/{filename}", timeout=60)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return response.content


def _write_atomic(dest: Path, content: bytes) -> None:
    """Write to a sibling temp file, then rename over ``dest`` — a request reading ``dest``
    mid-sync sees either the old file or the new one, never a half-written parquet."""
    tmp = dest.with_name(dest.name + ".tmp")
    tmp.write_bytes(content)
    os.replace(tmp, dest)


def _build_timestamp(meta_bytes: bytes | None) -> str | None:
    if not meta_bytes:
        return None
    try:
        value = json.loads(meta_bytes.decode("utf-8")).get("build_timestamp")
    except (ValueError, AttributeError):
        return None
    return value if isinstance(value, str) else None


def sync(force: bool = False) -> list[str]:
    """Download the latest artifacts to ``FUNDAMENTALS_DATA_PATH``. Returns the filenames
    updated (empty list ⇒ already in sync with the release).

    Refresh rule (without ``force``): the small meta JSON is always fetched, and if its
    ``build_timestamp`` differs from the cached meta's, EVERY artifact is re-downloaded — the
    release republishes the same filenames in place under the moving ``latest`` tag, so
    "file already exists" says nothing about freshness. Before this, the plain (cron) form only
    fetched MISSING files and never refreshed anything; the site only got new data when a deploy
    ran ``--force``, and served stale data for months (2026-12). Missing files are still always
    fetched. The meta is written LAST, only after every artifact succeeded, so a sync that dies
    partway leaves the old timestamp behind and the next cron run retries the whole set.

    ``dashboard_filings.parquet`` (the Filings tab's SEC 10-K/10-Q list — see
    ``fundamentals_pipeline/artifacts.py``) downloads here like every other artifact, since
    it's in ``ARTIFACT_NAMES`` — no separate SEC fetch of our own needed. That's a deliberate
    simplification: an earlier version of this function also made its own small SEC request
    here for a ticker→CIK map, which needed its own ``SEC_USER_AGENT`` setting on every
    consumer host and caused a real production incident when one host's wasn't configured
    (2026-07-29). Moving the whole SEC-filing fetch into the pipeline
    (``15__fetch_sec_filings.py``) removed that dependency entirely — but see ``_download``'s
    own docstring for the follow-up incident this function's 404-tolerance fixes.
    """
    directory = data_dir()
    meta_dest = directory / META_FILE
    remote_meta = _fetch(META_FILE)
    local_meta = meta_dest.read_bytes() if meta_dest.exists() else None
    refresh_all = force or (
        remote_meta is not None and _build_timestamp(remote_meta) != _build_timestamp(local_meta)
    )

    updated = []
    for filename in [f"{name}.parquet" for name in ARTIFACT_NAMES]:
        dest = directory / filename
        if refresh_all or not dest.exists():
            if _download(filename, dest):
                updated.append(filename)
    if remote_meta is not None and (refresh_all or local_meta is None):
        _write_atomic(meta_dest, remote_meta)
        updated.append(META_FILE)
    return updated


def validate() -> list[str]:
    """Validate cached artifacts against the schema contract. Empty list means all valid."""
    import duckdb

    # Deferred: the only caller of this function is the cron-driven sync_fundamentals_data
    # management command, never a real request — see this module's own top-of-file comment on
    # why ARTIFACT_NAMES is imported from the lightweight `artifacts` module instead.
    from fundamentals_pipeline import schemas

    directory = data_dir()
    violations = []
    for name in ARTIFACT_NAMES:
        path = directory / f"{name}.parquet"
        if not path.exists():
            violations.append(f"{name}: not cached yet")
            continue
        df = duckdb.sql("SELECT * FROM read_parquet(?)", params=[str(path)]).df()
        violations.extend(schemas.validate_artifact(name, df))

    meta_path = directory / META_FILE
    if not meta_path.exists():
        violations.append("meta: not cached yet")
    else:
        violations.extend(schemas.validate_meta(get_meta()))
    return violations


def get_meta() -> dict[str, Any]:
    meta_path = data_dir() / META_FILE
    return json.loads(meta_path.read_text(encoding="utf-8"))


def list_tickers() -> list[dict[str, Any]]:
    return get_meta().get("tickers", [])

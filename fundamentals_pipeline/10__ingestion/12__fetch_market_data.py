# Databricks notebook source
# MAGIC %md
# MAGIC # 10__ingestion / 12__fetch_market_data
# MAGIC
# MAGIC Two phases:
# MAGIC 1. **Fetch → `market_prices_daily`** — the daily price store (one row per
# MAGIC    `(ticker, date)`), the single source of truth for all pricing. Raw `close`
# MAGIC    (unadjusted) drives market cap; `adj_close` is split/dividend-adjusted for
# MAGIC    future return work.
# MAGIC 2. **Derive → `market_data`** (legacy) — last raw close per calendar year × FY
# MAGIC    `Shares Diluted`. Retained for backward compatibility only (deprecated; nothing
# MAGIC    new should depend on it). `22__derived_metrics` now prices off
# MAGIC    `market_prices_daily` as-of each fiscal `period_end`.
# MAGIC
# MAGIC **Why daily + period_end pricing:** the old model stored one Dec-31 price per
# MAGIC calendar year and joined it to FY fundamentals on `(ticker, fiscal_year)`. For a
# MAGIC non-December filer (AAPL/Sep, MSFT/Jun, WMT/Jan) that paired e.g. a 2023-09-30
# MAGIC fundamentals row with a 2023-12-31 price — a 0–11 month offset that distorts every
# MAGIC market-cap-derived multiple. A daily store lets each FY be priced at its real
# MAGIC `period_end`.
# MAGIC
# MAGIC **Fetch strategy:** one **batched** `yf.download(...)` per ~60 tickers (yfinance
# MAGIC threads within a batch). Full history collapses to ~50 batched calls.
# MAGIC
# MAGIC **Benchmark:** `BENCHMARK_TICKERS` (e.g. `SPY`) are priced into `market_prices_daily`
# MAGIC alongside the fundamentals universe so `70__backtest/71__run_backtest` can compute
# MAGIC benchmark-relative returns. They are NOT in `config.tickers` (no SEC fundamentals) and are
# MAGIC excluded from the legacy `market_data` derive.

# COMMAND ----------

# MAGIC %pip install yfinance

# COMMAND ----------

# MAGIC %run "../00__config/01__tickers"

# COMMAND ----------

if "ACTIVE_TICKERS" not in globals() or not ACTIVE_TICKERS:
    tickers_df = spark.table(f"{CATALOG}.config.tickers")
    ACTIVE_TICKERS = [row.ticker for row in tickers_df.select("ticker").collect()]
    print(f"✓ Config loaded — {len(ACTIVE_TICKERS)} active tickers from {CATALOG}.config.tickers")
else:
    print(f"✓ Inherited {len(ACTIVE_TICKERS)} tickers from parent (override mode)")

# Ticker -> market, needed for the Yahoo ".TO" suffix (TSX-listed tickers — see YAHOO_SYMBOL
# below). Queried independently of the ACTIVE_TICKERS branch above (override mode doesn't read
# config.tickers at all) and guarded for a table that predates the `market` column, in which
# case every ticker defaults to "US" (no suffix) via MARKET_MAP.get(t, "US").
try:
    MARKET_MAP = {
        row.ticker: row.market
        for row in spark.table(f"{CATALOG}.config.tickers").select("ticker", "market").collect()
    }
except Exception:
    MARKET_MAP = {}

# COMMAND ----------

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from threading import Lock

import pandas as pd
import yfinance as yf
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DoubleType, LongType, StringType, StructField, StructType, TimestampType

# Same reinstall-on-ImportError pattern as 11__fetch_sec_xbrl.py — this notebook has no
# guarantee of a shared session install when run standalone or as its own Databricks Job task.
try:
    from fundamentals_pipeline.write_safety import UnsafeFullOverwriteError, assert_full_overwrite_safe
except ImportError:
    import subprocess
    import sys

    subprocess.check_call([sys.executable, "-m", "pip", "install", "--quiet", "-e", "../.."])
    from fundamentals_pipeline.write_safety import UnsafeFullOverwriteError, assert_full_overwrite_safe

prices_tbl = f"{CATALOG}.{SCHEMA}.market_prices_daily"
splits_tbl = f"{CATALOG}.{SCHEMA}.stock_splits"

# ── Structural safety guard against a bounded-scope full-table overwrite ───────────────────
# 2026-08-16 incident (docs/phase5-6-european-dashboard-data-integration.md §10):
# 18__fetch_eu_market_data.py pre-seeded a narrow ACTIVE_TICKERS (6 tickers) together with
# force_full_refresh=true; MODE=="full" below drives a WHOLE-TABLE .mode("overwrite") that has
# no awareness of ticker scope, so it silently replaced market_prices_daily (and stock_splits)
# with just those 6 tickers' rows, destroying the rest of the production universe. The
# immediate fix is that 18 no longer sets force_full_refresh at all (its own comment explains
# why: `12`'s incremental branch already fetches full history for a never-seen ticker via the
# safe MERGE path). This function is the second, structural layer: it makes the dangerous
# combination impossible regardless of what any future caller does, by hard-aborting rather
# than silently overwriting whenever ACTIVE_TICKERS does not cover the full config.tickers
# universe. "Full history for selected tickers" and "full-table replacement" are different
# operations — only the second requires this guard.
def _assert_safe_full_overwrite(table_name: str) -> None:
    """Raise `UnsafeFullOverwriteError` if a MODE=="full" write is about to overwrite
    `table_name` wholesale while ACTIVE_TICKERS (minus benchmarks) is a narrower scope than the
    full production universe.

    Thin Spark I/O wrapper — the actual safety judgment is
    `fundamentals_pipeline.write_safety.assert_full_overwrite_safe()`, a pure function unit
    tested in `tests/test_write_safety.py` (this notebook itself has no Spark-free test path).
    A full-table overwrite is only correct when the batch being written genuinely represents
    everything the table should contain — i.e. ACTIVE_TICKERS was computed from the WHOLE
    `config.tickers` (the normal `91a__pipeline_pre22.py` caller when `tickers_override` is
    empty). Any narrower scope — an explicit `tickers_override`, or a caller like
    `18__fetch_eu_market_data.py` pre-seeding its own subset — must never reach this write
    mode; see the incremental/MERGE branch instead, which is safe for any scope.
    """
    try:
        _full_universe = {
            r.ticker for r in spark.table(f"{CATALOG}.config.tickers").select("ticker").collect()
        }
    except Exception as _e:
        print(f"⚠ Could not read config.tickers to verify full-overwrite safety for "
              f"{table_name} ({_e}) — proceeding, since there is no universe to compare "
              f"against (e.g. a fresh/test environment).")
        return
    try:
        assert_full_overwrite_safe(ACTIVE_TICKERS, _full_universe, BENCHMARK_TICKERS)
    except UnsafeFullOverwriteError as _e:
        raise RuntimeError(
            f"Refusing a full-table overwrite of {table_name}: {_e} — it would silently "
            f"destroy every other ticker's data (this is the exact failure mode of the "
            f"2026-08-16 incident; see docs/phase5-6-european-dashboard-data-integration.md "
            f"§10). If you need complete history for a SUBSET of tickers, do not set "
            f"force_full_refresh — the incremental branch already fetches full history for "
            f"any ticker with no prior rows, via the safe MERGE write path."
        ) from _e

# ── Batched download config ──────────────────────────────────────────────────────
# yf.download already parallelizes WITHIN a batch (threads=True), so batch-level
# parallelism is kept conservative to avoid Yahoo throttling.
BATCH_SIZE     = 60      # tickers per yf.download call
BATCH_WORKERS  = 2       # concurrent batches (yf threads internally on top of this)
# incremental: a ticker whose latest stored date is within this is fresh (skipped). 1, not 7:
# the job runs daily (~07:00 UTC) and each run should pick up the previous session's close —
# at 7, a run that filled prices up to day D made every run for the next week skip all tickers,
# so prices effectively refreshed weekly (seen 2026-12: nothing after 12-04 despite daily runs
# through 12-08). Also governs FX (below), which must stay as fresh as prices for the TTM
# currency alignment in 23. Weekend/holiday runs just refetch a few days with nothing new.
STALENESS_DAYS = 1
INCR_BUFFER_DAYS = 7     # incremental: refetch from (max stored date − buffer) to fill the gap

# Benchmark tickers priced into market_prices_daily for the backtester (70__backtest/71). They are
# indices/ETFs with NO SEC fundamentals, so they are deliberately NOT in config.tickers — 11 must
# never try to ingest them — and they are excluded from the legacy market_data derive below.
# 71__run_backtest reads the benchmark symbol from backtest_archetypes.json (config.benchmark = SPY);
# keep this list in sync with it. Empty list ⇒ no benchmark priced (71 degrades benchmark to NULL).
BENCHMARK_TICKERS = ["SPY"]

# Yahoo Finance requires a ".TO" suffix to resolve TSX-listed symbols (e.g. "RY.TO", not "RY")
# — the bare ticker alone either 404s or can resolve to an unrelated Yahoo-side symbol. The
# bare ticker stays the identity key everywhere (market_prices_daily, stock_splits,
# config.tickers, financials) — this mapping is used ONLY at the yf.download() call boundary in
# fetch_batch/fetch_splits_batch, which translate back to the bare ticker for every written row.
# Benchmark tickers (SPY) are never in config.tickers, so MARKET_MAP.get(t, "US") defaults them
# to "US" (no suffix) — never fails looking a benchmark up.
# Phase 5.6: same override-mode pattern as ACTIVE_TICKERS/force_full_refresh above -- a caller
# (e.g. 18__fetch_eu_market_data.py) may pre-seed YAHOO_SYMBOL with an explicit per-ticker
# Yahoo symbol (needed for Europe: unlike Canada's single uniform ".TO" suffix, each EU MIC has
# its own real Yahoo suffix -- XMAD->.MC, XPAR->.PA, XAMS->.AS, MTAA->.MI -- so a single
# MARKET_MAP-keyed suffix cannot express it). Untouched for a normal (non-override) run.
if "YAHOO_SYMBOL" not in globals() or not YAHOO_SYMBOL:
    YAHOO_SYMBOL = {
        t: (f"{t}.TO" if MARKET_MAP.get(t, "US") == "CA" else t)
        for t in [*ACTIVE_TICKERS, *BENCHMARK_TICKERS]
    }
else:
    print(f"✓ Inherited {len(YAHOO_SYMBOL)} Yahoo symbol override(s) from parent")

# ── Refresh policy ────────────────────────────────────────────────────────────
# Inherit force_full_refresh from the parent 91 via globals() — SAME handoff as
# 11__fetch_sec_xbrl. dbutils.widgets.get() does NOT reliably read the parent's widget
# under %run, so we read the variable 91 already set. Standalone runs fall back to this
# notebook's own widget, else False (normal incremental behaviour). Now MATERIAL: a full
# refresh re-fetches the entire daily history, so this must be correct.
if "force_full_refresh" in globals():
    FORCE_FULL_REFRESH = str(force_full_refresh).strip().lower() == "true"
else:
    try:
        FORCE_FULL_REFRESH = dbutils.widgets.get("force_full_refresh").strip().lower() == "true"
    except Exception:
        FORCE_FULL_REFRESH = False

# COMMAND ----------

# MAGIC %md ## 1. Create `market_prices_daily` if first run
# MAGIC
# MAGIC Liquid clustering on `(ticker, date)` — NOT `PARTITIONED BY (ticker)`: ~3k tiny
# MAGIC partitions at daily grain create a small-file problem. **Fallback** if liquid
# MAGIC clustering is unavailable on this workspace: drop `CLUSTER BY`, leave the table
# MAGIC unpartitioned, and run `OPTIMIZE {prices_tbl} ZORDER BY (ticker, date)` periodically.

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {prices_tbl} (
        ticker      STRING  NOT NULL,
        date        DATE    NOT NULL,
        close       DOUBLE,
        adj_close   DOUBLE,
        volume      BIGINT,
        fetched_at  TIMESTAMP
    )
    USING DELTA
    CLUSTER BY (ticker, date)
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true'
    )
""")

# Stock splits — sparse corporate-action store (a handful of rows per ticker, most have none).
# Consumed PER PERIOD by 22 (Net Buyback Yield % / Piotroski no-dilution) and 23 (EPS-CAGR growth)
# to rescale per-share figures to a consistent current basis (see _core/splits.py). NOT used for
# market cap — that stays raw close × raw as-of shares, both period-consistent. `ratio` is yfinance
# convention: 4:1 → 4.0, 10:1 → 10.0, 1-for-10 reverse → 0.1.
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {splits_tbl} (
        ticker      STRING  NOT NULL,
        split_date  DATE    NOT NULL,
        ratio       DOUBLE,
        fetched_at  TIMESTAMP
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true'
    )
""")

# COMMAND ----------

# MAGIC %md ## 2. Decide fetch mode + window
# MAGIC
# MAGIC - **full** (force refresh OR empty table) → `period="max"` for every ticker → overwrite.
# MAGIC - **incremental** → new tickers `period="max"`; stale tickers (latest stored date older
# MAGIC   than STALENESS_DAYS) from a global `start = min(latest stored date) − buffer`. Batched
# MAGIC   `yf.download` can't take a per-ticker start, so the global window over-fetches a few
# MAGIC   recent days; the MERGE on `(ticker, date)` makes that idempotent.

# COMMAND ----------

try:
    _has_prices = spark.table(prices_tbl).limit(1).count() > 0
except Exception:
    _has_prices = False

# Price universe = active fundamentals tickers + benchmark tickers (deduped, order-preserving).
# Benchmarks are always priced — even in override mode (e.g. tickers_override=AAPL,MSFT) — so the
# backtester can always compute benchmark-relative returns.
PRICE_UNIVERSE = list(dict.fromkeys([*ACTIVE_TICKERS, *BENCHMARK_TICKERS]))

MODE = "full" if (FORCE_FULL_REFRESH or not _has_prices) else "incremental"

full_tickers, incr_tickers, incr_start = [], [], None

if MODE == "full":
    _assert_safe_full_overwrite(prices_tbl)
    full_tickers = list(PRICE_UNIVERSE)
    print(f"FULL refresh — {len(full_tickers):,} tickers, period=max (overwrite)")
else:
    maxd = {
        r["ticker"]: r["max_date"]
        for r in spark.sql(f"SELECT ticker, MAX(date) AS max_date FROM {prices_tbl} GROUP BY ticker").collect()
    }
    cutoff = date.today() - timedelta(days=STALENESS_DAYS)
    full_tickers = [t for t in PRICE_UNIVERSE if t not in maxd]                       # never seen → full hist
    incr_tickers = [t for t in PRICE_UNIVERSE if t in maxd and maxd[t] < cutoff]      # stale → gap-fill
    stale_maxes  = [maxd[t] for t in incr_tickers]
    if stale_maxes:
        incr_start = min(stale_maxes) - timedelta(days=INCR_BUFFER_DAYS)
    print("INCREMENTAL run:")
    print(f"  Universe         : {len(PRICE_UNIVERSE):,}  (incl. {len(BENCHMARK_TICKERS)} benchmark)")
    print(f"  New (period=max) : {len(full_tickers):,}")
    print(f"  Stale (gap-fill) : {len(incr_tickers):,}  start={incr_start}")
    print(f"  Fresh (skipped)  : {len(PRICE_UNIVERSE) - len(full_tickers) - len(incr_tickers):,}")

# COMMAND ----------

# MAGIC %md ## 3. Fetch daily prices (batched)

# COMMAND ----------

def _classify_mkt_error(e: Exception) -> dict:
    """Classify a market data fetch exception."""
    msg = str(e)[:500]
    if isinstance(e, (ConnectionError, TimeoutError)):
        error_type = "timeout"
    elif "404" in msg or "Not Found" in msg:
        error_type = "http_404"
    elif "5" in msg[:1] and "Server" in msg:
        error_type = "http_5xx"
    else:
        error_type = "other"
    return {"error_type": error_type, "error_message": msg, "step": "market_data"}


def _empty_err(ticker: str) -> dict:
    """Same shape as the old per-ticker empty-history failure."""
    return {"error_type": "empty_facts",
            "error_message": f"No price history for {ticker}",
            "step": "market_data"}


def _daily_frame(ticker: str, sub: pd.DataFrame, fetched_at) -> pd.DataFrame:
    """Vectorized: a ticker's OHLCV frame → tidy daily rows. No per-row loop (daily grain
    over the full universe is millions of rows — building dicts row-by-row would blow up
    the driver). `close` = raw Close; `adj_close` = Adj Close (auto_adjust=False)."""
    if "Close" not in sub.columns:
        return pd.DataFrame()
    adj = sub["Adj Close"] if "Adj Close" in sub.columns else pd.Series(index=sub.index, dtype="float64")
    vol = sub["Volume"] if "Volume" in sub.columns else pd.Series(index=sub.index, dtype="float64")
    out = pd.DataFrame({
        "ticker":     ticker.upper(),
        "date":       pd.to_datetime(sub.index).date,
        "close":      pd.to_numeric(sub["Close"], errors="coerce"),
        "adj_close":  pd.to_numeric(adj, errors="coerce"),
        "volume":     pd.to_numeric(vol, errors="coerce"),
        "fetched_at": fetched_at,
    })
    return out.dropna(subset=["close"]).reset_index(drop=True)


def fetch_batch(batch: list, period: str | None = None, start=None) -> tuple:
    """Download a batch in ONE yf.download call (auto_adjust=False → raw Close + Adj Close)
    and return (list_of_per_ticker_frames, failed). Either `period` (e.g. 'max') or `start`
    is used. MultiIndex (multi-ticker) and flat (single-ticker) shapes both handled; a ticker
    yf drops or that returns no/all-NaN Close is logged via _classify_mkt_error / _empty_err.

    `batch` holds bare tickers (the identity used everywhere else); the actual yf.download
    call uses each ticker's YAHOO_SYMBOL (bare, or "<ticker>.TO" for market="CA" tickers) —
    every returned/failed row is still keyed by the bare ticker.
    """
    fetched_at = datetime.utcnow()
    yahoo_batch = [YAHOO_SYMBOL.get(t, t) for t in batch]
    kw = dict(group_by="ticker", threads=True, progress=False, auto_adjust=False)
    if start is not None:
        kw["start"] = start.isoformat() if hasattr(start, "isoformat") else start
    else:
        kw["period"] = period or "max"
    try:
        data = yf.download(yahoo_batch, **kw)
    except Exception as e:
        err = _classify_mkt_error(e)
        return [], [{"ticker": t, "error": err} for t in batch]

    if data is None or data.empty:
        return [], [{"ticker": t, "error": _empty_err(t)} for t in batch]

    multi = isinstance(data.columns, pd.MultiIndex)
    present = set(data.columns.get_level_values(0)) if multi else set(yahoo_batch)

    frames, failed_local = [], []
    for t in batch:
        yahoo_symbol = YAHOO_SYMBOL.get(t, t)
        try:
            if multi:
                if yahoo_symbol not in present:      # yf dropped this ticker entirely
                    failed_local.append({"ticker": t, "error": _empty_err(t)})
                    continue
                sub = data[yahoo_symbol]
            else:
                sub = data                           # single-ticker batch → flat columns
            fr = _daily_frame(t, sub, fetched_at)
            if not fr.empty:
                frames.append(fr)
            else:                                    # present but all-NaN Close
                failed_local.append({"ticker": t, "error": _empty_err(t)})
        except Exception as e:
            failed_local.append({"ticker": t, "error": _classify_mkt_error(e)})
    return frames, failed_local


def _run_fetch(tickers: list, period=None, start=None, label="") -> tuple:
    """Batch + thread a fetch set. Returns (frames, failed)."""
    if not tickers:
        return [], []
    frames, failed = [], []
    lock = Lock()
    done = [0]
    total = len(tickers)
    batches = [tickers[i:i + BATCH_SIZE] for i in range(0, total, BATCH_SIZE)]
    print(f"  {label}: {total:,} tickers → {len(batches)} batches of ≤{BATCH_SIZE}")
    with ThreadPoolExecutor(max_workers=BATCH_WORKERS) as pool:
        futs = {pool.submit(fetch_batch, b, period, start): b for b in batches}
        for fut in as_completed(futs):
            b = futs[fut]
            try:
                fr, fl = fut.result()
            except Exception as e:   # defensive — fetch_batch catches internally
                fr, fl = [], [{"ticker": t, "error": _classify_mkt_error(e)} for t in b]
            with lock:
                frames.extend(fr)
                failed.extend(fl)
                done[0] += len(b)
                print(f"    [{done[0]:>4}/{total}] (+{len(fr)} tickers, +{len(fl)} failed)")
    return frames, failed

# COMMAND ----------

_mkt_scraped_at = datetime.utcnow()
all_frames, failed = [], []

_f1, _e1 = _run_fetch(full_tickers, period="max", label="full-history")
_f2, _e2 = _run_fetch(incr_tickers, start=incr_start, label="gap-fill") if incr_start else ([], [])
all_frames = _f1 + _f2
failed = _e1 + _e2

_n_rows = sum(len(f) for f in all_frames)
print(f"\n  Fetched : {_n_rows:,} daily rows across {len(all_frames):,} tickers")
print(f"  Failed  : {len(failed)} tickers")

# COMMAND ----------

# MAGIC %md ## 4. Write `market_prices_daily` (overwrite on full, MERGE on incremental)

# COMMAND ----------

_wrote_prices = False
if all_frames:
    prices_pd = pd.concat(all_frames, ignore_index=True)
    prices_pd["ticker"]    = prices_pd["ticker"].astype(str)
    prices_pd["date"]      = pd.to_datetime(prices_pd["date"]).dt.date
    prices_pd["close"]     = prices_pd["close"].astype(float)
    prices_pd["adj_close"] = prices_pd["adj_close"].astype(float)
    prices_pd["volume"]    = prices_pd["volume"].astype("Int64")
    prices_pd["fetched_at"] = pd.to_datetime(prices_pd["fetched_at"])

    _price_schema = StructType([
        StructField("ticker",     StringType(),    False),
        StructField("date",       DateType(),      False),
        StructField("close",      DoubleType(),    True),
        StructField("adj_close",  DoubleType(),    True),
        StructField("volume",     LongType(),      True),
        StructField("fetched_at", TimestampType(), True),
    ])
    # volume Int64 (nullable) → object with None for NaN so Spark casts cleanly to LongType.
    prices_pd["volume"] = prices_pd["volume"].astype("object").where(prices_pd["volume"].notna(), None)
    prices_sdf = spark.createDataFrame(prices_pd, schema=_price_schema)

    if MODE == "full":
        # Initial / full backfill: single overwrite, NOT a MERGE (MERGE is for incrementals).
        (prices_sdf.write.format("delta").mode("overwrite")
         .option("overwriteSchema", "true").saveAsTable(prices_tbl))
        print(f"✓ OVERWROTE {prices_tbl} — {len(prices_pd):,} rows")
    else:
        prices_sdf.createOrReplaceTempView("incoming_prices")
        spark.sql(f"""
            MERGE INTO {prices_tbl} AS t
            USING incoming_prices AS s
            ON t.ticker = s.ticker AND t.date = s.date
            WHEN MATCHED THEN UPDATE SET
                t.close = s.close, t.adj_close = s.adj_close,
                t.volume = s.volume, t.fetched_at = s.fetched_at
            WHEN NOT MATCHED THEN
                INSERT (ticker, date, close, adj_close, volume, fetched_at)
                VALUES (s.ticker, s.date, s.close, s.adj_close, s.volume, s.fetched_at)
        """)
        print(f"✓ MERGED {len(prices_pd):,} rows into {prices_tbl}")
    _wrote_prices = True
else:
    print("✓ No new daily prices to write (incremental, all fresh).")

# COMMAND ----------

# MAGIC %md ## 4b. Stock splits (sparse corporate actions)
# MAGIC
# MAGIC Fetched independently of prices (its own `yf.download(actions=True)` pass) so the delicate
# MAGIC price path stays untouched. Splits seldom change, so we pull FULL history only on the first
# MAGIC run (empty `stock_splits`) or a forced refresh; otherwise we re-pull the recent window and
# MAGIC MERGE on `(ticker, split_date)` (idempotent over the over-fetch). Consumed by 22/23 to
# MAGIC split-adjust per-share figures across periods — NOT by the market-cap path.

# COMMAND ----------

def fetch_splits_batch(batch: list, period: str | None = None, start=None) -> list:
    """One `yf.download(actions=True)` → per-ticker `(ticker, split_date, ratio)` frames.
    Splits-only: prices/dividends in the response are ignored. Missing column / no split days /
    yf error → no rows (never a 'failure' — most tickers simply never split).

    `batch` holds bare tickers; the actual yf.download call uses each ticker's YAHOO_SYMBOL
    (see fetch_batch) — output rows are still keyed by the bare ticker.
    """
    yahoo_batch = [YAHOO_SYMBOL.get(t, t) for t in batch]
    kw = dict(group_by="ticker", threads=True, progress=False, auto_adjust=False, actions=True)
    if start is not None:
        kw["start"] = start.isoformat() if hasattr(start, "isoformat") else start
    else:
        kw["period"] = period or "max"
    try:
        data = yf.download(yahoo_batch, **kw)
    except Exception:
        return []
    if data is None or data.empty:
        return []
    multi = isinstance(data.columns, pd.MultiIndex)
    out = []
    for t in batch:
        yahoo_symbol = YAHOO_SYMBOL.get(t, t)
        try:
            sub = data[yahoo_symbol] if multi else data
            if "Stock Splits" not in sub.columns:
                continue
            ss = pd.to_numeric(sub["Stock Splits"], errors="coerce")
            ss = ss[ss.fillna(0) != 0]                 # split days only (0.0 on normal days)
            if ss.empty:
                continue
            out.append(pd.DataFrame({
                "ticker":     t.upper(),
                "split_date": pd.to_datetime(ss.index).date,
                "ratio":      ss.astype(float).values,
            }))
        except Exception:
            continue
    return out


def _run_splits_fetch(tickers: list, period=None, start=None, label="") -> list:
    """Batch + thread a splits fetch set (mirrors _run_fetch; no failure tracking)."""
    if not tickers:
        return []
    frames = []
    lock = Lock()
    batches = [tickers[i:i + BATCH_SIZE] for i in range(0, len(tickers), BATCH_SIZE)]
    print(f"  splits {label}: {len(tickers):,} tickers → {len(batches)} batches")
    with ThreadPoolExecutor(max_workers=BATCH_WORKERS) as pool:
        futs = [pool.submit(fetch_splits_batch, b, period, start) for b in batches]
        for fut in as_completed(futs):
            try:
                fr = fut.result()
            except Exception:
                fr = []
            with lock:
                frames.extend(fr)
    return frames

# COMMAND ----------

try:
    _splits_seen = spark.table(splits_tbl).limit(1).count() > 0
except Exception:
    _splits_seen = False

# Full split history on first run / forced; else the same recent window as the price gap-fill
# (catches a split announced since the last run). Whole universe each time — splits are tiny.
_splits_full = FORCE_FULL_REFRESH or not _splits_seen
if _splits_full:
    _assert_safe_full_overwrite(splits_tbl)
    _split_frames = _run_splits_fetch(PRICE_UNIVERSE, period="max", label="full-history")
else:
    _split_cutoff = date.today() - timedelta(days=STALENESS_DAYS + INCR_BUFFER_DAYS)
    # After a multi-day outage (the scheduler skipped Sep–Nov 2026) a today-relative window would
    # miss splits that happened during the gap — reach back at least as far as the price gap-fill.
    if incr_start is not None:
        _split_cutoff = min(_split_cutoff, incr_start)
    _split_frames = _run_splits_fetch(PRICE_UNIVERSE, start=_split_cutoff, label="recent-window")

_splits_schema = StructType([
    StructField("ticker",     StringType(),    False),
    StructField("split_date", DateType(),      False),
    StructField("ratio",      DoubleType(),    True),
    StructField("fetched_at", TimestampType(), True),
])

if _split_frames:
    splits_pd = pd.concat(_split_frames, ignore_index=True)
    splits_pd = splits_pd[splits_pd["ratio"] > 0].copy()
    splits_pd["ticker"]     = splits_pd["ticker"].astype(str)
    splits_pd["split_date"] = pd.to_datetime(splits_pd["split_date"]).dt.date
    splits_pd["ratio"]      = splits_pd["ratio"].astype(float)
    splits_pd["fetched_at"] = pd.Timestamp(_mkt_scraped_at)
    splits_pd = splits_pd.drop_duplicates(subset=["ticker", "split_date"], keep="last")
    splits_sdf = spark.createDataFrame(splits_pd, schema=_splits_schema)

    if _splits_full:
        (splits_sdf.write.format("delta").mode("overwrite")
         .option("overwriteSchema", "true").saveAsTable(splits_tbl))
        print(f"✓ OVERWROTE {splits_tbl} — {len(splits_pd):,} split rows "
              f"({splits_pd['ticker'].nunique():,} tickers)")
    else:
        splits_sdf.createOrReplaceTempView("incoming_splits")
        spark.sql(f"""
            MERGE INTO {splits_tbl} AS t
            USING incoming_splits AS s
            ON t.ticker = s.ticker AND t.split_date = s.split_date
            WHEN MATCHED THEN UPDATE SET t.ratio = s.ratio, t.fetched_at = s.fetched_at
            WHEN NOT MATCHED THEN
                INSERT (ticker, split_date, ratio, fetched_at)
                VALUES (s.ticker, s.split_date, s.ratio, s.fetched_at)
        """)
        print(f"✓ MERGED {len(splits_pd):,} split rows into {splits_tbl}")
else:
    print("✓ No splits fetched this run.")

# COMMAND ----------

# MAGIC %md ## 4c. FX rates (currency-alignment foundation)
# MAGIC
# MAGIC Some filers report fundamentals in a different currency than their primary listing
# MAGIC quotes in (a Canadian gold miner reporting in USD while its TSX listing quotes in CAD is
# MAGIC the concrete case) — `market_cap = price × shares` is only correct when both operands
# MAGIC share a currency, so `22__derived_metrics.py` converts the price into the ticker's
# MAGIC `reporting_currency` before computing `market_cap_asof`. That conversion needs a daily FX
# MAGIC rate table, fetched here with the SAME batched yfinance machinery as prices/splits above —
# MAGIC no new vendor dependency.
# MAGIC
# MAGIC Currency pairs are derived DYNAMICALLY from whatever currencies are actually in play
# MAGIC (quote currencies via `market`, reporting currencies via `reporting_currency` on
# MAGIC `main.config.tickers`) rather than a hardcoded list, so a future market addition doesn't
# MAGIC require editing this logic. Every ordered pair of distinct currencies gets its own
# MAGIC yfinance `"{base}{quote}=X"` ticker (e.g. `CADUSD=X`) — fetching both directions avoids
# MAGIC the conversion helper (`fundamentals_pipeline/fx.py`) ever needing to invert a rate.
# MAGIC Guarded for a `config.tickers` that predates `market`/`reporting_currency` (in which case
# MAGIC every ticker is USD/USD and no FX data is needed at all).

# COMMAND ----------

QUOTE_CURRENCY_BY_MARKET = {"US": "USD", "CA": "CAD"}
fx_tbl = f"{CATALOG}.{SCHEMA}.fx_rates_daily"


def _needed_currencies() -> set:
    """Every currency actually in play (quote currencies + reporting currencies), read from
    main.config.tickers. Defensive — the table may predate `market`/`reporting_currency`
    (pre-Canadian-onboarding schema), in which case only "USD" is needed (no conversion is
    ever required) and the FX fetch below is skipped entirely."""
    currencies = {"USD"}
    try:
        _tk = spark.table(f"{CATALOG}.config.tickers")
        _cols = _tk.columns
        if "market" in _cols:
            markets = {r.market for r in _tk.select("market").distinct().collect() if r.market}
            currencies |= {QUOTE_CURRENCY_BY_MARKET.get(m, "USD") for m in markets}
        if "reporting_currency" in _cols:
            rcs = {
                r.reporting_currency
                for r in _tk.select("reporting_currency").distinct().collect()
                if r.reporting_currency
            }
            currencies |= rcs
    except Exception as _e:
        print(f"  ⚠ Could not read config.tickers for FX-pair derivation ({_e}) — assuming USD-only.")
    # Phase 5.6's admitted European issuers are deliberately NOT a config.tickers row (see
    # 51__export_dashboard_data.py's own comment on why — a structurally separate admission
    # concept) — they live in main.config.eu_admission_candidates with their own real,
    # FIRDS-sourced `currency` column (e.g. "EUR"). Without this, config.tickers alone can never
    # surface a European reporting currency, so an admitted EUR issuer's fundamentals would
    # publish correctly (currency-labeled "EUR") while the currency-lens features (General
    # Screener / Company Detail) could never actually convert to or from it — EUR would just
    # never appear as an available target currency, confirmed as a real gap 2026-08-23. Same
    # defensive guard as above: an absent/predating table just means no EU tickers admitted yet.
    try:
        _eu = spark.table(f"{CATALOG}.config.eu_admission_candidates")
        eu_currencies = {
            r.currency
            for r in _eu.where("admission_status = 'admitted'").select("currency").distinct().collect()
            if r.currency
        }
        currencies |= eu_currencies
    except Exception:
        pass  # table doesn't exist yet (pre-Phase-5.6 schema) -- no EU tickers, no EU currency needed
    return currencies


_fx_currencies = _needed_currencies()
FX_PAIRS = [
    {"base": b, "quote": q, "pair": f"{b}{q}=X"}
    for b in sorted(_fx_currencies) for q in sorted(_fx_currencies) if b != q
]
if FX_PAIRS:
    print(f"FX pairs needed: {[p['pair'] for p in FX_PAIRS]}")
else:
    print("No FX conversion needed this run (single-currency universe) — fx_rates_daily untouched.")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {fx_tbl} (
        base       STRING    NOT NULL,
        quote      STRING    NOT NULL,
        pair       STRING    NOT NULL,
        date       DATE      NOT NULL,
        rate       DOUBLE,
        fetched_at TIMESTAMP
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true'
    )
""")


def fetch_fx_batch(pairs: list, period: str | None = None, start=None) -> list:
    """One `yf.download` call for a batch of FX pair tickers (e.g. `'CADUSD=X'`) -> per-pair
    `(base, quote, pair, date, rate)` frames. Mirrors `fetch_splits_batch`'s shape (a small,
    sparse table, not the daily-price hot path) — no failure tracking: an FX pair that fails
    to fetch just yields no rows for this run and is retried next run."""
    if not pairs:
        return []
    symbols = [p["pair"] for p in pairs]
    kw = dict(group_by="ticker", threads=True, progress=False, auto_adjust=False)
    if start is not None:
        kw["start"] = start.isoformat() if hasattr(start, "isoformat") else start
    else:
        kw["period"] = period or "max"
    try:
        data = yf.download(symbols, **kw)
    except Exception as e:
        print(f"  ⚠ FX fetch failed for {symbols}: {e}")
        return []
    if data is None or data.empty:
        return []
    multi = isinstance(data.columns, pd.MultiIndex)
    out = []
    for p in pairs:
        sym = p["pair"]
        try:
            sub = data[sym] if multi else data
            if "Close" not in sub.columns:
                continue
            closes = pd.to_numeric(sub["Close"], errors="coerce").dropna()
            if closes.empty:
                continue
            out.append(pd.DataFrame({
                "base":  p["base"],
                "quote": p["quote"],
                "pair":  sym,
                "date":  pd.to_datetime(closes.index).date,
                "rate":  closes.astype(float).values,
            }))
        except Exception:
            continue
    return out


if FX_PAIRS:
    try:
        _fx_has_data = spark.table(fx_tbl).limit(1).count() > 0
    except Exception:
        _fx_has_data = False

    _fx_scraped_at = datetime.utcnow()
    _fx_mode = "full" if (FORCE_FULL_REFRESH or not _fx_has_data) else "incremental"

    if _fx_mode == "full":
        _fx_full_pairs, _fx_incr_pairs, _fx_incr_start = FX_PAIRS, [], None
        print(f"FX FULL refresh — {len(_fx_full_pairs)} pair(s), period=max (overwrite)")
    else:
        _fx_maxd = {
            (r["base"], r["quote"]): r["max_date"]
            for r in spark.sql(f"""
                SELECT base, quote, MAX(date) AS max_date FROM {fx_tbl} GROUP BY base, quote
            """).collect()
        }
        _fx_cutoff = date.today() - timedelta(days=STALENESS_DAYS)
        _fx_full_pairs = [p for p in FX_PAIRS if (p["base"], p["quote"]) not in _fx_maxd]
        _fx_incr_pairs = [
            p for p in FX_PAIRS
            if (p["base"], p["quote"]) in _fx_maxd and _fx_maxd[(p["base"], p["quote"])] < _fx_cutoff
        ]
        _fx_stale_maxes = [_fx_maxd[(p["base"], p["quote"])] for p in _fx_incr_pairs]
        _fx_incr_start = (min(_fx_stale_maxes) - timedelta(days=INCR_BUFFER_DAYS)) if _fx_stale_maxes else None
        print("FX INCREMENTAL run:")
        print(f"  New (period=max) : {len(_fx_full_pairs)}")
        print(f"  Stale (gap-fill) : {len(_fx_incr_pairs)}  start={_fx_incr_start}")

    _fx_frames = fetch_fx_batch(_fx_full_pairs, period="max")
    if _fx_incr_pairs and _fx_incr_start:
        _fx_frames += fetch_fx_batch(_fx_incr_pairs, start=_fx_incr_start)

    if _fx_frames:
        fx_pd = pd.concat(_fx_frames, ignore_index=True)
        fx_pd["date"] = pd.to_datetime(fx_pd["date"]).dt.date
        fx_pd["rate"] = fx_pd["rate"].astype(float)
        fx_pd["fetched_at"] = pd.Timestamp(_fx_scraped_at)
        fx_pd = fx_pd.drop_duplicates(subset=["base", "quote", "date"], keep="last")

        _fx_schema = StructType([
            StructField("base",       StringType(),    False),
            StructField("quote",      StringType(),    False),
            StructField("pair",       StringType(),    False),
            StructField("date",       DateType(),      False),
            StructField("rate",       DoubleType(),    True),
            StructField("fetched_at", TimestampType(), True),
        ])
        fx_sdf = spark.createDataFrame(fx_pd, schema=_fx_schema)

        if _fx_mode == "full":
            (fx_sdf.write.format("delta").mode("overwrite")
             .option("overwriteSchema", "true").saveAsTable(fx_tbl))
            n_pairs = fx_pd[["base", "quote"]].drop_duplicates().shape[0]
            print(f"✓ OVERWROTE {fx_tbl} — {len(fx_pd):,} FX rows ({n_pairs} pair(s))")
        else:
            fx_sdf.createOrReplaceTempView("incoming_fx_rates")
            spark.sql(f"""
                MERGE INTO {fx_tbl} AS t
                USING incoming_fx_rates AS s
                ON t.base = s.base AND t.quote = s.quote AND t.date = s.date
                WHEN MATCHED THEN UPDATE SET t.rate = s.rate, t.fetched_at = s.fetched_at
                WHEN NOT MATCHED THEN
                    INSERT (base, quote, pair, date, rate, fetched_at)
                    VALUES (s.base, s.quote, s.pair, s.date, s.rate, s.fetched_at)
            """)
            print(f"✓ MERGED {len(fx_pd):,} FX rows into {fx_tbl}")
    else:
        print("✓ No new FX rates to write.")

# COMMAND ----------

# MAGIC %md ## 5. Legacy `market_data` — no longer rebuilt
# MAGIC
# MAGIC `market_data` (last **raw** close per CALENDAR year × FY `Shares Diluted`) is **frozen**:
# MAGIC it is no longer rebuilt here. Its calendar-vs-fiscal 0–11mo offset distorted multiples for
# MAGIC non-December filers. The period_end-aligned replacement is `market_cap_asof` (price +
# MAGIC market cap as-of each FY's real fiscal close), written by `22__derived_metrics` and read
# MAGIC by `23__intrinsic_value` (Margin of Safety) and `51__export_dashboard_data` (Market Cap).
# MAGIC The old table is left in place for any ad-hoc back-compat query but receives no new data.

# COMMAND ----------

# MAGIC %md ## 6. Write market_data failures to ingestion_failures

# COMMAND ----------

_failures_tbl = f"{CATALOG}.{SCHEMA}.ingestion_failures"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {_failures_tbl} (
        ticker         STRING    NOT NULL,
        error_type     STRING    NOT NULL,
        error_message  STRING,
        step           STRING    NOT NULL,
        scraped_at     TIMESTAMP NOT NULL
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true'
    )
""")

if failed:
    _fail_schema = StructType([
        StructField("ticker",        StringType(),    False),
        StructField("error_type",    StringType(),    False),
        StructField("error_message", StringType(),    True),
        StructField("step",          StringType(),    False),
        StructField("scraped_at",    TimestampType(), False),
    ])

    _fail_records = [{
        "ticker":        f["ticker"],
        "error_type":    f["error"]["error_type"],
        "error_message": f["error"]["error_message"],
        "step":          f["error"]["step"],
        "scraped_at":    _mkt_scraped_at,
    } for f in failed]

    spark.createDataFrame(_fail_records, schema=_fail_schema) \
         .write.mode("append").saveAsTable(_failures_tbl)
    print(f"✓ {len(_fail_records)} market_data failure(s) written → {_failures_tbl}")
else:
    print("✓ No market_data failures to record")

# COMMAND ----------

# MAGIC %md ## 7. Verify

# COMMAND ----------

spark.sql(f"""
    SELECT 'market_prices_daily' AS tbl, COUNT(*) AS rows, COUNT(DISTINCT ticker) AS tickers,
           MIN(date) AS min_date, MAX(date) AS max_date
    FROM {prices_tbl}
""").display()

import importlib
import json
import sys
from pathlib import Path
from unittest.mock import patch

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _reload_stack():
    import app_paths
    import db
    import market_data_engine
    import sync_pipeline
    import breadth_service
    import atlas_service
    import rsi_service
    import results_service

    for mod in (
        app_paths,
        db,
        market_data_engine,
        sync_pipeline,
        breadth_service,
        atlas_service,
        rsi_service,
        results_service,
    ):
        importlib.reload(mod)
    return (
        app_paths,
        db,
        market_data_engine,
        sync_pipeline,
        breadth_service,
        atlas_service,
        rsi_service,
        results_service,
    )


def _fake_yf_download(tickers_arg, period="2y", interval="1d", progress=False, auto_adjust=True, timeout=30, **kwargs):
    if isinstance(tickers_arg, str):
        tickers = [t for t in tickers_arg.split() if t]
    else:
        tickers = list(tickers_arg)

    dates = pd.date_range("2026-11-01", periods=30, freq="B")
    cols = pd.MultiIndex.from_product([["Open", "High", "Low", "Close", "Volume"], tickers])
    data = {}
    for t in tickers:
        base = 100.0 + (sum(ord(ch) for ch in t) % 50)
        closes = [base + i * 0.5 for i in range(len(dates))]
        data[("Open", t)] = closes
        data[("High", t)] = [c + 1.0 for c in closes]
        data[("Low", t)] = [c - 1.0 for c in closes]
        data[("Close", t)] = closes
        data[("Volume", t)] = [100000 for _ in closes]
    return pd.DataFrame(data, index=dates, columns=cols)


def test_db_get_universe_symbols_normalizes_full_mainboard(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, *_ = _reload_stack()

    with db.get_db_connection() as conn:
        all_eq = db.get_universe_symbols(conn, "ALL_NSE_EQ")
        nifty_500 = db.get_universe_symbols(conn, "NIFTY 500")

    assert len(all_eq) > 2000
    assert all("." not in s for s in all_eq)
    assert "20MICRONS" in all_eq
    assert len(nifty_500) == 500
    assert len(all_eq) > len(nifty_500)


def test_reconcile_loads_all_mainboard_symbols_in_200_chunks(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, *_ = _reload_stack()
    db.init_db()
    market_data_engine.init_db()

    recorded_batches = []

    def _capture_download(tickers_arg, **kwargs):
        tickers = tickers_arg.split() if isinstance(tickers_arg, str) else list(tickers_arg)
        recorded_batches.append(tickers)
        return _fake_yf_download(tickers, **kwargs)

    with patch.object(market_data_engine, "sync_benchmark_and_sector_bars", return_value=None), \
         patch("yfinance.download", side_effect=_capture_download):
        market_data_engine.reconcile_market_data_if_needed(force=True)

    flat_tickers = [t for batch in recorded_batches for t in batch]
    assert len(flat_tickers) > 2000
    assert all(t.endswith(".NS") and not t.endswith(".NS.NS") for t in flat_tickers)
    # Chunked into batches of ~200 (first batches exactly 200)
    assert len(recorded_batches) >= 11
    assert all(len(b) <= 250 for b in recorded_batches)
    assert len(recorded_batches[0]) == 200

    # Verify technical_cache, get_all_universe_technicals (even if _TECH_CACHE had >=400 entries),
    # technical_snapshot, and atlas_quotes_cache.json all contain >500 symbols.
    with market_data_engine._TECH_CACHE_LOCK:
        market_data_engine._TECH_CACHE_ALL_LOADED = False
        keys_400 = list(market_data_engine._TECH_CACHE.keys())[:400]
        subset = {k: market_data_engine._TECH_CACHE[k] for k in keys_400}
        market_data_engine._TECH_CACHE.clear()
        market_data_engine._TECH_CACHE.update(subset)

    all_tech = market_data_engine.get_all_universe_technicals()
    assert len(all_tech) > 2000

    with db.get_db_connection() as conn:
        snap_cnt = conn.execute("SELECT COUNT(*) FROM technical_snapshot").fetchone()[0]
    assert snap_cnt > 2000

    atlas_cache = json.loads((tmp_path / "atlas_quotes_cache.json").read_text(encoding="utf-8"))
    assert len(atlas_cache) > 2000


def test_reconcile_falls_back_to_nse_master_and_csv_when_db_empty(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, *_ = _reload_stack()
    db.init_db()
    market_data_engine.init_db()

    # Clear symbols table to exercise nse_master.json fallback
    with db.get_db_connection() as conn:
        conn.execute("DELETE FROM symbols")
        conn.commit()

    recorded_batches = []

    def _capture_download(tickers_arg, **kwargs):
        tickers = tickers_arg.split() if isinstance(tickers_arg, str) else list(tickers_arg)
        recorded_batches.append(tickers)
        return _fake_yf_download(tickers[:5], **kwargs)

    with patch.object(market_data_engine, "sync_benchmark_and_sector_bars", return_value=None), \
         patch("yfinance.download", side_effect=_capture_download):
        market_data_engine.reconcile_market_data_if_needed(force=True)

    flat_tickers = [t for batch in recorded_batches for t in batch]
    assert len(flat_tickers) > 2000
    assert "20MICRONS.NS" in flat_tickers

    # Now also simulate missing nse_master.json -> falls back to ind_nifty500list.csv
    recorded_batches.clear()
    with market_data_engine._TECH_CACHE_LOCK:
        market_data_engine._TECH_CACHE.clear()
        market_data_engine._TECH_CACHE_ALL_LOADED = False

    orig_bundle = market_data_engine.get_bundle_path
    orig_data = market_data_engine.get_data_path

    def _hide_master(fn):
        if fn == "nse_master.json":
            return tmp_path / "nonexistent_nse_master.json"
        return orig_bundle(fn)

    def _hide_master_data(fn):
        if fn == "nse_master.json":
            return tmp_path / "nonexistent_nse_master.json"
        return orig_data(fn)

    with patch.object(market_data_engine, "get_bundle_path", side_effect=_hide_master), \
         patch.object(market_data_engine, "get_data_path", side_effect=_hide_master_data), \
         patch.object(market_data_engine, "sync_benchmark_and_sector_bars", return_value=None), \
         patch("yfinance.download", side_effect=_capture_download):
        market_data_engine.reconcile_market_data_if_needed(force=True)

    csv_tickers = [t for batch in recorded_batches for t in batch]
    assert 490 <= len(csv_tickers) <= 505


def test_sync_fundamentals_queries_and_prioritizes_full_universe(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, sync_pipeline, *_ = _reload_stack()
    db.init_db()
    market_data_engine.init_db()

    with db.get_db_connection() as conn:
        conn.execute("INSERT INTO watchlists (id, name, created_at) VALUES (1, 'Core', '2026-12-06')")
        conn.execute(
            "INSERT INTO watchlist_items (watchlist_id, symbol, added_at) VALUES (1, '20MICRONS', '2026-12-06')"
        )
        # Seed existing PE on RELIANCE to verify NULL PE from fast_info doesn't erase it
        conn.execute(
            """
            INSERT OR REPLACE INTO fundamentals (symbol, market_cap_cr, pe, pb, source, as_of, updated_at)
            VALUES ('RELIANCE', 100.0, 28.5, 2.5, 'seed', '2026-12-01', '2026-12-01')
            """
        )
        conn.commit()

    seen_calls = []

    def _fake_fetch(batch):
        seen_calls.append(list(batch))
        return {
            s: {"market_cap_cr": 1234.5, "pe": None, "pb": None}
            for s in batch
        }

    with patch.object(market_data_engine, "fetch_ticker_fundamentals", side_effect=_fake_fetch):
        updated = sync_pipeline.sync_fundamentals(batch_size=250, timeout_seconds=30.0)

    all_fetched = [s for batch in seen_calls for s in batch]
    assert updated > 2000
    assert len(all_fetched) == len(set(all_fetched))
    # Watchlist symbol is prioritized in the very first slot
    assert seen_calls[0][0] == "20MICRONS"
    # Index constituents come before remaining non-index mainboard symbols
    first_non_index_pos = all_fetched.index("3BBLACKBIO")
    reliance_pos = all_fetched.index("RELIANCE")
    assert reliance_pos < first_non_index_pos

    with db.get_db_connection() as conn:
        rel_row = conn.execute("SELECT market_cap_cr, pe FROM fundamentals WHERE symbol = 'RELIANCE'").fetchone()
        non_idx_row = conn.execute("SELECT market_cap_cr FROM fundamentals WHERE symbol = '3BBLACKBIO'").fetchone()
    assert rel_row["market_cap_cr"] == 1234.5
    assert rel_row["pe"] == 28.5
    assert non_idx_row["market_cap_cr"] == 1234.5


def test_downstream_breadth_atlas_rsi_pead_exceed_500_cap(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    (
        _,
        db,
        market_data_engine,
        _,
        breadth_service,
        atlas_service,
        rsi_service,
        results_service,
    ) = _reload_stack()
    db.init_db()
    market_data_engine.init_db()

    with db.get_db_connection() as conn:
        u_syms = db.get_universe_symbols(conn, "ALL_NSE_EQ")
        nifty_syms = set(db.get_universe_symbols(conn, "NIFTY_500"))

    # Pick 650 active MAINBOARD symbols including 150+ non-NIFTY-500 symbols
    u_set = set(u_syms)
    nifty_mainboard = sorted(nifty_syms & u_set)
    non_nifty = [s for s in u_syms if s not in nifty_syms][:155]
    sample_syms = sorted(nifty_mainboard + non_nifty)
    assert len(sample_syms) >= 650

    dates = [d.strftime("%Y-%m-%d") for d in pd.date_range("2026-10-01", periods=35, freq="B")]
    bars = []
    techs = []
    for idx, sym in enumerate(sample_syms):
        base = 200.0 + (idx % 40)
        for j, dt in enumerate(dates):
            c = round(base + j * 1.1, 2)
            bars.append({
                "symbol": sym,
                "bar_date": dt,
                "open": c,
                "high": c + 2.0,
                "low": c - 2.0,
                "close": c,
                "volume": 50000,
            })
        techs.append({
            "symbol": sym,
            "last_bar_date": dates[-1],
            "cmp": round(base + (len(dates) - 1) * 1.1, 2),
            "prev_close": round(base + (len(dates) - 2) * 1.1, 2),
            "day_pct": 1.2,
            "week_pct": 3.4,
            "month_pct": 8.5,
            "high52": round(base + 50.0, 2),
            "low52": round(base, 2),
            "ema_20": round(base + 15.0, 2),
            "ema_50": round(base + 10.0, 2),
            "ema_200": round(base + 5.0, 2),
            "ema_4w": round(base + 20.0, 2),
            "ema_10w": round(base + 15.0, 2),
            "ema_20w": round(base + 10.0, 2),
            "ema_30w": round(base + 8.0, 2),
            "ema_40w": round(base + 5.0, 2),
            "ema_52w": round(base + 4.0, 2),
            "vol_multiplier": 1.4,
            "avg_turnover_20d_cr": 5.0,
            "rsi_14": 62.5,
            "return_1y": 18.0,
            "updated_at": "2026-12-06T12:00:00+05:30",
        })

    # Benchmark bars for RSI & PEAD
    for j, dt in enumerate(dates):
        bars.append({
            "symbol": "^NSEI",
            "bar_date": dt,
            "open": 24000.0 + j * 10,
            "high": 24050.0 + j * 10,
            "low": 23950.0 + j * 10,
            "close": 24020.0 + j * 10,
            "volume": 0,
        })

    market_data_engine.upsert_daily_bars(bars)
    market_data_engine.save_technical_cache_records(techs)
    market_data_engine._sync_technical_snapshots(techs)
    with market_data_engine._TECH_CACHE_LOCK:
        market_data_engine._TECH_CACHE.update({t["symbol"]: t for t in techs})
        market_data_engine._TECH_CACHE_ALL_LOADED = True

    # 1. Market Breadth > 500 symbols and Sector 40W EMA Breadth populated
    breadth_all = breadth_service.get_market_breadth_data(force_refresh=True, universe="ALL_NSE_EQ")
    assert breadth_all["summary"]["total_tracked"] == len(sample_syms)
    assert len(breadth_all["sector_40w_rankings"]) > 0
    breadth_n500 = breadth_service.get_market_breadth_data(force_refresh=True, universe="NIFTY_500")
    assert breadth_n500["summary"]["total_tracked"] <= 500

    # 2. Atlas Analytics > 500 symbols and honors universe filter
    atlas_all = atlas_service.get_atlas_analytics_data(force_refresh=True, universe="ALL_NSE_EQ")
    assert atlas_all["macro_kpis"]["total_stocks"] == len(sample_syms)
    atlas_n500 = atlas_service.get_atlas_analytics_data(force_refresh=True, universe="NIFTY_500")
    assert atlas_n500["macro_kpis"]["total_stocks"] <= 500

    # 3. RSI Analytics > 500 symbols
    rsi_all = rsi_service.get_rsi_summary(force_refresh=True, universe="ALL_NSE_EQ")
    assert rsi_all["summary"]["total_tracked"] == len(sample_syms)
    assert len(rsi_all["stocks"]) == len(sample_syms)

    # 4. PEAD & Disclosures for non-NIFTY-500 symbol under ALL_NSE_EQ
    target_non_nifty = non_nifty[0]
    with db.get_db_connection() as conn:
        conn.execute(
            """
            INSERT INTO quarterly_results (
                symbol, company_name, quarter_label, period_ended, filing_date,
                filing_date_iso, result_type, revenue_cr, pat_cr, pat_yoy_pct, exchange, updated_at
            )
            VALUES (?, ?, 'Q2 FY27', '2026-09-30', '15 Oct 2026', ?, 'Consolidated', 500.0, 50.0, 30.0, 'NSE', '2026-12-06')
            """,
            (target_non_nifty, target_non_nifty, f"{dates[5]} 16:00:00"),
        )
        conn.commit()

    disc = results_service.get_all_listed_quarterly_results(universe="ALL_NSE_EQ")
    assert disc["meta"]["total"] == 1
    assert disc["data"][0]["symbol"] == target_non_nifty
    assert disc["data"][0]["price_announce"] is not None
    assert disc["data"][0]["since_announce_pct"] is not None

    pead = results_service.compute_result_pead({
        "symbol": target_non_nifty,
        "filing_date_iso": f"{dates[5]} 16:00:00",
        "pat_yoy_pct": 30.0,
    })
    assert pead["price_announce"] is not None
    assert pead["car_pct"] is not None

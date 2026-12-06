
"""
sync_pipeline.py - Unified Background Synchronization Pipeline
Consolidates housekeeping_service.py and refresh_atlas_quotes.py into three modular jobs:
1. sync_masters()       - Refreshes symbols (EQUITY_L, SME_EQUITY_L) and index_constituents.
2. sync_eod()           - Ingests latest NSE Bhavcopy, Bulk/Block deals, recomputes breadth/sector metrics.
3. sync_fundamentals()  - Batched refresh for active index & watchlist constituents.
Logs all runs to sync_log in data/terminal.db.
"""

import io
import time
import threading
import urllib.request
import logging
from datetime import datetime, date, timedelta
from typing import Dict, Any, List, Optional
from zoneinfo import ZoneInfo
import pandas as pd

import db

logger = logging.getLogger("sync_pipeline")
IST = ZoneInfo("Asia/Kolkata")


def sync_masters() -> int:
    """
    Job 1: Refreshes symbols and index_constituents.
    Downloads official NSE equity masters and Nifty index lists.
    """
    job_id = db.start_sync_job("masters")
    rows_updated = 0
    now_iso = datetime.now(IST).isoformat()
    headers = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}

    try:
        with db.get_db_connection() as conn:
            cursor = conn.cursor()

            # 1. Mainboard Equities from NSE Archives
            equity_l_url = "https://archives.nseindia.com/content/equities/EQUITY_L.csv"
            try:
                req = urllib.request.Request(equity_l_url, headers=headers)
                with urllib.request.urlopen(req, timeout=15) as resp:
                    content = resp.read().decode("utf-8")
                    df = pd.read_csv(io.StringIO(content))
                    for _, row in df.iterrows():
                        sym = str(row.get("SYMBOL", "")).strip().upper()
                        if not sym:
                            continue
                        name = str(row.get("NAME OF COMPANY", sym)).strip()
                        series = str(row.get(" SERIES", row.get("SERIES", "EQ"))).strip()
                        isin = str(row.get(" ISIN NUMBER", row.get("ISIN NUMBER", ""))).strip()
                        cursor.execute("""
                            INSERT INTO symbols (symbol, isin, company_name, series, segment, is_active, updated_at)
                            VALUES (?, ?, ?, ?, 'MAINBOARD', 1, ?)
                            ON CONFLICT(symbol) DO UPDATE SET
                                company_name = excluded.company_name,
                                isin = COALESCE(excluded.isin, symbols.isin),
                                series = excluded.series,
                                is_active = 1,
                                updated_at = excluded.updated_at
                        """, (sym, isin, name, series, now_iso))
                        rows_updated += 1
            except Exception as e:
                logger.warning(f"Live EQUITY_L.csv download: {e} (relying on seeded local master)")

            # 2. SME Equities from NSE Archives
            sme_url = "https://archives.nseindia.com/content/equities/SME_EQUITY_L.csv"
            try:
                req = urllib.request.Request(sme_url, headers=headers)
                with urllib.request.urlopen(req, timeout=15) as resp:
                    content = resp.read().decode("utf-8")
                    df_sme = pd.read_csv(io.StringIO(content))
                    for _, row in df_sme.iterrows():
                        sym = str(row.get("SYMBOL", "")).strip().upper()
                        if not sym:
                            continue
                        name = str(row.get("NAME OF COMPANY", sym)).strip()
                        series = str(row.get(" SERIES", row.get("SERIES", "SM"))).strip()
                        isin = str(row.get(" ISIN NUMBER", row.get("ISIN NUMBER", ""))).strip()
                        cursor.execute("""
                            INSERT INTO symbols (symbol, isin, company_name, series, segment, is_active, updated_at)
                            VALUES (?, ?, ?, ?, 'SME', 1, ?)
                            ON CONFLICT(symbol) DO UPDATE SET
                                company_name = excluded.company_name,
                                isin = COALESCE(excluded.isin, symbols.isin),
                                series = excluded.series,
                                segment = 'SME',
                                is_active = 1,
                                updated_at = excluded.updated_at
                        """, (sym, isin, name, series, now_iso))
                        rows_updated += 1
            except Exception as e:
                logger.debug(f"SME_EQUITY_L.csv download: {e}")

            # 3. Nifty Indices Constituents
            index_urls = [
                ("NIFTY 50", "https://niftyindices.com/IndexConstituent/ind_nifty50list.csv"),
                ("NIFTY 100", "https://niftyindices.com/IndexConstituent/ind_nifty100list.csv"),
                ("NIFTY 500", "https://niftyindices.com/IndexConstituent/ind_nifty500list.csv"),
                ("NIFTY MIDCAP 100", "https://niftyindices.com/IndexConstituent/ind_niftymidcap100list.csv")
            ]
            for idx_name, url in index_urls:
                try:
                    req = urllib.request.Request(url, headers=headers)
                    with urllib.request.urlopen(req, timeout=12) as resp:
                        content = resp.read().decode("utf-8")
                        df_idx = pd.read_csv(io.StringIO(content))
                        sym_col = "Symbol" if "Symbol" in df_idx.columns else df_idx.columns[0]
                        for _, row in df_idx.iterrows():
                            s = str(row[sym_col]).strip().upper()
                            ind = str(row.get("Industry", "")).strip()
                            cursor.execute("""
                                INSERT OR REPLACE INTO index_constituents (index_name, symbol, weight, as_of_date)
                                VALUES (?, ?, NULL, ?)
                            """, (idx_name, s, now_iso[:10]))
                            if ind:
                                cursor.execute("UPDATE symbols SET industry = COALESCE(industry, ?) WHERE symbol = ?", (ind, s))
                            rows_updated += 1
                except Exception as e:
                    logger.debug(f"Index constituent live sync for {idx_name}: {e}")

            conn.commit()

        db.finish_sync_job(job_id, "SUCCESS", rows_updated=rows_updated)
        return rows_updated

    except Exception as ex:
        logger.error(f"sync_masters failed: {ex}")
        db.finish_sync_job(job_id, "FAILED", error_message=str(ex))
        return 0


def sync_eod() -> int:
    """
    Job 2: Reconciles EOD market bars and recomputes EOD breadth/sector metrics.
    Reports actual inserted/updated bar deltas rather than static table counts.
    """
    job_id = db.start_sync_job("eod")
    rows_updated = 0
    errors = []

    try:
        import market_data_engine

        bars_before = 0
        try:
            with market_data_engine.get_db_connection() as mconn:
                bars_before = int(mconn.execute("SELECT COUNT(*) FROM daily_bars").fetchone()[0])
        except Exception:
            pass

        # 1. Reconcile adjusted historical bars via market_data_engine
        try:
            market_data_engine.reconcile_market_data_if_needed(force=True)
            with market_data_engine.get_db_connection() as mconn:
                bars_after = int(mconn.execute("SELECT COUNT(*) FROM daily_bars").fetchone()[0])
            rows_updated += max(0, bars_after - bars_before)
        except Exception as e:
            logger.warning(f"EOD bar reconciliation: {e}")
            errors.append(f"bars: {e}")

        # 2. Refresh EOD breadth & sector momentum matrices
        try:
            import breadth_service, rsi_service
            breadth_service.clear_breadth_cache()
            b_data = breadth_service.get_market_breadth_data(force_refresh=True)
            db.set_cached_payload("market_breadth_snapshot", b_data, ttl_seconds=3600, source="sync_eod")
            if isinstance(b_data, dict):
                rows_updated += len(b_data.get("constituents", []) or [])

            rsi_service.clear_rsi_cache()
            rsi_data = rsi_service.get_rsi_summary(force_refresh=True)
            db.set_cached_payload("rsi_sector_summary", rsi_data, ttl_seconds=3600, source="sync_eod")
        except Exception as e:
            logger.warning(f"Recomputing breadth/rsi during EOD sync: {e}")
            errors.append(f"breadth_rsi: {e}")

        if len(errors) >= 2:
            db.finish_sync_job(job_id, "FAILED", rows_updated=rows_updated, error_message="; ".join(errors))
            return 0

        db.finish_sync_job(
            job_id,
            "SUCCESS",
            rows_updated=rows_updated,
            error_message="; ".join(errors) if errors else None,
        )
        return rows_updated

    except Exception as ex:
        logger.error(f"sync_eod failed: {ex}")
        db.finish_sync_job(job_id, "FAILED", error_message=str(ex))
        return 0


def sync_fundamentals(
    symbols: Optional[List[str]] = None,
    batch_size: int = 200,
    timeout_seconds: Optional[float] = 180.0,
) -> int:
    """
    Job 3: Batched refresh of valuation metrics (market cap, PE, PB, EV/EBITDA, ROE, ROCE) into fundamentals table.
    Prioritizes watchlists and index constituents first, then all active MAINBOARD equities in symbols.
    Routes strictly through market_data_engine.
    """
    job_id = db.start_sync_job("fundamentals")
    rows_updated = 0
    now_iso = datetime.now(IST).isoformat()
    started_ts = time.monotonic()

    try:
        with db.get_db_connection() as conn:
            cursor = conn.cursor()

            if not symbols:
                ordered_symbols: List[str] = []
                seen = set()

                def _add_rows(rows):
                    for r in rows:
                        clean = db.normalize_symbol(r["symbol"])
                        if clean and not clean.startswith("^") and clean not in seen:
                            seen.add(clean)
                            ordered_symbols.append(clean)

                # Priority 1: Watchlist & portfolio holdings
                cursor.execute("""
                    SELECT DISTINCT symbol FROM watchlist_items
                    UNION
                    SELECT DISTINCT symbol FROM portfolio_holdings;
                """)
                _add_rows(cursor.fetchall())

                # Priority 2: Index constituents (NIFTY 500, NIFTY 100, MIDCAP 100)
                cursor.execute("SELECT DISTINCT symbol FROM index_constituents;")
                _add_rows(cursor.fetchall())

                # Priority 3: All active MAINBOARD equities (missing/stale fundamentals first)
                cursor.execute("""
                    SELECT s.symbol
                    FROM symbols s
                    LEFT JOIN fundamentals f
                      ON f.symbol = REPLACE(REPLACE(UPPER(TRIM(s.symbol)), '.NS', ''), '.BO', '')
                    WHERE s.segment = 'MAINBOARD' AND s.is_active = 1
                    ORDER BY CASE WHEN f.market_cap_cr IS NULL OR f.market_cap_cr <= 0 THEN 0 ELSE 1 END ASC,
                             COALESCE(f.updated_at, '') ASC,
                             s.symbol ASC;
                """)
                _add_rows(cursor.fetchall())
                symbols = ordered_symbols
            else:
                symbols = list(dict.fromkeys(
                    db.normalize_symbol(s) for s in symbols if s and db.normalize_symbol(s)
                ))

            import market_data_engine
            step = max(1, int(batch_size or 200))
            for i in range(0, len(symbols), step):
                if timeout_seconds and timeout_seconds > 0 and i > 0 and (time.monotonic() - started_ts) >= timeout_seconds:
                    logger.info(
                        f"sync_fundamentals reached timeout budget ({timeout_seconds}s) after {rows_updated} rows; remaining symbols will sync on next pass."
                    )
                    break

                batch = symbols[i:i + step]
                fund_map = market_data_engine.fetch_ticker_fundamentals(batch)
                if not fund_map:
                    continue

                upsert_rows = [
                    (
                        db.normalize_symbol(s),
                        f.get("market_cap_cr"),
                        f.get("pe"),
                        f.get("pb"),
                        now_iso[:10],
                        now_iso,
                    )
                    for s, f in fund_map.items()
                    if db.normalize_symbol(s)
                ]
                if upsert_rows:
                    cursor.executemany("""
                        INSERT INTO fundamentals (symbol, market_cap_cr, pe, pb, source, as_of, updated_at)
                        VALUES (?, ?, ?, ?, 'market_data_engine', ?, ?)
                        ON CONFLICT(symbol) DO UPDATE SET
                            market_cap_cr = COALESCE(excluded.market_cap_cr, fundamentals.market_cap_cr),
                            pe = COALESCE(excluded.pe, fundamentals.pe),
                            pb = COALESCE(excluded.pb, fundamentals.pb),
                            source = excluded.source,
                            as_of = excluded.as_of,
                            updated_at = excluded.updated_at
                    """, upsert_rows)
                    conn.commit()
                    rows_updated += len(upsert_rows)

        db.finish_sync_job(job_id, "SUCCESS", rows_updated=rows_updated)
        return rows_updated

    except Exception as ex:
        logger.error(f"sync_fundamentals failed: {ex}")
        db.finish_sync_job(job_id, "FAILED", error_message=str(ex))
        return 0


def backfill_ohlcv(limit_symbols: int = 50) -> int:
    """
    Job 4: One-time resumable batched historical bar backfill for unbackfilled symbols.
    Fetches daily OHLCV bars via market_data_engine and persists into adjusted_ohlcv.
    """
    job_id = db.start_sync_job("backfill_ohlcv")
    rows_updated = 0

    try:
        with db.get_db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT symbol FROM symbols 
                WHERE symbol NOT IN (SELECT DISTINCT symbol FROM adjusted_ohlcv)
                  AND is_active = 1
                ORDER BY CASE WHEN segment = 'MAINBOARD' THEN 0 ELSE 1 END, symbol ASC
                LIMIT ?;
            """, (limit_symbols,))
            unbackfilled = [r["symbol"] for r in cursor.fetchall()]

        if not unbackfilled:
            logger.info("All active symbols already have historical bars backfilled.")
            db.finish_sync_job(job_id, "SUCCESS", rows_updated=0)
            return 0

        import market_data_engine
        logger.info(f"Backfilling {len(unbackfilled)} symbols into adjusted_ohlcv...")
        bars_added = market_data_engine.download_bars_for_symbols(unbackfilled, period="2y")
        rows_updated = bars_added

        # Recompute technical indicators for newly backfilled symbols
        with db.get_db_connection() as conn:
            cursor = conn.cursor()
            now_iso = datetime.now(IST).isoformat()
            for sym in unbackfilled:
                tech = market_data_engine.compute_symbol_technicals_from_bars(sym)
                if tech:
                    cursor.execute("""
                        INSERT OR REPLACE INTO technical_snapshot (
                            symbol, as_of_date, close, ema_20d, ema_50d, ema_40w,
                            above_20d_ema, above_50d_ema, above_40w_ema, rsi_14,
                            avg_turnover_20d_cr, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1.0, ?)
                    """, (
                        sym, tech.get("last_bar_date", now_iso[:10]), tech.get("cmp"),
                        tech.get("ema_20"), tech.get("ema_50"), tech.get("ema_40w"),
                        1 if tech.get("cmp") and tech.get("ema_20") and tech["cmp"] >= tech["ema_20"] else 0,
                        1 if tech.get("cmp") and tech.get("ema_50") and tech["cmp"] >= tech["ema_50"] else 0,
                        1 if tech.get("cmp") and tech.get("ema_40w") and tech["cmp"] >= tech["ema_40w"] else 0,
                        tech.get("rsi_14"), now_iso
                    ))
            conn.commit()

        db.finish_sync_job(job_id, "SUCCESS", rows_updated=rows_updated)
        return rows_updated

    except Exception as ex:
        logger.error(f"backfill_ohlcv failed: {ex}")
        db.finish_sync_job(job_id, "FAILED", error_message=str(ex))
        return 0


def sync_quarterly_results() -> int:
    """
    Job 5: Refreshes latest quarterly earnings announcements and financial results.
    """
    job_id = db.start_sync_job("quarterly_results")
    rows_updated = 0

    try:
        import results_service
        items = results_service.refresh_results_sync(batch_size=20)
        rows_updated = len(items) if items else 0
        db.finish_sync_job(job_id, "SUCCESS", rows_updated=rows_updated)
        return rows_updated
    except Exception as ex:
        logger.error(f"sync_quarterly_results failed: {ex}")
        db.finish_sync_job(job_id, "FAILED", error_message=str(ex))
        return 0


def run_sync_pipeline(job: str = "all") -> Dict[str, Any]:
    """Dispatches requested sync job."""
    res = {}
    if job in ("masters", "all"):
        res["masters"] = sync_masters()
    if job in ("eod", "all"):
        res["eod"] = sync_eod()
    if job in ("fundamentals", "all"):
        res["fundamentals"] = sync_fundamentals()
    if job in ("backfill", "all"):
        res["backfill"] = backfill_ohlcv(limit_symbols=25)
    if job in ("quarterly", "all"):
        res["quarterly"] = sync_quarterly_results()
    return res


_BOOTSTRAP_LOCK = threading.Lock()
_BOOTSTRAP_STATUS: Dict[str, Any] = {
    "state": "idle",
    "progress": 0,
    "message": "Waiting to initialize market data.",
}


def _set_bootstrap_status(state: str, progress: int, message: str) -> None:
    with _BOOTSTRAP_LOCK:
        _BOOTSTRAP_STATUS["state"] = state
        _BOOTSTRAP_STATUS["progress"] = max(0, min(100, int(progress)))
        _BOOTSTRAP_STATUS["message"] = message


def get_bootstrap_status() -> Dict[str, Any]:
    """Returns current first-run bootstrap state: idle | running | ready | error."""
    with _BOOTSTRAP_LOCK:
        return dict(_BOOTSTRAP_STATUS)


def mark_bootstrap_ready(message: str = "Market database ready.") -> None:
    """Marks bootstrap status as ready when existing market data is detected."""
    _set_bootstrap_status("ready", 100, message)


def is_database_empty() -> bool:
    """Returns True if terminal.db symbols or market_cache.db daily_bars has no data."""
    try:
        with db.get_db_connection() as conn:
            sym_cnt = int(conn.execute("SELECT COUNT(*) FROM symbols").fetchone()[0])
    except Exception:
        return True

    try:
        import market_data_engine
        with market_data_engine.get_db_connection() as mconn:
            bar_cnt = int(mconn.execute("SELECT COUNT(*) FROM daily_bars").fetchone()[0])
    except Exception:
        return True

    return sym_cnt == 0 or bar_cnt == 0


def _execute_bootstrap_steps() -> Dict[str, Any]:
    """Executes bootstrap sync stages and updates status to ready or error."""
    try:
        sync_masters()
        _set_bootstrap_status("running", 35, "Fetching EOD market bars and breadth...")
        sync_eod()
        _set_bootstrap_status("running", 75, "Syncing fundamentals and technical snapshots...")
        sync_fundamentals()
        if is_database_empty():
            _set_bootstrap_status(
                "error",
                75,
                "Initial market data sync failed or offline. Please retry when online.",
            )
        else:
            _set_bootstrap_status("ready", 100, "Initial market data bootstrap complete.")
    except Exception as ex:
        logger.error(f"run_first_launch_bootstrap failed: {ex}")
        _set_bootstrap_status("error", _BOOTSTRAP_STATUS.get("progress", 0), str(ex))

    return get_bootstrap_status()


def run_first_launch_bootstrap(force: bool = False) -> Dict[str, Any]:
    """Runs initial market data bootstrap (masters -> EOD bars -> fundamentals)."""
    with _BOOTSTRAP_LOCK:
        if _BOOTSTRAP_STATUS["state"] == "running":
            return dict(_BOOTSTRAP_STATUS)
        if not force and not is_database_empty():
            _BOOTSTRAP_STATUS["state"] = "ready"
            _BOOTSTRAP_STATUS["progress"] = 100
            _BOOTSTRAP_STATUS["message"] = "Market database already populated."
            return dict(_BOOTSTRAP_STATUS)
        _BOOTSTRAP_STATUS["state"] = "running"
        _BOOTSTRAP_STATUS["progress"] = 5
        _BOOTSTRAP_STATUS["message"] = "Seeding equity masters and index constituents..."

    return _execute_bootstrap_steps()


def start_bootstrap_async(force: bool = False) -> bool:
    """Starts run_first_launch_bootstrap in a background daemon thread if not already running."""
    with _BOOTSTRAP_LOCK:
        if _BOOTSTRAP_STATUS["state"] == "running":
            return False
        if not force and not is_database_empty():
            _BOOTSTRAP_STATUS["state"] = "ready"
            _BOOTSTRAP_STATUS["progress"] = 100
            _BOOTSTRAP_STATUS["message"] = "Market database already populated."
            return False
        _BOOTSTRAP_STATUS["state"] = "running"
        _BOOTSTRAP_STATUS["progress"] = 5
        _BOOTSTRAP_STATUS["message"] = "Starting initial market data sync..."

    t = threading.Thread(
        target=_execute_bootstrap_steps,
        daemon=True,
        name="first-launch-bootstrap",
    )
    t.start()
    return True

"""
db.py - Consolidated SQLite Database Layer for Indian Stock Terminal (data/terminal.db)
Operates strictly in WAL mode with foreign keys enabled.
Handles all table schemas, migrations from legacy flat JSON/SQLite caches, and thread-safe connections.
"""

import os
import json
import sqlite3
import shutil
import logging
import threading
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple

import app_paths
from app_paths import get_data_path, get_bundle_path, get_data_dir

logger = logging.getLogger("db")

# Dedicated database path in data/terminal.db
def get_db_path() -> Path:
    """Returns absolute Path to data/terminal.db, creating directory if necessary."""
    db_p = app_paths.get_data_path("terminal.db")
    db_p.parent.mkdir(parents=True, exist_ok=True)
    return db_p

def get_backups_dir() -> Path:
    """Returns absolute Path to backups directory under the active data dir."""
    backups_dir = get_db_path().parent / "backups"
    backups_dir.mkdir(parents=True, exist_ok=True)
    return backups_dir


TERMINAL_DB_PATH = get_db_path()
TERMINAL_DB_DIR = TERMINAL_DB_PATH.parent
DB_PATH = TERMINAL_DB_PATH
BACKUPS_DIR = get_backups_dir()

_DB_LOCK = threading.RLock()


def get_db_connection() -> sqlite3.Connection:
    """Returns a WAL-mode thread-safe connection to data/terminal.db."""
    path = get_db_path()
    conn = sqlite3.connect(str(path), timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    conn.execute("PRAGMA busy_timeout = 10000;")
    return conn


_TECHNICAL_SNAPSHOT_COLUMNS: List[Tuple[str, str]] = [
    ("as_of_date", "TEXT DEFAULT ''"),
    ("close", "REAL"),
    ("day_pct", "REAL"),
    ("ema_20d", "REAL"),
    ("ema_50d", "REAL"),
    ("ema_40w", "REAL"),
    ("above_20d_ema", "INTEGER"),
    ("above_50d_ema", "INTEGER"),
    ("above_40w_ema", "INTEGER"),
    ("rsi_14", "REAL"),
    ("rs_rank", "REAL"),
    ("avg_turnover_20d_cr", "REAL"),
    ("delivery_pct_20d_avg", "REAL"),
    ("updated_at", "TEXT DEFAULT ''"),
]


_QUARTERLY_RESULTS_COLUMNS: List[Tuple[str, str]] = [
    ("isin", "TEXT"),
    ("company_name", "TEXT"),
    ("company", "TEXT"),
    ("quarter_label", "TEXT DEFAULT ''"),
    ("quarter", "TEXT"),
    ("period_ended", "TEXT"),
    ("period_date", "TEXT"),
    ("headline", "TEXT"),
    ("filing_date", "TEXT DEFAULT ''"),
    ("filing_date_iso", "TEXT"),
    ("result_type", "TEXT"),
    ("pdf_url", "TEXT"),
    ("filing_url", "TEXT"),
    ("exchange", "TEXT DEFAULT 'NSE'"),
    ("unit", "TEXT DEFAULT 'Amount in ₹ Crores'"),
    ("revenue", "REAL"),
    ("revenue_cr", "REAL"),
    ("revenue_prior", "REAL"),
    ("revenue_yoy", "REAL"),
    ("revenue_yoy_pct", "REAL"),
    ("revenue_qoq_pct", "REAL"),
    ("ebitda", "REAL"),
    ("ebitda_prior", "REAL"),
    ("ebitda_yoy", "REAL"),
    ("ebitda_yoy_pct", "REAL"),
    ("ebitda_qoq_pct", "REAL"),
    ("opm_pct", "REAL"),
    ("pat", "REAL"),
    ("pat_cr", "REAL"),
    ("pat_prior", "REAL"),
    ("pat_yoy", "REAL"),
    ("pat_yoy_pct", "REAL"),
    ("pat_qoq_pct", "REAL"),
    ("npm_pct", "REAL"),
    ("eps", "REAL"),
    ("eps_prior", "REAL"),
    ("eps_yoy", "REAL"),
    ("eps_yoy_pct", "REAL"),
    ("eps_qoq_pct", "REAL"),
    ("pe", "REAL"),
    ("pe_pre", "REAL"),
    ("market_cap", "REAL"),
    ("roe", "REAL"),
    ("roce", "REAL"),
    ("cfo", "REAL"),
    ("debt_to_equity", "REAL"),
    ("price_to_book", "REAL"),
    ("study_score", "REAL"),
    ("is_study", "INTEGER"),
    ("is_turnaround", "INTEGER"),
    ("is_margin_exp", "INTEGER"),
    ("is_op_leverage", "INTEGER"),
    ("is_high_growth", "INTEGER"),
    ("opm_bps_yoy", "REAL"),
    ("leverage_ratio", "REAL"),
    ("raw_json", "TEXT"),
    ("updated_at", "TEXT DEFAULT ''"),
    ("created_at", "TEXT"),
]


def ensure_results_schemas(cursor: sqlite3.Cursor) -> None:
    """Reconciles technical_snapshot and quarterly_results columns and indexes idempotently."""
    tables = {
        row[0]
        for row in cursor.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }

    if "technical_snapshot" in tables:
        tech_cols = {
            row[1] for row in cursor.execute("PRAGMA table_info(technical_snapshot)").fetchall()
        }
        for col, col_type in _TECHNICAL_SNAPSHOT_COLUMNS:
            if col not in tech_cols:
                cursor.execute(f"ALTER TABLE technical_snapshot ADD COLUMN {col} {col_type}")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_tech_above_40w ON technical_snapshot(above_40w_ema, rsi_14);")

    if "quarterly_results" in tables:
        qr_cols = {
            row[1] for row in cursor.execute("PRAGMA table_info(quarterly_results)").fetchall()
        }
        for col, col_type in _QUARTERLY_RESULTS_COLUMNS:
            if col not in qr_cols:
                cursor.execute(f"ALTER TABLE quarterly_results ADD COLUMN {col} {col_type}")

        for idx_sql in (
            "CREATE INDEX IF NOT EXISTS idx_qr_quarter_filing ON quarterly_results(quarter_label, filing_date DESC);",
            "CREATE INDEX IF NOT EXISTS idx_qr_filing_date_iso ON quarterly_results(filing_date_iso DESC);",
            "CREATE INDEX IF NOT EXISTS idx_qr_symbol ON quarterly_results(symbol);",
            "CREATE INDEX IF NOT EXISTS idx_qr_quarter ON quarterly_results(quarter);",
            "CREATE INDEX IF NOT EXISTS idx_qr_pat_yoy ON quarterly_results(pat_yoy_pct);",
            "CREATE INDEX IF NOT EXISTS idx_qr_rev_yoy ON quarterly_results(revenue_yoy_pct);",
            "CREATE INDEX IF NOT EXISTS idx_qr_ebitda_yoy ON quarterly_results(ebitda_yoy_pct);",
            "CREATE INDEX IF NOT EXISTS idx_qr_roe ON quarterly_results(roe);",
            "CREATE INDEX IF NOT EXISTS idx_qr_roce ON quarterly_results(roce);",
            "CREATE INDEX IF NOT EXISTS idx_qr_mcap ON quarterly_results(market_cap);",
            "CREATE INDEX IF NOT EXISTS idx_qr_study_score ON quarterly_results(study_score);",
            "CREATE INDEX IF NOT EXISTS idx_qr_is_study ON quarterly_results(is_study);",
            "CREATE INDEX IF NOT EXISTS idx_qr_is_turnaround ON quarterly_results(is_turnaround);",
        ):
            cursor.execute(idx_sql)
        try:
            cursor.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_qr_symbol_quarter_uniq ON quarterly_results(symbol, quarter);"
            )
        except sqlite3.Error as exc:
            logger.debug("Skipping idx_qr_symbol_quarter_uniq creation: %s", exc)


def init_db():
    """Initializes all terminal tables and indexes if they do not exist."""
    with _DB_LOCK, closing(get_db_connection()) as conn:
        cursor = conn.cursor()

        # 1. Symbols Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS symbols (
                symbol TEXT PRIMARY KEY,
                isin TEXT,
                bse_code TEXT,
                company_name TEXT NOT NULL,
                series TEXT,                 -- EQ, SM, ST, BE
                segment TEXT NOT NULL,       -- MAINBOARD, SME
                sector TEXT,
                industry TEXT,
                basic_industry TEXT,
                sector_source TEXT,          -- NIFTY_CSV, BSE_ISIN, NSE_QUOTE
                lot_size INTEGER,
                issued_size REAL,
                is_active INTEGER DEFAULT 1,
                updated_at TEXT NOT NULL
            );
        """)

        # 2. Index Constituents
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS index_constituents (
                index_name TEXT NOT NULL,
                symbol TEXT NOT NULL,
                weight REAL,
                as_of_date TEXT NOT NULL,
                PRIMARY KEY (index_name, symbol)
            );
        """)

        # 3. EOD Bhavcopy Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS eod_bhavcopy (
                symbol TEXT NOT NULL,
                trade_date TEXT NOT NULL,
                open REAL,
                high REAL,
                low REAL,
                close REAL,
                prev_close REAL,
                pct_change REAL,
                volume INTEGER,
                delivery_qty INTEGER,
                delivery_pct REAL,
                turnover_cr REAL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (symbol, trade_date)
            );
        """)

        # 4. Adjusted OHLCV Table (Split & Bonus Adjusted)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS adjusted_ohlcv (
                symbol TEXT NOT NULL,
                trade_date TEXT NOT NULL,
                adj_open REAL,
                adj_high REAL,
                adj_low REAL,
                adj_close REAL,
                volume INTEGER,
                source TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (symbol, trade_date)
            );
        """)

        # 5. Technical Snapshot Table (All-Universe Real-Time + EOD Analytics)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS technical_snapshot (
                symbol TEXT PRIMARY KEY,
                as_of_date TEXT NOT NULL,
                close REAL,
                day_pct REAL,
                ema_20d REAL,
                ema_50d REAL,
                ema_40w REAL,                -- Computed from weekly resampled adjusted_ohlcv
                above_20d_ema INTEGER,
                above_50d_ema INTEGER,
                above_40w_ema INTEGER,
                rsi_14 REAL,
                rs_rank REAL,                -- Relative strength vs Nifty 500 / All-Universe
                avg_turnover_20d_cr REAL,
                delivery_pct_20d_avg REAL,
                updated_at TEXT NOT NULL
            );
        """)

        # 6. Fundamentals Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS fundamentals (
                symbol TEXT PRIMARY KEY,
                market_cap_cr REAL,
                pe REAL,
                pb REAL,
                ev_ebitda REAL,
                roe REAL,
                roce REAL,
                sales_growth_yoy REAL,
                profit_growth_yoy REAL,
                source TEXT,
                as_of TEXT,
                updated_at TEXT NOT NULL
            );
        """)

        # 7. Quarterly Results Disclosures Table (reconciled across db.py and results_service.py)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS quarterly_results (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                isin TEXT,
                company_name TEXT,
                company TEXT,
                quarter_label TEXT NOT NULL DEFAULT '',
                quarter TEXT,
                period_ended TEXT,
                period_date TEXT,
                headline TEXT,
                filing_date TEXT NOT NULL DEFAULT '',
                filing_date_iso TEXT,
                result_type TEXT,
                pdf_url TEXT,
                filing_url TEXT,
                exchange TEXT NOT NULL DEFAULT 'NSE',
                unit TEXT DEFAULT 'Amount in ₹ Crores',
                revenue REAL,
                revenue_cr REAL,
                revenue_prior REAL,
                revenue_yoy REAL,
                revenue_yoy_pct REAL,
                revenue_qoq_pct REAL,
                ebitda REAL,
                ebitda_prior REAL,
                ebitda_yoy REAL,
                ebitda_yoy_pct REAL,
                ebitda_qoq_pct REAL,
                opm_pct REAL,
                pat REAL,
                pat_cr REAL,
                pat_prior REAL,
                pat_yoy REAL,
                pat_yoy_pct REAL,
                pat_qoq_pct REAL,
                npm_pct REAL,
                eps REAL,
                eps_prior REAL,
                eps_yoy REAL,
                eps_yoy_pct REAL,
                eps_qoq_pct REAL,
                pe REAL,
                pe_pre REAL,
                market_cap REAL,
                roe REAL,
                roce REAL,
                cfo REAL,
                debt_to_equity REAL,
                price_to_book REAL,
                study_score REAL,
                is_study INTEGER,
                is_turnaround INTEGER,
                is_margin_exp INTEGER,
                is_op_leverage INTEGER,
                is_high_growth INTEGER,
                opm_bps_yoy REAL,
                leverage_ratio REAL,
                raw_json TEXT,
                updated_at TEXT NOT NULL DEFAULT '',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(symbol, period_ended, result_type)
            );
        """)

        # 6. Corporate Deals Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS corporate_deals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                deal_date TEXT NOT NULL,
                deal_type TEXT NOT NULL,     -- BULK, BLOCK
                symbol TEXT NOT NULL,
                client_name TEXT,
                side TEXT,                   -- BUY, SELL
                quantity INTEGER,
                price REAL,
                value_cr REAL,
                exchange TEXT,
                updated_at TEXT NOT NULL
            );
        """)

        # 7. Filings Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS filings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                filing_date TEXT NOT NULL,
                category TEXT,
                headline TEXT,
                url TEXT,
                exchange TEXT,
                updated_at TEXT NOT NULL
            );
        """)

        # 8. Watchlists Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS watchlists (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT UNIQUE NOT NULL,
                created_at TEXT NOT NULL
            );
        """)

        # 9. Watchlist Items Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS watchlist_items (
                watchlist_id INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                notes TEXT,
                added_at TEXT NOT NULL,
                PRIMARY KEY (watchlist_id, symbol),
                FOREIGN KEY (watchlist_id) REFERENCES watchlists(id) ON DELETE CASCADE
            );
        """)

        # 10. Portfolios Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS portfolios (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT UNIQUE NOT NULL,
                created_at TEXT NOT NULL
            );
        """)

        # 11. Portfolio Holdings Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS portfolio_holdings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                portfolio_id INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                quantity REAL NOT NULL,
                avg_price REAL NOT NULL,
                added_at TEXT NOT NULL,
                FOREIGN KEY (portfolio_id) REFERENCES portfolios(id) ON DELETE CASCADE
            );
        """)

        # 12. Cache Key-Value Store
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS cache_kv (
                cache_key TEXT PRIMARY KEY,
                payload_json TEXT NOT NULL,
                source TEXT NOT NULL,
                as_of TEXT NOT NULL,
                expires_at TEXT NOT NULL
            );
        """)

        # 13. Sync Log Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sync_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_name TEXT NOT NULL,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                status TEXT NOT NULL,        -- RUNNING, SUCCESS, PARTIAL, FAILED
                rows_updated INTEGER DEFAULT 0,
                error_message TEXT
            );
        """)

        # Essential Indexes for Sub-Millisecond Filtering
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_symbols_isin ON symbols(isin);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_symbols_sec_ind ON symbols(sector, basic_industry);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_symbols_name ON symbols(company_name);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_idx_const ON index_constituents(index_name);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_eod_trade_date ON eod_bhavcopy(trade_date DESC);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_adj_trade_date ON adjusted_ohlcv(trade_date DESC);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_adj_sym_date ON adjusted_ohlcv(symbol, trade_date DESC);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_deals_sym_date ON corporate_deals(symbol, deal_date DESC);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_filings_sym_date ON filings(symbol, filing_date DESC);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_cache_expires ON cache_kv(expires_at);")
        ensure_results_schemas(cursor)

        conn.commit()


# ============================================================================
# IDEMPOTENT MIGRATIONS & SEEDING
# ============================================================================

def run_migrations():
    """
    Executes idempotent migration from legacy flat JSON and SQLite files:
    - watchlists.json -> watchlists & watchlist_items (backs up to data/backups/)
    - portfolios.json -> portfolios & portfolio_holdings (backs up to data/backups/)
    - nse_master.json -> symbols
    - ind_nifty*.csv -> index_constituents
    - constituents_valuation.json & sme_fundamentals.json -> fundamentals & symbols
    - market_cache.db (daily_bars) -> adjusted_ohlcv
    - deals.db -> corporate_deals
    - Removes index_cache_BSE-AUTO.json
    """
    init_db()
    with _DB_LOCK, closing(get_db_connection()) as conn:
        cursor = conn.cursor()
        now_iso = datetime.now().isoformat()

        # 1. Migrate watchlists.json
        wl_path = Path("watchlists.json")
        if wl_path.exists():
            try:
                # Backup
                backup_target = get_backups_dir() / f"watchlists_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
                shutil.copy2(wl_path, backup_target)
                logger.info(f"Backed up watchlists.json to {backup_target}")

                with open(wl_path, "r", encoding="utf-8") as f:
                    wl_data = json.load(f)

                if isinstance(wl_data, list):
                    for wl in wl_data:
                        name = wl.get("name") or wl.get("id") or "Default Watchlist"
                        created_at = wl.get("created_at") or now_iso
                        cursor.execute("INSERT OR IGNORE INTO watchlists (name, created_at) VALUES (?, ?)", (name, created_at))
                        cursor.execute("SELECT id FROM watchlists WHERE name = ?", (name,))
                        row = cursor.fetchone()
                        if row:
                            wl_id = row["id"]
                            symbols = wl.get("symbols") or []
                            for sym in symbols:
                                s_clean = sym.strip().upper()
                                cursor.execute("""
                                    INSERT OR REPLACE INTO watchlist_items (watchlist_id, symbol, notes, added_at)
                                    VALUES (?, ?, ?, ?)
                                """, (wl_id, s_clean, wl.get("description"), now_iso))
                conn.commit()
                logger.info("Migrated watchlists.json into SQLite successfully.")
            except Exception as e:
                logger.error(f"Error migrating watchlists.json: {e}")

        # 2. Migrate portfolios.json
        pf_path = Path("portfolios.json")
        if pf_path.exists():
            try:
                backup_target = get_backups_dir() / f"portfolios_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
                shutil.copy2(pf_path, backup_target)
                logger.info(f"Backed up portfolios.json to {backup_target}")

                with open(pf_path, "r", encoding="utf-8") as f:
                    pf_data = json.load(f)

                if isinstance(pf_data, list):
                    for pf in pf_data:
                        name = pf.get("name") or pf.get("id") or "Main Portfolio"
                        created_at = pf.get("created_at") or now_iso
                        cursor.execute("INSERT OR IGNORE INTO portfolios (name, created_at) VALUES (?, ?)", (name, created_at))
                        cursor.execute("SELECT id FROM portfolios WHERE name = ?", (name,))
                        row = cursor.fetchone()
                        if row:
                            pf_id = row["id"]
                            holdings = pf.get("holdings") or []
                            for h in holdings:
                                sym = (h.get("symbol") or "").strip().upper()
                                if not sym:
                                    continue
                                qty = float(h.get("qty") or h.get("quantity") or 0.0)
                                avg_p = float(h.get("avg_price") or h.get("price") or 0.0)
                                added_at = h.get("purchase_date") or now_iso
                                cursor.execute("""
                                    INSERT INTO portfolio_holdings (portfolio_id, symbol, quantity, avg_price, added_at)
                                    VALUES (?, ?, ?, ?, ?)
                                """, (pf_id, sym, qty, avg_p, added_at))
                conn.commit()
                logger.info("Migrated portfolios.json into SQLite successfully.")
            except Exception as e:
                logger.error(f"Error migrating portfolios.json: {e}")

        # 3. Seed Symbols from nse_master.json
        master_path = Path("nse_master.json")
        if not master_path.exists():
            master_path = app_paths.get_bundle_path("nse_master.json")
        if master_path.exists():
            try:
                cursor.execute("SELECT count(*) as cnt FROM symbols;")
                if cursor.fetchone()["cnt"] == 0:
                    with open(master_path, "r", encoding="utf-8") as f:
                        master_data = json.load(f)
                    if isinstance(master_data, list):
                        for item in master_data:
                            sym = (item.get("symbol") or "").strip().upper()
                            if not sym:
                                continue
                            name = item.get("name") or sym
                            isin = item.get("isin")
                            series = item.get("series") or "EQ"
                            segment = "SME" if series in ("SM", "ST") or "-SM" in sym else "MAINBOARD"
                            sector = item.get("sector")
                            industry = item.get("industry")
                            basic_ind = item.get("basic_industry")
                            lot = item.get("lot_size")
                            cursor.execute("""
                                INSERT OR REPLACE INTO symbols (symbol, isin, company_name, series, segment, sector, industry, basic_industry, lot_size, is_active, updated_at)
                                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                            """, (sym, isin, name, series, segment, sector, industry, basic_ind, lot, now_iso))
                    conn.commit()
                    logger.info("Seeded symbols table from nse_master.json.")
            except Exception as e:
                logger.error(f"Error seeding symbols from nse_master.json: {e}")

        # 4. Seed Index Constituents from local CSVs
        for idx_file, idx_name in [
            ("ind_nifty500list.csv", "NIFTY 500"),
            ("ind_nifty100list.csv", "NIFTY 100"),
            ("ind_niftymidcap100list.csv", "NIFTY MIDCAP 100")
        ]:
            p = Path(idx_file)
            if not p.exists():
                p = app_paths.get_bundle_path(idx_file)
            if p.exists():
                try:
                    import pandas as pd
                    df = pd.read_csv(p)
                    sym_col = "Symbol" if "Symbol" in df.columns else df.columns[0]
                    for _, row in df.iterrows():
                        s = str(row[sym_col]).strip().upper()
                        cursor.execute("""
                            INSERT OR IGNORE INTO index_constituents (index_name, symbol, weight, as_of_date)
                            VALUES (?, ?, NULL, ?)
                        """, (idx_name, s, now_iso[:10]))
                    conn.commit()
                except Exception as e:
                    logger.debug(f"Error seeding {idx_name} constituents: {e}")

        # 5. Seed Fundamentals from constituents_valuation.json & sme_fundamentals.json
        val_path = Path("constituents_valuation.json")
        if val_path.exists():
            try:
                with open(val_path, "r", encoding="utf-8") as f:
                    val_data = json.load(f)
                if isinstance(val_data, dict):
                    for sym, v in val_data.items():
                        s_clean = sym.replace(".NS", "").replace(".BO", "").strip().upper()
                        mcap = float(v.get("mcapCr") or 0.0) if v.get("mcapCr") is not None else None
                        pe = float(v.get("pe") or 0.0) if v.get("pe") is not None else None
                        pb = float(v.get("pb") or 0.0) if v.get("pb") is not None else None
                        ev_ebitda = float(v.get("evToEbitda") or 0.0) if v.get("evToEbitda") is not None else None
                        roe = float(v.get("roe") or 0.0) if v.get("roe") is not None else None
                        roce = float(v.get("roce") or 0.0) if v.get("roce") is not None else None
                        cursor.execute("""
                            INSERT OR REPLACE INTO fundamentals (symbol, market_cap_cr, pe, pb, ev_ebitda, roe, roce, source, as_of, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, 'constituents_valuation', ?, ?)
                        """, (s_clean, mcap, pe, pb, ev_ebitda, roe, roce, now_iso[:10], now_iso))
                        # Also update sector/industry in symbols if present
                        sec = v.get("sector")
                        ind = v.get("industry")
                        if sec or ind:
                            cursor.execute("""
                                UPDATE symbols SET sector = COALESCE(sector, ?), industry = COALESCE(industry, ?) WHERE symbol = ?
                            """, (sec, ind, s_clean))
                    conn.commit()
                    logger.info("Imported valuation data from constituents_valuation.json.")
            except Exception as e:
                logger.error(f"Error importing constituents_valuation.json: {e}")

        # Enrich symbols and fundamentals from universe constituents
        try:
            import breadth_service
            u_stocks = breadth_service._load_universe_constituents()
            for s in u_stocks:
                sym = s.get("cleanSymbol") or s.get("symbol", "").replace(".NS", "").replace(".BO", "").strip().upper()
                sec = s.get("sector")
                ind = s.get("industry")
                mcap = s.get("mcapCr")
                pe = s.get("pe")
                roe = s.get("roe")
                cursor.execute("""
                    UPDATE symbols 
                    SET sector = COALESCE(?, sector), industry = COALESCE(?, industry)
                    WHERE symbol IN (?, ?, ?)
                """, (sec, ind, sym, f"{sym}.NS", f"{sym}.BO"))
                cursor.execute("""
                    INSERT INTO fundamentals (symbol, market_cap_cr, pe, roe, source, as_of, updated_at)
                    VALUES (?, ?, ?, ?, 'universe_constituents', ?, ?)
                    ON CONFLICT(symbol) DO UPDATE SET
                        market_cap_cr = COALESCE(excluded.market_cap_cr, fundamentals.market_cap_cr),
                        pe = COALESCE(excluded.pe, fundamentals.pe),
                        roe = COALESCE(excluded.roe, fundamentals.roe),
                        updated_at = excluded.updated_at
                """, (sym, mcap, pe, roe, now_iso[:10], now_iso))
            conn.commit()
        except Exception as e:
            logger.debug(f"Enrichment from universe constituents: {e}")

        # 6. Migrate Bars from market_cache.db into adjusted_ohlcv
        mc_path = Path("market_cache.db")
        if mc_path.exists():
            try:
                cursor.execute("SELECT count(*) as cnt FROM adjusted_ohlcv;")
                if cursor.fetchone()["cnt"] == 0:
                    mconn = sqlite3.connect(str(mc_path))
                    mcur = mconn.cursor()
                    mcur.execute("SELECT symbol, bar_date, open, high, low, close, volume FROM daily_bars")
                    bars = mcur.fetchall()
                    mconn.close()
                    if bars:
                        cursor.executemany("""
                            INSERT OR REPLACE INTO adjusted_ohlcv (symbol, trade_date, adj_open, adj_high, adj_low, adj_close, volume, source, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, 'market_cache', ?)
                        """, [(b[0], b[1], b[2], b[3], b[4], b[5], int(b[6] or 0), now_iso) for b in bars])
                        conn.commit()
                        logger.info(f"Migrated {len(bars)} historical bars from market_cache.db to adjusted_ohlcv.")
            except Exception as e:
                logger.error(f"Error migrating bars from market_cache.db: {e}")

        # 7. Migrate Deals from deals.db into corporate_deals
        deals_path = Path("deals.db")
        if deals_path.exists():
            try:
                cursor.execute("SELECT count(*) as cnt FROM corporate_deals;")
                if cursor.fetchone()["cnt"] == 0:
                    dconn = sqlite3.connect(str(deals_path))
                    dcur = dconn.cursor()
                    dcur.execute("SELECT COALESCE(iso_date, date), deal_type, symbol, client_name, buy_sell, quantity, price, value_cr, exchange FROM deals")
                    deals = dcur.fetchall()
                    dconn.close()
                    if deals:
                        cursor.executemany("""
                            INSERT INTO corporate_deals (deal_date, deal_type, symbol, client_name, side, quantity, price, value_cr, exchange, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """, [(d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7], d[8], now_iso) for d in deals])
                        conn.commit()
                        logger.info(f"Migrated {len(deals)} deals from deals.db to corporate_deals.")
            except Exception as e:
                logger.error(f"Error migrating deals.db: {e}")

        # 8. Clean up stray index_cache_BSE-AUTO.json
        stray = Path("index_cache_BSE-AUTO.json")
        if stray.exists():
            try:
                stray.unlink()
                logger.info("Deleted stray index_cache_BSE-AUTO.json")
            except Exception as e:
                logger.warning(f"Could not delete index_cache_BSE-AUTO.json: {e}")

        # 9. Migrate quarterly_results from results.db
        results_db_path = Path("results.db")
        if results_db_path.exists():
            try:
                cursor.execute("SELECT count(*) as cnt FROM quarterly_results;")
                if cursor.fetchone()["cnt"] == 0:
                    rconn = sqlite3.connect(str(results_db_path))
                    rcur = rconn.cursor()
                    rcur.execute("""
                        SELECT symbol, company, quarter, period_date, COALESCE(filing_date_iso, filing_date),
                               pdf_url, revenue, revenue_yoy_pct, pat, pat_yoy_pct, eps, exchange
                        FROM quarterly_results
                    """)
                    rrows = rcur.fetchall()
                    rconn.close()
                    for r in rrows:
                        sym = str(r[0]).strip().upper()
                        comp = str(r[1]) if r[1] else sym
                        quarter = str(r[2]) if r[2] else "Latest"
                        period = str(r[3]) if r[3] else quarter
                        fdate = str(r[4]) if r[4] else now_iso
                        purl = str(r[5]) if r[5] else None
                        rev = float(r[6]) if r[6] is not None else None
                        rev_yoy = float(r[7]) if r[7] is not None else None
                        pat = float(r[8]) if r[8] is not None else None
                        pat_yoy = float(r[9]) if r[9] is not None else None
                        eps = float(r[10]) if r[10] is not None else None
                        exch = str(r[11]) if r[11] else "NSE"
                        cursor.execute("""
                            INSERT OR REPLACE INTO quarterly_results (
                                symbol, company_name, quarter_label, period_ended, filing_date,
                                result_type, revenue_cr, revenue_yoy_pct, pat_cr, pat_yoy_pct, eps,
                                filing_url, exchange, updated_at
                            ) VALUES (?, ?, ?, ?, ?, 'Consolidated', ?, ?, ?, ?, ?, ?, ?, ?)
                        """, (sym, comp, quarter, period, fdate, rev, rev_yoy, pat, pat_yoy, eps, purl, exch, now_iso))
                    conn.commit()
                    logger.info(f"Migrated {len(rrows)} rows from results.db into quarterly_results.")
            except Exception as e:
                logger.error(f"Error migrating results.db: {e}")

        # 10. Migrate technical_snapshot from market_cache.db & adjusted_ohlcv
        mc_path = Path("market_cache.db")
        if mc_path.exists():
            try:
                cursor.execute("SELECT count(*) as cnt FROM technical_snapshot;")
                if cursor.fetchone()["cnt"] == 0:
                    mconn = sqlite3.connect(str(mc_path))
                    mcur = mconn.cursor()
                    mcur.execute("SELECT symbol, last_bar_date, cmp, ema_20, ema_50, ema_40w, rsi_14, updated_at FROM technical_cache")
                    trows = mcur.fetchall()
                    mconn.close()
                    for r in trows:
                        sym = str(r[0]).strip().upper()
                        dt = str(r[1]) if r[1] else now_iso[:10]
                        cmp = float(r[2] or 0.0)
                        e20 = float(r[3]) if r[3] is not None else None
                        e50 = float(r[4]) if r[4] is not None else None
                        e40w = float(r[5]) if r[5] is not None else None
                        rsi = float(r[6]) if r[6] is not None else None
                        up = str(r[7]) if r[7] else now_iso
                        a20 = 1 if (cmp and e20 and cmp >= e20) else 0
                        a50 = 1 if (cmp and e50 and cmp >= e50) else 0
                        a40w = 1 if (cmp and e40w and cmp >= e40w) else 0
                        cursor.execute("""
                            INSERT OR REPLACE INTO technical_snapshot (
                                symbol, as_of_date, close, ema_20d, ema_50d, ema_40w,
                                above_20d_ema, above_50d_ema, above_40w_ema, rsi_14,
                                avg_turnover_20d_cr, updated_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1.5, ?)
                        """, (sym, dt, cmp, e20, e50, e40w, a20, a50, a40w, rsi, up))
                    conn.commit()
                    logger.info(f"Seeded {len(trows)} technical snapshots from market_cache.db.")
            except Exception as e:
                logger.error(f"Error seeding technical_snapshot from market_cache.db: {e}")


def normalize_symbol(symbol: str) -> str:
    """Normalizes an NSE/BSE symbol by stripping exchange suffixes (.NS/.BO) and uppercasing."""
    return str(symbol or "").replace(".NS", "").replace(".BO", "").strip().upper()


def get_universe_symbols(conn: sqlite3.Connection, universe_type: str = "ALL_NSE_EQ") -> List[str]:
    """
    Returns deduplicated list of uppercase equity symbols (without .NS/.BO) matching the selected universe scope:
    - ALL_NSE_EQ: Active Mainboard Equities (default)
    - ALL_NSE_PLUS_SME: Active Mainboard + SME Equities
    - LIQUID_1CR: Equities with 20-day average turnover >= ₹1 Crore
    - NIFTY_500: Nifty 500 Index constituents
    """
    cursor = conn.cursor()
    u = (universe_type or "ALL_NSE_EQ").strip().upper().replace(" ", "_")
    if u == "NIFTY_500":
        cursor.execute("SELECT DISTINCT symbol FROM index_constituents WHERE index_name = 'NIFTY 500';")
    elif u == "LIQUID_1CR":
        cursor.execute("""
            SELECT DISTINCT t.symbol 
            FROM technical_snapshot t
            JOIN symbols s
              ON REPLACE(REPLACE(UPPER(TRIM(s.symbol)), '.NS', ''), '.BO', '') =
                 REPLACE(REPLACE(UPPER(TRIM(t.symbol)), '.NS', ''), '.BO', '')
            WHERE t.avg_turnover_20d_cr >= 1.0 AND s.is_active = 1;
        """)
    elif u == "ALL_NSE_PLUS_SME":
        cursor.execute("SELECT DISTINCT symbol FROM symbols WHERE is_active = 1;")
    else:  # ALL_NSE_EQ (default)
        cursor.execute("SELECT DISTINCT symbol FROM symbols WHERE segment = 'MAINBOARD' AND is_active = 1;")
    
    rows = cursor.fetchall()
    syms = list(dict.fromkeys(normalize_symbol(r["symbol"]) for r in rows if r["symbol"]))
    if not syms and u == "NIFTY_500":
        # Fallback to symbols if index_constituents table is still populating
        cursor.execute("SELECT DISTINCT symbol FROM symbols WHERE is_active = 1 LIMIT 500;")
        syms = list(dict.fromkeys(normalize_symbol(r["symbol"]) for r in cursor.fetchall() if r["symbol"]))
    return [s for s in syms if s]


# ============================================================================
# CACHE_KV CRUD HELPERS
# ============================================================================

def get_cached_payload(cache_key: str) -> Optional[Dict[str, Any]]:
    """Retrieves an unexpired cached payload from cache_kv."""
    now_iso = datetime.now().isoformat()
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT payload_json, expires_at FROM cache_kv WHERE cache_key = ?", (cache_key,))
        row = cursor.fetchone()
        if row and row["expires_at"] > now_iso:
            try:
                return json.loads(row["payload_json"])
            except Exception:
                return None
    return None


def set_cached_payload(cache_key: str, payload: Any, ttl_seconds: int = 300, source: str = "internal"):
    """Saves a JSON-serializable payload into cache_kv with an explicit expiration timestamp."""
    now = datetime.now()
    now_iso = now.isoformat()
    from datetime import timedelta
    expires_at = (now + timedelta(seconds=ttl_seconds)).isoformat()
    payload_str = json.dumps(payload, default=str)

    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT OR REPLACE INTO cache_kv (cache_key, payload_json, source, as_of, expires_at)
            VALUES (?, ?, ?, ?, ?)
        """, (cache_key, payload_str, source, now_iso, expires_at))
        conn.commit()


# ============================================================================
# SYNC LOG HELPERS
# ============================================================================

def start_sync_job(job_name: str) -> int:
    """Records the start of a background synchronization job."""
    now_iso = datetime.now().isoformat()
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO sync_log (job_name, started_at, status, rows_updated)
            VALUES (?, ?, 'RUNNING', 0)
        """, (job_name, now_iso))
        conn.commit()
        return cursor.lastrowid


def finish_sync_job(job_id: int, status: str, rows_updated: int = 0, error_message: Optional[str] = None):
    """Records the completion of a background synchronization job."""
    now_iso = datetime.now().isoformat()
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE sync_log
            SET finished_at = ?, status = ?, rows_updated = ?, error_message = ?
            WHERE id = ?
        """, (now_iso, status, rows_updated, error_message, job_id))
        conn.commit()


# Run schema initialization and migration on module load
run_migrations()

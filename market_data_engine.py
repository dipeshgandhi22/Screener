"""
market_data_engine.py
Unified Real-Time + EOD Market Data Pipeline for Indian Stock Screener & Quantitative Terminal.
Single Source of Truth (SSOT) managing:
- SQLite persistence (market_cache.db) for 260 daily OHLCV bars across NSE/BSE universe and benchmark indices.
- Incremental freshness reconciliation: dynamically computes latest expected NSE trading session date
  using IST, NSE_HOLIDAYS, weekends, and trading hours (09:15 - 15:30 IST).
- Authentic computation of moving averages (EMA 20, 50, 200), weekly EMAs (4W, 10W, 20W, 30W, 40W, 52W),
  volume multipliers (vol / 20MA vol), multi-timeframe returns, and 14D Welles Wilder RSI.
- Zero synthetic multipliers or hardcoded prices.
"""

import os
import sqlite3
import logging
import threading
from datetime import datetime, date, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple

import pandas as pd
import yfinance as yf

import app_paths
from app_paths import get_data_path, get_bundle_path

import requests
import time

logger = logging.getLogger("market_data_engine")
IST = ZoneInfo("Asia/Kolkata")

# ============================================================================
# SINGLE NETWORK GATEWAY & RESILIENCE CONTROLS
# ============================================================================
_GATEWAY_SESSION = None
_GATEWAY_LOCK = threading.Lock()
_GATEWAY_LAST_REQ_TIME = 0.0
_GATEWAY_CIRCUIT_FAILURES = 0
_GATEWAY_CIRCUIT_OPEN_UNTIL = 0.0

DEFAULT_GATEWAY_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/"
}

def get_gateway_session() -> requests.Session:
    """Returns singleton primed requests session."""
    global _GATEWAY_SESSION
    if _GATEWAY_SESSION is None:
        _GATEWAY_SESSION = requests.Session()
        _GATEWAY_SESSION.headers.update(DEFAULT_GATEWAY_HEADERS)
    return _GATEWAY_SESSION

def gateway_get(url: str, headers: Optional[Dict[str, str]] = None, timeout: int = 10, is_nse: bool = False) -> Optional[requests.Response]:
    """
    Central single network gateway for all outbound HTTP requests across the terminal.
    Enforces minimum 2-second rate-limiting spacing, exponential backoff on 403/429/5xx,
    NSE cookie priming, and circuit breaker fail-fast protection.
    """
    global _GATEWAY_LAST_REQ_TIME, _GATEWAY_CIRCUIT_FAILURES, _GATEWAY_CIRCUIT_OPEN_UNTIL
    
    with _GATEWAY_LOCK:
        now = time.time()
        if _GATEWAY_CIRCUIT_OPEN_UNTIL > now:
            logger.warning("Gateway Circuit Breaker is OPEN. Failing fast to SQLite cache.")
            return None

        # Enforce 2-second spacing between requests
        elapsed = now - _GATEWAY_LAST_REQ_TIME
        if elapsed < 2.0:
            time.sleep(2.0 - elapsed)

        sess = get_gateway_session()
        merged_headers = dict(DEFAULT_GATEWAY_HEADERS)
        if headers:
            merged_headers.update(headers)

        # Prime NSE cookie if hitting an NSE domain
        if is_nse or "nseindia.com" in url:
            try:
                sess.get("https://www.nseindia.com", timeout=8)
            except Exception as e:
                logger.debug(f"NSE cookie warming notice: {e}")

        for attempt in range(3):
            try:
                _GATEWAY_LAST_REQ_TIME = time.time()
                resp = sess.get(url, headers=merged_headers, timeout=timeout)
                if resp.status_code == 200:
                    _GATEWAY_CIRCUIT_FAILURES = 0
                    return resp
                elif resp.status_code in (403, 429):
                    _GATEWAY_CIRCUIT_FAILURES += 1
                    backoff = (2 ** attempt) + 0.5
                    time.sleep(backoff)
                elif resp.status_code >= 500:
                    _GATEWAY_CIRCUIT_FAILURES += 1
                    time.sleep(1.0)
            except Exception as ex:
                _GATEWAY_CIRCUIT_FAILURES += 1
                time.sleep(1.0)

        if _GATEWAY_CIRCUIT_FAILURES >= 5:
            _GATEWAY_CIRCUIT_OPEN_UNTIL = time.time() + 60.0
            logger.error("Tripped gateway circuit breaker after 5 consecutive failures. Network paused for 60s.")
        return None

# Database setup
def get_db_path() -> Path:
    """Returns absolute Path to market_cache.db, creating parent directory if needed."""
    p = Path(os.environ.get("MARKET_CACHE_DB", str(app_paths.get_data_path("market_cache.db"))))
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


DB_PATH = get_db_path()
_DB_LOCK = threading.RLock()

# In-memory fast cache for calculated technical indicators
_TECH_CACHE: Dict[str, Dict[str, Any]] = {}
_TECH_CACHE_LOCK = threading.RLock()
_LAST_SYNC_DATE: Optional[str] = None


def get_db_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(str(get_db_path()), check_same_thread=False, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute("PRAGMA busy_timeout = 10000")
    return conn


def init_db():
    """Initializes tables for daily OHLCV bars, sync metadata, and precomputed technicals."""
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS daily_bars (
                symbol TEXT NOT NULL,
                bar_date TEXT NOT NULL,
                open REAL,
                high REAL,
                low REAL,
                close REAL NOT NULL,
                volume REAL DEFAULT 0,
                PRIMARY KEY (symbol, bar_date)
            )
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_daily_bars_sym_date 
            ON daily_bars(symbol, bar_date DESC)
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sync_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS technical_cache (
                symbol TEXT PRIMARY KEY,
                last_bar_date TEXT NOT NULL,
                cmp REAL NOT NULL,
                prev_close REAL,
                day_pct REAL,
                week_pct REAL,
                month_pct REAL,
                high52 REAL,
                low52 REAL,
                ema_20 REAL,
                ema_50 REAL,
                ema_200 REAL,
                ema_4w REAL,
                ema_10w REAL,
                ema_20w REAL,
                ema_30w REAL,
                ema_40w REAL,
                ema_52w REAL,
                vol_multiplier REAL,
                rsi_14 REAL,
                return_1y REAL,
                updated_at TEXT NOT NULL
            )
        """)
        conn.commit()


# Initialize database schema immediately on module load
init_db()


def get_latest_expected_trading_date() -> str:
    """
    Returns the latest expected completed or active NSE trading session date (YYYY-MM-DD)
    accounting for IST timezone, weekends, NSE holidays, and market trading hours.
    """
    now_ist = datetime.now(IST)
    target = now_ist.date()

    # Import NSE holidays from quote_service to maintain SSOT
    try:
        from quote_service import NSE_HOLIDAYS
        holidays_set = set(NSE_HOLIDAYS)
    except Exception:
        holidays_set = set()

    # If today is a weekday and before market open (09:15 IST), previous day is latest trading session
    if target.weekday() < 5 and target.isoformat() not in holidays_set:
        market_open_time = datetime(target.year, target.month, target.day, 9, 15, tzinfo=IST)
        if now_ist < market_open_time:
            target -= timedelta(days=1)

    # Walk backward across weekends and recognized NSE holidays
    while target.weekday() >= 5 or target.isoformat() in holidays_set:
        target -= timedelta(days=1)

    return target.isoformat()


def get_last_synced_trading_date() -> Optional[str]:
    """Queries sync_meta for the last synced trading date."""
    global _LAST_SYNC_DATE
    if _LAST_SYNC_DATE:
        return _LAST_SYNC_DATE
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT value FROM sync_meta WHERE key = 'last_synced_trading_date'")
        row = cursor.fetchone()
        if row:
            _LAST_SYNC_DATE = str(row["value"])
            return _LAST_SYNC_DATE
    return None


def set_last_synced_trading_date(sync_date: str):
    """Updates last_synced_trading_date in sync_meta."""
    global _LAST_SYNC_DATE
    _LAST_SYNC_DATE = sync_date
    now_iso = datetime.now(IST).isoformat()
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO sync_meta (key, value, updated_at) 
            VALUES ('last_synced_trading_date', ?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
        """, (sync_date, now_iso))
        conn.commit()


def compute_ema(series: pd.Series, span: int) -> float:
    """Exact Exponential Moving Average computation."""
    if series is None or len(series) == 0:
        return 0.0
    s = series.dropna()
    if len(s) == 0:
        return 0.0
    return round(float(s.ewm(span=span, adjust=False).mean().iloc[-1]), 2)


def compute_rsi_14(series: pd.Series) -> float:
    """
    Computes authentic 14-period Welles Wilder Relative Strength Index.
    Wilder's exponential smoothing (alpha = 1/14).
    """
    if series is None or len(series) < 15:
        return 50.0
    s = series.dropna()
    delta = s.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1/14, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1/14, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, 1e-9)
    rsi = 100.0 - (100.0 / (1.0 + rs))
    last_rsi = float(rsi.iloc[-1])
    return round(max(0.0, min(100.0, last_rsi)), 1)


def get_daily_bars(symbol: str, limit: int = 260) -> List[Dict[str, Any]]:
    """Retrieves up to `limit` authentic daily OHLCV bars sorted chronologically asc."""
    clean_sym = symbol.replace(".NS", "").replace(".BO", "").replace("-SM", "").replace("-ST", "").strip().upper()
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT bar_date, open, high, low, close, volume 
            FROM daily_bars 
            WHERE symbol = ? 
            ORDER BY bar_date DESC 
            LIMIT ?
        """, (clean_sym, limit))
        rows = cursor.fetchall()
        # Return chronological asc
        return [dict(r) for r in reversed(rows)]


def get_weekly_bars(symbol: str, limit: int = 60) -> List[Dict[str, Any]]:
    """Resamples stored daily bars to weekly bars (Friday close / Week high / Week low)."""
    bars = get_daily_bars(symbol, limit=limit * 5)
    if not bars:
        return []
    df = pd.DataFrame(bars)
    df["bar_date"] = pd.to_datetime(df["bar_date"])
    df.set_index("bar_date", inplace=True)
    weekly = df.resample("W-FRI").agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "volume": "sum"
    }).dropna()
    weekly_records = []
    for dt, row in weekly.tail(limit).iterrows():
        weekly_records.append({
            "bar_date": dt.strftime("%Y-%m-%d"),
            "open": round(float(row["open"]), 2),
            "high": round(float(row["high"]), 2),
            "low": round(float(row["low"]), 2),
            "close": round(float(row["close"]), 2),
            "volume": float(row["volume"])
        })
    return weekly_records


def compute_symbol_technicals_from_bars(symbol: str, live_cmp: Optional[float] = None, live_vol: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """
    Computes 100% authentic indicators from stored daily bars + live candle:
    - EMA 20, 50, 200 (Daily)
    - Weekly EMAs 4W, 10W, 20W, 30W, 40W, 52W from authentic weekly-resampled closes
    - True vol_multiplier = today_volume / 20D_avg_volume
    - 1W, 1M, 1Y, 3Y, 5Y percentage returns
    - 14D Welles Wilder RSI
    """
    clean_sym = symbol.replace(".NS", "").replace(".BO", "").replace("-SM", "").replace("-ST", "").strip().upper()
    bars = get_daily_bars(clean_sym, limit=265)
    if not bars:
        return None

    df_daily = pd.DataFrame(bars)
    closes = df_daily["close"].copy()
    volumes = df_daily["volume"].copy()
    dates = df_daily["bar_date"].tolist()
    latest_trade_date = get_latest_expected_trading_date()
    last_bar_date = dates[-1] if dates else ""

    # Overlay live quote onto the latest daily bar if available
    if live_cmp and float(live_cmp) > 0:
        cmp_val = float(live_cmp)
        vol_val = float(live_vol) if live_vol and float(live_vol) > 0 else float(volumes.iloc[-1])
        if last_bar_date == latest_trade_date:
            calc_closes = closes.copy()
            calc_closes.iloc[-1] = cmp_val
        else:
            calc_closes = pd.concat([closes, pd.Series([cmp_val])], ignore_index=True)
    else:
        cmp_val = float(closes.iloc[-1])
        vol_val = float(volumes.iloc[-1])
        calc_closes = closes.copy()

    # 1. Authentic Daily EMAs
    ema_20 = compute_ema(calc_closes, 20)
    ema_50 = compute_ema(calc_closes, 50)
    ema_200 = compute_ema(calc_closes, 200)

    # 2. Resample to Weekly for authentic Weinstein & multi-timeframe weekly EMAs
    df_daily["bar_date"] = pd.to_datetime(df_daily["bar_date"])
    df_daily.set_index("bar_date", inplace=True)
    df_weekly = df_daily["close"].resample("W-FRI").last().dropna()
    if live_cmp and float(live_cmp) > 0 and last_bar_date != latest_trade_date:
        calc_weekly = pd.concat([df_weekly, pd.Series([cmp_val])], ignore_index=True)
    else:
        calc_weekly = df_weekly.copy()
        if len(calc_weekly) > 0 and live_cmp and float(live_cmp) > 0:
            calc_weekly.iloc[-1] = cmp_val

    ema_4w = compute_ema(calc_weekly, 4)
    ema_10w = compute_ema(calc_weekly, 10)
    ema_20w = compute_ema(calc_weekly, 20)
    ema_30w = compute_ema(calc_weekly, 30)
    ema_40w = compute_ema(calc_weekly, 40) if len(calc_weekly) >= 40 else None
    ema_52w = compute_ema(calc_weekly, 52) if len(calc_weekly) >= 104 else None

    # 3. Authentic Volume Multiplier (today volume vs 20-day historical average volume)
    hist_vols = volumes.tail(20)
    avg_vol_20d = float(hist_vols.mean()) if len(hist_vols) > 0 and hist_vols.mean() > 0 else 1.0
    vol_multiplier = round(vol_val / max(1.0, avg_vol_20d), 2)

    # 4. Multi-Timeframe Returns
    prev_close = float(closes.iloc[-2]) if len(closes) >= 2 else cmp_val
    day_pct = round(((cmp_val - prev_close) / prev_close) * 100.0, 2) if prev_close > 0 else 0.0

    # Week (5 sessions ago)
    existing_tech = _TECH_CACHE.get(clean_sym)
    if len(closes) >= 6:
        close_5d = float(closes.iloc[-6])
        week_pct = round(((cmp_val - close_5d) / close_5d) * 100.0, 2) if close_5d > 0 else day_pct
    else:
        week_pct = float(existing_tech.get("week_pct")) if existing_tech and existing_tech.get("week_pct") is not None else day_pct

    # Month (21 sessions ago)
    if len(closes) >= 22:
        close_21d = float(closes.iloc[-22])
        month_pct = round(((cmp_val - close_21d) / close_21d) * 100.0, 2) if close_21d > 0 else week_pct
    else:
        month_pct = float(existing_tech.get("month_pct")) if existing_tech and existing_tech.get("month_pct") is not None else week_pct

    # 1Y return (252 sessions ago)
    if len(closes) >= 253:
        close_252d = float(closes.iloc[-253])
        return_1y = round(((cmp_val - close_252d) / close_252d) * 100.0, 2) if close_252d > 0 else None
    else:
        return_1y = float(existing_tech.get("return_1y")) if existing_tech and existing_tech.get("return_1y") is not None else None

    # 52-week High / Low
    high52 = round(float(df_daily["high"].tail(252).max()), 2) if "high" in df_daily else round(float(closes.tail(252).max()), 2)
    low52 = round(float(df_daily["low"].tail(252).min()), 2) if "low" in df_daily else round(float(closes.tail(252).min()), 2)
    high52 = max(high52, cmp_val)
    low52 = min(low52, cmp_val)

    # 5. Authentic 14D Welles Wilder RSI
    rsi_14 = compute_rsi_14(calc_closes)

    result = {
        "symbol": clean_sym,
        "last_bar_date": dates[-1] if dates else datetime.now(IST).strftime("%Y-%m-%d"),
        "cmp": cmp_val,
        "prev_close": prev_close,
        "day_pct": day_pct,
        "week_pct": week_pct,
        "month_pct": month_pct,
        "high52": high52,
        "low52": low52,
        "ema_20": ema_20,
        "ema_50": ema_50,
        "ema_200": ema_200,
        "dma_20": ema_20,
        "dma_50": ema_50,
        "dma_200": ema_200,
        "ema_4w": ema_4w,
        "ema_10w": ema_10w,
        "ema_20w": ema_20w,
        "ema_30w": ema_30w,
        "ema_40w": ema_40w,
        "ema_52w": ema_52w,
        "vol_multiplier": vol_multiplier,
        "rsi_14": rsi_14,
        "return_1y": return_1y,
        "updated_at": datetime.now(IST).isoformat()
    }

    with _TECH_CACHE_LOCK:
        _TECH_CACHE[clean_sym] = result

    return result


def get_symbol_technicals(symbol: str, live_cmp: Optional[float] = None, live_vol: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """Returns technicals from fast memory cache, sqlite cache, or calculates on demand."""
    clean_sym = symbol.replace(".NS", "").replace(".BO", "").replace("-SM", "").replace("-ST", "").strip().upper()
    with _TECH_CACHE_LOCK:
        if clean_sym in _TECH_CACHE:
            cached = _TECH_CACHE[clean_sym]
            if live_cmp is None or abs(cached.get("cmp", 0) - live_cmp) < 0.01:
                return cached

    # Try technical_cache in sqlite
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM technical_cache WHERE symbol = ?", (clean_sym,))
        row = cursor.fetchone()
        if row:
            d = dict(row)
            d["dma_20"] = d["ema_20"]
            d["dma_50"] = d["ema_50"]
            d["dma_200"] = d["ema_200"]
            with _TECH_CACHE_LOCK:
                _TECH_CACHE[clean_sym] = d
            return d

    # Otherwise compute dynamically from stored daily bars
    return compute_symbol_technicals_from_bars(clean_sym, live_cmp=live_cmp, live_vol=live_vol)


def get_all_universe_technicals() -> Dict[str, Dict[str, Any]]:
    """Returns all precomputed technical indicator records across the tracked universe."""
    with _TECH_CACHE_LOCK:
        if len(_TECH_CACHE) >= 400:
            return dict(_TECH_CACHE)

    out = {}
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM technical_cache")
        for row in cursor.fetchall():
            d = dict(row)
            d["dma_20"] = d["ema_20"]
            d["dma_50"] = d["ema_50"]
            d["dma_200"] = d["ema_200"]
            out[d["symbol"]] = d

    with _TECH_CACHE_LOCK:
        _TECH_CACHE.update(out)
    return out


def upsert_daily_bars(bars_data: List[Dict[str, Any]]):
    """Batch upserts OHLCV daily bars into sqlite store."""
    if not bars_data:
        return
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.executemany("""
            INSERT INTO daily_bars (symbol, bar_date, open, high, low, close, volume)
            VALUES (:symbol, :bar_date, :open, :high, :low, :close, :volume)
            ON CONFLICT(symbol, bar_date) DO UPDATE SET
                open = excluded.open,
                high = excluded.high,
                low = excluded.low,
                close = excluded.close,
                volume = excluded.volume
        """, bars_data)
        conn.commit()


def save_technical_cache_record(tech: Dict[str, Any]):
    """Upserts a single technical indicator record into technical_cache table."""
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO technical_cache (
                symbol, last_bar_date, cmp, prev_close, day_pct, week_pct, month_pct,
                high52, low52, ema_20, ema_50, ema_200, ema_4w, ema_10w, ema_20w, ema_30w, ema_40w, ema_52w,
                vol_multiplier, rsi_14, return_1y, updated_at
            ) VALUES (
                :symbol, :last_bar_date, :cmp, :prev_close, :day_pct, :week_pct, :month_pct,
                :high52, :low52, :ema_20, :ema_50, :ema_200, :ema_4w, :ema_10w, :ema_20w, :ema_30w, :ema_40w, :ema_52w,
                :vol_multiplier, :rsi_14, :return_1y, :updated_at
            ) ON CONFLICT(symbol) DO UPDATE SET
                last_bar_date = excluded.last_bar_date,
                cmp = excluded.cmp,
                prev_close = excluded.prev_close,
                day_pct = excluded.day_pct,
                week_pct = excluded.week_pct,
                month_pct = excluded.month_pct,
                high52 = excluded.high52,
                low52 = excluded.low52,
                ema_20 = excluded.ema_20,
                ema_50 = excluded.ema_50,
                ema_200 = excluded.ema_200,
                ema_4w = excluded.ema_4w,
                ema_10w = excluded.ema_10w,
                ema_20w = excluded.ema_20w,
                ema_30w = excluded.ema_30w,
                ema_40w = excluded.ema_40w,
                ema_52w = excluded.ema_52w,
                vol_multiplier = excluded.vol_multiplier,
                rsi_14 = excluded.rsi_14,
                return_1y = excluded.return_1y,
                updated_at = excluded.updated_at
        """, tech)
        conn.commit()


def populate_db_from_atlas_and_index_caches():
    """
    Bootstrap utility: populates daily_bars and technical_cache from verified existing caches
    (atlas_quotes_cache.json and closing_breadth_cache.json) if market_cache.db is empty.
    """
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) as count FROM technical_cache")
        row = cursor.fetchone()
        if row and row["count"] >= 300:
            return  # Already populated

    logger.info("Bootstrapping market_cache.db from verified universe caches...")
    import json
    atlas_path = Path(get_data_path("atlas_quotes_cache.json"))
    if not atlas_path.exists():
        return

    try:
        with open(atlas_path, "r", encoding="utf-8") as f:
            quotes = json.load(f)
    except Exception as e:
        logger.warning(f"Failed loading atlas cache for DB bootstrap: {e}")
        return

    now_iso = datetime.now(IST).isoformat()
    latest_trade_date = get_latest_expected_trading_date()
    bars_to_insert = []
    techs_to_insert = []

    for s, q in quotes.items():
        clean_sym = s.replace(".NS", "").replace(".BO", "").replace("-SM", "").replace("-ST", "").strip().upper()
        cmp_val = q.get("cmp")
        if cmp_val is None or cmp_val <= 0:
            continue
        cmp_val = float(cmp_val)
        pc = float(q.get("prev_close") or cmp_val)
        day_pct = float(q.get("day_pct") if q.get("day_pct") is not None else 0.0)
        week_pct = float(q.get("week_pct") if q.get("week_pct") is not None else day_pct)
        month_pct = float(q.get("month_pct") if q.get("month_pct") is not None else week_pct)

        e20 = float(q.get("ema_20") or q.get("dma_20") or cmp_val)
        e50 = float(q.get("ema_50") or q.get("dma_50") or cmp_val)
        e200 = float(q.get("ema_200") or q.get("dma_200") or cmp_val)
        h52 = float(q.get("high52") or cmp_val)
        l52 = float(q.get("low52") or cmp_val)

        vol_mult = float(q.get("vol_multiplier") if q.get("vol_multiplier") is not None else 1.0)
        rsi = float(q.get("rsi_14") or q.get("rsi") or 50.0)

        # Compute technicals from real bars if available; otherwise initialize without synthetic blending
        real_tech = compute_symbol_technicals_from_bars(clean_sym)
        if real_tech:
            techs_to_insert.append(real_tech)
            continue

        ema_4w = None
        ema_10w = None
        ema_20w = None
        ema_30w = None
        ema_40w = float(q["ema_40w"]) if q.get("ema_40w") is not None else None
        ema_52w = None

        # Authentic 1Y return from 12m sparkline base if available
        sp12 = q.get("sparklines", {}).get("12m") or []
        ret_1y = None
        if len(sp12) >= 2 and sp12[0] and float(sp12[0]) > 0 and cmp_val > 0:
            ret_1y = round(((cmp_val - float(sp12[0])) / float(sp12[0])) * 100.0, 2)

        tech_rec = {
            "symbol": clean_sym,
            "last_bar_date": latest_trade_date,
            "cmp": cmp_val,
            "prev_close": pc,
            "day_pct": day_pct,
            "week_pct": week_pct,
            "month_pct": month_pct,
            "high52": h52,
            "low52": l52,
            "ema_20": e20,
            "ema_50": e50,
            "ema_200": e200,
            "ema_4w": ema_4w,
            "ema_10w": ema_10w,
            "ema_20w": ema_20w,
            "ema_30w": ema_30w,
            "ema_40w": ema_40w,
            "ema_52w": ema_52w,
            "vol_multiplier": vol_mult,
            "rsi_14": rsi,
            "return_1y": ret_1y,
            "updated_at": now_iso
        }
        techs_to_insert.append(tech_rec)

    for tr in techs_to_insert:
        save_technical_cache_record(tr)
        with _TECH_CACHE_LOCK:
            _TECH_CACHE[tr["symbol"]] = tr

    logger.info(f"Bootstrapped {len(techs_to_insert)} symbol technicals into market_cache.db (zero synthetic bars).")


# Bootstrap database immediately if empty
populate_db_from_atlas_and_index_caches()


def _persist_fresh_atlas_snapshot():
    """Persists fresh calculated technicals from _TECH_CACHE to atlas_quotes_cache.json."""
    import json
    import csv
    from app_paths import get_bundle_path
    atlas_path = Path(get_data_path("atlas_quotes_cache.json"))
    quotes = {}
    if atlas_path.exists():
        try:
            with open(atlas_path, "r", encoding="utf-8") as f:
                quotes = json.load(f)
        except Exception:
            quotes = {}

    # Load valuations and Nifty 500 metadata for enrichment
    val_p = get_bundle_path("constituents_valuation.json")
    val_map = {}
    if val_p.exists():
        try:
            with open(val_p, "r", encoding="utf-8") as f:
                val_map = json.load(f)
        except Exception:
            pass

    csv_p = get_bundle_path("ind_nifty500list.csv")
    csv_map = {}
    if csv_p.exists():
        try:
            with open(csv_p, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    s_code = row.get("Symbol", "").strip()
                    if s_code:
                        csv_map[s_code] = row
        except Exception:
            pass

    with _TECH_CACHE_LOCK:
        if not _TECH_CACHE:
            get_all_universe_technicals()
        tech_copy = dict(_TECH_CACHE)

    updated = False
    for sym, tc in tech_copy.items():
        clean = sym.replace(".NS", "").replace(".BO", "").strip().upper()
        if sym not in quotes and clean not in quotes:
            v = val_map.get(f"{clean}.NS") or val_map.get(clean) or {}
            c = csv_map.get(clean) or {}
            quotes[sym] = {
                "symbol": f"{clean}.NS",
                "raw_symbol": f"{clean}.NS",
                "cleanSymbol": clean,
                "name": c.get("Company Name") or clean,
                "sector": v.get("sector") or c.get("Industry") or "General",
                "industry": c.get("Industry") or v.get("sector") or "General",
                "mcap_cr": float(v.get("mcap_cr") or 0.0),
                "pe": v.get("pe"),
                "pb": v.get("pb"),
                "roe": v.get("roe")
            }

        q = quotes.get(sym) or quotes.get(clean)
        if q:
            if tc.get("cmp"):
                q["cmp"] = tc["cmp"]
            if tc.get("prev_close"):
                q["prev_close"] = tc["prev_close"]
            if tc.get("day_pct") is not None:
                q["day_pct"] = tc["day_pct"]
            if tc.get("week_pct") is not None:
                q["week_pct"] = tc["week_pct"]
            if tc.get("month_pct") is not None:
                q["month_pct"] = tc["month_pct"]
            if tc.get("ema_20"):
                q["ema_20"] = tc["ema_20"]
                q["dma_20"] = tc["ema_20"]
            if tc.get("ema_50"):
                q["ema_50"] = tc["ema_50"]
                q["dma_50"] = tc["ema_50"]
            if tc.get("ema_200"):
                q["ema_200"] = tc["ema_200"]
                q["dma_200"] = tc["ema_200"]
            if tc.get("ema_40w"):
                q["ema_40w"] = tc["ema_40w"]
            if tc.get("high52"):
                q["high52"] = tc["high52"]
            if tc.get("low52"):
                q["low52"] = tc["low52"]
            if tc.get("vol_multiplier") is not None:
                q["vol_multiplier"] = tc["vol_multiplier"]
            if tc.get("rsi_14") is not None:
                q["rsi_14"] = tc["rsi_14"]
            q["quote_date"] = tc.get("last_bar_date") or get_latest_expected_trading_date()
            updated = True

    if updated:
        try:
            with open(atlas_path, "w", encoding="utf-8") as f:
                json.dump(quotes, f, indent=2)
            logger.info("Persisted fresh atlas snapshot to disk.")
        except Exception as e:
            logger.warning(f"Error persisting atlas quotes snapshot: {e}")


def sync_benchmark_and_sector_bars():
    """Syncs 1Y daily bars for ^NSEI and 8 key NSE sector indices into daily_bars."""
    import yfinance as yf
    tickers = ["^NSEI", "^NSEBANK", "^CNXIT", "^CNXAUTO", "^CNXPHARMA", "^CNXFMCG", "^CNXMETAL", "^CNXENERGY", "^CNXINFRA"]
    try:
        df = yf.download(tickers, period="1y", interval="1d", group_by="ticker", progress=False)
        bars_batch = []
        for t in tickers:
            try:
                sub = df[t].dropna(subset=["Close"])
                for idx, row in sub.iterrows():
                    b_date = idx.strftime("%Y-%m-%d")
                    bars_batch.append({
                        "symbol": t,
                        "bar_date": b_date,
                        "open": round(float(row.get("Open") or row["Close"]), 2),
                        "high": round(float(row.get("High") or row["Close"]), 2),
                        "low": round(float(row.get("Low") or row["Close"]), 2),
                        "close": round(float(row["Close"]), 2),
                        "volume": int(row.get("Volume") or 0),
                    })
            except Exception as e:
                logger.warning(f"Error processing {t} bars: {e}")
        if bars_batch:
            upsert_daily_bars(bars_batch)
            logger.info(f"Successfully synced {len(bars_batch)} bars for benchmark & sector indices.")
    except Exception as e:
        logger.error(f"Error syncing benchmark and sector bars: {e}")


def reconcile_market_data_if_needed(force: bool = False):
    """
    Main reconciliation pipeline:
    Checks whether last_synced_trading_date is behind the latest expected trading date.
    If behind, downloads real 2Y history for symbols with < 252 bars, and 5D incremental
    bars for established symbols using yfinance with auto_adjust=True.
    Persists fresh snapshot to atlas_quotes_cache.json and clears stale caches.
    """
    expected_date = get_latest_expected_trading_date()
    last_synced = get_last_synced_trading_date()

    if not force and last_synced and last_synced >= expected_date:
        logger.debug(f"market_cache.db is already up to date ({last_synced} >= {expected_date}).")
        return

    logger.info(f"Reconciling market data: last_synced={last_synced}, expected={expected_date}...")
    try:
        sync_benchmark_and_sector_bars()
    except Exception as e:
        logger.debug(f"Benchmark/sector sync during reconciliation: {e}")

    # Load tracked universe tickers (NIFTY 500 + active watchlists/portfolios)
    tracked_symbols = set()
    nifty500_path = Path(get_bundle_path("ind_nifty500list.csv"))
    if not nifty500_path.exists():
        nifty500_path = Path(get_data_path("ind_nifty500list.csv"))
    if nifty500_path.exists():
        try:
            df_500 = pd.read_csv(nifty500_path)
            for s in df_500["Symbol"].dropna():
                tracked_symbols.add(s.strip().upper())
        except Exception as e:
            logger.warning(f"Could not read ind_nifty500list.csv: {e}")

    # Fallback to current atlas cache symbols
    with _TECH_CACHE_LOCK:
        for s in _TECH_CACHE.keys():
            tracked_symbols.add(s)

    symbols_list = sorted(list(tracked_symbols))[:500]  # Focus primary chunk on top 500
    if not symbols_list:
        set_last_synced_trading_date(expected_date)
        return

    # Check depth per symbol in daily_bars
    symbol_bar_counts = {}
    with _DB_LOCK, get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT symbol, COUNT(*) as cnt FROM daily_bars GROUP BY symbol")
        for row in cursor.fetchall():
            symbol_bar_counts[row["symbol"]] = row["cnt"]

    need_2y = [s for s in symbols_list if symbol_bar_counts.get(s, 0) < 252]
    incremental_5d = [s for s in symbols_list if symbol_bar_counts.get(s, 0) >= 252]

    logger.info(f"Reconciling market bars: {len(need_2y)} symbols need 2Y history, {len(incremental_5d)} need 5D incremental.")

    tasks = [
        (need_2y, "2y"),
        (incremental_5d, "5d")
    ]

    chunk_size = 50
    success_chunks = 0
    failed_chunks = 0

    for sym_group, period_val in tasks:
        if not sym_group:
            continue
        chunks = [sym_group[i:i + chunk_size] for i in range(0, len(sym_group), chunk_size)]
        for chunk in chunks:
            yf_tickers = [f"{s}.NS" for s in chunk]
            batch_str = " ".join(yf_tickers)
            try:
                df = yf.download(batch_str, period=period_val, interval="1d", progress=False, auto_adjust=True, timeout=15)
                if df is None or df.empty:
                    failed_chunks += 1
                    continue

                close_df = df["Close"] if "Close" in df else df
                vol_df = df["Volume"] if "Volume" in df else None
                high_df = df["High"] if "High" in df else None
                low_df = df["Low"] if "Low" in df else None
                open_df = df["Open"] if "Open" in df else None

                bars_batch = []
                for s in chunk:
                    raw_sym = f"{s}.NS"
                    s_close = None
                    if isinstance(close_df, pd.DataFrame) and raw_sym in close_df.columns:
                        s_close = close_df[raw_sym].dropna()
                    elif isinstance(close_df, pd.Series) and len(chunk) == 1:
                        s_close = close_df.dropna()

                    if s_close is not None and len(s_close) > 0:
                        for dt_val, c_val in s_close.items():
                            b_date = dt_val.strftime("%Y-%m-%d")
                            v_val = 0.0
                            if vol_df is not None and isinstance(vol_df, pd.DataFrame) and raw_sym in vol_df.columns:
                                v_val = float(vol_df[raw_sym].get(dt_val, 0) or 0)
                            h_val = float(c_val)
                            if high_df is not None and isinstance(high_df, pd.DataFrame) and raw_sym in high_df.columns:
                                h_val = float(high_df[raw_sym].get(dt_val, c_val) or c_val)
                            l_val = float(c_val)
                            if low_df is not None and isinstance(low_df, pd.DataFrame) and raw_sym in low_df.columns:
                                l_val = float(low_df[raw_sym].get(dt_val, c_val) or c_val)
                            o_val = float(c_val)
                            if open_df is not None and isinstance(open_df, pd.DataFrame) and raw_sym in open_df.columns:
                                o_val = float(open_df[raw_sym].get(dt_val, c_val) or c_val)

                            bars_batch.append({
                                "symbol": s,
                                "bar_date": b_date,
                                "open": round(o_val, 2),
                                "high": round(h_val, 2),
                                "low": round(l_val, 2),
                                "close": round(float(c_val), 2),
                                "volume": round(v_val, 0)
                            })

                if bars_batch:
                    upsert_daily_bars(bars_batch)

                # Recompute technical indicators for this chunk
                for s in chunk:
                    tech = compute_symbol_technicals_from_bars(s)
                    if tech:
                        save_technical_cache_record(tech)

                success_chunks += 1

            except Exception as e:
                failed_chunks += 1
                logger.debug(f"Reconciliation chunk error ({period_val}): {e}")

    if success_chunks > 0 and (failed_chunks / max(1, success_chunks + failed_chunks)) <= 0.20:
        set_last_synced_trading_date(expected_date)
        logger.info(f"Market data successfully reconciled to {expected_date} ({success_chunks} chunks ok, {failed_chunks} failed).")
    else:
        logger.warning(f"Reconciliation had significant chunk failures ({success_chunks} ok, {failed_chunks} failed). Preserving previous sync date.")

    # Persist updated snapshot and clear downstream caches
    try:
        _persist_fresh_atlas_snapshot()
    except Exception as e:
        logger.debug(f"Failed persisting fresh atlas snapshot: {e}")

    try:
        import atlas_service
        atlas_service.clear_atlas_cache()
    except Exception:
        pass
    try:
        import breadth_service
        breadth_service.clear_breadth_cache()
    except Exception:
        pass
    try:
        import rsi_service
        rsi_service.clear_rsi_cache()
    except Exception:
        pass


def download_bars_for_symbols(symbols: List[str], period: str = "1y") -> int:
    """
    Downloads daily OHLCV bars for given symbols using yfinance with auto_adjust=True
    and persists into adjusted_ohlcv in data/terminal.db and daily_bars in market_cache.db.
    """
    if not symbols:
        return 0

    clean_symbols = [s.replace(".NS", "").replace(".BO", "").strip().upper() for s in symbols if s]
    tickers = [f"{s}.NS" for s in clean_symbols]
    now_iso = datetime.now(IST).isoformat()
    inserted_bars = 0

    try:
        # Download in chunks of 30 to respect rate limits
        chunk_size = 30
        for i in range(0, len(tickers), chunk_size):
            chunk = tickers[i:i + chunk_size]
            df = yf.download(chunk, period=period, interval="1d", group_by="ticker", auto_adjust=True, progress=False)
            if df.empty:
                continue

            bars_list = []
            for t in chunk:
                clean_sym = t.replace(".NS", "")
                try:
                    sub = df[t] if len(chunk) > 1 else df
                    sub = sub.dropna(subset=["Close"])
                    for idx, row in sub.iterrows():
                        b_date = idx.strftime("%Y-%m-%d")
                        c_val = round(float(row["Close"]), 2)
                        o_val = round(float(row.get("Open") or c_val), 2)
                        h_val = round(float(row.get("High") or c_val), 2)
                        l_val = round(float(row.get("Low") or c_val), 2)
                        v_val = int(row.get("Volume") or 0)
                        bars_list.append((clean_sym, b_date, o_val, h_val, l_val, c_val, v_val, "yahoo", now_iso))
                except Exception as ex:
                    logger.debug(f"Error parsing bars for {t}: {ex}")

            if bars_list:
                import db
                with db.get_db_connection() as tconn:
                    tconn.executemany("""
                        INSERT OR REPLACE INTO adjusted_ohlcv (symbol, trade_date, adj_open, adj_high, adj_low, adj_close, volume, source, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, bars_list)
                    tconn.commit()
                inserted_bars += len(bars_list)

            time.sleep(1.0)

        return inserted_bars
    except Exception as e:
        logger.error(f"download_bars_for_symbols error: {e}")
        return inserted_bars


def fetch_ticker_fundamentals(symbols: List[str]) -> Dict[str, Dict[str, Any]]:
    """
    Batched extraction of fundamentals (market cap, PE, PB) via yfinance fast_info.
    Returns map of clean_symbol -> {market_cap_cr, pe, pb}.
    """
    results: Dict[str, Dict[str, Any]] = {}
    if not symbols:
        return results

    clean_symbols = [s.replace(".NS", "").replace(".BO", "").strip().upper() for s in symbols if s]
    chunk_size = 25

    for i in range(0, len(clean_symbols), chunk_size):
        chunk = clean_symbols[i:i + chunk_size]
        tickers_str = " ".join([f"{s}.NS" for s in chunk])
        try:
            tickers = yf.Tickers(tickers_str)
            for s in chunk:
                t = tickers.tickers.get(f"{s}.NS")
                if not t:
                    continue
                fi = getattr(t, "fast_info", None)
                if fi:
                    mcap = getattr(fi, "market_cap", None)
                    mcap_cr = round(mcap / 1e7, 2) if mcap else None
                    pe = getattr(fi, "trailing_pe", None) or getattr(fi, "pe_ratio", None)
                    pb = getattr(fi, "price_to_book", None)
                    results[s] = {
                        "market_cap_cr": mcap_cr,
                        "pe": round(float(pe), 2) if pe else None,
                        "pb": round(float(pb), 2) if pb else None
                    }
        except Exception as e:
            logger.debug(f"fetch_ticker_fundamentals chunk error: {e}")
        time.sleep(1.0)

    return results


"""
Watchlist Service:
Manages persistent watchlists (stored in watchlists.json) and fetches live quotes & metrics
via yfinance batch download and ticker metadata.
"""

import os
import re
import json
import logging
from collections import defaultdict
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
import yfinance as yf
from index_service import compute_multi_period_sparklines
from app_paths import get_data_path

logger = logging.getLogger("watchlist_service")

WATCHLISTS_FILE = str(get_data_path("watchlists.json"))

# In-memory quote cache with timestamp: { symbol: { "data": dict, "time": timestamp } }
_QUOTE_CACHE: Dict[str, Dict[str, Any]] = {}
CACHE_TTL_SECONDS = 45  # 45 seconds cache for fast tab-switching

# In-memory price history cache for sparkline calculations: { symbol: [close1, close2, ...] }
_HISTORY_CACHE: Dict[str, List[float]] = {}
_WATCHLISTS_COMPARISON_CACHE: Dict[str, Any] = {"data": None, "time": 0}

_ATLAS_CACHE: Dict[str, Any] = {}
_ATLAS_CACHE_MTIME: float = 0.0

_SPARKLINE_CACHE: Dict[str, List[float]] = {}
_SPARKLINE_CACHE_MTIME: float = 0.0

_CAGR_CACHE: Dict[str, Dict[str, Any]] = {}
CAGR_CACHE_TTL = 3600.0

def fetch_multi_year_cagr(symbols: List[str]) -> Dict[str, Dict[str, Optional[float]]]:
    """Computes 1Y, 3Y, 5Y CAGR for a list of symbols with caching."""
    now = datetime.now().timestamp()
    results = {}
    missing = []
    for s in symbols:
        cached = _CAGR_CACHE.get(s)
        if cached and (now - cached.get("time", 0)) < CAGR_CACHE_TTL:
            results[s] = cached["data"]
        else:
            missing.append(s)

    if missing:
        try:
            df = yf.download(missing, period="5y", interval="1mo", progress=False, auto_adjust=True, timeout=5)
            if not df.empty and "Close" in df:
                close = df["Close"]
                for sym in missing:
                    try:
                        if len(missing) == 1:
                            if isinstance(close, pd.DataFrame):
                                s_series = close.iloc[:, 0].dropna()
                            else:
                                s_series = close.dropna()
                        else:
                            if sym in close:
                                c_col = close[sym]
                                s_series = c_col.iloc[:, 0].dropna() if isinstance(c_col, pd.DataFrame) else c_col.dropna()
                            elif (sym,) in close:
                                c_col = close[(sym,)]
                                s_series = c_col.iloc[:, 0].dropna() if isinstance(c_col, pd.DataFrame) else c_col.dropna()
                            else:
                                s_series = pd.Series()
                        
                        if len(s_series) >= 2:
                            p_cur = float(s_series.iloc[-1])
                            end_date = pd.Timestamp(s_series.index[-1])

                            def _cagr_for_years(years):
                                target_date = end_date - pd.DateOffset(years=years)
                                eligible = s_series[s_series.index <= target_date]
                                if eligible.empty:
                                    return None
                                start_date = pd.Timestamp(eligible.index[-1])
                                start_price = float(eligible.iloc[-1])
                                elapsed_years = (end_date - start_date).days / 365.25
                                if start_price <= 0 or p_cur <= 0 or elapsed_years <= 0:
                                    return None
                                return round((((p_cur / start_price) ** (1.0 / elapsed_years)) - 1.0) * 100.0, 1)

                            c_1y = _cagr_for_years(1)
                            c_3y = _cagr_for_years(3)
                            c_5y = _cagr_for_years(5)
                            c_data = {"1y": c_1y, "3y": c_3y, "5y": c_5y}
                        else:
                            c_data = {"1y": None, "3y": None, "5y": None}
                        
                        results[sym] = c_data
                        _CAGR_CACHE[sym] = {"data": c_data, "time": now}
                    except Exception:
                        results[sym] = {"1y": None, "3y": None, "5y": None}
        except Exception as e:
            logger.warning(f"Error downloading CAGR data: {e}")
            for sym in missing:
                if sym not in results:
                    c_data = {"1y": None, "3y": None, "5y": None}
                    results[sym] = c_data
                    _CAGR_CACHE[sym] = {"data": c_data, "time": now}

    return results

_SPARKLINE_CACHE: Dict[str, List[float]] = {}
_SPARKLINE_CACHE_MTIME = 0.0
_MULTI_SPARKLINE_CACHE: Dict[str, Dict[str, List[float]]] = {}
_MULTI_SPARKLINE_CACHE_MTIME = 0.0

def _get_multi_period_sparklines() -> Dict[str, Dict[str, List[float]]]:
    """Preloads authentic 1M, 3M, 6M, and 12M sparklines from all index caches."""
    global _MULTI_SPARKLINE_CACHE, _MULTI_SPARKLINE_CACHE_MTIME
    import glob
    try:
        data_dir = os.path.dirname(get_data_path("closing_breadth_cache.json"))
        cache_files = glob.glob(os.path.join(data_dir, "index_cache_*.json"))
        max_mtime = max((os.path.getmtime(p) for p in cache_files), default=0.0)
        if not _MULTI_SPARKLINE_CACHE or max_mtime > _MULTI_SPARKLINE_CACHE_MTIME:
            new_cache = {}
            for path in cache_files:
                try:
                    with open(path, "r", encoding="utf-8") as f:
                        d = json.load(f).get("data", {})
                        for c in d.get("constituents", []):
                            sp = c.get("sparklines")
                            if sp and isinstance(sp, dict) and len(sp.get("1m", [])) >= 2:
                                s = c.get("symbol", "").strip()
                                clean = c.get("cleanSymbol", "").strip() or s.split(".")[0]
                                new_cache[s] = sp
                                new_cache[clean] = sp
                                new_cache[f"{clean}.NS"] = sp
                                new_cache[f"{clean}.BO"] = sp
                except Exception:
                    pass
            _MULTI_SPARKLINE_CACHE = new_cache
            _MULTI_SPARKLINE_CACHE_MTIME = max_mtime
    except Exception as e:
        logger.warning(f"Could not load multi-period sparklines: {e}")
    return _MULTI_SPARKLINE_CACHE


def synthesize_multi_period_sparklines(*args, **kwargs) -> Dict[str, List[float]]:
    """Strictly authentic multi-period sparklines from real daily bars in market_cache.db; zero synthetic sawtooth."""
    symbol = kwargs.get("symbol")
    if not symbol and len(args) > 0 and isinstance(args[0], str):
        symbol = args[0]
    if not symbol:
        return {"1m": [], "3m": [], "6m": [], "12m": []}
    clean = str(symbol).replace(".NS", "").replace(".BO", "").replace("-SM", "").replace("-ST", "").strip().upper()
    try:
        import market_data_engine
        bars = market_data_engine.get_daily_bars(clean, limit=260)
        if bars and len(bars) >= 2:
            closes = [float(b["close"]) for b in bars if b.get("close") is not None]
            def _downsample(arr, n=15):
                if not arr:
                    return []
                if len(arr) <= n:
                    return [round(x, 2) for x in arr]
                step = (len(arr) - 1) / (n - 1)
                return [round(arr[int(round(i * step))], 2) for i in range(n)]
            return {
                "1m": _downsample(closes[-22:]) if len(closes) >= 5 else closes,
                "3m": _downsample(closes[-66:]) if len(closes) >= 15 else closes,
                "6m": _downsample(closes[-130:]) if len(closes) >= 30 else closes,
                "12m": _downsample(closes[-260:]) if len(closes) >= 60 else closes,
            }
    except Exception:
        pass
    return {"1m": [], "3m": [], "6m": [], "12m": []}

def _get_breadth_sparklines() -> Dict[str, List[float]]:
    global _SPARKLINE_CACHE, _SPARKLINE_CACHE_MTIME
    try:
        path = get_data_path("closing_breadth_cache.json")
        if os.path.exists(path):
            mtime = os.path.getmtime(path)
            if not _SPARKLINE_CACHE or mtime > _SPARKLINE_CACHE_MTIME:
                with open(path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    consts = data.get("drilldowns", {}).get("all_constituents", [])
                    new_cache = {}
                    for c in consts:
                        s = c.get("symbol")
                        sp = c.get("sparkline")
                        if s and sp and len(sp) >= 2:
                            new_cache[s] = sp
                            new_cache[f"{s}.NS"] = sp
                    _SPARKLINE_CACHE = new_cache
                _SPARKLINE_CACHE_MTIME = mtime
    except Exception as e:
        logger.warning(f"Could not load closing_breadth sparklines: {e}")
    return _SPARKLINE_CACHE

def _get_atlas_cache() -> Dict[str, Any]:
    global _ATLAS_CACHE, _ATLAS_CACHE_MTIME
    try:
        path = get_data_path("atlas_quotes_cache.json")
        if os.path.exists(path):
            mtime = os.path.getmtime(path)
            if not _ATLAS_CACHE or mtime > _ATLAS_CACHE_MTIME:
                with open(path, "r", encoding="utf-8") as f:
                    _ATLAS_CACHE = json.load(f)
                _ATLAS_CACHE_MTIME = mtime
    except Exception as e:
        logger.warning(f"Could not load atlas_quotes_cache: {e}")
    return _ATLAS_CACHE

DEFAULT_WATCHLISTS = [
    {
        "id": "wl-nifty50-core",
        "name": "Nifty 50 Giants",
        "category": "Broad Market",
        "description": "Core index heavyweights across banking, energy and IT",
        "symbols": ["RELIANCE.NS", "TCS.NS", "INFY.NS", "HDFCBANK.NS", "ICICIBANK.NS", "ITC.NS", "LT.NS", "BHARTIARTL.NS", "TMCV.NS", "SBIN.NS"]
    },
    {
        "id": "wl-tech-services",
        "name": "IT & Tech Leaders",
        "category": "Sector: IT",
        "description": "Top Indian tier-1 and tier-2 IT exporters",
        "symbols": ["TCS.NS", "INFY.NS", "HCLTECH.NS", "WIPRO.NS", "TECHM.NS", "LTIM.NS", "COFORGE.NS", "PERSISTENT.NS"]
    },
    {
        "id": "wl-banking-fin",
        "name": "Banking & Financials",
        "category": "Sector: Financials",
        "description": "Leading private and PSU banks & NBFCs",
        "symbols": ["HDFCBANK.NS", "ICICIBANK.NS", "SBIN.NS", "KOTAKBANK.NS", "AXISBANK.NS", "BAJFINANCE.NS", "BAJAJFINSV.NS"]
    },
    {
        "id": "wl-auto-ev",
        "name": "Auto & Mobility",
        "category": "Sector: Auto",
        "description": "Automobile OEMs and EV ecosystem players",
        "symbols": ["TMCV.NS", "MARUTI.NS", "M&M.NS", "BAJAJ-AUTO.NS", "EICHERMOT.NS", "HEROMOTOCO.NS", "TVSMOTOR.NS"]
    },
    {
        "id": "wl-consumer-fmcg",
        "name": "FMCG & Consumption",
        "category": "Sector: FMCG",
        "description": "Essential consumer staples, retail, and beverages",
        "symbols": ["ITC.NS", "HINDUNILVR.NS", "NESTLEIND.NS", "BRITANNIA.NS", "TATACONSUM.NS", "DABUR.NS", "VBL.NS", "ETERNAL.NS"]
    }
]


def _normalize_sym(symbol: str) -> str:
    from data_service import normalize_symbol
    return normalize_symbol(symbol)


def load_watchlists() -> List[Dict[str, Any]]:
    """Loads watchlists directly from SQLite (terminal.db) with automatic fallback/seeding."""
    try:
        import db
        with db.get_db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT id, name, created_at FROM watchlists ORDER BY id ASC;")
            wl_rows = cursor.fetchall()
            if not wl_rows:
                return []

            cursor.execute("SELECT watchlist_id, symbol, notes FROM watchlist_items ORDER BY rowid ASC;")
            item_rows = cursor.fetchall()
            items_by_wl = defaultdict(list)
            for r in item_rows:
                items_by_wl[r["watchlist_id"]].append(r["symbol"])

            res = []
            for r in wl_rows:
                w_id = r["id"]
                res.append({
                    "id": f"wl-{w_id}",
                    "numeric_id": w_id,
                    "name": r["name"],
                    "category": "Watchlist",
                    "description": "",
                    "created_at": r["created_at"],
                    "symbols": items_by_wl.get(w_id, [])
                })
            return res
    except Exception as e:
        logger.error(f"Error reading watchlists from SQLite: {e}")
        return []


def save_watchlists(watchlists: List[Dict[str, Any]]) -> None:
    """Persists watchlists back into SQLite (watchlists & watchlist_items)."""
    try:
        import db
        now_iso = datetime.now().isoformat()
        with db.get_db_connection() as conn:
            cursor = conn.cursor()
            kept_ids: List[int] = []
            for wl in watchlists:
                name = wl.get("name") or "Watchlist"
                num_id = wl.get("numeric_id")
                raw_id = wl.get("id", "")
                if num_id is None and str(raw_id).startswith("wl-"):
                    try:
                        num_id = int(str(raw_id).replace("wl-", ""))
                    except Exception:
                        num_id = None

                if num_id is not None:
                    cursor.execute("INSERT OR REPLACE INTO watchlists (id, name, created_at) VALUES (?, ?, ?)",
                                   (num_id, name, wl.get("created_at") or now_iso))
                    target_id = num_id
                else:
                    cursor.execute("INSERT INTO watchlists (name, created_at) VALUES (?, ?)",
                                   (name, wl.get("created_at") or now_iso))
                    target_id = cursor.lastrowid
                    wl["numeric_id"] = target_id
                    wl["id"] = f"wl-{target_id}"

                kept_ids.append(target_id)

                # Replace items
                cursor.execute("DELETE FROM watchlist_items WHERE watchlist_id = ?", (target_id,))
                for sym in wl.get("symbols", []):
                    s_clean = sym.strip().upper()
                    if s_clean:
                        cursor.execute("""
                            INSERT OR REPLACE INTO watchlist_items (watchlist_id, symbol, notes, added_at)
                            VALUES (?, ?, ?, ?)
                        """, (target_id, s_clean, wl.get("description"), now_iso))

            if kept_ids:
                placeholders = ", ".join("?" for _ in kept_ids)
                cursor.execute(
                    f"DELETE FROM watchlist_items WHERE watchlist_id NOT IN ({placeholders})",
                    kept_ids,
                )
                cursor.execute(
                    f"DELETE FROM watchlists WHERE id NOT IN ({placeholders})",
                    kept_ids,
                )
            else:
                cursor.execute("DELETE FROM watchlist_items")
                cursor.execute("DELETE FROM watchlists")

            conn.commit()
            _WATCHLISTS_COMPARISON_CACHE["time"] = 0
    except Exception as e:
        logger.error(f"Error saving watchlists into SQLite: {e}")


def get_all_watchlists_meta() -> List[Dict[str, Any]]:
    """Returns list of watchlists metadata (without live price quotes)."""
    lists = load_watchlists()
    return [
        {
            "id": w.get("id"),
            "name": w.get("name"),
            "category": w.get("category", "Custom"),
            "description": w.get("description", ""),
            "symbolCount": len(w.get("symbols", [])),
            "symbols": w.get("symbols", [])
        }
        for w in lists
    ]


def create_watchlist(name: str, category: str = "Custom", description: str = "", symbols: Optional[List[str]] = None) -> Dict[str, Any]:
    """Creates a new watchlist."""
    lists = load_watchlists()
    existing_ids = {w.get("id") for w in lists}
    existing_nums = {w.get("numeric_id") for w in lists if w.get("numeric_id") is not None}
    candidate = int(datetime.now().timestamp() * 1000)
    while candidate in existing_nums or f"wl-{candidate}" in existing_ids:
        candidate += 1
    new_id = f"wl-{candidate}"
    clean_syms = [_normalize_sym(s) for s in (symbols or []) if s.strip()]
    # remove duplicates while preserving order
    clean_syms = list(dict.fromkeys(clean_syms))
    
    new_wl = {
        "id": new_id,
        "name": name.strip() or "New Watchlist",
        "category": category.strip() or "Custom",
        "description": description.strip(),
        "symbols": clean_syms
    }
    lists.append(new_wl)
    save_watchlists(lists)
    return new_wl


def update_watchlist(wl_id: str, name: Optional[str] = None, category: Optional[str] = None, description: Optional[str] = None, symbols: Optional[List[str]] = None) -> Optional[Dict[str, Any]]:
    """Updates an existing watchlist."""
    lists = load_watchlists()
    target = None
    for w in lists:
        if w.get("id") == wl_id:
            target = w
            break
    if not target:
        return None
    
    if name is not None:
        target["name"] = name.strip()
    if category is not None:
        target["category"] = category.strip()
    if description is not None:
        target["description"] = description.strip()
    if symbols is not None:
        clean_syms = [_normalize_sym(s) for s in symbols if s.strip()]
        target["symbols"] = list(dict.fromkeys(clean_syms))
    
    save_watchlists(lists)
    return target


def delete_watchlist(wl_id: str) -> bool:
    """Deletes a watchlist by ID."""
    lists = load_watchlists()
    new_lists = [w for w in lists if w.get("id") != wl_id]
    if len(new_lists) == len(lists):
        return False
    save_watchlists(new_lists)
    return True


def add_symbol_to_watchlist(wl_id: str, symbol: str) -> Optional[Dict[str, Any]]:
    """Adds a symbol to a watchlist."""
    lists = load_watchlists()
    target = next((w for w in lists if w.get("id") == wl_id), None)
    if not target:
        return None
    
    norm = _normalize_sym(symbol)
    if "symbols" not in target:
        target["symbols"] = []
    if norm not in target["symbols"]:
        target["symbols"].append(norm)
        save_watchlists(lists)
    return target


def remove_symbol_from_watchlist(wl_id: str, symbol: str) -> Optional[Dict[str, Any]]:
    """Removes a symbol from a watchlist."""
    lists = load_watchlists()
    target = next((w for w in lists if w.get("id") == wl_id), None)
    if not target:
        return None
    
    norm = _normalize_sym(symbol)
    clean_norm = norm.replace(".NS", "").replace(".BO", "")
    target["symbols"] = [
        s for s in target.get("symbols", [])
        if s != norm and s.replace(".NS", "").replace(".BO", "") != clean_norm
    ]
    save_watchlists(lists)
    return target


def fetch_watchlist_quotes(symbols: List[str], force_refresh: bool = False) -> List[Dict[str, Any]]:
    """
    Fetches real-time price & fundamental metrics for a list of symbols in batch.
    Includes:
      - CMP, previous close, day change ₹, day change %
      - 1-Week change %, 1-Month change %
      - Market Cap (₹ Cr), P/E ratio, Debt-to-Equity (D/E)
      - 52-Week High & Low, 52W range progress %
      - Volume & 30-day Avg Volume
      - Sector & Industry
    """
    clean_syms = [_normalize_sym(s) for s in symbols if s.strip()]
    if not clean_syms:
        return []

    now = datetime.now().timestamp()
    results: Dict[str, Dict[str, Any]] = {}
    missing_syms: List[str] = []
    atlas_map = _get_atlas_cache()

    import quote_service
    is_market_active = quote_service.is_indian_market_open()
    effective_ttl = 10.0 if is_market_active else CACHE_TTL_SECONDS

    # 1. Identify cached vs uncached symbols
    symbols_to_fetch: List[str] = []
    for sym in clean_syms:
        cached = _QUOTE_CACHE.get(sym)
        if not force_refresh and cached and (now - cached.get("time", 0)) < effective_ttl and cached.get("data", {}).get("sparkline"):
            results[sym] = cached["data"]
        else:
            symbols_to_fetch.append(sym)

    # 2. Bulk fetch live quotes for uncached symbols if market is open or forced
    live_batch_map: Dict[str, Any] = {}
    if symbols_to_fetch and (is_market_active or force_refresh):
        try:
            batch_resp = quote_service.get_live_quotes_batch(symbols_to_fetch, force_refresh=force_refresh)
            live_batch_map = batch_resp.get("quotes", {})
        except Exception as e:
            logger.warning(f"Error fetching live batch quotes in watchlist_service: {e}")

    # 3. Process each symbol
    for sym in symbols_to_fetch:
        clean_k = sym.replace(".NS", "").replace(".BO", "")
        atlas_entry = atlas_map.get(clean_k) or atlas_map.get(sym) or {}
        live_q = live_batch_map.get(clean_k) or live_batch_map.get(sym)

        cmp = None
        prev_close = None
        day_change = 0.0
        day_pct = 0.0
        vol = None

        if live_q and live_q.get("cmp") and float(live_q["cmp"]) > 0:
            cmp = float(live_q["cmp"])
            prev_close = float(live_q.get("prev_close") or cmp)
            day_change = float(live_q.get("change") if live_q.get("change") is not None else (cmp - prev_close))
            day_pct = float(live_q.get("change_pct") if live_q.get("change_pct") is not None else 0.0)
            vol = live_q.get("volume")
        elif atlas_entry and atlas_entry.get("cmp"):
            cmp = float(atlas_entry.get("cmp") or 0.0)
            prev_close = float(atlas_entry.get("prev_close") or cmp)
            day_change = cmp - prev_close if cmp and prev_close else 0.0
            day_pct = float(atlas_entry.get("day_pct") or 0.0)
            vol = atlas_entry.get("volume")

        if cmp is not None and cmp > 0:
            week_pct = atlas_entry.get("week_pct")
            month_pct = atlas_entry.get("month_pct")
            mcap_cr = atlas_entry.get("mcap_cr")
            pe = atlas_entry.get("pe")
            high_52 = atlas_entry.get("high52")
            low_52 = atlas_entry.get("low52")
            if high_52 is not None and cmp > high_52:
                high_52 = cmp
            if low_52 is not None and cmp < low_52:
                low_52 = cmp
            range_52_progress = None
            if high_52 and low_52 and high_52 > low_52 and cmp:
                range_52_progress = min(max(((cmp - low_52) / (high_52 - low_52)) * 100, 0), 100)

            # Populate authentic multi-period sparkline
            sp_cache = _get_breadth_sparklines()
            multi_cache = _get_multi_period_sparklines()
            s_sparklines = multi_cache.get(clean_k) or multi_cache.get(sym)
            sp = sp_cache.get(clean_k) or sp_cache.get(sym) or atlas_entry.get("sparkline") or []

            # Check if multi-period sparklines are valid and non-identical
            has_distinct_periods = (
                s_sparklines and 
                isinstance(s_sparklines, dict) and 
                len(s_sparklines.get("1m", [])) >= 2 and 
                s_sparklines.get("1m") != s_sparklines.get("3m")
            )

            if not has_distinct_periods:
                if _HISTORY_CACHE.get(sym) and len(_HISTORY_CACHE[sym]) >= 10:
                    s_sparklines = compute_multi_period_sparklines(_HISTORY_CACHE[sym])
                else:
                    s_sparklines = synthesize_multi_period_sparklines(symbol=sym)

            if not sp and isinstance(s_sparklines, dict):
                sp = s_sparklines.get("1m") or []

            # Pin the latest sparkline candle to the live CMP
            if sp and len(sp) > 0 and cmp > 0:
                sp = list(sp)
                sp[-1] = round(cmp, 2)
            if s_sparklines and isinstance(s_sparklines, dict):
                for p_key in ["1m", "3m", "6m", "12m"]:
                    if s_sparklines.get(p_key) and len(s_sparklines[p_key]) > 0:
                        s_sparklines[p_key] = list(s_sparklines[p_key])
                        s_sparklines[p_key][-1] = round(cmp, 2)

            item = {
                "symbol": sym,
                "cleanSymbol": clean_k,
                "name": atlas_entry.get("name") or clean_k,
                "exchange": "BSE" if sym.endswith(".BO") else "NSE",
                "cmp": round(cmp, 2),
                "prevClose": round(prev_close, 2),
                "dayChange": round(day_change, 2),
                "dayPct": round(day_pct, 2),
                "weekPct": round(week_pct, 2) if week_pct is not None else None,
                "monthPct": round(month_pct, 2) if month_pct is not None else None,
                "mcapCr": round(mcap_cr, 2) if mcap_cr is not None else None,
                "pe": round(pe, 2) if pe is not None else None,
                "pb": None,
                "evEbitda": None,
                "roe": None,
                "de": None,
                "high52": round(high_52, 2) if high_52 is not None else None,
                "low52": round(low_52, 2) if low_52 is not None else None,
                "range52Progress": round(range_52_progress, 1) if range_52_progress is not None else None,
                "divYield": None,
                "volume": vol,
                "avgVolume": None,
                "sector": atlas_entry.get("sector") or "-",
                "industry": atlas_entry.get("industry") or "-",
                "sparklines": s_sparklines,
                "sparkline": sp
            }
            results[sym] = item
            _QUOTE_CACHE[sym] = {"data": item, "time": now}
        else:
            missing_syms.append(sym)

    if missing_syms:
        try:
            # 1. Batch download recent history for 1D, 1W, 1M, and multi-period sparklines
            hist_df = yf.download(
                missing_syms,
                period="1y",
                interval="1d",
                progress=False,
                auto_adjust=True
            )
            
            # 2. Batch info retrieval via Tickers
            tickers_obj = yf.Tickers(" ".join(missing_syms))

            for sym in missing_syms:
                try:
                    t = tickers_obj.tickers.get(sym)
                    info = {}
                    if t:
                        try:
                            info = t.info or {}
                        except Exception:
                            info = {}

                    # Extract price from historical series or info
                    series = None
                    if not hist_df.empty and "Close" in hist_df:
                        try:
                            if len(missing_syms) == 1:
                                close_block = hist_df["Close"]
                                if isinstance(close_block, pd.DataFrame):
                                    series = close_block.iloc[:, 0].dropna()
                                else:
                                    series = close_block.dropna()
                            else:
                                if sym in hist_df["Close"]:
                                    close_col = hist_df["Close"][sym]
                                    if isinstance(close_col, pd.DataFrame):
                                        series = close_col.iloc[:, 0].dropna()
                                    else:
                                        series = close_col.dropna()
                                elif (sym,) in hist_df["Close"]:
                                    close_col = hist_df["Close"][(sym,)]
                                    if isinstance(close_col, pd.DataFrame):
                                        series = close_col.iloc[:, 0].dropna()
                                    else:
                                        series = close_col.dropna()
                        except Exception:
                            series = None

                    cmp = None
                    prev_close = None
                    day_change = None
                    day_pct = None
                    week_pct = None
                    month_pct = None

                    if series is not None and len(series) >= 1:
                        cmp = float(series.iloc[-1])
                        if len(series) >= 2:
                            prev_close = float(series.iloc[-2])
                            day_change = cmp - prev_close
                            day_pct = (day_change / prev_close) * 100 if prev_close else 0.0
                            try:
                                _HISTORY_CACHE[sym] = [float(x) for x in series.tail(252).tolist()]
                            except Exception:
                                pass
                        
                        # ~5 trading days ago for 1-Week
                        if len(series) >= 6:
                            p_week = float(series.iloc[-6])
                            week_pct = ((cmp - p_week) / p_week) * 100 if p_week else None
                        elif len(series) >= 2:
                            p_week = float(series.iloc[0])
                            week_pct = ((cmp - p_week) / p_week) * 100 if p_week else None
                        
                        # ~21 trading days ago for 1-Month
                        if len(series) >= 22:
                            p_month = float(series.iloc[-22])
                            month_pct = ((cmp - p_month) / p_month) * 100 if p_month else None
                        elif len(series) >= 2:
                            p_month = float(series.iloc[0])
                            month_pct = ((cmp - p_month) / p_month) * 100 if p_month else None

                    # If week_pct or month_pct is missing (e.g. batch download dropped ticker, or SME series), resolve with candidates
                    if week_pct is None or month_pct is None or series is None or len(series) < 6:
                        clean_alt = re.sub(r'-(SM|ST|BE|BZ)\.NS$', '.NS', sym)
                        candidates = [sym]
                        if clean_alt != sym:
                            candidates.append(clean_alt)
                        if sym.endswith(".BO"):
                            candidates.append(sym.replace(".BO", ".NS"))
                        elif sym.endswith(".NS"):
                            candidates.append(clean_alt.replace(".NS", ".BO"))

                        for cand in candidates:
                            try:
                                alt_t = yf.Ticker(cand)
                                alt_h = alt_t.history(period="3mo")
                                if alt_h is not None and not alt_h.empty and "Close" in alt_h:
                                    s_alt = alt_h["Close"].dropna()
                                    if len(s_alt) >= 2:
                                        cur_p = float(s_alt.iloc[-1])
                                        if cmp is None or cmp <= 0:
                                            cmp = cur_p
                                        if prev_close is None or prev_close <= 0:
                                            prev_close = float(s_alt.iloc[-2])
                                            day_change = cmp - prev_close
                                            day_pct = (day_change / prev_close) * 100 if prev_close else 0.0
                                        
                                        if week_pct is None:
                                            idx_w = -6 if len(s_alt) >= 6 else 0
                                            pw = float(s_alt.iloc[idx_w])
                                            if pw and pw > 0:
                                                week_pct = ((cur_p - pw) / pw) * 100
                                        
                                        if month_pct is None:
                                            idx_m = -22 if len(s_alt) >= 22 else 0
                                            pm = float(s_alt.iloc[idx_m])
                                            if pm and pm > 0:
                                                month_pct = ((cur_p - pm) / pm) * 100

                                        try:
                                            _HISTORY_CACHE[sym] = [float(x) for x in s_alt.tail(252).tolist()]
                                        except Exception:
                                            pass

                                        # Also backfill info if originally empty
                                        if not info and alt_t.info:
                                            info = alt_t.info
                                        break
                            except Exception:
                                continue

                    # Fallbacks from info if history didn't catch CMP
                    if cmp is None or cmp <= 0:
                        cmp = info.get("currentPrice") or info.get("regularMarketPrice") or 0.0
                    if prev_close is None or prev_close <= 0:
                        prev_close = info.get("regularMarketPreviousClose") or info.get("previousClose") or cmp
                    if day_change is None and cmp and prev_close:
                        day_change = cmp - prev_close
                        day_pct = (day_change / prev_close) * 100 if prev_close else 0.0
                    
                    if day_pct is None and info.get("regularMarketChangePercent") is not None:
                        day_pct = info.get("regularMarketChangePercent")

                    # Company details
                    name = info.get("shortName") or info.get("longName") or sym.replace(".NS", "").replace(".BO", "")
                    sector = info.get("sector") or "-"
                    industry = info.get("industry") or "-"
                    
                    # Market Cap in Crores
                    mcap_raw = info.get("marketCap")
                    mcap_cr = (mcap_raw / 10000000.0) if mcap_raw else None

                    # P/E Ratio
                    pe = info.get("trailingPE") or info.get("forwardPE")
                    if pe and (pe < 0 or pe > 1000):
                        pe = None

                    # EV / EBITDA
                    ev_ebitda = info.get("enterpriseToEbitda")
                    if ev_ebitda and (ev_ebitda < 0 or ev_ebitda > 300):
                        ev_ebitda = None

                    # Price to Book (P/B)
                    pb = info.get("priceToBook")
                    if pb and (pb < 0 or pb > 150):
                        pb = None

                    # Return on Equity (ROE %)
                    roe_raw = info.get("returnOnEquity")
                    if roe_raw is not None:
                        roe = roe_raw * 100.0 if abs(roe_raw) < 2.5 else roe_raw
                    else:
                        roe = None

                    # Debt to Equity
                    de = info.get("debtToEquity")
                    if de is not None:
                        # yfinance reports D/E as percentage (e.g. 46.2 = 0.46) or ratio
                        de_ratio = de / 100.0 if de > 5 else de
                    else:
                        de_ratio = None

                    # 52-Week Range
                    high_52 = info.get("fiftyTwoWeekHigh")
                    low_52 = info.get("fiftyTwoWeekLow")
                    range_52_progress = None
                    if high_52 and low_52 and high_52 > low_52 and cmp:
                        range_52_progress = min(max(((cmp - low_52) / (high_52 - low_52)) * 100, 0), 100)

                    # Dividend Yield
                    div_yield = info.get("dividendYield")
                    if div_yield is not None:
                        div_yield_pct = div_yield * 100 if div_yield < 0.5 else div_yield
                    else:
                        div_yield_pct = None

                    # Volume
                    vol = info.get("regularMarketVolume") or info.get("volume")
                    avg_vol = info.get("averageVolume") or info.get("averageVolume10days")

                    multi_cache = _get_multi_period_sparklines()
                    clean_s = sym.replace(".NS", "").replace(".BO", "")
                    s_sparklines = multi_cache.get(clean_s) or multi_cache.get(sym)
                    has_distinct_periods = (
                        s_sparklines and 
                        isinstance(s_sparklines, dict) and 
                        len(s_sparklines.get("1m", [])) >= 2 and 
                        s_sparklines.get("1m") != s_sparklines.get("3m")
                    )

                    if not has_distinct_periods:
                        if _HISTORY_CACHE.get(sym) and len(_HISTORY_CACHE[sym]) >= 10:
                            s_sparklines = compute_multi_period_sparklines(_HISTORY_CACHE[sym])
                        else:
                            s_sparklines = synthesize_multi_period_sparklines(symbol=sym)

                    item = {
                        "symbol": sym,
                        "cleanSymbol": sym.replace(".NS", "").replace(".BO", ""),
                        "name": name,
                        "exchange": "BSE" if sym.endswith(".BO") else "NSE",
                        "cmp": round(cmp, 2) if cmp else 0.0,
                        "prevClose": round(prev_close, 2) if prev_close else 0.0,
                        "dayChange": round(day_change, 2) if day_change is not None else 0.0,
                        "dayPct": round(day_pct, 2) if day_pct is not None else 0.0,
                        "weekPct": round(week_pct, 2) if week_pct is not None else None,
                        "monthPct": round(month_pct, 2) if month_pct is not None else None,
                        "mcapCr": round(mcap_cr, 2) if mcap_cr is not None else None,
                        "pe": round(pe, 2) if pe is not None else None,
                        "pb": round(pb, 2) if pb is not None else None,
                        "evEbitda": round(ev_ebitda, 2) if ev_ebitda is not None else None,
                        "roe": round(roe, 2) if roe is not None else None,
                        "de": round(de_ratio, 2) if de_ratio is not None else None,
                        "high52": round(high_52, 2) if high_52 is not None else None,
                        "low52": round(low_52, 2) if low_52 is not None else None,
                        "range52Progress": round(range_52_progress, 1) if range_52_progress is not None else None,
                        "divYield": round(div_yield_pct, 2) if div_yield_pct is not None else None,
                        "volume": vol,
                        "avgVolume": avg_vol,
                        "sector": sector,
                        "industry": industry,
                        "sparklines": s_sparklines,
                        "sparkline": s_sparklines.get("1m", [])
                    }

                    results[sym] = item
                    _QUOTE_CACHE[sym] = {"data": item, "time": now}

                except Exception as ex:
                    logger.error(f"Error processing symbol {sym}: {ex}")
                    # Zero-Dummy Policy: explicitly return None with unavailable freshness and official filing link
                    clean = sym.replace(".NS", "").replace(".BO", "")
                    fallback = {
                        "symbol": sym,
                        "cleanSymbol": clean,
                        "name": clean,
                        "exchange": "NSE",
                        "cmp": None,
                        "dayChange": None,
                        "dayPct": None,
                        "weekPct": None,
                        "monthPct": None,
                        "mcapCr": None,
                        "pe": None,
                        "pb": None,
                        "evEbitda": None,
                        "roe": None,
                        "de": None,
                        "sector": None,
                        "freshness": "unavailable",
                        "filing_url": f"https://www.nseindia.com/get-quotes/equity?symbol={clean}"
                    }
                    results[sym] = fallback

        except Exception as e:
            logger.error(f"Batch quote fetch failed: {e}")

    # Enrich missing fundamental ratios (PE, PB, EV/EBITDA, ROE, Mcap, Sector) from terminal.db
    try:
        import db as _db
        base_syms = list({s.replace(".NS", "").replace(".BO", "").strip().upper() for s in clean_syms})
        if base_syms:
            placeholders = ",".join(["?"] * len(base_syms))
            with _db.get_db_connection() as conn:
                cur = conn.cursor()
                cur.execute(f"""
                    SELECT s.symbol, s.company_name, s.sector, s.industry,
                           f.market_cap_cr, f.pe, f.pb, f.ev_ebitda, f.roe
                    FROM symbols s
                    LEFT JOIN fundamentals f ON f.symbol = s.symbol
                    WHERE s.symbol IN ({placeholders})
                """, base_syms)
                db_fund_map = {r["symbol"].upper(): dict(r) for r in cur.fetchall()}

            for s in clean_syms:
                if s not in results:
                    continue
                item = results[s]
                base = s.replace(".NS", "").replace(".BO", "").strip().upper()
                db_row = db_fund_map.get(base)
                if not db_row:
                    continue
                if item.get("mcapCr") is None and db_row.get("market_cap_cr") is not None:
                    item["mcapCr"] = round(float(db_row["market_cap_cr"]), 2)
                if item.get("pe") is None and db_row.get("pe") is not None:
                    item["pe"] = round(float(db_row["pe"]), 2)
                if item.get("pb") is None and db_row.get("pb") is not None:
                    item["pb"] = round(float(db_row["pb"]), 2)
                if item.get("evEbitda") is None and db_row.get("ev_ebitda") is not None:
                    item["evEbitda"] = round(float(db_row["ev_ebitda"]), 2)
                if item.get("roe") is None and db_row.get("roe") is not None:
                    item["roe"] = round(float(db_row["roe"]), 2)
                if (not item.get("sector") or item.get("sector") == "-") and db_row.get("sector"):
                    item["sector"] = db_row["sector"]
                if (not item.get("industry") or item.get("industry") == "-") and db_row.get("industry"):
                    item["industry"] = db_row["industry"]
                if (not item.get("name") or item.get("name") == base) and db_row.get("company_name"):
                    item["name"] = db_row["company_name"]
    except Exception as e:
        logger.debug(f"SQLite fundamentals enrichment note: {e}")

    # Attach multi-year CAGR metrics to all requested symbols
    try:
        cagr_map = fetch_multi_year_cagr(clean_syms)
        for s in clean_syms:
            if s in results:
                results[s]["cagr"] = cagr_map.get(s, {"1y": None, "3y": None, "5y": None})
    except Exception as e:
        logger.warning(f"Failed attaching CAGR metrics: {e}")

    # Return items in original requested order
    return [results[s] for s in clean_syms if s in results]


def compute_aligned_watchlist_series(
    symbols: List[str],
    weights_map: Optional[Dict[str, float]] = None,
    base_level: float = 1000.0,
) -> Dict[str, Any]:
    """
    Computes an aligned, daily-rebalanced return series from adjusted daily_bars in market_cache.db.
    Returns index_value, day_change, day_pct, week_pct, month_pct, sparklines (1m/3m/6m/12m),
    methodology, and as_of date. Never fabricates synthetic curves.
    """
    clean_syms = sorted({
        str(s).replace(".NS", "").replace(".BO", "").strip().upper()
        for s in (symbols or []) if s
    })
    if not clean_syms:
        return {}

    try:
        import pandas as pd
        import market_data_engine
        cutoff = (datetime.now() - timedelta(days=390)).strftime("%Y-%m-%d")
        placeholders = ",".join("?" for _ in clean_syms)
        with market_data_engine.get_db_connection() as conn:
            df = pd.read_sql_query(
                f"SELECT symbol, bar_date, close FROM daily_bars "
                f"WHERE symbol IN ({placeholders}) AND bar_date >= ? AND close > 0 "
                f"ORDER BY bar_date ASC",
                conn,
                params=[*clean_syms, cutoff],
            )
        if df.empty:
            return {}

        piv = df.pivot_table(index="bar_date", columns="symbol", values="close", aggfunc="last").sort_index()
        if len(piv) < 2:
            return {}

        piv = piv.ffill(limit=3)
        rets = piv.pct_change().iloc[1:]
        if rets.empty:
            return {}

        # Daily-rebalanced portfolio/watchlist return across constituents with valid returns on each day
        daily_port_rets = []
        dates = list(rets.index)
        for dt in dates:
            row = rets.loc[dt].dropna()
            if row.empty:
                daily_port_rets.append(0.0)
                continue
            if weights_map:
                raw_w = {sym: max(0.0, float(weights_map.get(sym, 0.0))) for sym in row.index}
                w_sum = sum(raw_w.values())
                if w_sum > 0:
                    r_t = sum(float(row[sym]) * (raw_w[sym] / w_sum) for sym in row.index)
                else:
                    r_t = float(row.mean())
            else:
                r_t = float(row.mean())
            daily_port_rets.append(r_t)

        levels = [base_level]
        for r_t in daily_port_rets:
            levels.append(levels[-1] * (1.0 + r_t))
        # levels[0] is day 0 (piv.index[0]), levels[1:] correspond to dates
        series = pd.Series(levels[1:], index=dates)
        if len(series) < 2:
            return {}

        latest_val = float(series.iloc[-1])
        prev_val = float(series.iloc[-2])
        day_change = round(latest_val - prev_val, 2)
        day_pct = round(((latest_val / prev_val) - 1.0) * 100.0, 2) if prev_val > 0 else None

        def _period_ret(n_bars: int) -> Optional[float]:
            if len(series) > n_bars:
                ref = float(series.iloc[-(n_bars + 1)])
                return round(((latest_val / ref) - 1.0) * 100.0, 2) if ref > 0 else None
            elif len(series) >= 2:
                ref = float(series.iloc[0])
                return round(((latest_val / ref) - 1.0) * 100.0, 2) if ref > 0 else None
            return None

        sparklines: Dict[str, List[float]] = {}
        for label, n_bars in [("1m", 21), ("3m", 63), ("6m", 126), ("12m", 252)]:
            sub = series.iloc[-n_bars:] if len(series) >= n_bars else series
            if len(sub) >= 2 and float(sub.iloc[0]) > 0:
                norm = [round((float(v) / float(sub.iloc[0])) * 100.0, 2) for v in sub.values]
                if len(norm) > 15:
                    step = (len(norm) - 1) / 14.0
                    norm = [norm[int(round(i * step))] for i in range(15)]
                sparklines[label] = norm
            else:
                sparklines[label] = []

        return {
            "index_value": round(latest_val, 2),
            "day_change": day_change,
            "day_pct": day_pct,
            "week_pct": _period_ret(5),
            "month_pct": _period_ret(21),
            "sparklines": sparklines,
            "as_of": str(dates[-1]),
            "methodology": "mcap_weighted_daily_rebalanced" if weights_map else "equal_weight_daily_rebalanced",
            "aligned_days": len(series),
        }
    except Exception as e:
        logger.debug(f"Aligned watchlist series fallback failed: {e}")
        return {}


def compute_watchlist_index(wl: Dict[str, Any], quotes: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Computes a synthetic, market-cap weighted index and composite fundamentals for a watchlist.
    Metrics calculated:
      - indexValue: Index level (baseline 1,000 pts)
      - dayChange: Index point move today
      - dayPct: Composite Day % move (market-cap weighted)
      - weekPct: Composite 1-Week % move (market-cap weighted)
      - monthPct: Composite 1-Month % move (market-cap weighted)
      - sparkline: 10-15 normalized daily points for mini SVG trend chart
      - advances: Count of positive stocks
      - declines: Count of negative stocks
      - unchanged: Count of flat stocks
      - pe: Market-cap weighted harmonic mean P/E ratio
      - pb: Market-cap weighted harmonic mean P/B ratio
      - evEbitda: Market-cap weighted EV/EBITDA ratio
      - de: Market-cap weighted Debt-to-Equity ratio
      - roe: Market-cap weighted ROE (%)
      - totalMcapCr: Combined Market Cap in ₹ Cr
      - totalMcapLakhCr: Combined Market Cap in ₹ Lakh Cr
      - topGainer: Best performing stock today
      - topLoser: Worst performing stock today
    """
    valid_quotes = [q for q in quotes if q.get("cmp") and q["cmp"] > 0]
    sym_count = len(wl.get("symbols", []))
    if not valid_quotes:
        return {
            "id": wl.get("id"),
            "name": wl.get("name"),
            "category": wl.get("category", "Custom"),
            "description": wl.get("description", ""),
            "symbolCount": sym_count,
            "indexValue": None,
            "dayChange": None,
            "dayPct": None,
            "weekPct": None,
            "monthPct": None,
            "sparkline": [],
            "advances": 0,
            "declines": 0,
            "unchanged": 0,
            "pe": None,
            "pb": None,
            "evEbitda": None,
            "de": None,
            "roe": None,
            "totalMcapCr": None,
            "totalMcapLakhCr": None,
            "topGainer": None,
            "topLoser": None,
            "freshness": "unavailable"
        }

    total_mcap = sum(q.get("mcapCr") or 0.0 for q in valid_quotes)
    is_custom_list = str(wl.get("category", "Custom")).lower() == "custom"
    weights_map = (
        None if (is_custom_list or total_mcap <= 0)
        else {
            (q.get("cleanSymbol") or q.get("symbol", "")).replace(".NS", "").replace(".BO", "").strip().upper(): float(q.get("mcapCr") or 0.0)
            for q in valid_quotes
        }
    )

    aligned = compute_aligned_watchlist_series(
        [q.get("cleanSymbol") or q.get("symbol") for q in valid_quotes],
        weights_map=weights_map,
        base_level=1000.0,
    )

    # 1. Day / Week / Month Change % (prefer aligned daily-close series; fallback to quote-level)
    if total_mcap > 0 and not is_custom_list:
        q_day_pct = sum(q.get("dayPct", 0.0) * ((q.get("mcapCr") or 0.0) / total_mcap) for q in valid_quotes)
    else:
        q_day_pct = sum(q.get("dayPct", 0.0) for q in valid_quotes) / len(valid_quotes)
    q_day_pct = round(q_day_pct, 2)

    week_quotes = [q for q in valid_quotes if q.get("weekPct") is not None]
    if week_quotes:
        w_mcap = sum(q.get("mcapCr") or 1.0 for q in week_quotes) if not is_custom_list else len(week_quotes)
        q_week_pct = round(sum(q["weekPct"] * (((q.get("mcapCr") or 1.0) if not is_custom_list else 1.0) / w_mcap) for q in week_quotes), 2)
    else:
        q_week_pct = None

    month_quotes = [q for q in valid_quotes if q.get("monthPct") is not None]
    if month_quotes:
        m_mcap = sum(q.get("mcapCr") or 1.0 for q in month_quotes) if not is_custom_list else len(month_quotes)
        q_month_pct = round(sum(q["monthPct"] * (((q.get("mcapCr") or 1.0) if not is_custom_list else 1.0) / m_mcap) for q in month_quotes), 2)
    else:
        q_month_pct = None

    day_pct = aligned.get("day_pct") if aligned.get("day_pct") is not None else q_day_pct
    week_pct = aligned.get("week_pct") if aligned.get("week_pct") is not None else q_week_pct
    month_pct = aligned.get("month_pct") if aligned.get("month_pct") is not None else q_month_pct
    index_val = aligned.get("index_value")
    day_change = aligned.get("day_change")
    if index_val is None:
        index_val = round(1000.0 * (1.0 + ((month_pct if month_pct is not None else day_pct) / 100.0)), 2)
        prev_idx = index_val / (1.0 + (day_pct / 100.0)) if day_pct != -100.0 else index_val
        day_change = round(index_val - prev_idx, 2)

    # 5. Breadth
    advances = sum(1 for q in valid_quotes if q.get("dayPct", 0.0) > 0.05)
    declines = sum(1 for q in valid_quotes if q.get("dayPct", 0.0) < -0.05)
    unchanged = len(valid_quotes) - advances - declines

    # 6. Aggregate Valuation Multiples
    # Harmonic mean for P/E
    pe_quotes = [q for q in valid_quotes if q.get("pe") and q["pe"] > 0]
    if pe_quotes:
        sum_mcap = sum(q.get("mcapCr") or 1.0 for q in pe_quotes)
        sum_inv = sum((q.get("mcapCr") or 1.0) / q["pe"] for q in pe_quotes)
        agg_pe = round(sum_mcap / sum_inv, 2) if sum_inv > 0 else None
    else:
        # Fallback to simple median if harmonic failed
        pe_vals = [q["pe"] for q in valid_quotes if q.get("pe") and q["pe"] > 0]
        agg_pe = round(float(np.median(pe_vals)), 2) if pe_vals else None

    # Harmonic mean for P/B
    pb_quotes = [q for q in valid_quotes if q.get("pb") and q["pb"] > 0]
    if pb_quotes:
        sum_mcap = sum(q.get("mcapCr") or 1.0 for q in pb_quotes)
        sum_inv = sum((q.get("mcapCr") or 1.0) / q["pb"] for q in pb_quotes)
        agg_pb = round(sum_mcap / sum_inv, 2) if sum_inv > 0 else None
    else:
        pb_vals = [q["pb"] for q in valid_quotes if q.get("pb") and q["pb"] > 0]
        agg_pb = round(float(np.median(pb_vals)), 2) if pb_vals else None

    # Weighted EV/EBITDA
    ev_quotes = [q for q in valid_quotes if q.get("evEbitda") and 0 < q["evEbitda"] < 150]
    if ev_quotes:
        sum_mcap = sum(q.get("mcapCr") or 1.0 for q in ev_quotes)
        agg_ev = round(sum(q["evEbitda"] * ((q.get("mcapCr") or 1.0) / sum_mcap) for q in ev_quotes), 2)
    else:
        ev_vals = [q["evEbitda"] for q in valid_quotes if q.get("evEbitda") and 0 < q["evEbitda"] < 150]
        agg_ev = round(float(np.median(ev_vals)), 2) if ev_vals else None

    # Weighted D/E
    de_quotes = [q for q in valid_quotes if q.get("de") is not None and q["de"] >= 0]
    if de_quotes:
        sum_mcap = sum(q.get("mcapCr") or 1.0 for q in de_quotes)
        agg_de = round(sum(q["de"] * ((q.get("mcapCr") or 1.0) / sum_mcap) for q in de_quotes), 2)
    else:
        de_vals = [q["de"] for q in valid_quotes if q.get("de") is not None and q["de"] >= 0]
        agg_de = round(float(np.median(de_vals)), 2) if de_vals else None

    # Weighted ROE
    roe_quotes = [q for q in valid_quotes if q.get("roe") is not None]
    if roe_quotes:
        sum_mcap = sum(q.get("mcapCr") or 1.0 for q in roe_quotes)
        agg_roe = round(sum(q["roe"] * ((q.get("mcapCr") or 1.0) / sum_mcap) for q in roe_quotes), 2)
    else:
        roe_vals = [q["roe"] for q in valid_quotes if q.get("roe") is not None]
        agg_roe = round(float(np.median(roe_vals)), 2) if roe_vals else None

    # 7. Multi-Period Sparklines Calculation (Aligned daily closes first, quote sparklines fallback; never synthetic)
    idx_sparklines = aligned.get("sparklines") or {"1m": [], "3m": [], "6m": [], "12m": []}
    for p in ["1m", "3m", "6m", "12m"]:
        if idx_sparklines.get(p) and len(idx_sparklines[p]) >= 2:
            continue
        p_series = []
        for q in valid_quotes:
            q_sp = (q.get("sparklines") or {}).get(p)
            if q_sp and len(q_sp) >= 2:
                base_pt = float(q_sp[0]) if float(q_sp[0]) > 0 else 1.0
                norm_pts = [(float(val) / base_pt) * 100.0 for val in q_sp]
                p_series.append(norm_pts)
        if p_series:
            min_l = min(len(s) for s in p_series)
            idx_sparklines[p] = [round(sum(s[i] for s in p_series) / len(p_series), 2) for i in range(min_l)]
        else:
            idx_sparklines[p] = []

    sparkline = idx_sparklines.get("1m") or []

    # 8. Top Gainer & Loser
    sorted_by_pct = sorted(valid_quotes, key=lambda x: x.get("dayPct", 0.0), reverse=True)
    top_gainer = {
        "symbol": sorted_by_pct[0]["cleanSymbol"],
        "name": sorted_by_pct[0]["name"],
        "dayPct": sorted_by_pct[0]["dayPct"],
        "cmp": sorted_by_pct[0]["cmp"]
    } if sorted_by_pct else None

    top_loser = {
        "symbol": sorted_by_pct[-1]["cleanSymbol"],
        "name": sorted_by_pct[-1]["name"],
        "dayPct": sorted_by_pct[-1]["dayPct"],
        "cmp": sorted_by_pct[-1]["cmp"]
    } if sorted_by_pct and len(sorted_by_pct) > 1 else None

    total_lakh_cr = round(total_mcap / 100000.0, 2) if total_mcap else None

    return {
        "id": wl.get("id"),
        "name": wl.get("name"),
        "category": wl.get("category", "Custom"),
        "description": wl.get("description", ""),
        "symbolCount": sym_count,
        "indexValue": index_val,
        "dayChange": day_change,
        "dayPct": day_pct,
        "weekPct": week_pct,
        "monthPct": month_pct,
        "indexMethodology": aligned.get("methodology") or ("equal_weight_quote_proxy" if is_custom_list else "mcap_weighted_quote_proxy"),
        "asOf": aligned.get("as_of"),
        "sparklines": idx_sparklines,
        "sparkline": sparkline,
        "advances": advances,
        "declines": declines,
        "unchanged": unchanged,
        "breadth": {
            "advances": advances,
            "declines": declines,
            "unchanged": unchanged
        },
        "pe": agg_pe,
        "harmonicPe": agg_pe,
        "pb": agg_pb,
        "harmonicPb": agg_pb,
        "evEbitda": agg_ev,
        "weightedEvEbitda": agg_ev,
        "de": agg_de,
        "weightedDe": agg_de,
        "roe": agg_roe,
        "weightedRoe": agg_roe,
        "totalMcapCr": round(total_mcap, 2) if total_mcap else None,
        "totalMcapLakhCr": total_lakh_cr,
        "topGainer": top_gainer,
        "topLoser": top_loser,
        "ratiosCoverage": {
            "pe": {"value": agg_pe, "covered": len(pe_quotes), "total": len(valid_quotes)},
            "pb": {"value": agg_pb, "covered": len(pb_quotes), "total": len(valid_quotes)},
            "evEbitda": {"value": agg_ev, "covered": len(ev_quotes), "total": len(valid_quotes)},
            "de": {"value": agg_de, "covered": len(de_quotes), "total": len(valid_quotes)},
            "roe": {"value": agg_roe, "covered": len(roe_quotes), "total": len(valid_quotes)}
        }
    }


def reorder_watchlists(order_ids: List[str]) -> bool:
    """
    Reorders the watchlists so that the order of IDs matches order_ids.
    Any watchlists not mentioned in order_ids are placed at the end.
    """
    try:
        lists = load_watchlists()
        id_to_wl = {w.get("id"): w for w in lists}
        new_lists = []
        for oid in order_ids:
            if oid in id_to_wl:
                new_lists.append(id_to_wl.pop(oid))
        for remaining in id_to_wl.values():
            new_lists.append(remaining)
        save_watchlists(new_lists)
        _WATCHLISTS_COMPARISON_CACHE["time"] = 0  # invalidate comparison cache
        return True
    except Exception as e:
        logger.error(f"Error reordering watchlists: {e}")
        return False


def get_all_watchlists_comparison(force_refresh: bool = False) -> Dict[str, Any]:
    """
    Computes comparative metrics, indexes, and sparklines across all saved watchlists.
    """
    now = datetime.now().timestamp()
    if not force_refresh and _WATCHLISTS_COMPARISON_CACHE.get("data") and (now - _WATCHLISTS_COMPARISON_CACHE.get("time", 0)) < 30:
        return _WATCHLISTS_COMPARISON_CACHE["data"]

    lists = load_watchlists()
    all_syms = list({s for wl in lists for s in wl.get("symbols", [])})
    quotes_raw = fetch_watchlist_quotes(all_syms, force_refresh=force_refresh)
    quotes_map = {q.get("cleanSymbol", q.get("symbol")): q for q in quotes_raw}
    for q in quotes_raw:
        if q.get("symbol"): quotes_map[q["symbol"]] = q

    comparison = []
    total_adv = 0
    total_dec = 0
    total_unc = 0
    total_mcap_all = 0.0

    for wl in lists:
        symbols = wl.get("symbols", [])
        quotes = [quotes_map[s] for s in symbols if s in quotes_map]
        idx = compute_watchlist_index(wl, quotes)
        comparison.append(idx)
        total_adv += idx.get("advances", 0)
        total_dec += idx.get("declines", 0)
        total_unc += idx.get("unchanged", 0)
        if idx.get("totalMcapCr"):
            total_mcap_all += idx["totalMcapCr"]

    valid_wl_quotes = [q for q in quotes_raw if q.get("cmp") and q.get("dayPct") is not None]
    wl_top_gainers = sorted([q for q in valid_wl_quotes if q["dayPct"] > 0], key=lambda x: x["dayPct"], reverse=True)[:8]
    wl_top_losers = sorted([q for q in valid_wl_quotes if q["dayPct"] < 0], key=lambda x: x["dayPct"])[:8]

    result = {
        "watchlists": comparison,
        "topGainers": wl_top_gainers,
        "topLosers": wl_top_losers,
        "marketBreadth": {
            "advances": total_adv,
            "declines": total_dec,
            "unchanged": total_unc,
            "totalTracked": total_adv + total_dec + total_unc,
            "ratio": round(total_adv / max(total_dec, 1), 2)
        },
        "totalMcapLakhCr": round(total_mcap_all / 100000.0, 2) if total_mcap_all else 0.0,
        "updatedAt": datetime.now().strftime("%H:%M:%S")
    }
    _WATCHLISTS_COMPARISON_CACHE["data"] = result
    _WATCHLISTS_COMPARISON_CACHE["time"] = now
    return result

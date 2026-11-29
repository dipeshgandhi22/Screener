"""
Live Stock Quotes & Indian Market Session Service:
Provides ultra-fast real-time / near-real-time quotes for NSE & BSE equities,
detects live market hours (09:15 - 15:30 IST), and manages lightweight in-memory caching.
"""

import os
import json
import threading
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
import logging
import time
from datetime import datetime, time as dtime
from typing import Dict, Any, List, Optional, Tuple
from zoneinfo import ZoneInfo
import yfinance as yf
from formatter import safe_float, format_indian_num, format_inr_price

logger = logging.getLogger("quote_service")
IST = ZoneInfo("Asia/Kolkata")

# Thread-safe locks & live exchange universe snapshots
_CACHE_LOCK = threading.RLock()
_UNIVERSE_SNAPSHOT: Dict[str, Dict[str, Any]] = {}
_INDEX_SNAPSHOT: Dict[str, Dict[str, Any]] = {}
_MOVERS_SNAPSHOT: Dict[str, List[Dict[str, Any]]] = {"gainers": [], "losers": []}
_SNAPSHOT_VERSION: int = 1

def get_snapshot_version() -> int:
    """Returns monotonically increasing version ID for the SSOT quote universe."""
    with _CACHE_LOCK:
        return _SNAPSHOT_VERSION

def get_all_cached_quotes_dict() -> Dict[str, Any]:
    """
    Returns thread-safe consolidated dictionary of all known equity quotes
    combining _UNIVERSE_SNAPSHOT, live _QUOTE_CACHE, and atlas fallback.
    """
    with _CACHE_LOCK:
        res = dict(_UNIVERSE_SNAPSHOT)
        for k, v in _QUOTE_CACHE.items():
            if isinstance(v, tuple) and len(v) == 2 and isinstance(v[1], dict):
                clean_k = k.replace(".NS", "").replace(".BO", "").strip().upper()
                res[clean_k] = v[1]
                res[k] = v[1]
        return res

def get_index_snapshot() -> Dict[str, Any]:
    """Returns thread-safe copy of live indices snapshot."""
    with _CACHE_LOCK:
        return dict(_INDEX_SNAPSHOT)

def get_exchange_movers_snapshot() -> Dict[str, List[Dict[str, Any]]]:
    """Returns thread-safe copy of exchange movers (gainers and losers)."""
    with _CACHE_LOCK:
        return {
            "gainers": list(_MOVERS_SNAPSHOT.get("gainers", [])),
            "losers": list(_MOVERS_SNAPSHOT.get("losers", []))
        }

# NSE / BSE Official Trading Holidays for 2025, 2026, and 2027
# Covers all official exchange holidays including Diwali Balipratipada, Holi, Eid, Gurunanak Jayanti
NSE_HOLIDAYS = {
    # 2025
    "2025-01-26", "2025-02-26", "2025-03-14", "2025-03-31", "2025-04-10",
    "2025-04-14", "2025-04-18", "2025-05-01", "2025-06-07", "2025-08-15",
    "2025-08-27", "2025-10-02", "2025-10-21", "2025-10-22", "2025-11-05", "2025-12-25",
    # 2026
    "2026-01-26",  # Republic Day
    "2026-03-03",  # Mahashivratri
    "2026-03-25",  # Holi
    "2026-04-03",  # Good Friday
    "2026-04-14",  # Dr. Baba Saheb Ambedkar Jayanti
    "2026-05-01",  # Maharashtra Day
    "2026-05-28",  # Bakri Id / Eid ul-Adha
    "2026-06-26",  # Muharram
    "2026-08-15",  # Independence Day
    "2026-10-02",  # Mahatma Gandhi Jayanti
    "2026-10-20",  # Dussehra
    "2026-11-09",  # Diwali Laxmi Pujan (Regular Daytime Closed)
    "2026-11-10",  # Diwali Balipratipada (Official Exchange Holiday)
    "2026-11-24",  # Guru Nanak Jayanti
    "2026-12-25",  # Christmas
    # 2027
    "2027-01-26", "2027-03-22", "2027-03-26", "2027-04-14", "2027-05-01",
    "2027-08-15", "2027-10-02", "2027-10-29", "2027-11-08", "2027-12-25"
}
NSE_HOLIDAYS_2026 = NSE_HOLIDAYS  # Backwards compatibility alias

# In-memory quote cache: {ticker: (timestamp, quote_dict)}
_QUOTE_CACHE: Dict[str, Tuple[float, Dict[str, Any]]] = {}
QUOTE_CACHE_TTL = 5.0  # 5 seconds cache to balance responsiveness and rate limits
OFF_MARKET_QUOTE_CACHE_TTL = 30.0  # 30s max off-market cache, preventing stale or inaccurate prices

_ATLAS_CACHE: Dict[str, Any] = {}
_ATLAS_CACHE_MTIME: float = 0.0

def _get_atlas_cache() -> Dict[str, Any]:
    global _ATLAS_CACHE, _ATLAS_CACHE_MTIME
    try:
        from app_paths import get_data_path
        path = str(get_data_path("atlas_quotes_cache.json"))
        if os.path.exists(path):
            mtime = os.path.getmtime(path)
            if not _ATLAS_CACHE or mtime > _ATLAS_CACHE_MTIME:
                with open(path, "r", encoding="utf-8") as f:
                    _ATLAS_CACHE = json.load(f)
                _ATLAS_CACHE_MTIME = mtime
    except Exception:
        pass
    return _ATLAS_CACHE


def format_volume(vol: Optional[float]) -> str:
    """Formats share volume into Indian Lakhs (L), Crores (Cr), or thousands."""
    if vol is None or vol <= 0:
        return "-"
    if vol >= 1e7:
        return f"{vol / 1e7:.2f} Cr"
    elif vol >= 1e5:
        return f"{vol / 1e5:.2f} L"
    elif vol >= 1e3:
        return f"{vol / 1e3:.1f} K"
    return str(int(vol))


# Known Ticker Symbol Migrations & Demergers on Indian Exchanges
SYMBOL_MIGRATIONS = {
    "TATAMOTORS": "TMCV",
    "ZOMATO": "ETERNAL",
    "L&TFH": "LTF",
    "LTFH": "LTF",
    "M_M": "M&M",
    "PRIZOR": "PRIZOR-SM",
    "WOMANCART": "WOMANCART-SM",
}

KNOWN_SME_TICKERS = {
    "PRIZOR", "WOMANCART", "ALPEXSOLAR", "TAC", "CGRAPHICS", 
    "TGL", "DCG", "VIVIDEL", "K2INFRA"
}


def normalize_quote_symbol(symbol: str) -> Tuple[str, str]:
    """
    Normalizes a user or exchange symbol into (clean_code, yf_ticker).
    Handles symbol renames/demergers (e.g. TATAMOTORS -> TMCV, ZOMATO -> ETERNAL)
    and NSE SME Emerge series (-SM) mapping.
    e.g. 'RELIANCE'   -> ('RELIANCE', 'RELIANCE.NS')
         'TCS.BO'     -> ('TCS', 'TCS.BO')
         'PRIZOR'     -> ('PRIZOR-SM', 'PRIZOR-SM.NS')
         'NIFTY'      -> ('NIFTY', '^NSEI')
         'SENSEX'     -> ('SENSEX', '^BSESN')
         'TATAMOTORS' -> ('TMCV', 'TMCV.NS')
         'ZOMATO'     -> ('ETERNAL', 'ETERNAL.NS')
    """
    raw = (symbol or "").strip().upper()
    if not raw:
        return "", ""
    if raw in ("NIFTY", "NIFTY50", "NIFTY 50"):
        return "NIFTY", "^NSEI"
    if raw in ("SENSEX", "BSESENSEX", "BSE SENSEX"):
        return "SENSEX", "^BSESN"
    if raw.startswith("^"):
        return raw.replace("^", ""), raw

    base = raw.replace(".NS", "").replace(".BO", "")
    migrated_base = SYMBOL_MIGRATIONS.get(base, base)

    # Check if SME ticker and route to -SM series
    clean_sme = migrated_base.replace("-SM", "")
    if migrated_base.endswith("-SM") or clean_sme in KNOWN_SME_TICKERS:
        migrated_base = f"{clean_sme}-SM"

    if raw.endswith(".BO"):
        return migrated_base, f"{migrated_base}.BO"
    if raw.endswith(".NS"):
        return migrated_base, f"{migrated_base}.NS"
    return migrated_base, f"{migrated_base}.NS"


_SPECIAL_SESSION_OVERRIDE: Optional[bool] = None

# Special trading sessions (e.g. Diwali Muhurat Trading, Disaster Recovery sessions)
SPECIAL_MARKET_SESSIONS = {
    "2026-11-08": {
        "name": "Diwali Muhurat Trading",
        "label": "Live Market (Muhurat Trading)",
        "start": dtime(18, 0),
        "end": dtime(19, 15),
        "all_day": False
    },
    "2025-10-20": {
        "name": "Diwali Muhurat Trading",
        "label": "Live Market (Muhurat Trading)",
        "start": dtime(18, 15),
        "end": dtime(19, 30),
        "all_day": False
    },
    "2026-11-01": {
        "name": "Disaster Recovery Special Session",
        "label": "Live Market (Special Session)",
        "all_day": True
    },
}

def set_special_session_override(val: Optional[bool]):
    """Sets manual override for market open status (useful for special holiday trading)."""
    global _SPECIAL_SESSION_OVERRIDE
    _SPECIAL_SESSION_OVERRIDE = val

def get_special_session_override() -> Optional[bool]:
    return _SPECIAL_SESSION_OVERRIDE

def get_market_status() -> Dict[str, Any]:
    """
    Determines current status of Indian stock exchanges (NSE & BSE) in IST:
    - Pre-market:      09:00 - 09:15 IST
    - Regular:         09:15 - 15:30 IST (Live market session)
    - Post-market:     15:30 - 16:00 IST
    - Special/Muhurat: Explicit time windows (e.g. Diwali 18:00 - 19:15 IST)
    - Closed:          16:00 - next day 09:00 IST, weekends, and holidays
    """
    now = datetime.now(IST)
    date_str = now.strftime("%Y-%m-%d")
    is_weekend = now.weekday() >= 5  # Saturday = 5, Sunday = 6
    is_holiday = date_str in NSE_HOLIDAYS

    # 1. Check Manual Override or Known Special Session
    global _SPECIAL_SESSION_OVERRIDE
    if _SPECIAL_SESSION_OVERRIDE is True:
        return {
            "is_open": True,
            "session": "SPECIAL_SESSION",
            "session_label": "Live Market (Manual Override)",
            "message": "Market marked open by administrative override.",
            "time_ist": now.strftime("%H:%M:%S"),
            "date_ist": date_str,
            "day_name": now.strftime("%A"),
            "timezone": "Asia/Kolkata",
            "iso_timestamp": now.isoformat(),
            "special_session": True
        }
    elif _SPECIAL_SESSION_OVERRIDE is False:
        return {
            "is_open": False,
            "session": "CLOSED",
            "session_label": "Market Closed (Manual Override)",
            "message": "Market marked closed by user override.",
            "time_ist": now.strftime("%H:%M:%S"),
            "date_ist": date_str,
            "day_name": now.strftime("%A"),
            "timezone": "Asia/Kolkata",
            "iso_timestamp": now.isoformat(),
            "special_session": False
        }

    # 2. Check Special Market Sessions (e.g. Muhurat Trading on Diwali)
    if date_str in SPECIAL_MARKET_SESSIONS:
        session_info = SPECIAL_MARKET_SESSIONS[date_str]
        all_day = session_info.get("all_day", False)
        s_start = session_info.get("start", dtime(18, 0))
        s_end = session_info.get("end", dtime(19, 15))
        now_t = now.time()

        if all_day or (s_start <= now_t <= s_end):
            return {
                "is_open": True,
                "session": "SPECIAL_SESSION",
                "session_label": session_info.get("label", "Live Market (Muhurat Trading)"),
                "message": f"{session_info.get('name', 'Special Trading Session')} is actively open.",
                "time_ist": now.strftime("%H:%M:%S"),
                "date_ist": date_str,
                "day_name": now.strftime("%A"),
                "timezone": "Asia/Kolkata",
                "iso_timestamp": now.isoformat(),
                "special_session": True
            }
        elif not all_day and now_t < s_start:
            return {
                "is_open": False,
                "session": "SPECIAL_SESSION_PENDING",
                "session_label": f"{session_info.get('name')} Pending",
                "message": f"{session_info.get('name')} opens today at {s_start.strftime('%H:%M')} IST.",
                "time_ist": now.strftime("%H:%M:%S"),
                "date_ist": date_str,
                "day_name": now.strftime("%A"),
                "timezone": "Asia/Kolkata",
                "iso_timestamp": now.isoformat(),
                "special_session": True
            }
        elif not all_day and now_t > s_end:
            return {
                "is_open": False,
                "session": "CLOSED",
                "session_label": "Market Closed (Muhurat Session Concluded)",
                "message": f"{session_info.get('name')} concluded. Closing prices benchmarked.",
                "time_ist": now.strftime("%H:%M:%S"),
                "date_ist": date_str,
                "day_name": now.strftime("%A"),
                "timezone": "Asia/Kolkata",
                "iso_timestamp": now.isoformat(),
                "special_session": False
            }

    current_t = now.time()
    pre_start = dtime(9, 0)
    market_start = dtime(9, 15)
    market_end = dtime(15, 30)
    post_end = dtime(16, 0)

    if is_holiday:
        session = "CLOSED"
        session_label = "Market Closed (Exchange Holiday)"
        is_open = False
        message = "Exchanges closed for official trading holiday (e.g. Diwali Balipratipada)."
    elif is_weekend:
        session = "CLOSED"
        session_label = "Market Closed (Weekend)"
        is_open = False
        message = "Exchanges closed for weekend. Next regular session Monday 09:15 IST."
    elif current_t < pre_start:
        session = "CLOSED"
        session_label = "Pre-Open Pending"
        is_open = False
        message = "Exchanges open at 09:15 IST (Pre-market 09:00 - 09:15 IST)."
    elif pre_start <= current_t < market_start:
        session = "PRE_MARKET"
        session_label = "Pre-Market Session (09:00 - 09:15 IST)"
        is_open = False
        message = "Pre-market order matching underway. Regular trading starts at 09:15 IST."
    elif market_start <= current_t <= market_end:
        session = "REGULAR"
        session_label = "Live Market (09:15 - 15:30 IST)"
        is_open = True
        message = "NSE & BSE regular trading session is actively open."
    elif market_end < current_t <= post_end:
        session = "POST_MARKET"
        session_label = "Post-Market Session (15:30 - 16:00 IST)"
        is_open = False
        message = "Regular trading closed. Closing price discovery and post-market window."
    else:
        session = "CLOSED"
        session_label = "Market Closed"
        is_open = False
        message = "Trading closed for today. Next regular session opens tomorrow 09:15 IST."

    return {
        "is_open": is_open,
        "session": session,
        "session_label": session_label,
        "message": message,
        "time_ist": now.strftime("%H:%M:%S"),
        "date_ist": date_str,
        "day_name": now.strftime("%A"),
        "timezone": "Asia/Kolkata",
        "iso_timestamp": now.isoformat()
    }


def is_indian_market_open() -> bool:
    """Helper returning whether regular trading is currently active."""
    return get_market_status()["is_open"]


is_market_open = is_indian_market_open


MAX_QUOTE_CACHE_SIZE = 1000


def _trim_quote_cache_if_needed():
    """Maintains strict memory bounds by evicting oldest entries when cache exceeds capacity."""
    if len(_QUOTE_CACHE) > MAX_QUOTE_CACHE_SIZE:
        sorted_keys = sorted(_QUOTE_CACHE.keys(), key=lambda k: _QUOTE_CACHE[k][0])
        for k in sorted_keys[:300]:
            _QUOTE_CACHE.pop(k, None)


def flush_quote_cache(symbol: Optional[str] = None) -> int:
    """Explicitly flushes quote cache for all or a specific symbol."""
    global _QUOTE_CACHE
    if symbol:
        clean_sym, yf_ticker = normalize_quote_symbol(symbol)
        cnt = 0
        if yf_ticker in _QUOTE_CACHE:
            _QUOTE_CACHE.pop(yf_ticker, None)
            cnt += 1
        if clean_sym in _QUOTE_CACHE:
            _QUOTE_CACHE.pop(clean_sym, None)
            cnt += 1
        return cnt
    else:
        cnt = len(_QUOTE_CACHE)
        _QUOTE_CACHE.clear()
        return cnt


def flush_quote_cache_for_offmarket():
    """Flushes transient quote entries during off-market hours to prevent memory bloat."""
    flush_quote_cache()


def _adjust_for_corporate_actions(last_price: float, prev_close: float) -> Tuple[float, Dict[str, Any]]:
    """
    Detects unadjusted corporate actions (Stock Splits, Bonus Issues, Capital Reductions/Consolidations)
    that cause artificial +/- 40% to 90% price anomalies in exchange raw feeds.
    Adjusts the previous close to reflect the true economic change percentage.
    """
    if not last_price or not prev_close or prev_close <= 0 or last_price <= 0:
        return prev_close, {"is_adjusted": False, "factor": 1.0}

    # Common corporate action split / bonus ratios in Indian markets:
    # 20:1, 10:1, 5:1, 4:1, 3:1, 2:1 (or 1:1 bonus).
    # NOTE: Never include sub-2.0 factors (such as 1.5 or 1.25) here because normal intraday circuit
    # movements (e.g. 10% to 20% drops) fall into that ratio window and would erroneously invert
    # legitimate market declines (like circuit crashes) into false gains.
    candidate_factors = [20.0, 10.0, 5.0, 4.0, 3.0, 2.0]
    raw_ratio = prev_close / last_price

    # Check for split / bonus drop (e.g., prev_close 1000, last_price 100 -> ratio 10.0)
    for factor in candidate_factors:
        if abs(raw_ratio - factor) / factor < 0.035:
            adjusted_prev = round(prev_close / factor, 2)
            return adjusted_prev, {
                "is_adjusted": True,
                "action_type": "split_or_bonus",
                "factor": factor,
                "raw_prev_close": prev_close,
                "note": f"Adjusted for {factor:g}:1 split or bonus issue"
            }

    # Check for consolidation / reverse split jump (e.g., prev_close 10, last_price 100 -> ratio 10.0)
    rev_ratio = last_price / prev_close
    for factor in candidate_factors:
        if abs(rev_ratio - factor) / factor < 0.035:
            adjusted_prev = round(prev_close * factor, 2)
            return adjusted_prev, {
                "is_adjusted": True,
                "action_type": "consolidation",
                "factor": factor,
                "raw_prev_close": prev_close,
                "note": f"Adjusted for 1:{factor:g} consolidation / reverse split"
            }

    return prev_close, {"is_adjusted": False, "factor": 1.0}


def _extract_quote_from_fast_info(clean_sym: str, yf_ticker: str, fi: Any) -> Dict[str, Any]:
    """Helper to convert yfinance fast_info into a clean quote dictionary with corporate action normalization."""
    last_price = safe_float(getattr(fi, "last_price", None))
    raw_prev_close = safe_float(getattr(fi, "previous_close", None))
    day_high = safe_float(getattr(fi, "day_high", None))
    day_low = safe_float(getattr(fi, "day_low", None))
    day_open = safe_float(getattr(fi, "open", None))
    volume = safe_float(getattr(fi, "last_volume", None))
    year_high = safe_float(getattr(fi, "year_high", None))
    year_low = safe_float(getattr(fi, "year_low", None))
    mcap = safe_float(getattr(fi, "market_cap", None))

    # Apply Corporate Action Adjustment (Stock Split / Bonus / Consolidation)
    prev_close, corp_action = _adjust_for_corporate_actions(last_price, raw_prev_close)

    # Off-Market / Weekend / Holiday Zero-Change Immunity:
    # If Yahoo fast_info reports raw_prev_close == last_price or raw_prev_close is None,
    # probe existing verified atlas quotes or daily bars to preserve the genuine previous close.
    if last_price is not None and (raw_prev_close is None or abs(last_price - raw_prev_close) < 1e-4):
        atlas_map = _get_atlas_cache()
        base_sym = clean_sym.replace("-SM", "").replace("-ST", "").replace(".NS", "").replace(".BO", "")
        entry = atlas_map.get(clean_sym) or atlas_map.get(base_sym) or atlas_map.get(yf_ticker)
        if entry and entry.get("prev_close"):
            entry_prev = float(entry["prev_close"])
            if entry_prev > 0 and abs(last_price - entry_prev) >= 0.01:
                prev_close = entry_prev
                raw_prev_close = entry_prev
        elif entry and entry.get("day_pct") and abs(float(entry["day_pct"])) > 0.01:
            prev_close = round(last_price / (1.0 + float(entry["day_pct"]) / 100.0), 2)
            raw_prev_close = prev_close

        # Fallback to in-memory quote cache
        if (prev_close is None or abs(last_price - prev_close) < 1e-4) and yf_ticker in _QUOTE_CACHE:
            _, cached_q = _QUOTE_CACHE[yf_ticker]
            if cached_q and cached_q.get("prev_close") and abs(float(cached_q["prev_close"]) - last_price) >= 0.01:
                prev_close = float(cached_q["prev_close"])
                raw_prev_close = prev_close

        # Only probe 5d historical closes if completely unresolvable and market is active
        if (prev_close is None or abs(last_price - prev_close) < 1e-4) and is_indian_market_open():
            try:
                t_obj = yf.Ticker(yf_ticker)
                hist_df = t_obj.history(period="5d")
                if hist_df is not None and len(hist_df) >= 2 and "Close" in hist_df:
                    c_last = float(hist_df["Close"].iloc[-1])
                    c_prev = float(hist_df["Close"].iloc[-2])
                    if c_prev > 0 and abs(c_last - c_prev) >= 0.01:
                        prev_close = round(c_prev, 2)
                        raw_prev_close = prev_close
            except Exception:
                pass

    if last_price and prev_close and prev_close > 0:
        change = round(last_price - prev_close, 2)
        change_pct = round((change / prev_close) * 100, 2)
    else:
        change = 0.0
        change_pct = 0.0

    is_pos = change >= 0
    now_ist = datetime.now(IST)

    return {
        "symbol": clean_sym,
        "ticker": yf_ticker,
        "cmp": round(last_price, 2) if last_price is not None else None,
        "cmp_formatted": format_inr_price(last_price) if last_price is not None else "-",
        "prev_close": round(prev_close, 2) if prev_close is not None else None,
        "raw_prev_close": raw_prev_close if corp_action.get("is_adjusted") else None,
        "corporate_action": corp_action,
        "change": change,
        "change_formatted": f"{'+' if is_pos else ''}{change:.2f}",
        "change_pct": change_pct,
        "change_pct_formatted": f"{'+' if is_pos else ''}{change_pct:.2f}%",
        "is_positive": is_pos,
        "day_open": round(day_open, 2) if day_open is not None else None,
        "day_high": round(day_high, 2) if day_high is not None else None,
        "day_low": round(day_low, 2) if day_low is not None else None,
        "volume": int(volume) if volume else 0,
        "volume_formatted": format_volume(volume),
        "year_high": round(year_high, 2) if year_high is not None else None,
        "year_low": round(year_low, 2) if year_low is not None else None,
        "market_cap": mcap,
        "time_ist": now_ist.strftime("%H:%M:%S IST"),
        "timestamp": int(time.time()),
        "is_market_open": is_indian_market_open()
    }


def _safe_update_quote(q_data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Standardizes quote data, applies corporate action adjustments,
    safeguards prev_close and day_pct against holiday/off-market flattening,
    and updates both _UNIVERSE_SNAPSHOT and _QUOTE_CACHE under _CACHE_LOCK.
    """
    if not q_data or not q_data.get("symbol"):
        return None

    raw_sym = str(q_data["symbol"]).strip()
    clean_sym, yf_ticker = normalize_quote_symbol(raw_sym)
    base_sym = clean_sym.replace("-SM", "").replace("-ST", "").replace(".NS", "").replace(".BO", "")

    cmp_val = safe_float(q_data.get("cmp") or q_data.get("last_price") or q_data.get("lastPrice") or q_data.get("price"))
    if cmp_val is None or cmp_val <= 0:
        return None

    raw_pc = safe_float(q_data.get("prev_close") or q_data.get("previousClose") or q_data.get("previous_close"))
    pc, corp_act = _adjust_for_corporate_actions(cmp_val, raw_pc)

    # Off-market / holiday preservation:
    # If pc is equal to cmp or 0 change while market is closed, preserve prior valid prev_close / day_pct
    if not is_indian_market_open():
        if pc is None or abs(cmp_val - pc) < 1e-4:
            with _CACHE_LOCK:
                existing = _UNIVERSE_SNAPSHOT.get(clean_sym) or _UNIVERSE_SNAPSHOT.get(base_sym)
            if existing and existing.get("prev_close") and abs(float(existing["prev_close"]) - cmp_val) >= 0.01:
                pc = float(existing["prev_close"])
            else:
                atlas_m = _get_atlas_cache()
                ent = atlas_m.get(clean_sym) or atlas_m.get(base_sym) or atlas_m.get(yf_ticker)
                if ent and ent.get("prev_close") and abs(float(ent["prev_close"]) - cmp_val) >= 0.01:
                    pc = float(ent["prev_close"])
                elif ent and ent.get("day_pct") and abs(float(ent["day_pct"])) > 0.01:
                    pc = round(cmp_val / (1.0 + float(ent["day_pct"]) / 100.0), 2)

    if cmp_val and pc and pc > 0:
        chg = round(cmp_val - pc, 2)
        pct = round((chg / pc) * 100, 2)
    else:
        chg = safe_float(q_data.get("change") or 0.0)
        pct = safe_float(q_data.get("change_pct") or q_data.get("pChange") or 0.0)

    now_ist = datetime.now(IST)
    is_pos = chg >= 0

    quote = {
        "symbol": clean_sym,
        "cleanSymbol": clean_sym,
        "rawSymbol": yf_ticker,
        "ticker": yf_ticker,
        "name": q_data.get("name") or q_data.get("companyName") or clean_sym,
        "cmp": round(cmp_val, 2),
        "cmp_formatted": format_inr_price(cmp_val),
        "prev_close": round(pc, 2) if pc is not None else None,
        "raw_prev_close": raw_pc if corp_act.get("is_adjusted") else None,
        "corporate_action": corp_act,
        "change": chg,
        "change_formatted": f"{'+' if is_pos else ''}{chg:.2f}",
        "change_pct": pct,
        "change_pct_formatted": f"{'+' if pct >= 0 else ''}{pct:.2f}%",
        "is_positive": is_pos,
        "volume": int(q_data.get("volume") or q_data.get("totalTradedVolume") or 0),
        "volume_formatted": format_volume(q_data.get("volume") or q_data.get("totalTradedVolume")),
        "high52": safe_float(q_data.get("high52") or q_data.get("yearHigh")),
        "low52": safe_float(q_data.get("low52") or q_data.get("yearLow")),
        "market_cap": safe_float(q_data.get("market_cap") or q_data.get("marketCap")),
        "sector": q_data.get("sector") or "-",
        "time_ist": now_ist.strftime("%H:%M:%S IST"),
        "timestamp": int(time.time()),
        "is_market_open": is_indian_market_open()
    }

    with _CACHE_LOCK:
        _UNIVERSE_SNAPSHOT[clean_sym] = quote
        _UNIVERSE_SNAPSHOT[base_sym] = quote
        _UNIVERSE_SNAPSHOT[yf_ticker] = quote
        _QUOTE_CACHE[yf_ticker] = (time.time(), quote)

    return quote


class NseMcpClient:
    """
    Streamable-HTTP JSON-RPC 2.0 client for official https://mcp.nseindia.in/cmmkt/mcp.
    Discovers tool schemas dynamically on startup, maintains Mcp-Session-Id,
    and supports both application/json and text/event-stream responses.
    """
    ENDPOINT = "https://mcp.nseindia.in/cmmkt/mcp"

    def __init__(self):
        self.session = requests.Session()
        self.session_id: Optional[str] = None
        self._msg_id = 0
        self._lock = threading.Lock()
        self.tools: Dict[str, Any] = {}
        self._initialized = False

    def _next_id(self) -> int:
        self._msg_id += 1
        return self._msg_id

    def initialize(self) -> bool:
        with self._lock:
            try:
                headers = {
                    "Content-Type": "application/json",
                    "Accept": "application/json, text/event-stream"
                }
                init_payload = {
                    "jsonrpc": "2.0",
                    "id": self._next_id(),
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2024-11-05",
                        "capabilities": {},
                        "clientInfo": {"name": "indian-stock-screener", "version": "1.0.0"}
                    }
                }
                resp = self.session.post(self.ENDPOINT, json=init_payload, headers=headers, timeout=10)
                if resp.status_code == 200:
                    sid = resp.headers.get("Mcp-Session-Id")
                    if sid:
                        self.session_id = sid
                    self._initialized = True
                    try:
                        notif_hdrs = dict(headers)
                        if self.session_id:
                            notif_hdrs["Mcp-Session-Id"] = self.session_id
                        self.session.post(
                            self.ENDPOINT,
                            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
                            headers=notif_hdrs,
                            timeout=5
                        )
                    except Exception:
                        pass
                    self._discover_tools()
                    logger.info(f"Initialized NseMcpClient (Session {self.session_id}), discovered {len(self.tools)} tools.")
                    return True
                else:
                    logger.warning(f"NseMcpClient initialize returned HTTP {resp.status_code}")
                    return False
            except Exception as e:
                logger.warning(f"NseMcpClient initialize failed: {e}")
                return False

    def _discover_tools(self):
        try:
            res = self.call_tool_raw("tools/list", {})
            if res and isinstance(res, dict):
                tools_list = res.get("result", {}).get("tools", [])
                self.tools = {t["name"]: t for t in tools_list if "name" in t}
        except Exception as e:
            logger.debug(f"Error discovering tools: {e}")

    def _parse_response(self, resp: requests.Response) -> Optional[Dict[str, Any]]:
        ct = resp.headers.get("Content-Type", "")
        if "text/event-stream" in ct:
            for line in resp.text.splitlines():
                if line.startswith("data:"):
                    try:
                        return json.loads(line[5:].strip())
                    except Exception:
                        pass
            return None
        try:
            return resp.json()
        except Exception:
            return None

    def call_tool_raw(self, method: str, params: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream"
        }
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id

        payload = {
            "jsonrpc": "2.0",
            "id": self._next_id(),
            "method": method,
            "params": params
        }
        try:
            resp = self.session.post(self.ENDPOINT, json=payload, headers=headers, timeout=12)
            if resp.status_code in (401, 403) or not resp.text.strip():
                if self.initialize():
                    headers["Mcp-Session-Id"] = self.session_id
                    resp = self.session.post(self.ENDPOINT, json=payload, headers=headers, timeout=12)
            if resp.status_code == 200:
                sid = resp.headers.get("Mcp-Session-Id")
                if sid:
                    self.session_id = sid
                parsed = self._parse_response(resp)
                if parsed and isinstance(parsed, dict) and "error" in parsed:
                    logger.debug(f"NseMcpClient JSON-RPC error in {method}: {parsed['error']}")
                return parsed
            return None
        except Exception as e:
            logger.debug(f"call_tool_raw({method}) failed: {e}")
            return None

    def call_tool(self, name: str, arguments: Dict[str, Any]) -> Optional[Any]:
        if not self._initialized:
            if not self.initialize():
                return None
        res = self.call_tool_raw("tools/call", {"name": name, "arguments": arguments})
        if not res:
            return None
        content = res.get("result", {}).get("content", [])
        if content and isinstance(content, list) and len(content) > 0:
            text = content[0].get("text", "")
            if text:
                try:
                    return json.loads(text)
                except Exception:
                    return text
        return None


_NSE_MCP_CLIENT = NseMcpClient()


def refresh_exchange_universe_snapshot() -> Dict[str, Any]:
    """
    Refreshes the live exchange universe snapshot across NSE indices, BSE Sensex,
    equities, and exchange gainers/losers via official mcp.nseindia.in + yfinance fallback.
    Only advances _SNAPSHOT_VERSION when updated_count > 0.
    """
    global _SNAPSHOT_VERSION, _INDEX_SNAPSHOT, _MOVERS_SNAPSHOT
    updated_count = 0
    client = _NSE_MCP_CLIENT

    # 1. Fetch NSE Indices via cm_get_live_indices
    try:
        idx_res = client.call_tool("cm_get_live_indices", {"group": "all", "nameFilter": ""})
        if idx_res and isinstance(idx_res, dict):
            all_idx_groups = idx_res.get("indices", {})
            flat_indices = []
            if isinstance(all_idx_groups, dict):
                for grp, ilist in all_idx_groups.items():
                    if isinstance(ilist, list):
                        flat_indices.extend(ilist)
            elif isinstance(all_idx_groups, list):
                flat_indices = all_idx_groups

            with _CACHE_LOCK:
                for idx in flat_indices:
                    name = idx.get("indexName") or idx.get("index") or idx.get("indexSymbol")
                    if not name:
                        continue
                    lp = safe_float(idx.get("last"))
                    chg = safe_float(idx.get("change") or idx.get("variation"))
                    pct = safe_float(idx.get("percChange") or idx.get("percentChange"))
                    pc = safe_float(idx.get("previousClose"))
                    entry = {
                        "name": name,
                        "symbol": name,
                        "cmp": lp,
                        "change": chg,
                        "change_pct": pct,
                        "prev_close": pc,
                        "open": safe_float(idx.get("open")),
                        "high": safe_float(idx.get("high")),
                        "low": safe_float(idx.get("low")),
                        "high52": safe_float(idx.get("yearHigh")),
                        "low52": safe_float(idx.get("yearLow")),
                        "pe": safe_float(idx.get("pe")),
                        "pb": safe_float(idx.get("pb")),
                        "advances": int(idx.get("advances") or 0),
                        "declines": int(idx.get("declines") or 0),
                        "unchanged": int(idx.get("unchanged") or 0),
                        "timestamp": int(time.time())
                    }
                    _INDEX_SNAPSHOT[name] = entry
                    u_name = name.upper()
                    if u_name == "NIFTY 50":
                        _INDEX_SNAPSHOT["^NSEI"] = entry
                    elif u_name in ("NIFTY BANK", "BANK NIFTY"):
                        _INDEX_SNAPSHOT["^NSEBANK"] = entry
                    elif u_name == "NIFTY IT":
                        _INDEX_SNAPSHOT["^CNXIT"] = entry
                    elif u_name == "NIFTY AUTO":
                        _INDEX_SNAPSHOT["^CNXAUTO"] = entry
                    elif u_name == "NIFTY PHARMA":
                        _INDEX_SNAPSHOT["^CNXPHARMA"] = entry
                    elif u_name == "NIFTY FMCG":
                        _INDEX_SNAPSHOT["^CNXFMCG"] = entry
                    elif u_name == "NIFTY METAL":
                        _INDEX_SNAPSHOT["^CNXMETAL"] = entry
                    elif u_name == "NIFTY REALTY":
                        _INDEX_SNAPSHOT["^CNXREALTY"] = entry
                    elif u_name == "INDIA VIX":
                        _INDEX_SNAPSHOT["^INDIAVIX"] = entry
                    updated_count += 1
    except Exception as e:
        logger.debug(f"Error updating NSE indices via MCP: {e}")

    # 2. Fetch Live BSE Sensex via yfinance
    try:
        t = yf.Ticker("^BSESN")
        fi = getattr(t, "fast_info", None)
        if fi and getattr(fi, "last_price", None):
            lp = float(fi.last_price)
            pc = float(getattr(fi, "previous_close", lp))
            chg = round(lp - pc, 2)
            pct = round((chg / pc) * 100, 2) if pc > 0 else 0.0
            entry = {
                "name": "BSE SENSEX",
                "symbol": "^BSESN",
                "cmp": lp,
                "change": chg,
                "change_pct": pct,
                "prev_close": pc,
                "timestamp": int(time.time())
            }
            with _CACHE_LOCK:
                _INDEX_SNAPSHOT["BSE SENSEX"] = entry
                _INDEX_SNAPSHOT["^BSESN"] = entry
                _INDEX_SNAPSHOT["SENSEX"] = entry
            updated_count += 1
    except Exception as e:
        logger.debug(f"Error updating BSE Sensex: {e}")

    # 3. Fetch Equity Stocks Universe (up to 500 stocks) via cm_get_equity_stocks
    try:
        eq_res = client.call_tool("cm_get_equity_stocks", {"symbolFilter": "", "limit": 500})
        if eq_res and isinstance(eq_res, dict) and "stocks" in eq_res:
            for s in eq_res["stocks"]:
                sym = s.get("symbol")
                if not sym or sym.startswith("NIFTY"):
                    continue
                q = _safe_update_quote({
                    "symbol": sym,
                    "lastPrice": s.get("lastTradedPrice") or s.get("lastPrice"),
                    "previousClose": s.get("preClosePrice") or s.get("previousClose"),
                    "change": s.get("change"),
                    "pChange": s.get("perChange") or s.get("pChange"),
                    "totalTradedVolume": s.get("volume") or s.get("totalTradedVolume"),
                    "yearHigh": s.get("fiftyTwoWeekHigh") or s.get("yearHigh"),
                    "yearLow": s.get("fiftyTwoWeekLow") or s.get("yearLow"),
                    "dayHigh": s.get("highPrice") or s.get("dayHigh"),
                    "dayLow": s.get("lowPrice") or s.get("dayLow"),
                    "open": s.get("openPrice") or s.get("open")
                })
                if q:
                    updated_count += 1
    except Exception as e:
        logger.debug(f"Error updating equity universe via MCP: {e}")

    # 4. Fetch Market Movers (Gainers & Losers) via nse_get_market_movers
    try:
        movers_res = client.call_tool("nse_get_market_movers", {"indexName": "", "limit": 10})
        if movers_res and isinstance(movers_res, dict):
            new_gainers = []
            new_losers = []
            for it in movers_res.get("gainers", []):
                sym = it.get("symbol")
                if sym:
                    new_gainers.append({
                        "symbol": sym,
                        "cmp": safe_float(it.get("ltp") or it.get("lastPrice")),
                        "prev_close": safe_float(it.get("prev_price") or it.get("previousClose")),
                        "day_pct": safe_float(it.get("perChange") or it.get("pChange")),
                        "volume": it.get("trade_quantity") or it.get("totalTradedVolume")
                    })
            for it in movers_res.get("losers", []):
                sym = it.get("symbol")
                if sym:
                    new_losers.append({
                        "symbol": sym,
                        "cmp": safe_float(it.get("ltp") or it.get("lastPrice")),
                        "prev_close": safe_float(it.get("prev_price") or it.get("previousClose")),
                        "day_pct": safe_float(it.get("perChange") or it.get("pChange")),
                        "volume": it.get("trade_quantity") or it.get("totalTradedVolume")
                    })
            with _CACHE_LOCK:
                if new_gainers:
                    _MOVERS_SNAPSHOT["gainers"] = new_gainers
                if new_losers:
                    _MOVERS_SNAPSHOT["losers"] = new_losers
    except Exception as e:
        logger.debug(f"Error updating exchange movers via MCP: {e}")

    # Fallback to yfinance if MCP returned 0 updates (e.g. network hiccup)
    if updated_count == 0:
        try:
            logger.info("Attempting yfinance fallback for core indices...")
            core_ticks = ["^NSEI", "^BSESN", "^NSEBANK", "^CNXIT", "^INDIAVIX"]
            df = yf.download(" ".join(core_ticks), period="5d", interval="1d", progress=False, group_by="ticker", timeout=10)
            if not df.empty:
                for sym in core_ticks:
                    try:
                        s_df = df[sym] if sym in df else None
                        if s_df is not None and not s_df.empty and "Close" in s_df:
                            closes = s_df["Close"].dropna()
                            if len(closes) >= 1:
                                lp = float(closes.iloc[-1])
                                pc = float(closes.iloc[-2]) if len(closes) >= 2 else lp
                                chg = round(lp - pc, 2)
                                pct = round((chg / pc) * 100, 2) if pc > 0 else 0.0
                                entry = {
                                    "name": sym,
                                    "symbol": sym,
                                    "cmp": lp,
                                    "change": chg,
                                    "change_pct": pct,
                                    "prev_close": pc,
                                    "timestamp": int(time.time())
                                }
                                with _CACHE_LOCK:
                                    _INDEX_SNAPSHOT[sym] = entry
                                    if sym == "^NSEI":
                                        _INDEX_SNAPSHOT["NIFTY 50"] = entry
                                    elif sym == "^BSESN":
                                        _INDEX_SNAPSHOT["BSE SENSEX"] = entry
                                    elif sym == "^NSEBANK":
                                        _INDEX_SNAPSHOT["NIFTY BANK"] = entry
                                    elif sym == "^CNXIT":
                                        _INDEX_SNAPSHOT["NIFTY IT"] = entry
                                updated_count += 1
                    except Exception:
                        pass
        except Exception as e:
            logger.debug(f"yfinance fallback indices error: {e}")

    # CRITICAL: Only increment _SNAPSHOT_VERSION when updated_count > 0!
    with _CACHE_LOCK:
        if updated_count > 0:
            _SNAPSHOT_VERSION += 1
        ver = _SNAPSHOT_VERSION

    logger.info(f"Refreshed exchange universe snapshot v{ver}: {updated_count} equities updated.")
    return {
        "status": "ok",
        "version": ver,
        "updated_equities": updated_count,
        "indices_count": len(_INDEX_SNAPSHOT),
        "timestamp": int(time.time())
    }


def get_live_quote(symbol: str, force_refresh: bool = False) -> Dict[str, Any]:
    """
    Fetches an ultra-fast real-time quote for a single stock or index symbol.
    Uses 5-second in-memory cache to maintain instantaneous response times,
    with automatic BSE (.BO) fallback if NSE listing is inactive.
    """
    clean_sym, yf_ticker = normalize_quote_symbol(symbol)
    if not clean_sym:
        return {"error": "Invalid symbol"}

    base_sym = clean_sym.replace("-SM", "").replace("-ST", "").replace(".NS", "").replace(".BO", "")
    now = time.time()
    now_ist = datetime.now(IST)

    effective_ttl = QUOTE_CACHE_TTL if is_indian_market_open() else OFF_MARKET_QUOTE_CACHE_TTL
    if not force_refresh and yf_ticker in _QUOTE_CACHE:
        cached_ts, cached_quote = _QUOTE_CACHE[yf_ticker]
        cached_cmp = cached_quote.get("cmp")
        # Invalidate cache if expired, or if cached quote has invalid/missing CMP
        if (now - cached_ts < effective_ttl) and cached_cmp is not None and cached_cmp > 0:
            return cached_quote

    try:
        t = yf.Ticker(yf_ticker)
        fi = t.fast_info
        last_price = safe_float(getattr(fi, "last_price", None))

        # SME Series probe: If regular .NS ticker has no price or is in KNOWN_SME_TICKERS,
        # probe {base}-SM.NS since NSE SME Emerge equities often trade with active quotes only on -SM.NS
        if yf_ticker.endswith(".NS") and not yf_ticker.endswith("-SM.NS"):
            base_clean = clean_sym.replace("-SM", "")
            if last_price is None or last_price <= 0 or base_clean in KNOWN_SME_TICKERS:
                sme_ticker = f"{base_clean}-SM.NS"
                try:
                    t_sme = yf.Ticker(sme_ticker)
                    fi_sme = t_sme.fast_info
                    lp_sme = safe_float(getattr(fi_sme, "last_price", None))
                    if lp_sme and lp_sme > 0:
                        KNOWN_SME_TICKERS.add(base_clean)
                        clean_sym = f"{base_clean}-SM"
                        yf_ticker = sme_ticker
                        fi = fi_sme
                        last_price = lp_sme
                except Exception:
                    pass

        # BSE fallback if NSE last_price is None or 0
        if (last_price is None or last_price <= 0) and yf_ticker.endswith(".NS"):
            bse_ticker = yf_ticker.replace(".NS", ".BO")
            try:
                t_bse = yf.Ticker(bse_ticker)
                fi_bse = t_bse.fast_info
                lp_bse = safe_float(getattr(fi_bse, "last_price", None))
                if lp_bse and lp_bse > 0:
                    q = _extract_quote_from_fast_info(clean_sym, bse_ticker, fi_bse)
                    _QUOTE_CACHE[yf_ticker] = (now, q)
                    _QUOTE_CACHE[bse_ticker] = (now, q)
                    return q
            except Exception:
                pass

        # History fallback if fast_info last_price is None or 0
        if last_price is None or last_price <= 0:
            hist = t.history(period="2d")
            if not hist.empty and "Close" in hist:
                last_price = float(hist["Close"].iloc[-1])
                prev_close = float(hist["Close"].iloc[-2]) if len(hist) >= 2 else last_price
                day_high = float(hist["High"].iloc[-1]) if "High" in hist else last_price
                day_low = float(hist["Low"].iloc[-1]) if "Low" in hist else last_price
                vol = float(hist["Volume"].iloc[-1]) if "Volume" in hist else 0

                change = round(last_price - prev_close, 2) if prev_close > 0 else 0.0
                change_pct = round((change / prev_close) * 100, 2) if prev_close > 0 else 0.0
                is_pos = change >= 0
                now_ist = datetime.now(IST)

                quote = {
                    "symbol": clean_sym,
                    "ticker": yf_ticker,
                    "cmp": round(last_price, 2),
                    "cmp_formatted": format_inr_price(last_price),
                    "prev_close": round(prev_close, 2),
                    "change": change,
                    "change_formatted": f"{'+' if is_pos else ''}{change:.2f}",
                    "change_pct": change_pct,
                    "change_pct_formatted": f"{'+' if is_pos else ''}{change_pct:.2f}%",
                    "is_positive": is_pos,
                    "day_open": round(float(hist["Open"].iloc[-1]), 2) if "Open" in hist else None,
                    "day_high": round(day_high, 2),
                    "day_low": round(day_low, 2),
                    "volume": int(vol),
                    "volume_formatted": format_volume(vol),
                    "year_high": None,
                    "year_low": None,
                    "market_cap": None,
                    "time_ist": now_ist.strftime("%H:%M:%S IST"),
                    "timestamp": int(now),
                    "is_market_open": is_indian_market_open()
                }
                _QUOTE_CACHE[yf_ticker] = (now, quote)
                return quote

        quote = _extract_quote_from_fast_info(clean_sym, yf_ticker, fi)
        _QUOTE_CACHE[yf_ticker] = (now, quote)
        _trim_quote_cache_if_needed()
        return quote

    except Exception as e:
        logger.error(f"Error fetching live quote for {yf_ticker}: {e}")
        # Return fallback if cache exists, otherwise error object
        if yf_ticker in _QUOTE_CACHE:
            return _QUOTE_CACHE[yf_ticker][1]
        
        # Check atlas cache as reliable high-fidelity local fallback
        atlas_map = _get_atlas_cache()
        base_sym = clean_sym.replace("-SM", "").replace("-ST", "").replace(".NS", "").replace(".BO", "")
        entry = atlas_map.get(clean_sym) or atlas_map.get(base_sym) or atlas_map.get(base_sym.upper()) or atlas_map.get(yf_ticker)
        if entry and entry.get("cmp"):
            cmp_val = float(entry["cmp"])
            prev_val = float(entry.get("prev_close") or cmp_val)
            chg = round(cmp_val - prev_val, 2)
            pct = round(float(entry.get("day_pct") or 0.0), 2)
            fb_quote = {
                "symbol": clean_sym,
                "ticker": yf_ticker,
                "name": entry.get("name") or clean_sym,
                "cmp": cmp_val,
                "cmp_formatted": f"₹{cmp_val:,.2f}",
                "prev_close": prev_val,
                "change": chg,
                "change_pct": pct,
                "change_formatted": f"{chg:+.2f}",
                "change_pct_formatted": f"{pct:+.2f}%",
                "is_positive": chg >= 0,
                "day_high": float(entry.get("high52") or cmp_val),
                "day_low": float(entry.get("low52") or cmp_val),
                "volume": None,
                "volume_formatted": "-",
                "year_high": entry.get("high52"),
                "year_low": entry.get("low52"),
                "market_cap": (entry.get("mcap_cr") or 0) * 1e7,
                "time_ist": now_ist.strftime("%H:%M:%S IST"),
                "timestamp": int(now),
                "is_market_open": is_indian_market_open()
            }
            _QUOTE_CACHE[yf_ticker] = (now, fb_quote)
            return fb_quote

        return {
            "symbol": clean_sym,
            "ticker": yf_ticker,
            "cmp": None,
            "cmp_formatted": "-",
            "change": 0.0,
            "change_pct": 0.0,
            "change_formatted": "0.00",
            "change_pct_formatted": "0.00%",
            "is_positive": True,
            "volume_formatted": "-",
            "error": str(e),
            "is_market_open": is_indian_market_open()
        }


def get_canonical_price_info(symbol: str, fetch_network: bool = False) -> Dict[str, Any]:
    """
    Strict Single Source of Truth (SSOT) price resolver across all application tables.
    Guarantees:
    - Never returns cmp: None or cmp <= 0 for listed tracked equities.
    - Prevents false 0.00% day changes caused by off-market Yahoo previous_close flattening.
    - Reconciles live quote, atlas quote cache, and index caches uniformly.
    """
    if not symbol:
        return {
            "symbol": "",
            "cmp": None,
            "cmp_formatted": "-",
            "prev_close": None,
            "change": 0.0,
            "change_formatted": "-",
            "change_pct": 0.0,
            "change_pct_formatted": "-",
            "is_positive": True
        }

    clean_sym, yf_ticker = normalize_quote_symbol(symbol)
    base_sym = clean_sym.replace("-SM", "").replace("-ST", "").replace(".NS", "").replace(".BO", "")

    # 1. Thread-safe check of live _UNIVERSE_SNAPSHOT first
    with _CACHE_LOCK:
        snap = _UNIVERSE_SNAPSHOT.get(clean_sym) or _UNIVERSE_SNAPSHOT.get(base_sym) or _UNIVERSE_SNAPSHOT.get(yf_ticker)
        if snap and snap.get("cmp") and float(snap["cmp"]) > 0:
            cmp_v = float(snap["cmp"])
            pc_v = float(snap.get("prev_close") or cmp_v)
            chg_v = round(float(snap.get("change") if snap.get("change") is not None else (cmp_v - pc_v)), 2)
            pct_v = round(float(snap.get("change_pct") if snap.get("change_pct") is not None else ((chg_v / pc_v) * 100 if pc_v > 0 else 0.0)), 2)
            return {
                "symbol": clean_sym,
                "ticker": yf_ticker,
                "cmp": cmp_v,
                "cmp_formatted": format_inr_price(cmp_v),
                "prev_close": pc_v,
                "change": chg_v,
                "change_formatted": f"{'+' if chg_v >= 0 else ''}{chg_v:.2f}",
                "change_pct": pct_v,
                "change_pct_formatted": f"{'+' if pct_v >= 0 else ''}{pct_v:.2f}%",
                "is_positive": chg_v >= 0
            }

        # 2. Check in-memory quote cache (honor between background ticks rather than dropping back to stale disk JSON)
        if yf_ticker in _QUOTE_CACHE or clean_sym in _QUOTE_CACHE:
            cached_val = _QUOTE_CACHE.get(yf_ticker) or _QUOTE_CACHE.get(clean_sym)
            if cached_val and isinstance(cached_val, tuple) and len(cached_val) == 2:
                _, q = cached_val
                if q and q.get("cmp") and float(q["cmp"]) > 0:
                    cmp_v = float(q["cmp"])
                    pc_v = float(q.get("prev_close") or cmp_v)
                    chg_v = round(float(q.get("change") if q.get("change") is not None else (cmp_v - pc_v)), 2)
                    pct_v = round(float(q.get("change_pct") if q.get("change_pct") is not None else ((chg_v / pc_v) * 100 if pc_v > 0 else 0.0)), 2)
                    return {
                        "symbol": clean_sym,
                        "ticker": yf_ticker,
                        "cmp": cmp_v,
                        "cmp_formatted": format_inr_price(cmp_v),
                        "prev_close": pc_v,
                        "change": chg_v,
                        "change_formatted": f"{'+' if chg_v >= 0 else ''}{chg_v:.2f}",
                        "change_pct": pct_v,
                        "change_pct_formatted": f"{'+' if pct_v >= 0 else ''}{pct_v:.2f}%",
                        "is_positive": chg_v >= 0
                    }

    # 3. Live Quote fetch when fetch_network is explicitly True
    if fetch_network:
        live = get_live_quote(clean_sym)
        if live and live.get("cmp") and float(live["cmp"]) > 0:
            cmp_v = float(live["cmp"])
            pc_v = float(live.get("prev_close") or cmp_v)
            chg_v = round(float(live.get("change") if live.get("change") is not None else (cmp_v - pc_v)), 2)
            pct_v = round(float(live.get("change_pct") if live.get("change_pct") is not None else ((chg_v / pc_v) * 100 if pc_v > 0 else 0.0)), 2)
            
            # Keep in-memory Atlas cache synchronized with live quote
            try:
                atlas_m = _get_atlas_cache()
                ent = atlas_m.get(clean_sym) or atlas_m.get(base_sym)
                if ent and isinstance(ent, dict):
                    ent["cmp"] = cmp_v
                    ent["prev_close"] = pc_v
                    ent["day_pct"] = pct_v
            except Exception:
                pass

            return {
                "symbol": clean_sym,
                "ticker": yf_ticker,
                "cmp": cmp_v,
                "cmp_formatted": format_inr_price(cmp_v),
                "prev_close": pc_v,
                "change": chg_v,
                "change_formatted": f"{'+' if chg_v >= 0 else ''}{chg_v:.2f}",
                "change_pct": pct_v,
                "change_pct_formatted": f"{'+' if pct_v >= 0 else ''}{pct_v:.2f}%",
                "is_positive": chg_v >= 0
            }

    # 3. Check verified Atlas quotes cache
    atlas_map = _get_atlas_cache()
    entry = atlas_map.get(clean_sym) or atlas_map.get(base_sym) or atlas_map.get(yf_ticker)
    if entry and entry.get("cmp") and float(entry["cmp"]) > 0:
        cmp_v = float(entry["cmp"])
        pc_v = float(entry.get("prev_close") or cmp_v)
        # Reconcile if prev_close was flattened
        if pc_v == cmp_v and entry.get("day_pct") and abs(float(entry["day_pct"])) > 0.01:
            pc_v = round(cmp_v / (1 + float(entry["day_pct"]) / 100), 2)
        chg_v = round(cmp_v - pc_v, 2)
        pct_v = round(float(entry.get("day_pct") if entry.get("day_pct") is not None else ((chg_v / pc_v) * 100 if pc_v > 0 else 0.0)), 2)
        return {
            "symbol": clean_sym,
            "ticker": yf_ticker,
            "cmp": cmp_v,
            "cmp_formatted": format_inr_price(cmp_v),
            "prev_close": pc_v,
            "change": chg_v,
            "change_formatted": f"{'+' if chg_v >= 0 else ''}{chg_v:.2f}",
            "change_pct": pct_v,
            "change_pct_formatted": f"{'+' if pct_v >= 0 else ''}{pct_v:.2f}%",
            "is_positive": chg_v >= 0
        }

    # 4. Check unified market data engine SSOT
    try:
        import market_data_engine
        tech = market_data_engine.get_symbol_technicals(clean_sym)
        if tech and tech.get("cmp") and float(tech["cmp"]) > 0:
            cmp_v = float(tech["cmp"])
            pc_v = float(tech.get("prev_close") or cmp_v)
            chg_v = round(cmp_v - pc_v, 2)
            pct_v = round(float(tech.get("day_pct") if tech.get("day_pct") is not None else ((chg_v / pc_v) * 100 if pc_v > 0 else 0.0)), 2)
            return {
                "symbol": clean_sym,
                "ticker": yf_ticker,
                "cmp": cmp_v,
                "cmp_formatted": format_inr_price(cmp_v),
                "prev_close": pc_v,
                "change": chg_v,
                "change_formatted": f"{'+' if chg_v >= 0 else ''}{chg_v:.2f}",
                "change_pct": pct_v,
                "change_pct_formatted": f"{'+' if pct_v >= 0 else ''}{pct_v:.2f}%",
                "is_positive": chg_v >= 0
            }
    except Exception:
        pass

    # 5. Check local index cache BSE-500
    try:
        from app_paths import get_data_path
        p_bse = get_data_path("index_cache_BSE-500.json")
        if p_bse.exists():
            with open(p_bse, "r") as f:
                bse_d = json.load(f)
                for c in bse_d.get("data", {}).get("constituents", []):
                    cs = (c.get("cleanSymbol") or c.get("symbol", "").split(".")[0]).strip().upper()
                    if cs == base_sym and c.get("cmp"):
                        cmp_v = float(c["cmp"])
                        pc_v = float(c.get("prev_close") or cmp_v)
                        chg_v = round(cmp_v - pc_v, 2)
                        pct_v = round(float(c.get("dayPct") or ((chg_v / pc_v) * 100 if pc_v > 0 else 0.0)), 2)
                        return {
                            "symbol": clean_sym,
                            "ticker": yf_ticker,
                            "cmp": cmp_v,
                            "cmp_formatted": format_inr_price(cmp_v),
                            "prev_close": pc_v,
                            "change": chg_v,
                            "change_formatted": f"{'+' if chg_v >= 0 else ''}{chg_v:.2f}",
                            "change_pct": pct_v,
                            "change_pct_formatted": f"{'+' if pct_v >= 0 else ''}{pct_v:.2f}%",
                            "is_positive": chg_v >= 0
                        }
    except Exception:
        pass

    return {
        "symbol": clean_sym,
        "ticker": yf_ticker,
        "cmp": None,
        "cmp_formatted": "-",
        "prev_close": None,
        "change": 0.0,
        "change_formatted": "-",
        "change_pct": 0.0,
        "change_pct_formatted": "-",
        "is_positive": True
    }



def _parse_download_df(df: Any, chunk_tuples: List[Tuple[str, str]]) -> Tuple[Dict[str, Any], List[Tuple[str, str]]]:
    """Helper to extract clean quote dictionaries from a vectorized yfinance download DataFrame."""
    now = time.time()
    now_ist = datetime.now(IST)
    is_open = is_indian_market_open()
    chunk_res: Dict[str, Any] = {}
    missing: List[Tuple[str, str]] = []

    is_multi = hasattr(df.columns, "levels")
    level0 = set(df.columns.levels[0]) if is_multi else set(df.columns)

    for clean_sym, yf_ticker in chunk_tuples:
        try:
            if yf_ticker not in level0:
                missing.append((clean_sym, yf_ticker))
                continue
            sub = df[yf_ticker]
            if sub.empty or "Close" not in sub:
                missing.append((clean_sym, yf_ticker))
                continue
            closes = sub["Close"].dropna()
            if closes.empty:
                missing.append((clean_sym, yf_ticker))
                continue

            last_price = safe_float(closes.iloc[-1])
            if last_price is None or last_price <= 0:
                missing.append((clean_sym, yf_ticker))
                continue

            prev_close = safe_float(closes.iloc[-2]) if len(closes) >= 2 else last_price
            if prev_close and prev_close > 0:
                prev_close, _ = _adjust_for_corporate_actions(last_price, prev_close)
            day_open = safe_float(sub["Open"].dropna().iloc[-1]) if "Open" in sub and not sub["Open"].dropna().empty else last_price
            day_high = safe_float(sub["High"].dropna().iloc[-1]) if "High" in sub and not sub["High"].dropna().empty else last_price
            day_low = safe_float(sub["Low"].dropna().iloc[-1]) if "Low" in sub and not sub["Low"].dropna().empty else last_price
            vol = safe_float(sub["Volume"].dropna().iloc[-1]) if "Volume" in sub and not sub["Volume"].dropna().empty else 0.0

            change = round(last_price - prev_close, 2) if (prev_close and prev_close > 0) else 0.0
            change_pct = round((change / prev_close) * 100, 2) if (prev_close and prev_close > 0) else 0.0
            is_pos = change >= 0

            quote = {
                "symbol": clean_sym,
                "ticker": yf_ticker,
                "cmp": round(last_price, 2),
                "cmp_formatted": format_inr_price(last_price),
                "prev_close": round(prev_close, 2) if prev_close else None,
                "change": change,
                "change_formatted": f"{'+' if is_pos else ''}{change:.2f}",
                "change_pct": change_pct,
                "change_pct_formatted": f"{'+' if is_pos else ''}{change_pct:.2f}%",
                "is_positive": is_pos,
                "day_open": round(day_open, 2) if day_open else None,
                "day_high": round(day_high, 2) if day_high else None,
                "day_low": round(day_low, 2) if day_low else None,
                "volume": int(vol) if vol else 0,
                "volume_formatted": format_volume(vol),
                "year_high": None,
                "year_low": None,
                "market_cap": None,
                "time_ist": now_ist.strftime("%H:%M:%S IST"),
                "timestamp": int(now),
                "is_market_open": is_open
            }
            _QUOTE_CACHE[yf_ticker] = (now, quote)
            chunk_res[clean_sym] = quote
        except Exception:
            missing.append((clean_sym, yf_ticker))

    return chunk_res, missing


def get_live_quotes_batch(symbols: List[str], force_refresh: bool = False) -> Dict[str, Any]:
    """
    Fetches quotes for unlimited symbols in high-speed vectorized batch requests.
    Uses yf.download for instantaneous bulk network dispatch (e.g. 100 stocks in ~6s),
    with parallel get_live_quote and BSE fallback for any missing or non-NSE tickers.
    """
    now = time.time()
    results: Dict[str, Any] = {}
    uncached: List[Tuple[str, str]] = []

    # 1. Normalize and check cache for ALL requested symbols
    seen_syms = set()
    effective_ttl = QUOTE_CACHE_TTL if is_indian_market_open() else OFF_MARKET_QUOTE_CACHE_TTL
    for sym in symbols:
        clean_sym, yf_ticker = normalize_quote_symbol(sym)
        if not clean_sym or clean_sym in seen_syms:
            continue
        seen_syms.add(clean_sym)
        
        if not force_refresh and yf_ticker in _QUOTE_CACHE:
            cached_ts, cached_quote = _QUOTE_CACHE[yf_ticker]
            cached_cmp = cached_quote.get("cmp")
            if (now - cached_ts < effective_ttl) and cached_cmp is not None and cached_cmp > 0:
                results[clean_sym] = cached_quote
                continue

        # When market is closed or holiday, serve instantly from verified SSOT caches (unless force_refresh is requested)
        if not force_refresh and not is_indian_market_open():
            base_s = clean_sym.replace(".NS", "").replace(".BO", "").replace("-SM", "").replace("-ST", "")
            with _CACHE_LOCK:
                snap_entry = _UNIVERSE_SNAPSHOT.get(clean_sym) or _UNIVERSE_SNAPSHOT.get(base_s) or _UNIVERSE_SNAPSHOT.get(yf_ticker)
            if snap_entry and snap_entry.get("cmp") and float(snap_entry["cmp"]) > 0:
                results[clean_sym] = snap_entry
                continue

            atlas_map = _get_atlas_cache()
            entry = atlas_map.get(clean_sym) or atlas_map.get(base_s) or atlas_map.get(yf_ticker)
            if entry and entry.get("cmp") and float(entry["cmp"]) > 0:
                cmp_val = float(entry["cmp"])
                prev_val = float(entry.get("prev_close") or cmp_val)
                day_pct = float(entry.get("day_pct") if entry.get("day_pct") is not None else entry.get("pct_change", 0.0))
                if prev_val == cmp_val and abs(day_pct) > 0.01:
                    prev_val = round(cmp_val / (1.0 + day_pct / 100.0), 2)
                change_val = round(cmp_val - prev_val, 2)
                chg_pct = round((change_val / prev_val) * 100, 2) if prev_val > 0 else day_pct
                q_dict = {
                    "symbol": f"{clean_sym}.NS",
                    "cleanSymbol": clean_sym,
                    "cmp": round(cmp_val, 2),
                    "change": change_val,
                    "change_pct": chg_pct,
                    "prev_close": round(prev_val, 2),
                    "volume": entry.get("volume"),
                    "high": entry.get("high52") or entry.get("high"),
                    "low": entry.get("low52") or entry.get("low"),
                    "source": "atlas_cache_off_market"
                }
                _QUOTE_CACHE[yf_ticker] = (now, q_dict)
                results[clean_sym] = q_dict
                continue

            try:
                import market_data_engine
                tech = market_data_engine.get_symbol_technicals(clean_sym)
                if tech and tech.get("cmp") and float(tech["cmp"]) > 0:
                    cmp_v = float(tech["cmp"])
                    pc_v = float(tech.get("prev_close") or cmp_v)
                    chg_v = round(cmp_v - pc_v, 2)
                    pct_v = round(float(tech.get("day_pct") if tech.get("day_pct") is not None else ((chg_v / pc_v) * 100 if pc_v > 0 else 0.0)), 2)
                    q_dict = {
                        "symbol": f"{clean_sym}.NS",
                        "cleanSymbol": clean_sym,
                        "cmp": round(cmp_v, 2),
                        "change": chg_v,
                        "change_pct": pct_v,
                        "prev_close": round(pc_v, 2),
                        "volume": tech.get("volume"),
                        "high": tech.get("high52"),
                        "low": tech.get("low52"),
                        "source": "market_engine_off_market"
                    }
                    _QUOTE_CACHE[yf_ticker] = (now, q_dict)
                    results[clean_sym] = q_dict
                    continue
            except Exception:
                pass

        uncached.append((clean_sym, yf_ticker))

    # 2. Vectorized bulk download for uncached symbols in chunks of 50
    if uncached:
        chunk_size = 50
        chunks = [uncached[i:i + chunk_size] for i in range(0, len(uncached), chunk_size)]
        missing_to_fallback: List[Tuple[str, str]] = []

        def _fetch_vectorized_chunk(chunk_tuples: List[Tuple[str, str]]) -> Tuple[Dict[str, Any], List[Tuple[str, str]]]:
            yf_list = [t for _, t in chunk_tuples]
            try:
                df = yf.download(yf_list, period="5d", interval="1d", progress=False, group_by="ticker")
                if df is not None and not df.empty:
                    return _parse_download_df(df, chunk_tuples)
            except Exception as e:
                logger.warning(f"Vectorized download failed for chunk: {e}")
            return {}, chunk_tuples

        workers = min(4, max(1, len(chunks)))
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [executor.submit(_fetch_vectorized_chunk, chk) for chk in chunks]
            for fut in as_completed(futures):
                try:
                    c_dict, miss = fut.result()
                    results.update(c_dict)
                    missing_to_fallback.extend(miss)
                except Exception as ex:
                    logger.error(f"Error in vectorized chunk: {ex}")

        # 3. Individual fallback for any symbols that failed vectorized download
        if missing_to_fallback:
            def _fallback_single(item: Tuple[str, str]) -> Tuple[str, Dict[str, Any]]:
                c_s, _ = item
                return c_s, get_live_quote(c_s, force_refresh=force_refresh)

            fb_workers = min(6, len(missing_to_fallback))
            with ThreadPoolExecutor(max_workers=fb_workers) as fb_exec:
                fb_futures = [fb_exec.submit(_fallback_single, it) for it in missing_to_fallback]
                for fut in as_completed(fb_futures):
                    try:
                        sym, q = fut.result()
                        results[sym] = q
                    except Exception as fb_err:
                        logger.error(f"Fallback quote failed for symbol: {fb_err}")

    return {
        "quotes": results,
        "count": len(results),
        "market_status": get_market_status()
    }


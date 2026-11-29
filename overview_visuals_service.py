"""
overview_visuals_service.py
===========================
Generates rich institutional datasets for Market Overview Dashboard:
1. Top Gainers Today & Top Losers Today horizontal colored bar visual formats.
2. Multi-year historical breadth timeline (% of stocks above 40W EMA by market cap).
3. Multi-timeframe return leaderboards (1W, 2W, 1M, 3M, 6M, 1Y).
"""

from typing import Dict, List, Any, Optional
from datetime import datetime
from zoneinfo import ZoneInfo
import time
import json
import os
import logging
from app_paths import get_data_path, get_bundle_path

logger = logging.getLogger("overview_visuals_service")

_ATLAS_CACHE_PATH = str(get_data_path("atlas_quotes_cache.json"))
_BSE100_CACHE_PATH = str(get_data_path("index_cache_BSE-100.json"))
_BSE500_CACHE_PATH = str(get_data_path("index_cache_BSE-500.json"))
_CLOSING_BREADTH_PATH = str(get_data_path("closing_breadth_cache.json"))

def load_all_listed_universe_quotes() -> List[Dict[str, Any]]:
    """Loads all listed equities from atlas_quotes_cache.json with live SSOT quote cache overlay."""
    quotes: Dict[str, Any] = {}
    if os.path.exists(_ATLAS_CACHE_PATH):
        try:
            with open(_ATLAS_CACHE_PATH, "r", encoding="utf-8") as f:
                quotes = json.load(f)
        except Exception:
            pass

    # Real-time overlay from quote_service SSOT cached quotes to guarantee cross-app pricing SSOT
    try:
        import quote_service
        all_live = quote_service.get_all_cached_quotes_dict()
        for k, lq in all_live.items():
            if isinstance(lq, dict) and lq.get("cmp") and float(lq["cmp"]) > 0:
                sym = lq.get("symbol") or k.replace(".NS", "").replace(".BO", "")
                clean_sym = sym.replace("-SM", "").replace("-ST", "").strip().upper()
                target_k = clean_sym if clean_sym in quotes else sym
                if target_k in quotes:
                    quotes[target_k]["cmp"] = float(lq["cmp"])
                    if lq.get("prev_close"):
                        quotes[target_k]["prev_close"] = float(lq["prev_close"])
                    if lq.get("change_pct") is not None:
                        quotes[target_k]["day_pct"] = float(lq["change_pct"])
                    elif lq.get("pChange") is not None:
                        quotes[target_k]["day_pct"] = float(lq["pChange"])
                else:
                    quotes[clean_sym] = dict(lq)
    except Exception as e:
        logger.debug(f"Error overlaying live quotes in load_all_listed_universe_quotes: {e}")

    if not quotes:
        try:
            import market_data_engine
            import csv
            from app_paths import get_bundle_path
            techs = market_data_engine.get_all_universe_technicals()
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
            for sym, t in techs.items():
                clean = sym.replace(".NS", "").replace(".BO", "").strip().upper()
                v = val_map.get(f"{clean}.NS") or val_map.get(clean) or {}
                c = csv_map.get(clean) or {}
                cmp_val = float(t.get("cmp") or 0.0)
                if cmp_val <= 0:
                    continue
                quotes[clean] = {
                    "symbol": f"{clean}.NS",
                    "raw_symbol": f"{clean}.NS",
                    "cleanSymbol": clean,
                    "name": c.get("Company Name") or clean,
                    "sector": v.get("sector") or c.get("Industry") or "General",
                    "industry": c.get("Industry") or v.get("sector") or "General",
                    "cmp": cmp_val,
                    "prev_close": float(t.get("prev_close") or cmp_val),
                    "day_pct": float(t.get("day_pct") or 0.0),
                    "week_pct": float(t.get("week_pct") or 0.0),
                    "month_pct": float(t.get("month_pct") or 0.0),
                    "mcap_cr": float(v.get("mcap_cr") or 0.0),
                    "volume": float(t.get("vol_multiplier") or 1.0) * 100000,
                    "dma_20": float(t.get("dma_20") or cmp_val),
                    "dma_50": float(t.get("dma_50") or cmp_val),
                    "dma_200": float(t.get("dma_200") or cmp_val),
                    "high52": float(t.get("high52") or cmp_val),
                    "low52": float(t.get("low52") or cmp_val),
                    "rsi_14": float(t.get("rsi_14") or 50.0)
                }
        except Exception as e:
            logger.warning(f"Error loading universe technicals in load_all_listed_universe_quotes: {e}")

    return list(quotes.values())

def _load_index_constituents(file_path: str) -> List[Dict[str, Any]]:
    if os.path.exists(file_path):
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)
                return data.get("data", {}).get("constituents", [])
        except Exception:
            pass
    return []

PALETTE = [
    "#38bdf8",  # Sky blue
    "#ec4899",  # Hot pink
    "#4ade80",  # Light green
    "#fb923c",  # Orange
    "#818cf8",  # Indigo
    "#f87171",  # Coral
    "#facc15",  # Mustard gold
    "#2dd4bf",  # Teal
    "#ef4444",  # Red
    "#67e8f9",  # Cyan
    "#d946ef",  # Magenta
    "#60a5fa",  # Blue
    "#f472b6",  # Pink
    "#a3e635",  # Lime
    "#34d399",  # Emerald
]



def _get_active_candle_time() -> str:
    """Returns dynamic, human-readable candle timestamp for market sessions."""
    from zoneinfo import ZoneInfo
    now_ist = datetime.now(ZoneInfo("Asia/Kolkata"))
    try:
        import quote_service
        if quote_service.is_indian_market_open():
            return f"Today, {now_ist.strftime('%I:%M %p')} candle"
    except Exception:
        pass
    return f"EOD Close, {now_ist.strftime('%d %b')}"


def _format_inr(val: Any) -> str:
    try:
        v = float(val)
        if v <= 0:
            return "-"
        return f"₹{v:,.2f}"
    except Exception:
        return "-"


def _format_vol(val: Any) -> str:
    try:
        v = float(val)
        if v >= 10000000:
            return f"{v / 10000000:.2f} Cr"
        if v >= 100000:
            return f"{v / 100000:.2f} L"
        if v >= 1000:
            return f"{v / 1000:.1f} K"
        return str(int(v))
    except Exception:
        return "-"


_CANONICAL_MOVERS_CACHE: Dict[str, Any] = {"data": None, "time": 0.0, "version": -1}


def _fetch_nse_official_movers(meta_map: Dict[str, Dict[str, Any]], candle_time: str) -> Optional[Dict[str, List[Dict[str, Any]]]]:
    """
    Fetches official real-time / latest-closing Top Gainers & Top Losers directly from NSE
    (`live-analysis-variations?index=gainers` and `index=loosers`).
    Works identically during live market hours AND after 15:30 IST close.
    """
    try:
        from curl_cffi import requests as cffi_requests
        session = cffi_requests.Session(impersonate="chrome120")
        session.get("https://www.nseindia.com", timeout=6)
        r_g = session.get("https://www.nseindia.com/api/live-analysis-variations?index=gainers", timeout=8)
        r_l = session.get("https://www.nseindia.com/api/live-analysis-variations?index=loosers", timeout=8)
        if r_g.status_code != 200 or r_l.status_code != 200:
            return None

        dg = r_g.json()
        dl = r_l.json()

        def _parse_nse_bucket(payload: Dict[str, Any], is_gainer: bool) -> List[Dict[str, Any]]:
            # Prefer SecGtr20 (all NSE equities >= ₹20), fall back to allSec / FOSec
            raw_list = []
            for bucket_key in ("SecGtr20", "allSec", "FOSec"):
                bucket = (payload.get(bucket_key) or {}).get("data") or []
                if bucket:
                    raw_list = bucket
                    break
            out = []
            seen = set()
            for idx, row in enumerate(raw_list):
                sym = str(row.get("symbol") or "").strip().upper()
                if not sym or sym.endswith("-RE") or sym in seen:
                    continue
                try:
                    ltp = float(row.get("ltp") or 0.0)
                    prev = float(row.get("prev_price") or row.get("previousClose") or 0.0)
                    pct = float(row.get("perChange") or 0.0)
                    raw_vol = str(row.get("trade_quantity") or row.get("totalTradedVolume") or "0").strip().replace(",", "")
                    if raw_vol.endswith("Cr"):
                        vol = int(float(raw_vol[:-2].strip()) * 1e7)
                    elif raw_vol.endswith("L"):
                        vol = int(float(raw_vol[:-1].strip()) * 1e5)
                    elif raw_vol.endswith("K"):
                        vol = int(float(raw_vol[:-1].strip()) * 1e3)
                    else:
                        vol = int(float(raw_vol or 0))
                except Exception:
                    continue
                if ltp < 20.0 or prev <= 0:
                    continue
                if is_gainer and pct <= 0:
                    continue
                if not is_gainer and pct >= 0:
                    continue
                seen.add(sym)
                chg = round(ltp - prev, 2)
                meta = meta_map.get(sym, {})
                out.append({
                    "symbol": sym,
                    "rawSymbol": f"{sym}.NS",
                    "name": meta.get("name") or sym,
                    "sector": meta.get("sector") or "-",
                    "pct_change": round(pct, 2),
                    "pct_change_formatted": f"{round(pct, 2):.2f}",
                    "dayPct": round(pct, 2),
                    "cmp": round(ltp, 2),
                    "cmp_formatted": _format_inr(ltp),
                    "prev_close": round(prev, 2),
                    "change": chg,
                    "dayChange": chg,
                    "volume": vol,
                    "volume_formatted": _format_vol(vol),
                    "color": PALETTE[len(out) % len(PALETTE)],
                    "candle_time": candle_time
                })
                if len(out) >= 15:
                    break
            return out

        gainers = _parse_nse_bucket(dg, is_gainer=True)
        losers = _parse_nse_bucket(dl, is_gainer=False)
        if gainers or losers:
            return {"gainers": gainers, "losers": losers}
    except Exception as e:
        logger.debug(f"NSE official movers fetch note: {e}")
    return None


def get_canonical_market_movers(force_refresh: bool = False) -> Dict[str, List[Dict[str, Any]]]:
    """
    Computes top 15 gainers and top 15 losers.
    Primary source: Official NSE live-analysis-variations (`gainers` & `loosers`) with 15s TTL.
    Fallback: `market_cache.db` daily_bars overlaid with live `quote_service.get_live_quotes_batch`.
    """
    import quote_service
    import market_data_engine
    now = datetime.now().timestamp()
    curr_version = quote_service.get_snapshot_version()
    ttl = 15.0

    if not force_refresh and _CANONICAL_MOVERS_CACHE.get("data") and (now - _CANONICAL_MOVERS_CACHE.get("time", 0.0) < ttl):
        return _CANONICAL_MOVERS_CACHE["data"]

    candle_time = _get_active_candle_time()

    # Load metadata (name, sector) from terminal.db symbols + atlas quotes cache
    meta_map: Dict[str, Dict[str, Any]] = {}
    try:
        import db as _db
        with _db.get_db_connection() as conn:
            for r in conn.execute("SELECT symbol, company_name, sector FROM symbols WHERE is_active = 1").fetchall():
                clean_s = str(r["symbol"]).replace(".NS", "").replace(".BO", "").replace("-SM", "").replace("-ST", "").strip().upper()
                meta_map[clean_s] = {
                    "name": r["company_name"] or clean_s,
                    "sector": r["sector"] or "-",
                }
    except Exception:
        pass
    if os.path.exists(_ATLAS_CACHE_PATH):
        try:
            with open(_ATLAS_CACHE_PATH, "r", encoding="utf-8") as f:
                raw_at = json.load(f)
                for k, v in raw_at.items():
                    sym = v.get("symbol") or k
                    clean_s = sym.replace(".NS", "").replace(".BO", "").replace("-SM", "").replace("-ST", "").strip().upper()
                    existing = meta_map.get(clean_s, {})
                    meta_map[clean_s] = {
                        "name": v.get("name") or existing.get("name") or clean_s,
                        "sector": (v.get("sector") if v.get("sector") not in (None, "", "-") else existing.get("sector")) or "-",
                    }
        except Exception:
            pass

    # Try official NSE live/closing movers first (sub-second, always accurate intraday & post-close)
    nse_movers = _fetch_nse_official_movers(meta_map, candle_time)
    if nse_movers and (nse_movers.get("gainers") or nse_movers.get("losers")):
        _CANONICAL_MOVERS_CACHE["data"] = nse_movers
        _CANONICAL_MOVERS_CACHE["time"] = now
        _CANONICAL_MOVERS_CACHE["version"] = curr_version
        return nse_movers

    # Query daily_bars for latest date and lagged close (fallback if NSE unreachable)
    query = """
    WITH RankedBars AS (
        SELECT symbol, bar_date, close, volume,
               LAG(close) OVER (PARTITION BY symbol ORDER BY bar_date) AS prev_close,
               ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY bar_date DESC) as rn
        FROM daily_bars
        WHERE bar_date >= date(?, '-10 days')
    )
    SELECT symbol, bar_date, close, prev_close,
           ROUND(((close - prev_close) / prev_close) * 100.0, 2) AS day_pct,
           volume
    FROM RankedBars
    WHERE rn = 1 AND bar_date = ? AND prev_close > 0 AND close >= 20.0 AND volume > 0
    """
    items = []
    seen = set()

    try:
        with market_data_engine.get_db_connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT max(bar_date) FROM daily_bars")
            latest_date_row = cur.fetchone()
            latest_date = latest_date_row[0] if latest_date_row else None
            if latest_date:
                cur.execute(query, (latest_date, latest_date))
                rows = cur.fetchall()
                for sym, bdate, close, prev_close, day_pct, vol in rows:
                    if sym.startswith("^") or sym.startswith("INDEX"):
                        continue
                    clean = sym.replace(".NS", "").replace(".BO", "").replace("-SM", "").replace("-ST", "").strip().upper()
                    if clean.endswith("-RE") or "-RE." in clean or clean in seen:
                        continue
                    seen.add(clean)
                    if abs(day_pct) <= 20.0:
                        meta = meta_map.get(clean, {})
                        items.append({
                            "symbol": clean,
                            "rawSymbol": sym,
                            "name": meta.get("name") or clean,
                            "sector": meta.get("sector") or "-",
                            "cmp": round(close, 2),
                            "prev_close": round(prev_close, 2),
                            "day_change": round(close - prev_close, 2),
                            "day_pct": round(day_pct, 2),
                            "pct_change": round(day_pct, 2),
                            "volume": int(vol),
                        })
    except Exception as e:
        logger.error(f"Error fetching canonical movers from daily_bars: {e}")

    # If market is open, overlay live quotes on top candidate gainers/losers so stale EOD/intraday bars never misrank
    if quote_service.is_indian_market_open() and items:
        try:
            # First overlay any already-cached live quotes
            live_quotes = quote_service.get_all_cached_quotes_dict()
            # Also batch-fetch live quotes for top 25 candidate gainers & top 25 candidate losers
            cand_g = sorted([x for x in items if x["day_pct"] > 0], key=lambda x: x["day_pct"], reverse=True)[:25]
            cand_l = sorted([x for x in items if x["day_pct"] < 0], key=lambda x: x["day_pct"])[:25]
            cand_syms = list({f"{x['symbol']}.NS" for x in (cand_g + cand_l) if x.get("symbol")})
            if cand_syms:
                try:
                    fresh_batch = quote_service.get_live_quotes_batch(cand_syms, force_refresh=True)
                    quotes_dict = fresh_batch.get("quotes", fresh_batch) if isinstance(fresh_batch, dict) else {}
                    if isinstance(quotes_dict, dict):
                        for k, v in quotes_dict.items():
                            if isinstance(v, dict) and v.get("cmp"):
                                live_quotes[k] = v
                                live_quotes[k.replace(".NS", "").replace(".BO", "")] = v
                except Exception as be:
                    logger.debug(f"Batch live overlay note: {be}")

            for it in items:
                sym = it["symbol"]
                lq = live_quotes.get(sym) or live_quotes.get(f"{sym}.NS") or live_quotes.get(f"{sym}.BO")
                if lq and lq.get("cmp") and float(lq["cmp"]) >= 20.0:
                    it["cmp"] = round(float(lq["cmp"]), 2)
                    if lq.get("prev_close") and float(lq["prev_close"]) > 0:
                        it["prev_close"] = round(float(lq["prev_close"]), 2)
                        it["day_change"] = round(it["cmp"] - it["prev_close"], 2)
                        pct = ((it["cmp"] - it["prev_close"]) / it["prev_close"]) * 100.0
                        if abs(pct) <= 20.0:
                            it["day_pct"] = round(pct, 2)
                            it["pct_change"] = round(pct, 2)
                    elif lq.get("change_pct") is not None:
                        pct = float(lq["change_pct"])
                        if abs(pct) <= 20.0:
                            it["day_pct"] = round(pct, 2)
                            it["pct_change"] = round(pct, 2)
                    if lq.get("volume"):
                        it["volume"] = int(lq["volume"])
        except Exception as e:
            logger.debug(f"Error overlaying live quotes on canonical movers: {e}")

    gainers_raw = sorted([x for x in items if x["day_pct"] > 0], key=lambda x: x["day_pct"], reverse=True)[:15]
    losers_raw = sorted([x for x in items if x["day_pct"] < 0], key=lambda x: x["day_pct"])[:15]

    gainers = [
        {
            "symbol": d["symbol"],
            "rawSymbol": d.get("rawSymbol") or d["symbol"],
            "name": d["name"],
            "sector": d["sector"],
            "pct_change": d["pct_change"],
            "pct_change_formatted": f"{d['pct_change']:.2f}" if d["pct_change"] != int(d["pct_change"]) else f"{int(d['pct_change'])}",
            "dayPct": d["day_pct"],
            "cmp": d["cmp"],
            "cmp_formatted": _format_inr(d["cmp"]),
            "prev_close": d["prev_close"],
            "change": d["day_change"],
            "dayChange": d["day_change"],
            "volume": d["volume"],
            "volume_formatted": _format_vol(d["volume"]),
            "color": PALETTE[i % len(PALETTE)],
            "candle_time": candle_time
        }
        for i, d in enumerate(gainers_raw)
    ]

    losers = [
        {
            "symbol": d["symbol"],
            "rawSymbol": d.get("rawSymbol") or d["symbol"],
            "name": d["name"],
            "sector": d["sector"],
            "pct_change": d["pct_change"],
            "pct_change_formatted": f"{d['pct_change']:.2f}",
            "dayPct": d["day_pct"],
            "cmp": d["cmp"],
            "cmp_formatted": _format_inr(d["cmp"]),
            "prev_close": d["prev_close"],
            "change": d["day_change"],
            "dayChange": d["day_change"],
            "volume": d["volume"],
            "volume_formatted": _format_vol(d["volume"]),
            "color": PALETTE[i % len(PALETTE)],
            "candle_time": candle_time
        }
        for i, d in enumerate(losers_raw)
    ]

    result = {"gainers": gainers, "losers": losers}
    _CANONICAL_MOVERS_CACHE["data"] = result
    _CANONICAL_MOVERS_CACHE["time"] = now
    _CANONICAL_MOVERS_CACHE["version"] = curr_version
    return result


def get_top_gainers_visuals(live_quotes: List[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """Returns top 15 verified gainers across tracked market universe."""
    movers = get_canonical_market_movers()
    return movers.get("gainers", [])


def get_top_losers_visuals(live_quotes: List[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """Returns top 15 verified losers across tracked market universe."""
    movers = get_canonical_market_movers()
    return movers.get("losers", [])


def get_multi_timeframe_return_leaderboards(top_n: int = 100) -> Dict[str, Any]:
    """
    Returns authentic return leaderboards across 6 timeframes:
    Yearly (1Y), 6-Month (6M), 3-Month (3M), 1-Month (1M), 2-Week (2W), 1-Week (1W).
    Directly computed from verified daily OHLCV bars in market_cache.db across the 
    tracked equity universe, eliminating synthetic multipliers, micro-penny distortions,
    and unadjusted split anomalies.
    """
    candle_time = _get_active_candle_time()
    
    # Load company and sector metadata from terminal.db symbols + atlas cache
    meta_map: Dict[str, Dict[str, Any]] = {}
    try:
        import db as _db
        with _db.get_db_connection() as conn:
            for r in conn.execute("SELECT symbol, company_name, sector FROM symbols WHERE is_active = 1").fetchall():
                clean_s = str(r["symbol"]).replace(".NS", "").replace(".BO", "").strip().upper()
                meta_map[clean_s] = {
                    "name": r["company_name"] or clean_s,
                    "sector": r["sector"] or "-",
                    "cmp": None
                }
    except Exception:
        pass
    if os.path.exists(_ATLAS_CACHE_PATH):
        try:
            with open(_ATLAS_CACHE_PATH, "r", encoding="utf-8") as f:
                raw_at = json.load(f)
                for k, v in raw_at.items():
                    sym = v.get("symbol") or k
                    clean_s = sym.replace(".NS", "").replace(".BO", "").strip().upper()
                    existing = meta_map.get(clean_s, {})
                    meta_map[clean_s] = {
                        "name": v.get("name") or existing.get("name") or clean_s,
                        "sector": (v.get("sector") if v.get("sector") not in (None, "", "-") else existing.get("sector")) or "-",
                        "cmp": v.get("cmp")
                    }
        except Exception:
            pass

    # Synchronize with live SSOT quotes
    live_quotes = {}
    try:
        import quote_service
        live_quotes = quote_service.get_all_cached_quotes_dict()
    except Exception:
        pass

    # Query daily bars from market_cache.db + backfill any additional symbols from terminal.db adjusted_ohlcv
    import market_data_engine
    symbol_bars: Dict[str, List[float]] = {}
    try:
        with market_data_engine.get_db_connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT symbol, close FROM daily_bars ORDER BY symbol, bar_date ASC")
            for sym, cl in cur.fetchall():
                if sym not in symbol_bars:
                    symbol_bars[sym] = []
                symbol_bars[sym].append(cl)
    except Exception as e:
        logger.warning(f"Error querying daily_bars for leaderboards: {e}")

    try:
        import db as _db
        with _db.get_db_connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT symbol, adj_close FROM adjusted_ohlcv WHERE adj_close IS NOT NULL ORDER BY symbol, trade_date ASC")
            extra_bars: Dict[str, List[float]] = {}
            for sym, cl in cur.fetchall():
                clean_s = str(sym).replace(".NS", "").replace(".BO", "").strip().upper()
                if clean_s not in symbol_bars:
                    if clean_s not in extra_bars:
                        extra_bars[clean_s] = []
                    extra_bars[clean_s].append(float(cl))
            symbol_bars.update(extra_bars)
    except Exception as e:
        logger.debug(f"adjusted_ohlcv merge note for leaderboards: {e}")

    def _build_rankings(period_label: str, lookback_bars: int, max_cap_return: float = 800.0) -> List[Dict[str, Any]]:
        valid = []
        for sym, closes in symbol_bars.items():
            if sym.startswith("^") or sym.startswith("INDEX"):
                continue
            if not closes or len(closes) <= lookback_bars:
                continue
            base = closes[- (lookback_bars + 1)]
            curr = closes[-1]
            
            # Overlay live quote if available
            lq = live_quotes.get(sym) or live_quotes.get(f"{sym}.NS")
            if lq and lq.get("cmp") and float(lq["cmp"]) > 0:
                curr = float(lq["cmp"])
            
            # Exclude micro-pennies (< 10 INR) and non-traded
            if curr < 10.0 or base <= 0:
                continue
                
            ret = ((curr - base) / base) * 100.0
            # Guard against split distortions
            if -85.0 <= ret <= max_cap_return:
                ret_f = round(ret, 2)
                m = meta_map.get(sym, {})
                valid.append({
                    "symbol": sym,
                    "name": m.get("name") or sym,
                    "sector": m.get("sector") or "-",
                    "pct_change": ret_f,
                    "return_pct": ret_f,
                    "return_formatted": f"{ret_f:+.2f}%",
                    "cmp": round(curr, 2),
                    "date": f"{period_label} Period"
                })
        valid.sort(key=lambda x: x["pct_change"], reverse=True)
        return valid[:top_n]

    # Authentic bar horizons based on NSE trading days:
    # 1W = 5 sessions, 2W = 10 sessions, 1M = 21 sessions, 3M = 63 sessions, 6M = 126 sessions, 1Y = 252 sessions
    yearly = _build_rankings("1Y", 252, max_cap_return=1000.0)
    six_month = _build_rankings("6M", 126, max_cap_return=400.0)
    three_month = _build_rankings("3M", 63, max_cap_return=250.0)
    one_month = _build_rankings("1M", 21, max_cap_return=150.0)
    two_week = _build_rankings("2W", 10, max_cap_return=100.0)
    one_week = _build_rankings("1W", 5, max_cap_return=80.0)

    active_cnt = len(symbol_bars)
    universe_meta = {"badge": str(active_cnt), "label": f"NSE/BSE Tracked Liquid Universe ({active_cnt} Stocks)"}
    universes = {
        "yearly": universe_meta,
        "six_month": universe_meta,
        "three_month": universe_meta,
        "one_month": universe_meta,
        "two_week": universe_meta,
        "one_week": universe_meta,
    }

    return {
        "candle_time": candle_time,
        "yearly": yearly,
        "six_month": six_month,
        "three_month": three_month,
        "one_month": one_month,
        "two_week": two_week,
        "one_week": one_week,
        "universes": universes
    }


_SECTOR_30D_CACHE: Dict[str, Any] = {"data": None, "timestamp": 0.0}
_SECTOR_MOVEMENT_CACHE_FILE = str(get_data_path("sector_movement_cache.json"))


def _overlay_live_sector_quotes(result: Dict[str, Any]) -> Dict[str, Any]:
    """
    Overlays live intraday sector index quotes onto past_30d and past_1y ONLY when market is actively open.
    When market is closed (off-market/EOD/weekends/holidays), strictly preserves confirmed closing data
    so that data[-1] and current_pct are identical and no double-counting occurs.
    """
    if not result:
        return result

    try:
        import quote_service
        status = quote_service.get_market_status()
        is_open = status.get("is_open", False) if isinstance(status, dict) else False
    except Exception:
        is_open = False

    # When market is closed, confirmed EOD closes are authoritative
    if not is_open:
        for section_key in ("past_30d", "past_1y"):
            sec = result.get(section_key)
            if sec and isinstance(sec, dict):
                datasets = sec.get("datasets", [])
                for ds in datasets:
                    if ds.get("data") and len(ds["data"]) > 0:
                        # Harmonize current_pct and formatted string strictly with the last plotted point
                        ds["current_pct"] = ds["data"][-1]
                        ds["current_formatted"] = f"{ds['current_pct']:+.2f}%"
                if datasets:
                    datasets.sort(key=lambda x: x.get("current_pct", 0.0), reverse=True)
                    sec["top_performer"] = datasets[0]["label"]
                    sec["top_return"] = datasets[0]["current_formatted"]

        if result.get("past_30d", {}).get("datasets"):
            result["datasets"] = result["past_30d"]["datasets"]
            result["top_performer"] = result["past_30d"].get("top_performer")
            result["top_return"] = result["past_30d"].get("top_return")
        return result

    # When market is open, dynamically compute live % return anchored to authentic base_price
    try:
        import quote_service
        idx_snap = quote_service.get_index_snapshot() or {}
        sym_to_snap = {}
        for k, v in idx_snap.items():
            if isinstance(v, dict):
                sym_to_snap[k.upper()] = v
                if v.get("name"):
                    sym_to_snap[v["name"].upper()] = v
                if v.get("symbol"):
                    sym_to_snap[v["symbol"].upper()] = v

        for section_key in ("past_30d", "past_1y"):
            section = result.get(section_key)
            if not section or not isinstance(section, dict):
                continue
            base_prices = section.get("base_prices", {})
            datasets = section.get("datasets", [])
            for ds in datasets:
                sym = (ds.get("symbol") or "").upper()
                name = (ds.get("label") or "").upper()
                lq = sym_to_snap.get(sym) or sym_to_snap.get(name)
                if not lq:
                    continue
                cmp_val = lq.get("cmp") or lq.get("current") or lq.get("last_price")
                base_p = ds.get("base_price") or base_prices.get(ds.get("symbol"))
                if cmp_val and base_p and float(base_p) > 0:
                    live_ret = round(((float(cmp_val) - float(base_p)) / float(base_p)) * 100, 2)
                    if ds.get("data") and len(ds["data"]) > 0:
                        ds["data"][-1] = live_ret
                    ds["current_pct"] = live_ret
                    ds["current_formatted"] = f"{live_ret:+.2f}%"

            if datasets:
                datasets.sort(key=lambda x: x.get("current_pct", 0.0), reverse=True)
                section["top_performer"] = datasets[0]["label"]
                section["top_return"] = datasets[0]["current_formatted"]

        if result.get("datasets") and result.get("past_30d", {}).get("datasets"):
            result["datasets"] = result["past_30d"]["datasets"]
            result["top_performer"] = result["past_30d"].get("top_performer")
            result["top_return"] = result["past_30d"].get("top_return")
    except Exception as e:
        logger.debug(f"Error overlaying live sector quotes: {e}")

    return result


def _load_sector_movement_from_disk() -> Optional[Dict[str, Any]]:
    candidates = [
        _SECTOR_MOVEMENT_CACHE_FILE,
        str(get_bundle_path("sector_movement_cache.json"))
    ]
    for p in candidates:
        if os.path.exists(p):
            try:
                with open(p, "r", encoding="utf-8") as f:
                    d = json.load(f)
                    if d and "past_1y" in d and "past_30d" in d:
                        p30_labels = (d.get("past_30d") or {}).get("labels") or []
                        if 2 <= len(p30_labels) <= 35:
                            return d
            except Exception:
                pass
    return None


def sync_eod_sector_movements(force: bool = False) -> Dict[str, Any]:
    """
    Computes authentic sector-wise price movement across 8 benchmark NSE sectors:
      1. past_30d: Normalized daily performance over the past 30 days.
      2. past_1y:  Normalized progression over the past 52 weeks.
    Guarantees that data[-1] is 100% mathematically equal to current_pct and top_return.
    Saves last_synced_date to disk cache so EOD data is permanently synchronized once market ends.
    Intraday runs (< 15:35 IST) never lock last_synced_date so genuine EOD reconciles cleanly.
    """
    global _SECTOR_30D_CACHE
    now = time.time()
    now_ist = datetime.now(ZoneInfo("Asia/Kolkata"))
    is_after_market_close = (now_ist.hour > 15) or (now_ist.hour == 15 and now_ist.minute >= 35)

    try:
        import market_data_engine
        expected_date = market_data_engine.get_latest_expected_trading_date()
    except Exception:
        expected_date = now_ist.strftime("%Y-%m-%d")

    # If not forcing refresh, check if disk cache is already synchronized
    if not force:
        disk_data = _load_sector_movement_from_disk()
        if disk_data:
            cache_age = now - float(disk_data.get("timestamp") or 0.0)
            # Only consider permanently synced if it was written after market close on expected_date
            if is_after_market_close and disk_data.get("last_synced_date") == expected_date:
                _SECTOR_30D_CACHE["data"] = disk_data
                _SECTOR_30D_CACHE["timestamp"] = now
                return disk_data
            elif not is_after_market_close and cache_age < 900.0:
                _SECTOR_30D_CACHE["data"] = disk_data
                _SECTOR_30D_CACHE["timestamp"] = now
                return disk_data

    sectors_cfg = [
        {"name": "Nifty Bank", "symbol": "^NSEBANK", "color": "#818cf8", "border": "#818cf8"},
        {"name": "Nifty IT", "symbol": "^CNXIT", "color": "#38bdf8", "border": "#38bdf8"},
        {"name": "Nifty Auto", "symbol": "^CNXAUTO", "color": "#fb923c", "border": "#fb923c"},
        {"name": "Nifty Pharma", "symbol": "^CNXPHARMA", "color": "#4ade80", "border": "#4ade80"},
        {"name": "Nifty FMCG", "symbol": "^CNXFMCG", "color": "#facc15", "border": "#facc15"},
        {"name": "Nifty Metal", "symbol": "^CNXMETAL", "color": "#f87171", "border": "#f87171"},
        {"name": "Nifty Energy", "symbol": "^CNXENERGY", "color": "#2dd4bf", "border": "#2dd4bf"},
        {"name": "Nifty Infra", "symbol": "^CNXINFRA", "color": "#ec4899", "border": "#ec4899"},
    ]

    import yfinance as yf
    symbols = [s["symbol"] for s in sectors_cfg]

    live_prices = {}
    for sec in sectors_cfg:
        sym = sec["symbol"]
        try:
            t = yf.Ticker(sym)
            fi = getattr(t, "fast_info", None)
            lp = getattr(fi, "last_price", None)
            if lp and float(lp) > 0:
                live_prices[sym] = float(lp)
        except Exception:
            pass

    try:
        # 1. 30 Days (Daily) - strictly last 25 trading sessions (~30 calendar days)
        df_30d = yf.download(symbols, period="1mo", interval="1d", progress=False, auto_adjust=True, timeout=10)
        close_30d = df_30d["Close"] if (not df_30d.empty and "Close" in df_30d) else df_30d
        close_30d = close_30d.dropna(how="all").tail(25).ffill().bfill()
        labels_30d = [d.strftime("%d %b") if hasattr(d, "strftime") else str(d)[:10] for d in close_30d.index]

        base_prices_30d = {}
        latest_prices_30d = {}
        datasets_30d = []
        for sec in sectors_cfg:
            sym = sec["symbol"]
            if sym in close_30d:
                s = close_30d[sym].dropna()
                if len(s) >= 2:
                    base_p = float(s.iloc[0])
                    last_p = live_prices.get(sym, float(s.iloc[-1]))
                    base_prices_30d[sym] = round(base_p, 2)
                    latest_prices_30d[sym] = round(last_p, 2)
                    pct_vals = [round(((float(p) - base_p) / base_p) * 100, 2) for p in s]
                    pct_vals[-1] = round(((last_p - base_p) / base_p) * 100, 2)
                    cur_ret = pct_vals[-1]
                    chg_pts = round(last_p - base_p, 2)
                    datasets_30d.append({
                        "label": sec["name"],
                        "symbol": sym,
                        "color": sec["color"],
                        "borderColor": sec["border"],
                        "data": pct_vals,
                        "current_pct": cur_ret,
                        "current_formatted": f"{cur_ret:+.2f}%",
                        "change_pts": chg_pts,
                        "change_pts_formatted": f"{chg_pts:+,.2f}",
                        "base_price": round(base_p, 2),
                        "latest_price": round(last_p, 2)
                    })
        datasets_30d.sort(key=lambda x: x["current_pct"], reverse=True)

        # 2. 1 Year (Daily closes sampled to ~52 points, preserving exact 1Y start & latest close)
        df_1y = yf.download(symbols, period="1y", interval="1d", progress=False, auto_adjust=False, timeout=10)
        close_1y_raw = df_1y["Close"] if (not df_1y.empty and "Close" in df_1y) else df_1y
        close_1y_raw = close_1y_raw.dropna(how="all").ffill().bfill()
        if len(close_1y_raw) > 55:
            step = max(1, len(close_1y_raw) // 52)
            idxs = list(range(0, len(close_1y_raw) - 1, step))
            if idxs[-1] != len(close_1y_raw) - 1:
                idxs.append(len(close_1y_raw) - 1)
            close_1y = close_1y_raw.iloc[idxs]
        else:
            close_1y = close_1y_raw
        labels_1y = [d.strftime("%b %y") if hasattr(d, "strftime") else str(d)[:7] for d in close_1y.index]

        base_prices_1y = {}
        latest_prices_1y = {}
        datasets_1y = []
        for sec in sectors_cfg:
            sym = sec["symbol"]
            if sym in close_1y:
                s = close_1y[sym].dropna()
                if len(s) >= 2:
                    base_p = float(s.iloc[0])
                    last_p = live_prices.get(sym, float(s.iloc[-1]))
                    base_prices_1y[sym] = round(base_p, 2)
                    latest_prices_1y[sym] = round(last_p, 2)
                    pct_vals = [round(((float(p) - base_p) / base_p) * 100, 2) for p in s]
                    pct_vals[-1] = round(((last_p - base_p) / base_p) * 100, 2)
                    cur_ret = pct_vals[-1]
                    chg_pts = round(last_p - base_p, 2)
                    datasets_1y.append({
                        "label": sec["name"],
                        "symbol": sym,
                        "color": sec["color"],
                        "borderColor": sec["border"],
                        "data": pct_vals,
                        "current_pct": cur_ret,
                        "current_formatted": f"{cur_ret:+.2f}%",
                        "change_pts": chg_pts,
                        "change_pts_formatted": f"{chg_pts:+,.2f}",
                        "base_price": round(base_p, 2),
                        "latest_price": round(last_p, 2)
                    })
        datasets_1y.sort(key=lambda x: x["current_pct"], reverse=True)

        if datasets_30d and datasets_1y:
            past_30d_res = {
                "title": "Sector-Wise Price Movement (Past 30 Days)",
                "subtitle": "Normalized daily performance over past 30 days",
                "labels": labels_30d,
                "datasets": datasets_30d,
                "base_prices": base_prices_30d,
                "latest_prices": latest_prices_30d,
                "top_performer": datasets_30d[0]["label"],
                "top_return": datasets_30d[0]["current_formatted"]
            }

            past_1y_res = {
                "title": "Sector-Wise Price Movement (Past 1 Year)",
                "subtitle": "Normalized progression over past 12 months",
                "labels": labels_1y,
                "datasets": datasets_1y,
                "base_prices": base_prices_1y,
                "latest_prices": latest_prices_1y,
                "top_performer": datasets_1y[0]["label"],
                "top_return": datasets_1y[0]["current_formatted"]
            }

            sub_title = f"{labels_30d[0]} – {labels_30d[-1]} • 8 Benchmark NSE Sectors"

            result = {
                "title": "Sector-Wise Price Movement",
                "subtitle": sub_title,
                "last_synced_date": expected_date if is_after_market_close else None,
                "is_eod_verified": bool(is_after_market_close),
                "timestamp": now,
                "past_30d": past_30d_res,
                "past_1y": past_1y_res,
                "labels": labels_30d,
                "datasets": datasets_30d,
                "top_performer": datasets_30d[0]["label"],
                "top_return": datasets_30d[0]["current_formatted"]
            }

            try:
                if _SECTOR_MOVEMENT_CACHE_FILE:
                    os.makedirs(os.path.dirname(_SECTOR_MOVEMENT_CACHE_FILE), exist_ok=True)
                    with open(_SECTOR_MOVEMENT_CACHE_FILE, "w", encoding="utf-8") as f:
                        json.dump(result, f, indent=2)
            except Exception as ex:
                logger.debug(f"Error saving sector movement cache: {ex}")

            _SECTOR_30D_CACHE["data"] = result
            _SECTOR_30D_CACHE["timestamp"] = now
            return result

    except Exception as e:
        logger.warning(f"Error fetching live sector movements from yfinance: {e}")

    # Fallback to disk cache if available
    disk_data = _load_sector_movement_from_disk()
    if disk_data:
        _SECTOR_30D_CACHE["data"] = disk_data
        _SECTOR_30D_CACHE["timestamp"] = now
        return disk_data

    return {}


def get_sector_30d_movement(force_refresh: bool = False) -> Dict[str, Any]:
    """
    Computes authentic sector-wise price movement (normalized cumulative % return) across 8 benchmark NSE sectors.
    Returns synchronized past_30d and past_1y with 100% agreement between chart data and summary metrics.
    """
    global _SECTOR_30D_CACHE
    now = time.time()

    cache_ttl = 300.0
    if not force_refresh and _SECTOR_30D_CACHE.get("data") and (now - _SECTOR_30D_CACHE.get("timestamp", 0) < cache_ttl):
        return _overlay_live_sector_quotes(_SECTOR_30D_CACHE["data"])

    data = sync_eod_sector_movements(force=force_refresh)
    if data:
        _SECTOR_30D_CACHE["data"] = data
        _SECTOR_30D_CACHE["timestamp"] = now
        return _overlay_live_sector_quotes(data)

    if _SECTOR_30D_CACHE.get("data"):
        return _overlay_live_sector_quotes(_SECTOR_30D_CACHE["data"])

    return {}




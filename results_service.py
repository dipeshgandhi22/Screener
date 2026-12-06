
"""
results_service.py - Deterministic Financial Results Extraction Service
Extracts and structures quarterly earnings disclosures without AI:
  - Formats announcements into short widget-style financial highlights table:
    * Revenue / Sales
    * EBITDA / Operating Profit
    * EBITDA Margin (%)
    * PAT / Net Profit
    * PAT Margin (%)
    * Basic & Diluted EPS
    * YoY (%) and QoQ (%) variances
"""

import os
import time
import logging
import re
import json
import sqlite3
import threading
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Dict, Any, List, Optional
from datetime import datetime
from zoneinfo import ZoneInfo
from app_paths import get_data_path

IST = ZoneInfo("Asia/Kolkata")
import data_service
import filings_service
import db

try:
    import pdfplumber
except ImportError:
    pdfplumber = None

logger = logging.getLogger("results_service")

RESULTS_FILE = get_data_path("results_feed.json")
RESULTS_DB = db.get_db_path()

_RESULTS_CACHE: Dict[str, Any] = {"time": 0, "items": []}
_SINGLE_RESULT_CACHE: Dict[str, tuple[float, Dict[str, Any]]] = {}
_RESULTS_LOCK = threading.Lock()
_IS_BACKGROUND_REFRESHING = False

EXPANDED_UNIVERSE = [
    "ADVENZYMES", "TCS", "INFY", "RELIANCE", "HDFCBANK", "ICICIBANK", "TATAMOTORS",
    "ITC", "LT", "BHARTIARTL", "SBIN", "BAJFINANCE", "HINDUNILVR", "WIPRO",
    "HCLTECH", "TITAN", "MARUTI", "SUNPHARMA", "AXISBANK", "KOTAKBANK",
    "ASIANPAINT", "ULTRACEMCO", "NTPC", "POWERGRID", "TATASTEEL", "BAJAJFINSV",
    "NESTLEIND", "JSWSTEEL", "TECHM", "INDUSINDBK", "TRENT", "COALINDIA",
    "CIPLA", "DRREDDY", "ONGC", "LTIM", "PERSISTENT", "COFORGE", "DIVISLAB",
    "APOLLOHOSP", "M&M", "BAJAJ-AUTO", "HEROMOTOCO", "EICHERMOT", "BRITANNIA",
    "DABUR", "HINDALCO", "GRASIM", "ADANIENT", "BPCL", "TATAPOWER"
]


def get_db_connection() -> sqlite3.Connection:
    return db.get_db_connection()


def init_results_db():
    """Initializes SQLite database schema for structured quarterly results and screening queries."""
    try:
        with closing(get_db_connection()) as conn:
            cursor = conn.cursor()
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
                    UNIQUE(symbol, quarter)
                )
            """)
            db.ensure_results_schemas(cursor)
            existing_tables = {
                row[0]
                for row in cursor.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            conn.commit()
        if not {"symbols", "technical_snapshot"}.issubset(existing_tables):
            db.init_db()
    except Exception as e:
        logger.error(f"Error initializing results DB: {e}")


_VALUATION_MAP_CACHE = None
_VALUATION_MAP_CACHE_AT = 0.0
_VALUATION_MAP_CACHE_TTL = 300.0

def flush_results_cache():
    """Flushes in-memory results and valuation cache to force immediate recalculation."""
    global _RESULTS_CACHE, _VALUATION_MAP_CACHE, _VALUATION_MAP_CACHE_AT
    _RESULTS_CACHE = {"time": 0, "items": []}
    _VALUATION_MAP_CACHE = None
    _VALUATION_MAP_CACHE_AT = 0.0

def _get_valuation_map() -> Dict[str, Any]:
    """Loads and caches stock valuations from terminal.db fundamentals, constituents_valuation.json, and index_cache_BSE-500.json."""
    global _VALUATION_MAP_CACHE, _VALUATION_MAP_CACHE_AT
    now = time.time()
    if _VALUATION_MAP_CACHE is not None and now - _VALUATION_MAP_CACHE_AT < _VALUATION_MAP_CACHE_TTL:
        return _VALUATION_MAP_CACHE

    vmap = {}

    # 1. Primary SSOT: SQLite fundamentals table from terminal.db
    try:
        if db.get_db_path().exists():
            with closing(get_db_connection()) as conn:
                cursor = conn.cursor()
                rows = cursor.execute("""
                    SELECT symbol, market_cap_cr, pe, pb, ev_ebitda, roe, roce
                    FROM fundamentals
                """).fetchall()
                for r in rows:
                    sym_raw = r["symbol"]
                    if not sym_raw:
                        continue
                    csym = sym_raw.replace(".NS", "").replace(".BO", "").strip().upper()
                    info = {
                        "pe": r["pe"],
                        "pb": r["pb"],
                        "ev_ebitda": r["ev_ebitda"],
                        "roe": r["roe"],
                        "roce": r["roce"],
                        "mcap_cr": r["market_cap_cr"],
                    }
                    vmap[csym] = info
                    vmap[sym_raw] = info
                    vmap[f"{csym}.NS"] = info
                    vmap[f"{csym}.BO"] = info
    except Exception as e:
        logger.debug(f"Error loading fundamentals from terminal.db: {e}")

    # 2. Secondary fallback: constituents_valuation.json
    try:
        val_path = get_data_path("constituents_valuation.json")
        if val_path.exists():
            with open(val_path, "r") as f:
                raw_cv = json.load(f)
                for k, v in raw_cv.items():
                    ck = k.replace(".NS", "").replace(".BO", "").strip().upper()
                    if ck not in vmap:
                        vmap[ck] = v
                    if k not in vmap:
                        vmap[k] = v
    except Exception:
        pass

    # 3. Tertiary fallback: index_cache_BSE-500.json
    try:
        bse500_path = get_data_path("index_cache_BSE-500.json")
        if bse500_path.exists():
            with open(bse500_path, "r") as f:
                bse_data = json.load(f)
                for c in bse_data.get("data", {}).get("constituents", []):
                    csym = c.get("cleanSymbol") or c.get("symbol", "").split(".")[0]
                    sym = c.get("symbol")
                    info = {
                        "pe": c.get("pe"),
                        "pb": c.get("pb"),
                        "ev_ebitda": c.get("evEbitda"),
                        "de": c.get("de"),
                        "roe": c.get("roe"),
                        "mcap_cr": c.get("mcapCr"),
                        "sector": c.get("sector")
                    }
                    if csym and csym not in vmap:
                        vmap[csym] = info
                    if sym and sym not in vmap:
                        vmap[sym] = info
                    if csym and f"{csym}.NS" not in vmap:
                        vmap[f"{csym}.NS"] = info
    except Exception:
        pass

    _VALUATION_MAP_CACHE = vmap
    _VALUATION_MAP_CACHE_AT = now
    return _VALUATION_MAP_CACHE


_PEAD_HISTORY_CACHE = None

def _get_pead_history_map() -> Dict[str, Any]:
    """Loads and caches quantitative PEAD historical prices, CAR benchmarks, and volume ratios from pead_history_cache.json."""
    global _PEAD_HISTORY_CACHE
    if _PEAD_HISTORY_CACHE is not None:
        return _PEAD_HISTORY_CACHE

    p_cache = {}
    try:
        p_path = get_data_path("pead_history_cache.json")
        if p_path.exists():
            with open(p_path, "r", encoding="utf-8") as f:
                p_cache = json.load(f)
    except Exception as e:
        logger.warning(f"Could not load pead_history_cache.json: {e}")

    _PEAD_HISTORY_CACHE = p_cache
    return _PEAD_HISTORY_CACHE


_CANONICAL_SECTOR_CACHE: Optional[Dict[str, str]] = None

def _get_canonical_sector_map() -> Dict[str, str]:
    """Loads and caches authentic stock symbol to canonical sector mapping from atlas cache and nifty 500."""
    global _CANONICAL_SECTOR_CACHE
    if _CANONICAL_SECTOR_CACHE is not None:
        return _CANONICAL_SECTOR_CACHE

    sec_map: Dict[str, str] = {}
    try:
        atlas_path = get_data_path("atlas_quotes_cache.json")
        if atlas_path.exists():
            with open(atlas_path, "r", encoding="utf-8") as f:
                atlas_data = json.load(f)
                for sym, v in atlas_data.items():
                    c_sym = sym.replace(".NS", "").replace(".BO", "").strip().upper()
                    raw_sec = v.get("sector")
                    if raw_sec and raw_sec not in ("General", "Equities", "Diversified"):
                        sec_map[c_sym] = map_to_canonical_sector(raw_sec, v.get("name", ""), c_sym)
    except Exception as e:
        logger.warning(f"Could not load atlas_quotes_cache.json for sectors: {e}")

    _CANONICAL_SECTOR_CACHE = sec_map
    return _CANONICAL_SECTOR_CACHE


def map_to_canonical_sector(sec: Optional[str], company_name: str = "", symbol: str = "") -> str:
    """Harmonizes raw sector strings and company industry into 12 institutional canonical macro sectors."""
    s = (sec or "").lower()
    if any(k in s for k in ["financ", "bank", "insurance", "housing", "wealth", "credit", "invest", "broking"]):
        return "Financial Services"
    if any(k in s for k in ["health", "pharma", "medic", "biotech", "hospital", "drug", "clinic"]):
        return "Healthcare & Pharma"
    if any(k in s for k in ["information tech", "software", "telecom", "tech", "digital", "system"]):
        return "Information Technology"
    if any(k in s for k in ["auto", "motor", "tyre", "tire", "wheel", "bearing"]):
        return "Automobile & Components"
    if any(k in s for k in ["capital goods", "construct", "infra", "engine", "aerospace", "defence", "machin"]):
        return "Capital Goods & Infra"
    if any(k in s for k in ["chem", "fertiliz", "petro", "resin", "polymer"]):
        return "Chemicals & Agrochem"
    if any(k in s for k in ["fmcg", "food", "beverag", "snack", "consumer goods", "dairy", "sugar"]):
        return "Consumer & FMCG"
    if any(k in s for k in ["metal", "mining", "steel", "iron", "copper", "alumin", "zinc"]):
        return "Metals & Mining"
    if any(k in s for k in ["oil", "gas", "power", "utilit", "energy", "solar", "wind", "thermal"]):
        return "Energy, Oil & Power"
    if any(k in s for k in ["durable", "realty", "real estate", "hotel", "media", "consumer service", "appl"]):
        return "Consumer Durables & Realty"
    if any(k in s for k in ["textil", "paper", "packag", "cotton", "garment"]):
        return "Textiles & Packaging"

    # Infer from company name & symbol
    t = f"{company_name} {symbol}".lower()
    if any(k in t for k in ["bank", "finance", "fin", "capital", "holdings", "wealth", "insurance", "housing", "credit", "securities", "invest"]):
        return "Financial Services"
    if any(k in t for k in ["pharma", "health", "lab", "medic", "biotech", "hospital", "drug", "clinic", "lifescience"]):
        return "Healthcare & Pharma"
    if any(k in t for k in ["software", "tech", "infotech", "digital", "systems", "telecom", "comput", "data", "consult"]):
        return "Information Technology"
    if any(k in t for k in ["motor", "auto", "tyre", "tire", "wheel", "bearing", "automotive", "battery"]):
        return "Automobile & Components"
    if any(k in t for k in ["chem", "fertiliz", "organ", "resin", "polymer", "dye", "pigment", "petro"]):
        return "Chemicals & Agrochem"
    if any(k in t for k in ["steel", "metal", "iron", "copper", "alumin", "zinc", "mining", "alloy", "wire", "tube", "pipe"]):
        return "Metals & Mining"
    if any(k in t for k in ["food", "sugar", "tea", "coffee", "dairy", "oil", "fmcg", "consumer", "beverag", "snack", "grain", "flour", "spices", "brewer"]):
        return "Consumer & FMCG"
    if any(k in t for k in ["infra", "engine", "build", "construct", "cement", "ceramic", "brick", "cable", "switch", "transformer", "machine", "power", "electr", "energy", "solar", "wind"]):
        return "Capital Goods & Infra"
    if any(k in t for k in ["textile", "cotton", "yarn", "fabric", "garment", "silk", "spinning", "weave", "apparel", "paper", "pack", "poly", "container", "box"]):
        return "Textiles & Packaging"

    return "Industrials & Diversified"


def get_stock_valuation_summary(clean_sym: str, stock_detail: Optional[Dict[str, Any]] = None, widget_highlights: Optional[Dict[str, Any]] = None, fetch_network: bool = False, is_half_yearly: bool = False) -> Dict[str, Any]:
    """
    Computes and structures institutional-grade valuation ratios post and pre results:
    - Market Cap (₹ Cr)
    - Pre-Result P/E and Post-Result P/E (with expansion/contraction change)
    - Post-Result ROE % and ROCE %
    - Cash Flow from Operations (CFO) and CFO/PAT conversion ratio
    - Debt to Equity (D/E) and Price to Book (P/B)
    - Automatically adjusts annualization factor (2x for Half-Yearly H1 vs 4x for Quarterly)
    """
    clean_sym = clean_sym.replace(".NS", "").replace(".BO", "").strip().upper()
    annual_mult = 2.0 if is_half_yearly else 4.0

    # 1. Live SSOT canonical quote resolution
    live_cmp = None
    live_prev_close = None
    live_day_pct = None
    live_mcap = None
    try:
        import quote_service
        cq = quote_service.get_canonical_price_info(clean_sym)
        if cq and cq.get("cmp"):
            live_cmp = float(cq["cmp"])
            live_prev_close = cq.get("prev_close")
            if cq.get("change_pct") is not None:
                live_day_pct = float(cq["change_pct"])
        
        norm_sym, yf_ticker = quote_service.normalize_quote_symbol(clean_sym)
        if yf_ticker in quote_service._QUOTE_CACHE:
            cached_q = quote_service._QUOTE_CACHE[yf_ticker][1]
            if cached_q.get("market_cap"):
                live_mcap = float(cached_q["market_cap"])
            if not live_cmp and cached_q.get("cmp"):
                live_cmp = float(cached_q["cmp"])
            if live_prev_close is None and cached_q.get("prev_close"):
                live_prev_close = cached_q.get("prev_close")
    except Exception:
        pass

    # 2. Live fundamental ratios from data_service
    if not stock_detail and fetch_network:
        try:
            import data_service
            stock_detail = data_service.get_stock_details(f"{clean_sym}.NS")
            if not stock_detail or not stock_detail.get("ratios"):
                stock_detail = data_service.get_stock_details(clean_sym)
        except Exception:
            pass

    ratios = (stock_detail or {}).get("ratios") or {}
    ov = (stock_detail or {}).get("overview") or {}
    cf = (stock_detail or {}).get("cash_flows") or {}

    val_map = _get_valuation_map()
    entry = val_map.get(f"{clean_sym}.NS") or val_map.get(clean_sym) or {}

    cmp = live_cmp or (float(ratios["currentPrice"]) if ratios.get("currentPrice") else None) or entry.get("cmp")
    prev_close = live_prev_close or entry.get("prev_close")
    day_pct = live_day_pct if live_day_pct is not None else entry.get("day_pct")

    # 1. Market Cap
    mcap = ratios.get("marketCap") or ov.get("marketCap") or live_mcap
    mcap_cr = None
    if mcap:
        mcap_cr = round(float(mcap) / 1e7, 1)
    elif entry.get("mcap_cr"):
        base_mcap_cr = float(entry["mcap_cr"])
        base_cmp = entry.get("cmp")
        if base_cmp and cmp and float(base_cmp) > 0:
            mcap_cr = round(base_mcap_cr * (cmp / float(base_cmp)), 1)
        else:
            mcap_cr = base_mcap_cr
        mcap = mcap_cr * 1e7

    mcap_fmt = f"₹ {mcap_cr:,.0f} Cr" if mcap_cr else "-"

    # 2. Post-Result P/E
    post_pe = ratios.get("stockPE") or ov.get("stockPE")
    if post_pe is None and entry.get("pe"):
        base_pe = float(entry["pe"])
        base_cmp = entry.get("cmp")
        if base_cmp and cmp and float(base_cmp) > 0:
            post_pe = round(base_pe * (cmp / float(base_cmp)), 1)
        else:
            post_pe = base_pe

    if post_pe is not None:
        try:
            post_pe = round(float(post_pe), 1)
        except Exception:
            post_pe = None

    # 2b. Dynamic Derivation Fallback from Quarterly Financials (PAT & EPS) + Market Price
    h = widget_highlights or {}
    pat_info = h.get("pat") or {}
    pat_curr = pat_info.get("raw_curr")
    pat_yoy = pat_info.get("raw_yoy")

    if (mcap_cr is None or post_pe is None):
        eps_val = None
        if h.get("eps") and h.get("eps").get("curr") is not None:
            try:
                eps_val = float(h["eps"]["curr"])
            except Exception:
                pass

        if eps_val is None or pat_curr is None:
            try:
                if db.get_db_path().exists():
                    with closing(get_db_connection()) as conn:
                        row = conn.execute(
                            "SELECT pat_cr, eps, pat_yoy_pct FROM quarterly_results WHERE symbol = ? OR symbol = ?",
                            (clean_sym, f"{clean_sym}.NS")
                        ).fetchone()
                        if row:
                            if eps_val is None and row["eps"]:
                                eps_val = float(row["eps"])
                            if pat_curr is None and row["pat_cr"] is not None:
                                pat_curr = float(row["pat_cr"])
                            if pat_yoy is None and row["pat_yoy_pct"] is not None and pat_curr is not None:
                                try:
                                    pat_yoy = round(float(pat_curr) / (1.0 + float(row["pat_yoy_pct"]) / 100.0), 2)
                                except Exception:
                                    pass
            except Exception:
                pass

        if cmp and float(cmp) > 0:
            if post_pe is None and eps_val and eps_val > 0:
                post_pe = round(float(cmp) / (eps_val * annual_mult), 1)
            if mcap_cr is None and pat_curr is not None and float(pat_curr) > 0 and eps_val and eps_val > 0:
                mcap_cr = round((float(pat_curr) * float(cmp)) / eps_val, 1)
                mcap = mcap_cr * 1e7
                mcap_fmt = f"₹ {mcap_cr:,.0f} Cr"

    # 3. Pre-Result P/E calculation
    # Trailing 12M Net Profit before this quarter = Post TTM PAT - (PAT_curr - PAT_yoy)
    pre_pe = None
    pe_change = None

    if post_pe and mcap_cr and pat_curr is not None:
        try:
            ttm_pat_post = mcap_cr / post_pe
            delta_pat = float(pat_curr) - (float(pat_yoy) if pat_yoy is not None else 0.0)
            ttm_pat_pre = ttm_pat_post - delta_pat
            if ttm_pat_pre > 0:
                pre_pe = round(mcap_cr / ttm_pat_pre, 1)
                pe_change = round(post_pe - pre_pe, 1)
        except Exception:
            pre_pe = None

    # 4. ROE & ROCE
    roe = ratios.get("roe") or ov.get("roe") or entry.get("roe")
    if roe is not None:
        try:
            roe = round(float(roe), 1)
        except Exception:
            roe = None

    roce = ratios.get("roce") or ov.get("roce") or entry.get("roce")
    if roce is not None:
        try:
            roce = round(float(roce), 1)
        except Exception:
            roce = None

    # 5. D/E & P/B
    de = ratios.get("debtToEquity") or ov.get("debtToEquity") or entry.get("de")
    if de is not None:
        try:
            de = round(float(de), 2)
        except Exception:
            de = None

    pb = ratios.get("priceToBook") or ov.get("priceToBook") or entry.get("pb")
    if pb is not None:
        try:
            pb = round(float(pb), 1)
        except Exception:
            pb = None

    # 6. Cash Flow from Operations (CFO)
    cfo_val = None
    cfo_fmt = "-"
    for row in cf.get("rows", []):
        if any(k in row.get("metric", "").lower() for k in ["operating cash flow", "cash from operations", "cash flow from operating"]):
            vals = row.get("values", [])
            raw_vals = row.get("raw", [])
            if raw_vals and raw_vals[-1] is not None:
                cfo_val = round(float(raw_vals[-1]) / 1e7, 1)
                cfo_fmt = f"₹ {cfo_val:,.0f} Cr"
            elif vals:
                cfo_fmt = f"₹ {vals[-1]} Cr"
            break

    cfo_to_pat = None
    if cfo_val and pat_curr and float(pat_curr) > 0:
        cfo_to_pat = round(cfo_val / (float(pat_curr) * annual_mult), 1)

    pe_badge = "Contraction" if (pe_change is not None and pe_change < 0) else ("Expansion" if (pe_change is not None and pe_change > 0) else "Neutral")

    return {
        "cmp": cmp,
        "cmp_formatted": f"₹{cmp:,.2f}" if cmp else "-",
        "prev_close": prev_close,
        "day_pct": day_pct,
        "day_pct_formatted": f"{day_pct:+.2f}%" if day_pct is not None else "-",
        "market_cap": mcap,
        "market_cap_cr": mcap_cr,
        "market_cap_formatted": mcap_fmt,
        "mcap_formatted": mcap_fmt,
        "pre_pe": pre_pe,
        "pre_pe_formatted": f"{pre_pe:.1f}x" if pre_pe is not None else "-",
        "post_pe": post_pe,
        "post_pe_formatted": f"{post_pe:.1f}x" if post_pe is not None else "-",
        "pe_change": pe_change,
        "pe_change_formatted": f"{pe_change:+.1f}x" if pe_change is not None else "-",
        "pe_badge": pe_badge,
        "is_pe_contracted": (pe_change < 0) if pe_change is not None else None,
        "roe": roe,
        "roe_formatted": f"{roe:.1f}%" if roe is not None else "-",
        "roce": roce,
        "roce_formatted": f"{roce:.1f}%" if roce is not None else "-",
        "cfo": cfo_val,
        "cfo_formatted": cfo_fmt,
        "cfo_to_pat": cfo_to_pat,
        "cfo_to_pat_formatted": f"{cfo_to_pat:.1f}x" if cfo_to_pat is not None else "-",
        "debt_to_equity": de,
        "debt_to_equity_formatted": f"{de:.2f}" if de is not None else "-",
        "price_to_book": pb,
        "price_to_book_formatted": f"{pb:.1f}x" if pb is not None else "-"
    }


_SECTOR_MEDIANS_CACHE: Dict[str, float] = {}
_PRIOR_Q_CACHE: Dict[str, Any] = {}
_SECTOR_MAP_CACHE: Dict[str, str] = {}


def _get_sector_revenue_median(sector: str) -> float:
    """Returns sector median revenue YoY growth for relative top-line momentum comparison."""
    global _SECTOR_MEDIANS_CACHE, _SECTOR_MAP_CACHE
    if not _SECTOR_MEDIANS_CACHE:
        try:
            import numpy as np
            atlas_p = get_data_path("atlas_quotes_cache.json")
            if atlas_p.exists():
                with open(atlas_p, "r", encoding="utf-8") as f:
                    at = json.load(f)
                    _SECTOR_MAP_CACHE = {k: v.get("sector", "Diversified") for k, v in at.items()}

            with closing(get_db_connection()) as conn:
                c = conn.cursor()
                c.execute("SELECT symbol, revenue_yoy_pct FROM quarterly_results WHERE revenue_yoy_pct IS NOT NULL")
                sec_map: Dict[str, List[float]] = {}
                for sym, r_pct in c.fetchall():
                    sec = _SECTOR_MAP_CACHE.get(sym, "Diversified")
                    sec_map.setdefault(sec, []).append(float(r_pct))
                _SECTOR_MEDIANS_CACHE = {s: round(float(np.median(vals)), 1) for s, vals in sec_map.items()}
        except Exception as e:
            logger.debug(f"Error computing sector medians: {e}")
            _SECTOR_MEDIANS_CACHE = {}
    return _SECTOR_MEDIANS_CACHE.get(sector, 11.1)


def _get_prior_quarter_yoy(symbol: str) -> tuple[Optional[float], Optional[float]]:
    """Returns (prior_rev_yoy_pct, prior_ebit_yoy_pct) from database history to measure true sequential YoY acceleration."""
    global _PRIOR_Q_CACHE
    if not _PRIOR_Q_CACHE:
        try:
            with closing(get_db_connection()) as conn:
                c = conn.cursor()
                c.execute("SELECT symbol, quarter, revenue_yoy_pct, ebitda_yoy_pct FROM quarterly_results ORDER BY id ASC")
                for s, q, r_yoy, e_yoy in c.fetchall():
                    if s in _PRIOR_Q_CACHE:
                        prev = _PRIOR_Q_CACHE[s]
                        _PRIOR_Q_CACHE[f"{s}_prior"] = (prev[0], prev[1])
                    _PRIOR_Q_CACHE[s] = (r_yoy, e_yoy)
        except Exception:
            pass
    return _PRIOR_Q_CACHE.get(f"{symbol}_prior") or (None, None)


def _clean_num(val: Any) -> Optional[float]:
    """Helper to clean and parse float numbers from strings or raw values, including negative accounting formats."""
    if val is None or val == "-":
        return None
    try:
        s = str(val).replace("%", "").replace("+", "").replace(",", "").replace("\u2212", "-").strip()
        if not s or s.lower() == "none":
            return None
        if s.startswith("(") and s.endswith(")"):
            return -float(s[1:-1].strip())
        return float(s)
    except Exception:
        return None


def compute_result_study_metrics(widget: Dict[str, Any]) -> Dict[str, Any]:
    """
    Computes rigorous fundamental study ratings and indicators for a quarterly result:
    - Turnaround detection: Negative EBITDA or PAT turning positive YoY or QoQ (Loss to Profit)
    - EBITDA margin expansion (in basis points) YoY and QoQ
    - Operating leverage ratio (PAT growth % / Revenue growth %)
    - Valuation contraction (P/E pre vs post) and multiple quality
    - CFO positivity and cash flow conversion
    - High growth beat (Revenue >= 20% & PAT >= 25%)
    - Study Focus eligibility based on margin expansion + valuation + positive CFO + sales growth
    - Composite Study Score (0 to 100) and Star Rating (★★★, ★★, ★)
    - Badges array for direct rendering near company name
    - Dynamic 1-sentence analytical Study Thesis
    """
    h = widget.get("highlights") or {}
    val = widget.get("valuation") or {}

    rev = h.get("revenue") or {}
    ebitda = h.get("ebitda") or {}
    opm = h.get("opm") or {}
    pat = h.get("pat") or {}

    rev_curr = _clean_num(rev.get("raw_curr"))
    rev_prior = _clean_num(rev.get("raw_prior"))
    rev_yoy = _clean_num(rev.get("raw_yoy"))
    rev_yoy_pct = _clean_num(rev.get("yoy_pct"))
    rev_qoq_pct = _clean_num(rev.get("qoq_pct"))

    ebitda_curr = _clean_num(ebitda.get("raw_curr"))
    ebitda_prior = _clean_num(ebitda.get("raw_prior"))
    ebitda_yoy = _clean_num(ebitda.get("raw_yoy"))
    ebitda_yoy_pct = _clean_num(ebitda.get("yoy_pct"))
    ebitda_qoq_pct = _clean_num(ebitda.get("qoq_pct"))

    opm_curr = _clean_num(opm.get("curr"))
    opm_prior = _clean_num(opm.get("prior"))
    opm_yoy = _clean_num(opm.get("yoy"))

    pat_curr = _clean_num(pat.get("raw_curr"))
    pat_prior = _clean_num(pat.get("raw_prior"))
    pat_yoy = _clean_num(pat.get("raw_yoy"))
    pat_yoy_pct = _clean_num(pat.get("yoy_pct"))
    pat_qoq_pct = _clean_num(pat.get("qoq_pct"))

    post_pe = _clean_num(val.get("post_pe"))
    pre_pe = _clean_num(val.get("pre_pe"))
    pe_change = _clean_num(val.get("pe_change"))
    is_pe_contracted = bool(val.get("is_pe_contracted") or (pe_change is not None and pe_change < 0))
    cfo = _clean_num(val.get("cfo"))
    cfo_to_pat = _clean_num(val.get("cfo_to_pat"))

    # 1. Turnaround Detection (Loss to Profit)
    pat_turn_yoy = (pat_yoy is not None and pat_yoy < 0 and pat_curr is not None and pat_curr > 0)
    pat_turn_qoq = (pat_prior is not None and pat_prior < 0 and pat_curr is not None and pat_curr > 0)
    ebitda_turn_yoy = (ebitda_yoy is not None and ebitda_yoy < 0 and ebitda_curr is not None and ebitda_curr > 0)
    ebitda_turn_qoq = (ebitda_prior is not None and ebitda_prior < 0 and ebitda_curr is not None and ebitda_curr > 0)

    is_turnaround = pat_turn_yoy or pat_turn_qoq or ebitda_turn_yoy or ebitda_turn_qoq
    turnaround_type = ""
    turnaround_desc = ""
    if pat_turn_yoy:
        turnaround_type = "PAT YoY Turnaround"
        turnaround_desc = f"Net Loss ₹{abs(pat_yoy):,.0f} Cr → Net Profit ₹{pat_curr:,.0f} Cr YoY"
    elif pat_turn_qoq:
        turnaround_type = "PAT QoQ Turnaround"
        turnaround_desc = f"Net Loss ₹{abs(pat_prior):,.0f} Cr → Net Profit ₹{pat_curr:,.0f} Cr QoQ"
    elif ebitda_turn_yoy:
        turnaround_type = "EBITDA YoY Turnaround"
        turnaround_desc = f"Op Loss ₹{abs(ebitda_yoy):,.0f} Cr → Op Profit ₹{ebitda_curr:,.0f} Cr YoY"
    elif ebitda_turn_qoq:
        turnaround_type = "EBITDA QoQ Turnaround"
        turnaround_desc = f"Op Loss ₹{abs(ebitda_prior):,.0f} Cr → Op Profit ₹{ebitda_curr:,.0f} Cr QoQ"

    # 2. EBITDA Margin Expansion (in basis points)
    opm_bps_yoy = None
    if opm_curr is not None and opm_yoy is not None:
        opm_bps_yoy = round((opm_curr - opm_yoy) * 100)

    opm_bps_qoq = None
    if opm_curr is not None and opm_prior is not None:
        opm_bps_qoq = round((opm_curr - opm_prior) * 100)

    is_margin_exp = (opm_bps_yoy is not None and opm_bps_yoy >= 100) or (opm_bps_qoq is not None and opm_bps_qoq >= 100)

    # 3. Operating Leverage (PAT growth outstripping Revenue growth)
    leverage_ratio = None
    is_op_leverage = False
    pat_rev_spread = None
    if pat_yoy_pct is not None and rev_yoy_pct is not None:
        pat_rev_spread = round(pat_yoy_pct - rev_yoy_pct, 1)
    if rev_yoy_pct is not None and rev_yoy_pct > 0 and pat_yoy_pct is not None and pat_yoy_pct >= 15:
        leverage_ratio = round(pat_yoy_pct / rev_yoy_pct, 1)
        if leverage_ratio >= 1.8:
            is_op_leverage = True

    # 4. CFO Positivity and Quality
    is_cfo_positive = (cfo is not None and cfo > 0)

    # 5. High Growth Beat
    is_high_growth = (rev_yoy_pct is not None and rev_yoy_pct >= 20) and (pat_yoy_pct is not None and pat_yoy_pct >= 25)

    roce = _clean_num(val.get("roce"))
    debt_to_equity = _clean_num(val.get("debt_to_equity"))

    # Denominator effect protection helper: cap growth rates when prior year is near zero or negative (cap at 200%)
    def cap_growth(g: Optional[float]) -> Optional[float]:
        if g is None:
            return None
        return min(200.0, max(-100.0, g))

    sym = widget.get("symbol") or widget.get("raw_symbol") or ""
    sec = _SECTOR_MAP_CACHE.get(sym) or widget.get("sector") or widget.get("pead", {}).get("sector") or "Diversified"
    sec_median = _get_sector_revenue_median(sec)

    # Sequential acceleration determination (Current Quarter YoY vs Previous Quarter YoY)
    prior_rev_yoy, prior_ebit_yoy = _get_prior_quarter_yoy(sym)
    if prior_rev_yoy is not None and rev_yoy_pct is not None:
        rev_accel = rev_yoy_pct > prior_rev_yoy
    else:
        rev_accel = bool(rev_qoq_pct is not None and rev_qoq_pct > 0 and rev_yoy_pct is not None and rev_yoy_pct > 5.0)

    if prior_ebit_yoy is not None and ebitda_yoy_pct is not None:
        ebit_accel = ebitda_yoy_pct > prior_ebit_yoy
    else:
        ebit_accel = bool(ebitda_qoq_pct is not None and ebitda_qoq_pct > 0 and ebitda_yoy_pct is not None and ebitda_yoy_pct > 5.0)

    # 6. Institutional Scoring Algorithm (0 to 100 Points across 6 Pillars)
    # Pillar 1: Top-Line Momentum (Max 20 Pts)
    # 10 pts: TTM Revenue YoY Growth > Sector Median (Use sector percentiles, not fixed %).
    # 10 pts: YoY Acceleration: Current Quarter YoY Revenue Growth > Previous Quarter YoY Revenue Growth.
    pts_p1_median = 0
    capped_rev_yoy = cap_growth(rev_yoy_pct)
    if capped_rev_yoy is not None and capped_rev_yoy > sec_median:
        pts_p1_median = 10

    pts_p1_accel = 10 if rev_accel else 0
    pts_rev = pts_p1_median + pts_p1_accel

    # Pillar 2: Core Profitability Surge (Max 25 Pts)
    # 15 pts: TTM Operating Profit (EBIT) YoY Growth > TTM Revenue YoY Growth (Operating leverage).
    # 10 pts: Turnaround or High Growth: TTM EBIT margin is positive AND TTM EBIT YoY growth > 15% (or shifted from negative to positive).
    capped_ebit_yoy = cap_growth(ebitda_yoy_pct)
    pts_p2_lev = 0
    if is_turnaround or (capped_ebit_yoy is not None and capped_rev_yoy is not None and capped_ebit_yoy > capped_rev_yoy):
        pts_p2_lev = 15

    pts_p2_growth = 0
    if is_turnaround:
        pts_p2_growth = 10
    elif (opm_curr is not None and opm_curr > 0) and (capped_ebit_yoy is not None and capped_ebit_yoy > 15.0):
        pts_p2_growth = 10
    pts_pat = pts_p2_lev + pts_p2_growth

    # Pillar 3: Margin Trajectory (Max 15 Pts)
    # 15 pts: TTM EBITDA Margin expanded by ≥ 150 bps YoY.
    # 10 pts: TTM EBITDA Margin expanded by ≥ 50 bps YoY.
    # 5 pts: TTM EBITDA Margin is stable (± 25 bps) while Revenue grew > 10%.
    pts_opm = 0
    if opm_bps_yoy is not None:
        if opm_bps_yoy >= 150:
            pts_opm = 15
        elif opm_bps_yoy >= 50:
            pts_opm = 10
        elif -25 <= opm_bps_yoy <= 25 and (capped_rev_yoy is not None and capped_rev_yoy > 10.0):
            pts_opm = 5
    elif opm_bps_qoq is not None and opm_bps_qoq >= 50:
        pts_opm = 8

    # Pillar 4: True Sequential Momentum & QoQ Growth (Max 15 Pts)
    # Combines YoY acceleration (8 pts) + direct sequential QoQ Revenue/PAT/EBITDA growth (7 pts).
    qoq_rev_pos = bool(rev_qoq_pct is not None and rev_qoq_pct > 0)
    qoq_pat_pos = bool(pat_qoq_pct is not None and pat_qoq_pct > 0)
    qoq_ebit_pos = bool(ebitda_qoq_pct is not None and ebitda_qoq_pct > 0)
    is_qoq_growth = qoq_rev_pos and (qoq_pat_pos or qoq_ebit_pos)

    pts_seq = 0
    if rev_accel and ebit_accel:
        pts_seq += 8
    elif rev_accel or ebit_accel:
        pts_seq += 4

    if qoq_rev_pos:
        pts_seq += 3
    if qoq_pat_pos or qoq_ebit_pos:
        pts_seq += 4
    pts_seq = min(15, pts_seq)

    # Pillar 5: Institutional PEAD Alignment (Max 15 Pts)
    # 15 pts: SUE Score in Decile 9 or 10 AND 5-Day Post-Earnings CAR > +1.5%.
    # 10 pts: SUE Score in Decile 7 or 8 AND 5-Day Post-Earnings CAR > 0%.
    # 5 pts: SUE Score in Decile 5 or 6 AND CAR is non-negative (>= 0%).
    # 0 pts: Otherwise / SUE Deciles 1-4 or negative CAR.
    pead_data = widget.get("pead") or {}
    sue_dec = pead_data.get("sue_decile") if pead_data.get("sue_decile") is not None else widget.get("sue_decile")
    car_val = pead_data.get("car_pct") if pead_data.get("car_pct") is not None else widget.get("car_pct")

    pts_pead = 0
    pead_val_str = "-"
    if sue_dec is not None and car_val is not None:
        try:
            sue_d = int(sue_dec)
            car_f = float(car_val)
            pead_val_str = f"Decile {sue_d} · CAR {car_f:+.1f}%"
            if sue_d in (9, 10) and car_f > 1.5:
                pts_pead = 15
            elif sue_d in (7, 8) and car_f > 0.0:
                pts_pead = 10
            elif sue_d in (5, 6) and car_f >= 0.0:
                pts_pead = 5
            elif car_f > 0.0 and sue_d >= 4:
                pts_pead = 5
        except Exception:
            pass
    elif is_turnaround or (ebitda_yoy_pct is not None and ebitda_yoy_pct > 25.0):
        pts_pead = 8
        pead_val_str = "Turnaround Beat"

    # Pillar 6: Earnings Quality & Cash Conversion (Max 10 Pts)
    # 10 pts: TTM CFO / TTM Operating Profit (EBIT) ≥ 0.80 (Robust cash conversion).
    # 6 pts: TTM CFO / TTM Operating Profit (EBIT) ≥ 0.50.
    # 3 pts: TTM CFO is positive but < 0.50 of EBIT.
    # 0 pts: Negative TTM CFO (Operating profit is locked in working capital / uncollected receivables).
    pts_cfo = 0
    cfo_ratio = cfo_to_pat
    if ebitda_curr and ebitda_curr > 0 and cfo is not None:
        cfo_ratio = cfo / ebitda_curr

    cfo_val_str = "-"
    if cfo_ratio is not None:
        cfo_val_str = f"CFO/EBIT {cfo_ratio:.2f}x"
        if cfo_ratio >= 0.80:
            pts_cfo = 10
        elif cfo_ratio >= 0.50:
            pts_cfo = 6
        elif cfo_ratio > 0.0:
            pts_cfo = 3
        else:
            pts_cfo = 0
    elif is_cfo_positive or (cfo is not None and cfo > 0):
        pts_cfo = 6
        cfo_val_str = "CFO > 0"
    elif cfo is not None and cfo < 0:
        pts_cfo = 0
        cfo_val_str = "Negative CFO"
    else:
        pts_cfo = 3

    score = min(100, max(0, pts_rev + pts_pat + pts_opm + pts_seq + pts_pead + pts_cfo))

    score_breakdown = {
        "revenue_growth": {
            "points": pts_rev, "max": 20, "label": "Pillar 1: Top-Line Momentum",
            "val": f"{rev_yoy_pct:+.1f}% (Sector Med: {sec_median:.1f}%)" if rev_yoy_pct is not None else "-"
        },
        "pat_growth": {
            "points": pts_pat, "max": 25, "label": "Pillar 2: Core Profitability Surge",
            "val": "Turnaround" if is_turnaround else (f"EBIT {ebitda_yoy_pct:+.1f}% vs Rev {rev_yoy_pct:+.1f}%" if ebitda_yoy_pct is not None and rev_yoy_pct is not None else "-")
        },
        "operating_leverage": {
            "points": pts_p2_lev, "max": 15, "label": "Operating Leverage Spread",
            "val": "EBIT YoY > Rev YoY" if pts_p2_lev == 15 else "-"
        },
        "margin_expansion": {
            "points": pts_opm, "max": 15, "label": "Pillar 3: Margin Trajectory",
            "val": f"{opm_bps_yoy:+} bps" if opm_bps_yoy is not None else (f"{opm_bps_qoq:+} bps QoQ" if opm_bps_qoq is not None else "-")
        },
        "sequential_momentum": {
            "points": pts_seq, "max": 15, "label": "Pillar 4: True Sequential Momentum",
            "val": "Both Accelerating" if pts_seq == 15 else ("Rev or EBIT Accel" if pts_seq == 8 else "Decelerating")
        },
        "pead_alignment": {
            "points": pts_pead, "max": 15, "label": "Pillar 5: Institutional PEAD Alignment",
            "val": pead_val_str
        },
        "earnings_quality": {
            "points": pts_cfo, "max": 10, "label": "Pillar 6: Earnings Quality & Cash Conversion",
            "val": cfo_val_str
        }
    }

    # Star Rating Tier
    if score >= 85:
        stars = "★★★★★"
        tier = "Grade A+ (Institutional Breakout)"
        tier_color = "emerald"
    elif score >= 70:
        stars = "★★★★☆"
        tier = "Grade A (High Conviction Growth)"
        tier_color = "blue"
    elif score >= 55:
        stars = "★★★☆☆"
        tier = "Grade B (Solid Performance)"
        tier_color = "teal"
    elif score >= 40:
        stars = "★★☆☆☆"
        tier = "Grade C (Watchlist Candidate)"
        tier_color = "amber"
    else:
        stars = "★☆☆☆☆"
        tier = "Grade D (Subdued Performance)"
        tier_color = "slate"

    # Core user rule for "Study":
    # Revenue increase + improving EBITDA margins + positive CFO + PE contraction (or attractive valuation)
    # OR Turnaround with positive revenue
    rule_study = (
        (rev_yoy_pct is not None and rev_yoy_pct > 0) and
        ((opm_bps_yoy is not None and opm_bps_yoy > 0) or (opm_bps_qoq is not None and opm_bps_qoq > 0)) and
        (is_cfo_positive or cfo is None) and
        (is_pe_contracted or (post_pe is not None and post_pe <= 45))
    )
    is_study = bool(rule_study or (is_turnaround and (rev_yoy_pct is not None and rev_yoy_pct >= 5)) or score >= 65)

    # Maximum Filter Intersection: Simultaneously matches all defined positive study criteria
    is_max_intersection = bool(
        (is_study or is_turnaround or score >= 75) and
        is_margin_exp and
        is_op_leverage and
        is_high_growth and
        is_pe_contracted
    )

    # Generate badges for display near company name
    badges = []
    if is_max_intersection:
        badges.append({
            "code": "max_intersection",
            "label": "✦ MAX INTERSECTION",
            "color": "violet",
            "tooltip": "Maximum Filter Intersection: Satisfies Study Focus, Margin Expansion, Operating Leverage, High Growth, and P/E Contraction simultaneously"
        })
    if is_study:
        badges.append({
            "code": "study",
            "label": "★ STUDY",
            "color": "emerald",
            "tooltip": "Qualified by revenue growth, expanding EBITDA margin, cash flows and attractive valuation"
        })
    if is_turnaround:
        badges.append({
            "code": "turnaround",
            "label": f"⟳ {turnaround_type}",
            "color": "indigo",
            "tooltip": turnaround_desc
        })
    if opm_bps_yoy is not None and opm_bps_yoy >= 50:
        badges.append({
            "code": "margin_exp",
            "label": f"▲ +{opm_bps_yoy} bps OPM",
            "color": "emerald",
            "tooltip": f"EBITDA margin expanded by {opm_bps_yoy} bps YoY (from {opm_yoy:.1f}% to {opm_curr:.1f}%)"
        })
    elif opm_bps_qoq is not None and opm_bps_qoq >= 50:
        badges.append({
            "code": "margin_exp",
            "label": f"▲ +{opm_bps_qoq} bps QoQ",
            "color": "teal",
            "tooltip": f"EBITDA margin expanded by {opm_bps_qoq} bps QoQ (from {opm_prior:.1f}% to {opm_curr:.1f}%)"
        })
    if is_op_leverage or (pat_rev_spread is not None and pat_rev_spread >= 10):
        lev_label = f"⚡ {leverage_ratio}x LEVERAGE" if leverage_ratio else f"⚡ +{pat_rev_spread:.0f}% SPREAD"
        badges.append({
            "code": "leverage",
            "label": lev_label,
            "color": "amber",
            "tooltip": f"Operating leverage: PAT growth ({pat_yoy_pct:.0f}%) outpaced Sales growth ({rev_yoy_pct:.0f}%)"
        })
    if is_high_growth:
        badges.append({
            "code": "growth",
            "label": "🔥 HIGH GROWTH",
            "color": "purple",
            "tooltip": f"High Growth: Revenue +{rev_yoy_pct:.0f}% YoY and PAT +{pat_yoy_pct:.0f}% YoY"
        })
    if cfo_to_pat is not None and cfo_to_pat >= 0.8:
        badges.append({
            "code": "cfo_quality",
            "label": f"💎 {cfo_to_pat:.1f}x CASH FLOW",
            "color": "teal",
            "tooltip": f"High earnings cash conversion: Operating Cash Flow is {cfo_to_pat:.1f}x of reported Net Profit"
        })
    if is_pe_contracted and pe_change is not None:
        badges.append({
            "code": "pe_contract",
            "label": f"📉 P/E {pe_change:+.1f}x",
            "color": "blue",
            "tooltip": f"P/E contracted from {pre_pe:.1f}x to {post_pe:.1f}x on strong earnings delivery"
        })
    elif post_pe is not None and 0 < post_pe <= 30 and (pat_yoy_pct is not None and pat_yoy_pct >= 15):
        badges.append({
            "code": "value",
            "label": f"🏷️ {post_pe:.0f}x P/E",
            "color": "slate",
            "tooltip": f"Attractive valuation multiple of {post_pe:.1f}x P/E with strong earnings growth"
        })

    # Generate one-line study thesis
    thesis_parts = []
    if is_turnaround:
        thesis_parts.append(f"Turnaround to profitability ({turnaround_desc})")
    elif pat_yoy_pct is not None and pat_yoy_pct >= 15:
        thesis_parts.append(f"Net profit grew +{pat_yoy_pct:.0f}% YoY")
    
    if rev_yoy_pct is not None and rev_yoy_pct > 0:
        thesis_parts.append(f"+{rev_yoy_pct:.0f}% revenue growth")
    
    if opm_bps_yoy is not None and opm_bps_yoy > 0:
        thesis_parts.append(f"+{opm_bps_yoy} bps EBITDA margin expansion")
    
    if is_op_leverage and leverage_ratio:
        thesis_parts.append(f"{leverage_ratio}x operating leverage")
    
    if is_pe_contracted and pe_change is not None:
        thesis_parts.append(f"P/E contracted by {pe_change:.1f}x")
    elif post_pe is not None and post_pe > 0:
        thesis_parts.append(f"trading at {post_pe:.1f}x P/E")
        
    if is_cfo_positive and cfo:
        thesis_parts.append(f"supported by ₹{cfo:,.0f} Cr operating cash flow")

    thesis = " | ".join(thesis_parts) if thesis_parts else "Quarterly results reported."

    return {
        "score": score,
        "score_breakdown": score_breakdown,
        "stars": stars,
        "tier": tier,
        "tier_color": tier_color,
        "is_study": is_study,
        "is_turnaround": is_turnaround,
        "turnaround_type": turnaround_type,
        "turnaround_desc": turnaround_desc,
        "is_margin_exp": is_margin_exp,
        "opm_bps_yoy": opm_bps_yoy,
        "opm_bps_qoq": opm_bps_qoq,
        "is_op_leverage": is_op_leverage,
        "leverage_ratio": leverage_ratio,
        "pat_rev_spread": pat_rev_spread,
        "is_high_growth": is_high_growth,
        "is_qoq_growth": is_qoq_growth,
        "is_pe_contracted": is_pe_contracted,
        "is_max_intersection": is_max_intersection,
        "is_cfo_positive": is_cfo_positive,
        "cfo_to_pat": cfo_to_pat,
        "badges": badges,
        "thesis": thesis
    }


def parse_to_iso(d_str: Any, t_str: Any = "") -> str:
    """Parses arbitrary date and time strings into canonical ISO format 'YYYY-MM-DD HH:MM:SS'."""
    if not d_str:
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    d_clean = str(d_str).strip()
    if len(d_clean) >= 19 and d_clean[4] == "-" and d_clean[7] == "-":
        return d_clean[:19].replace("T", " ")

    # Try full datetime formats first (e.g., NSE '28-Nov-2026 18:35:17')
    for dt_fmt in [
        "%d-%b-%Y %H:%M:%S", "%d %b %Y %H:%M:%S", "%d-%m-%Y %H:%M:%S",
        "%d/%m/%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S",
        "%d-%b-%Y %H:%M", "%d %b %Y %H:%M",
    ]:
        try:
            dt = datetime.strptime(d_clean[:20].strip(), dt_fmt)
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            pass

    t_clean = re.sub(r"[^\d:]", "", str(t_str or "12:00:00")).strip() or "12:00:00"
    parts = t_clean.split(":")
    while len(parts) < 3:
        parts.append("00")
    try:
        th, tm, ts = int(parts[0]), int(parts[1]), int(parts[2])
    except Exception:
        th, tm, ts = 12, 0, 0

    for fmt in ["%d %b %Y", "%d-%b-%Y", "%d %B %Y", "%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y"]:
        try:
            dt = datetime.strptime(d_clean, fmt)
            dt = dt.replace(hour=th, minute=tm, second=ts)
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            pass

    try:
        import pandas as pd
        parsed = pd.to_datetime(d_clean, dayfirst=True, errors="coerce")
        if pd.notna(parsed):
            return parsed.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        pass
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def normalize_result_dates(item: Dict[str, Any]) -> Dict[str, Any]:
    """Ensures filing_date_iso, date, filing_date, and filing_time are valid, sortable, and consistent."""
    if not isinstance(item, dict):
        return item
    iso = item.get("filing_date_iso")
    d_str = item.get("filing_date") or item.get("date") or ""
    t_str = item.get("filing_time") or ""

    if not iso or len(str(iso).strip()) < 10:
        iso = parse_to_iso(d_str, t_str)
        item["filing_date_iso"] = iso

    if not item.get("date"):
        try:
            dt = datetime.strptime(iso[:10], "%Y-%m-%d")
            item["date"] = dt.strftime("%d %b %Y")
        except Exception:
            item["date"] = d_str or "06 Nov 2026"
    if not item.get("filing_date"):
        item["filing_date"] = item["date"]
    if not item.get("filing_time"):
        if iso and len(iso) >= 19:
            item["filing_time"] = iso[11:19] + " IST"
        else:
            item["filing_time"] = "12:00:00 IST"
    return item


_CORE_VALUATION_FIELDS = (
    "cmp", "market_cap_cr", "post_pe", "pre_pe",
    "roe", "roce", "cfo", "cfo_to_pat", "debt_to_equity", "price_to_book",
)


def _is_missing_valuation_field(val: Any) -> bool:
    return val is None or val == "" or val == "-"


def _format_valuation_fields(val: Dict[str, Any]) -> Dict[str, Any]:
    """Populates missing formatted display strings from numeric valuation metrics."""
    mcap_cr = val.get("market_cap_cr") if val.get("market_cap_cr") is not None else val.get("mcap_cr")
    if mcap_cr is None and val.get("market_cap"):
        try:
            raw_mcap = float(val["market_cap"])
            mcap_cr = round(raw_mcap / 1e7, 1) if raw_mcap > 1e9 else round(raw_mcap, 1)
        except Exception:
            mcap_cr = None
    if mcap_cr and _is_missing_valuation_field(val.get("market_cap_formatted")):
        val["market_cap_formatted"] = f"₹ {int(round(float(mcap_cr))):,} Cr"
    if mcap_cr and _is_missing_valuation_field(val.get("mcap_formatted")):
        val["mcap_formatted"] = val.get("market_cap_formatted")

    cmp_val = val.get("cmp")
    if cmp_val is not None and _is_missing_valuation_field(val.get("cmp_formatted")):
        val["cmp_formatted"] = f"₹{float(cmp_val):,.2f}"
    day_pct = val.get("day_pct")
    if day_pct is not None and _is_missing_valuation_field(val.get("day_pct_formatted")):
        val["day_pct_formatted"] = f"{float(day_pct):+.2f}%"

    pre_pe = val.get("pre_pe")
    if pre_pe is not None and _is_missing_valuation_field(val.get("pre_pe_formatted")):
        val["pre_pe_formatted"] = f"{float(pre_pe):.1f}x"
    pe = val.get("post_pe") if val.get("post_pe") is not None else val.get("pe")
    if pe is not None and _is_missing_valuation_field(val.get("post_pe_formatted")):
        val["post_pe_formatted"] = f"{float(pe):.1f}x"
    pe_chg = val.get("pe_change")
    if pe_chg is not None:
        if _is_missing_valuation_field(val.get("pe_change_formatted")):
            val["pe_change_formatted"] = f"{float(pe_chg):+.1f}x"
        if _is_missing_valuation_field(val.get("pe_badge")):
            val["pe_badge"] = "Contraction" if float(pe_chg) < 0 else ("Expansion" if float(pe_chg) > 0 else "Neutral")
        if val.get("is_pe_contracted") is None:
            val["is_pe_contracted"] = float(pe_chg) < 0

    pb = val.get("price_to_book") if val.get("price_to_book") is not None else val.get("pb")
    if pb is not None and _is_missing_valuation_field(val.get("price_to_book_formatted")):
        val["price_to_book_formatted"] = f"{float(pb):.1f}x"
    roe = val.get("roe")
    if roe is not None and _is_missing_valuation_field(val.get("roe_formatted")):
        val["roe_formatted"] = f"{float(roe):.1f}%"
    roce = val.get("roce")
    if roce is not None and _is_missing_valuation_field(val.get("roce_formatted")):
        val["roce_formatted"] = f"{float(roce):.1f}%"
    de = val.get("debt_to_equity")
    if de is not None and _is_missing_valuation_field(val.get("debt_to_equity_formatted")):
        val["debt_to_equity_formatted"] = f"{float(de):.2f}"
    cfo = val.get("cfo")
    if cfo is not None and _is_missing_valuation_field(val.get("cfo_formatted")):
        val["cfo_formatted"] = f"₹ {float(cfo):,.0f} Cr"
    cfo_to_pat = val.get("cfo_to_pat")
    if cfo_to_pat is not None and _is_missing_valuation_field(val.get("cfo_to_pat_formatted")):
        val["cfo_to_pat_formatted"] = f"{float(cfo_to_pat):.1f}x"
    return val


def _ensure_widget_valuation(it: Dict[str, Any], is_half_yearly: bool = False) -> Dict[str, Any]:
    """Populates valuation when absent or fills only missing fields without overwriting existing ratios."""
    existing = it.get("valuation")
    if not isinstance(existing, dict) or not existing:
        val = get_stock_valuation_summary(
            it.get("symbol", ""),
            widget_highlights=it.get("highlights"),
            is_half_yearly=is_half_yearly,
        )
        it["valuation"] = _format_valuation_fields(val) if isinstance(val, dict) else val
        return it["valuation"]

    has_missing = any(_is_missing_valuation_field(existing.get(k)) for k in _CORE_VALUATION_FIELDS)
    if has_missing:
        fallback = get_stock_valuation_summary(
            it.get("symbol", ""),
            widget_highlights=it.get("highlights"),
            is_half_yearly=is_half_yearly,
        )
        if isinstance(fallback, dict):
            for k, v in fallback.items():
                if k == "pe_badge":
                    if (
                        existing.get("pe_change") is None
                        and existing.get("pe_badge") in (None, "", "-", "Neutral")
                        and not _is_missing_valuation_field(v)
                    ):
                        existing[k] = v
                elif _is_missing_valuation_field(existing.get(k)) and not _is_missing_valuation_field(v):
                    existing[k] = v
            _format_valuation_fields(existing)
            for k, v in fallback.items():
                existing.setdefault(k, v)
            return existing

    return _format_valuation_fields(existing)


def normalize_result_widget(it: Dict[str, Any]) -> Dict[str, Any]:
    """
    Guarantees strict schema compliance for all quarterly results widgets:
    - Normalizes periods from list or dict into standard {curr, prior, yoy} object
    - Harmonizes metric highlights {curr, prior, yoy, yoy_pct, qoq_pct}
    - Ensures formatted valuation string keys exist
    - Recomputes study ratings and thesis ribbons
    """
    if not isinstance(it, dict):
        return it

    normalize_result_dates(it)

    # 1. Periods Normalization
    p = it.get("periods")
    if isinstance(p, list):
        curr = p[-1] if len(p) > 0 else (it.get("quarter") or "Latest")
        prior = p[-2] if len(p) >= 2 else "Prior Qtr"
        yoy = p[0] if len(p) >= 3 else (p[-2] if len(p) >= 2 else "YoY Qtr")
        it["periods"] = {
            "curr": to_fy_quarter(curr),
            "prior": to_fy_quarter(prior),
            "yoy": to_fy_quarter(yoy),
            "curr_sub": curr,
            "prior_sub": prior,
            "yoy_sub": yoy
        }
    elif isinstance(p, dict):
        if not p.get("curr"):
            p["curr"] = it.get("quarter") or "Latest"
        if not p.get("prior"):
            p["prior"] = "Prior Qtr"
        if not p.get("yoy"):
            p["yoy"] = "YoY Qtr"
    else:
        q = it.get("quarter") or "Latest"
        it["periods"] = {"curr": q, "prior": "Prior Qtr", "yoy": "YoY Qtr"}

    if not it.get("quarter"):
        it["quarter"] = it["periods"]["curr"]

    comp = it.get("company") or it.get("symbol") or "Company"
    sym_str = str(it.get("symbol") or "").upper()
    hl_str = str(it.get("headline") or "").lower()
    q_str = str(it.get("quarter") or "").lower()
    q_raw = str(it.get("quarter_raw") or "").lower()
    desc_str = str(it.get("details") or "").lower()
    combined_meta = f"{hl_str} {q_str} {q_raw} {desc_str}"

    is_half_yearly = bool(
        it.get("is_half_yearly")
        or "half" in combined_meta
        or "h1" in combined_meta
        or "6 month" in combined_meta
        or "six month" in combined_meta
        or sym_str.endswith("-SM")
        or it.get("segment") == "SME"
    )

    it["is_half_yearly"] = is_half_yearly
    it["period_type"] = "half_yearly" if is_half_yearly else "quarterly"

    # Reclassify Oct/Nov/Dec 2026 filings to Q2 FY27 if improperly classified
    fdate_str = str(it.get("filing_date") or it.get("date") or "")
    fdate_iso = str(it.get("filing_date_iso") or "")
    is_q2 = any(m in fdate_str for m in ["Oct 2026", "Nov 2026", "Dec 2026"]) or any(m in fdate_iso for m in ["2026-10", "2026-11", "2026-12"]) or it.get("quarter") in ["Q2 FY27", "H1 FY27"]

    if is_half_yearly:
        it["quarter"] = "H1 FY27"
        it["quarter_label"] = "H1 FY27"
        it["quarter_raw"] = "Sep 2026"
        it["period_badge"] = "Half-Yearly (H1)"
        it["duration_label"] = "6M Ended Sep 2026"
        if isinstance(it.get("periods"), dict):
            it["periods"]["curr"] = "H1 FY27"
            it["periods"]["prior"] = "H2 FY26"
            it["periods"]["yoy"] = "H1 FY26"
            it["periods"]["curr_sub"] = "6M Sep 2026"
            it["periods"]["prior_sub"] = "6M Mar 2026"
            it["periods"]["yoy_sub"] = "6M Sep 2025"
        if not it.get("headline") or "Financial Results for Q2" in it.get("headline", "") or "Outcome of Board" in it.get("headline", ""):
            it["headline"] = f"{comp} announces Half-Yearly Financial Results for H1 FY27 (6M Ended Sep 2026)"
    elif is_q2:
        it["quarter"] = "Q2 FY27"
        it["quarter_label"] = "Q2 FY27"
        it["quarter_raw"] = "Sep 2026"
        it["period_badge"] = "Quarterly (Q2)"
        it["duration_label"] = "3M Ended Sep 2026"
        if isinstance(it.get("periods"), dict):
            it["periods"]["curr"] = "Q2 FY27"
            it["periods"]["prior"] = "Q1 FY27"
            it["periods"]["yoy"] = "Q2 FY26"
            it["periods"]["curr_sub"] = "Sep 2026"
            it["periods"]["prior_sub"] = "Jun 2026"
            it["periods"]["yoy_sub"] = "Sep 2025"
        hl = it.get("headline") or ""
        if "Q1 FY27" in hl or "Jun 2026" in hl or not hl or "Outcome of Board" in hl:
            it["headline"] = f"{comp} announces Financial Results for Q2 FY27 (Sep 2026)"
    else:
        it["quarter_label"] = it.get("quarter", "Latest")
        it["period_badge"] = f"Quarterly ({it['quarter_label'][:2]})"
        it["duration_label"] = f"3M Ended {it.get('quarter_raw') or 'Latest'}"

    # 2. Highlights Normalization
    hl = it.get("highlights")
    if not isinstance(hl, dict):
        hl = {}
        it["highlights"] = hl

    for m_key in ["revenue", "ebitda", "opm", "pat", "npm", "eps"]:
        m = hl.get(m_key)
        if not isinstance(m, dict):
            hl[m_key] = {"curr": "-", "prior": "-", "yoy": "-", "yoy_pct": "-", "qoq_pct": "-", "is_yoy_pos": True, "is_qoq_pos": True}
        else:
            if "curr" not in m or m["curr"] is None:
                m["curr"] = m.get("latest", "-")
            if "prior" not in m or m["prior"] is None:
                m["prior"] = m.get("prior_qoq", "-")
            if "yoy" not in m or m["yoy"] is None:
                m["yoy"] = m.get("prior_yoy", "-")
            if "yoy_pct" not in m or m["yoy_pct"] is None:
                m["yoy_pct"] = m.get("yoy_change", "-")
            if "qoq_pct" not in m or m["qoq_pct"] is None:
                m["qoq_pct"] = m.get("qoq_change", "-")
            m.setdefault("is_yoy_pos", True)
            m.setdefault("is_qoq_pos", True)

    # Calculate margin bps for OPM and NPM if raw percentages are '-'
    for m_key in ["opm", "npm"]:
        m = hl.get(m_key)
        if isinstance(m, dict):
            c_val = _clean_num(m.get("curr"))
            y_val = _clean_num(m.get("yoy"))
            p_val = _clean_num(m.get("prior"))
            if c_val is not None and y_val is not None and m.get("yoy_pct") in ["-", None, ""]:
                diff = c_val - y_val
                bps = round(diff * 100)
                m["yoy_pct"] = f"{bps:+} bps"
                m["is_yoy_pos"] = (diff >= 0)
            if c_val is not None and p_val is not None and m.get("qoq_pct") in ["-", None, ""]:
                diff_q = c_val - p_val
                bps_q = round(diff_q * 100)
                m["qoq_pct"] = f"{bps_q:+} bps"
                m["is_qoq_pos"] = (diff_q >= 0)

    # 2b. Ensure QoQ growth flag & score relevance are populated on persisted study objects
    study_obj = it.get("study")
    if isinstance(study_obj, dict):
        def _parse_pct(v):
            if v is None or v == "-":
                return None
            return _clean_num(str(v).replace("%", "").replace("+", "").replace(",", "").strip())

        rq = _parse_pct((hl.get("revenue") or {}).get("qoq_pct"))
        pq = _parse_pct((hl.get("pat") or {}).get("qoq_pct"))
        eq = _parse_pct((hl.get("ebitda") or {}).get("qoq_pct"))
        is_qoq = bool(rq is not None and rq > 0 and ((pq is not None and pq > 0) or (eq is not None and eq > 0)))
        if "is_qoq_growth" not in study_obj:
            study_obj["is_qoq_growth"] = is_qoq
            if is_qoq and isinstance(study_obj.get("score"), (int, float)):
                study_obj["score"] = min(100, int(study_obj["score"]) + 5)

    # 3. Valuation Normalization - fill missing valuation fields without overwriting populated ratios
    _ensure_widget_valuation(it, is_half_yearly=is_half_yearly)

    # 4. Study Metrics
    if not it.get("study") or not isinstance(it.get("study"), dict) or not it["study"].get("score_breakdown"):
        it["study"] = compute_result_study_metrics(it)
    it["score"] = it["study"].get("score", 0)

    # 5. PEAD (Post-Earnings Announcement Drift) Calculation - dynamically wired to live valuation
    it["pead"] = compute_result_pead(it)

    # 6. Sector Harmonization
    clean_sym = (it.get("symbol") or "").replace(".NS", "").replace(".BO", "").strip().upper()
    sec_map = _get_canonical_sector_map()
    sec = sec_map.get(clean_sym)
    if not sec or sec in ("General", "Equities", "Diversified"):
        sec = map_to_canonical_sector(it.get("sector") or it.get("industry"), it.get("company", ""), clean_sym)
    it["sector"] = sec
    if it.get("pead") and isinstance(it["pead"], dict):
        it["pead"]["sector"] = sec

    return it


_NIFTY_BARS_CACHE = {"bars": None, "ts": 0.0}

def _get_cached_nifty_bars():
    now = time.time()
    if _NIFTY_BARS_CACHE["bars"] and (now - _NIFTY_BARS_CACHE["ts"] < 300.0):
        return _NIFTY_BARS_CACHE["bars"]
    try:
        import market_data_engine
        nb = market_data_engine.get_daily_bars("^NSEI", limit=120) or market_data_engine.get_daily_bars("NIFTY 50", limit=120)
        _NIFTY_BARS_CACHE["bars"] = nb
        _NIFTY_BARS_CACHE["ts"] = now
        return nb
    except Exception:
        return []

def compute_result_pead(item: Dict[str, Any]) -> Dict[str, Any]:
    """
    Computes institutional Post-Earnings Announcement Drift (PEAD) metrics
    based on 'Enhanced PEAD Capture Strategies & Quantitative Implementation':
    - SUE Score (Standardized Unexpected Earnings percentile & Z-score)
    - SUE Decile (1-10 quantitative sorting)
    - Sales Surprise (Top-Line SUE from revenue growth)
    - Cumulative Abnormal Return (CAR) relative to NIFTY 50 benchmark
    - Post-Earnings Announcement Volume Ratio (PEAV = Volume / MA20)
    - Institutional Sponsorship Confirmation (PEAV >= 1.5x)
    - Holding Window (Days elapsed since earnings disclosure)
    - 4 Quantitative Reaction Archetypes:
      * leader: 🚀 Post-Earnings Momentum Leader (Decile 8-10 SUE + CAR > 0.5% + PEAV sponsorship)
      * contrarian: ⚡ Contrarian Turnaround (Decile 1-5 SUE + CAR > 0.5%)
      * distribution: ⚠️ Distribution Trap (Decile 7-10 SUE + CAR < -0.5% / Sell on News)
      * breakdown: 📉 Post-Earnings Breakdown (Decile 1-4 SUE + CAR < -0.5%)
      * neutral: ⚖️ Range Consolidation
    """
    clean_sym = item.get("symbol", "").replace(".NS", "").replace(".BO", "").strip().upper()
    val = item.get("valuation") or {}
    hl = item.get("highlights") or {}
    study = item.get("study") or {}

    pead_map = _get_pead_history_map()
    cached = pead_map.get(clean_sym) or {}

    # Extract foundational numbers
    pat_info = hl.get("pat") or {}
    pat_yoy_pct = _clean_num(pat_info.get("yoy_pct"))
    if pat_yoy_pct is None:
        pat_yoy_pct = _clean_num(item.get("pat_yoy")) if item.get("pat_yoy") is not None else _clean_num(item.get("pat_yoy_pct"))
    if pat_yoy_pct is None and cached.get("pat_yoy_pct") is not None:
        pat_yoy_pct = _clean_num(cached.get("pat_yoy_pct"))

    rev_info = hl.get("revenue") or {}
    rev_yoy_pct = _clean_num(rev_info.get("yoy_pct"))
    if rev_yoy_pct is None:
        rev_yoy_pct = _clean_num(item.get("rev_yoy")) if item.get("rev_yoy") is not None else _clean_num(item.get("rev_yoy_pct"))
    if rev_yoy_pct is None and cached.get("rev_yoy_pct") is not None:
        rev_yoy_pct = _clean_num(cached.get("rev_yoy_pct"))

    eps_yoy_pct = _clean_num(hl.get("eps", {}).get("yoy_pct"))
    if eps_yoy_pct is None:
        eps_yoy_pct = _clean_num(item.get("eps_yoy")) if item.get("eps_yoy") is not None else _clean_num(item.get("eps_yoy_pct"))
    if eps_yoy_pct is None and cached.get("eps_yoy_pct") is not None:
        eps_yoy_pct = _clean_num(cached.get("eps_yoy_pct"))

    score = study.get("score") if study.get("score") is not None else item.get("score", 50)
    if item.get("beat_miss") == "beat":
        score = max(score, 70)
    elif item.get("beat_miss") == "miss":
        score = min(score, 40)

    # Days since result
    days_since = cached.get("days_since_result")
    if days_since is None:
        iso_date = item.get("date_iso") or item.get("filing_date_iso")
        if iso_date:
            try:
                res_d = datetime.strptime(str(iso_date)[:10], "%Y-%m-%d").date()
                now_d = datetime.now(IST).date()
                days_since = max(0, (now_d - res_d).days)
            except Exception:
                days_since = 0
        else:
            days_since = 0

    # Valuation & Pricing - prioritize live valuation & market data engine
    raw_cmp = val.get("cmp") or item.get("cmp") or cached.get("cmp")
    price_announce = cached.get("price_announce")
    nifty_drift = cached.get("nifty_drift_pct", 0.0)
    peav = cached.get("peav", 1.0)
    is_vol_sponsored = cached.get("is_volume_sponsored", False)
    vol_announce = cached.get("volume_announce", 0)
    vol_ma20 = cached.get("volume_ma20", 0)

    # Dynamic lookup from authentic live quote engine and market_data_engine SSOT
    cmp = None
    if clean_sym:
        try:
            import quote_service
            all_q = quote_service.get_all_cached_quotes_dict()
            q_match = all_q.get(clean_sym) or all_q.get(f"{clean_sym}.NS") or all_q.get(f"{clean_sym}.BO")
            if q_match and q_match.get("cmp") and float(q_match["cmp"]) > 0:
                cmp = float(q_match["cmp"])
        except Exception:
            pass

        if not cmp:
            try:
                import market_data_engine
                t_rec = market_data_engine.get_symbol_technicals(clean_sym)
                if t_rec and t_rec.get("cmp") and float(t_rec["cmp"]) > 0:
                    cmp = float(t_rec["cmp"])
                if t_rec and t_rec.get("vol_multiplier"):
                    peav = float(t_rec["vol_multiplier"])
                    is_vol_sponsored = peav >= 1.5
            except Exception:
                pass

        announce_bar_date = None
        iso_date = item.get("date_iso") or item.get("filing_date_iso") or item.get("date") or item.get("filing_date")
        if iso_date and clean_sym:
            try:
                import market_data_engine, pandas as pd
                parsed_dt = pd.to_datetime(str(iso_date), errors="coerce")
                f_date_str = parsed_dt.strftime("%Y-%m-%d") if pd.notna(parsed_dt) else str(iso_date)[:10]
                if not price_announce:
                    bars = market_data_engine.get_daily_bars(clean_sym, limit=180)
                    if bars:
                        ann_bar = None
                        for b in bars:
                            if b.get("bar_date") and b["bar_date"] >= f_date_str:
                                ann_bar = b
                                break
                        if ann_bar and ann_bar.get("close"):
                            price_announce = float(ann_bar["close"])
                            announce_bar_date = ann_bar.get("bar_date")
                            vol_announce = int(ann_bar.get("volume") or 0)

                # NIFTY 50 benchmark drift since announcement
                nifty_bars = _get_cached_nifty_bars()
                if nifty_bars:
                    n_ann = None
                    for nb in nifty_bars:
                        if nb.get("bar_date") and nb["bar_date"] >= f_date_str:
                            n_ann = nb
                            break
                    if n_ann and n_ann.get("close") and nifty_bars[-1].get("close"):
                        p_n_ann = float(n_ann["close"])
                        p_n_now = float(nifty_bars[-1]["close"])
                        if p_n_ann > 0:
                            nifty_drift = round(((p_n_now - p_n_ann) / p_n_ann) * 100.0, 2)
            except Exception:
                pass

    if not price_announce:
        pead_prev = item.get("pead") or {}
        if pead_prev.get("price_announce") and float(pead_prev["price_announce"]) > 0:
            price_announce = float(pead_prev["price_announce"])

    # If cmp still not resolved from live feeds, query canonical price info without blocking network dispatch
    if not cmp and clean_sym:
        try:
            import quote_service
            cq = quote_service.get_canonical_price_info(clean_sym, fetch_network=False)
            if cq.get("cmp") and float(cq["cmp"]) > 0:
                cmp = float(cq["cmp"])
        except Exception:
            pass

    if not cmp and raw_cmp:
        try:
            cmp = float(raw_cmp)
        except Exception:
            cmp = price_announce

    # Dynamic live drift and CAR calculation from actual market price vs announcement price
    if price_announce and float(price_announce) > 0 and cmp and float(cmp) > 0 and abs(float(cmp) - float(price_announce)) > 1e-4:
        drift_pct = round(((float(cmp) - float(price_announce)) / float(price_announce)) * 100.0, 2)
        car_pct = round(drift_pct - nifty_drift, 2)
    elif item.get("drift_pct") is not None or item.get("day_pct") is not None:
        drift_pct = _clean_num(item.get("drift_pct")) if item.get("drift_pct") is not None else _clean_num(item.get("day_pct"))
        car_pct = round((drift_pct or 0.0) - nifty_drift, 2)
    else:
        drift_pct = cached.get("drift_pct")
        car_pct = cached.get("car_pct")

    # Dynamic fallback calculation if symbol not in precomputed cache
    if drift_pct is None:
        drift_pct = _clean_num(val.get("day_pct"))
        if drift_pct is None:
            drift_pct = _clean_num(item.get("day_pct")) if item.get("day_pct") is not None else _clean_num(item.get("drift_pct"))
        if drift_pct is None:
            drift_pct = 0.0

        if clean_sym:
            try:
                import quote_service
                q_clean, q_ticker = quote_service.normalize_quote_symbol(clean_sym)
                if q_ticker in quote_service._QUOTE_CACHE:
                    cached_q = quote_service._QUOTE_CACHE[q_ticker][1]
                    if cmp is None and cached_q.get("cmp"):
                        cmp = cached_q["cmp"]
                    if cached_q.get("change_pct") is not None:
                        drift_pct = float(cached_q["change_pct"])
            except Exception:
                pass

        car_pct = round(drift_pct - nifty_drift, 2)
        peav = 1.0
        is_vol_sponsored = False

    # SUE and Deciles
    sue_score = cached.get("sue_score")
    sue_decile = cached.get("sue_decile")
    sue_z_score = cached.get("sue_z_score", 0.0)
    sales_surprise_pct = cached.get("sales_surprise_pct")

    if sue_score is None or sue_decile is None:
        # Dynamic SUE estimation
        growth_metric = 0.0
        if eps_yoy_pct is not None:
            growth_metric = float(eps_yoy_pct)
        elif pat_yoy_pct is not None:
            growth_metric = float(pat_yoy_pct)
        else:
            growth_metric = (score - 50.0) * 1.5

        if growth_metric >= 40.0 or score >= 75:
            sue_decile = 10
            sue_score = 92.5
        elif growth_metric >= 25.0 or score >= 65:
            sue_decile = 8
            sue_score = 78.0
        elif growth_metric >= 10.0:
            sue_decile = 6
            sue_score = 58.0
        elif growth_metric >= 0.0:
            sue_decile = 4
            sue_score = 38.0
        elif growth_metric >= -20.0:
            sue_decile = 2
            sue_score = 18.0
        else:
            sue_decile = 1
            sue_score = 7.5

    if sales_surprise_pct is None:
        sales_surprise_pct = round(float(rev_yoy_pct), 1) if rev_yoy_pct is not None else 0.0

    # Archetype Classification
    archetype = cached.get("archetype")
    archetype_label = cached.get("archetype_label")
    badge_icon = cached.get("badge_icon")
    badge_color = cached.get("badge_color")
    thesis = cached.get("thesis")

    if not archetype:
        if sue_decile >= 8 and car_pct >= 0.5:
            archetype = "leader"
            archetype_label = "Post-Earnings Leader"
            badge_icon = "🚀"
            badge_color = "emerald"
            thesis = f"Top decile {sue_decile} earnings beat backed by +{car_pct:.1f}% CAR abnormal drift and {peav:.1f}x volume sponsorship."
        elif sue_decile <= 5 and car_pct >= 0.5:
            archetype = "contrarian"
            archetype_label = "Contrarian Turnaround"
            badge_icon = "⚡"
            badge_color = "amber"
            thesis = f"Absorbing muted or loss numbers (Decile {sue_decile}) with resilient +{car_pct:.1f}% CAR price expansion."
        elif sue_decile >= 7 and car_pct <= -0.5:
            archetype = "distribution"
            archetype_label = "Distribution on Strength"
            badge_icon = "⚠️"
            badge_color = "rose"
            thesis = f"High headline surprise (Decile {sue_decile}) sold into by institutions ({car_pct:.1f}% CAR sell-on-news)."
        elif sue_decile <= 4 and car_pct <= -0.5:
            archetype = "breakdown"
            archetype_label = "Post-Earnings Breakdown"
            badge_icon = "📉"
            badge_color = "red"
            thesis = f"Disappointing earnings miss (Decile {sue_decile}) reinforced by persistent {car_pct:.1f}% CAR institutional selling."
        else:
            archetype = "neutral"
            archetype_label = "Range Consolidation"
            badge_icon = "⚖️"
            badge_color = "slate"
            thesis = f"Moderate reaction ({car_pct:+.1f}% CAR) within structural benchmark spread."

    # Market Cap Category - prioritize live valuation
    mcap_cr = val.get("market_cap_cr") or val.get("mcap_cr") or (round(float(val["market_cap"]) / 1e7, 1) if val.get("market_cap") else None) or cached.get("mcap_cr")
    if mcap_cr is None and val.get("market_cap"):
        try:
            mcap_val = float(val["market_cap"])
            mcap_cr = round(mcap_val / 1e7, 1) if mcap_val > 1e9 else round(mcap_val, 1)
        except Exception:
            mcap_cr = None

    mcap_category = "Small Cap"
    if mcap_cr and mcap_cr >= 25000:
        mcap_category = "Large Cap"
    elif mcap_cr and mcap_cr >= 5000:
        mcap_category = "Mid Cap"

    post_pe = val.get("post_pe") or val.get("pe") or val.get("stockPE") or cached.get("pe")
    post_pe_fmt = f"{float(post_pe):.1f}x" if post_pe is not None else (val.get("post_pe_formatted") or "-")

    return {
        "archetype": archetype,
        "archetype_label": archetype_label,
        "badge_icon": badge_icon,
        "badge_color": badge_color,
        "drift_pct": round(float(drift_pct), 2),
        "drift_formatted": f"{drift_pct:+.2f}%",
        "car_pct": round(float(car_pct), 2),
        "car_formatted": f"{car_pct:+.2f}%",
        "nifty_drift_pct": round(float(nifty_drift), 2),
        "sue_score": round(float(sue_score), 1),
        "sue_decile": int(sue_decile),
        "sue_z_score": round(float(sue_z_score), 2),
        "sales_surprise_pct": round(float(sales_surprise_pct), 1),
        "peav": round(float(peav), 2),
        "peav_formatted": f"{peav:.2f}x",
        "is_volume_sponsored": bool(is_vol_sponsored),
        "volume_announce": int(vol_announce),
        "volume_ma20": int(vol_ma20),
        "cmp": round(float(cmp), 2) if cmp is not None else None,
        "cmp_formatted": f"₹ {cmp:,.2f}" if cmp is not None else val.get("cmp_formatted", "-"),
        "price_announce": round(float(price_announce), 2) if price_announce is not None else None,
        "announce_date": announce_bar_date or (str(item.get("date_iso") or item.get("filing_date_iso") or "")[:10] or None),
        "since_announce_pct": (
            round(((float(cmp) - float(price_announce)) / float(price_announce)) * 100.0, 2)
            if (price_announce is not None and float(price_announce) > 0 and cmp is not None and float(cmp) > 0)
            else None
        ),
        "post_pe": post_pe,
        "post_pe_formatted": post_pe_fmt,
        "pat_yoy_pct": pat_yoy_pct,
        "rev_yoy_pct": rev_yoy_pct,
        "eps_yoy_pct": eps_yoy_pct,
        "score": score,
        "mcap_cr": mcap_cr,
        "mcap_category": mcap_category,
        "days_since_result": days_since,
        "thesis": thesis,
        "sector": item.get("sector") or _get_canonical_sector_map().get(clean_sym) or map_to_canonical_sector(item.get("sector"), item.get("company", ""), clean_sym)
    }


def _upsert_batch_into_db(items: List[Dict[str, Any]]):
    """Batch upserts multiple structured quarterly results into SQLite results.db in a single fast transaction."""
    if not items:
        return
    try:
        init_results_db()
        with closing(get_db_connection()) as conn:
            cursor = conn.cursor()

            def _parse_pct(pct_str):
                if not pct_str or pct_str == "-":
                    return None
                try:
                    return float(str(pct_str).replace("+", "").replace("%", "").strip())
                except Exception:
                    return None

            for item in items:
                if not isinstance(item, dict):
                    continue
                normalize_result_dates(item)
                h = item.get("highlights") or {}
                rev = h.get("revenue") or {}
                ebitda = h.get("ebitda") or {}
                opm = h.get("opm") or {}
                pat = h.get("pat") or {}
                npm = h.get("npm") or {}
                eps = h.get("eps") or {}
                val = item.get("valuation") or {}

                # Ensure study metrics are attached to item
                if not item.get("study") or not isinstance(item.get("study"), dict):
                    item["study"] = compute_result_study_metrics(item)
                std = item["study"]

                q_val = item.get("quarter") or "Q2 FY27"
                q_label = item.get("quarter_label") or q_val
                comp_name = item.get("company") or item.get("company_name") or item.get("symbol")
                p_ended = item.get("period_ended") or item.get("quarter_raw") or "Sep 2026"
                f_url = item.get("filing_url") or item.get("pdf_url")
                f_date = item.get("date") or item.get("filing_date") or datetime.now().strftime("%d %b %Y")
                up_at = datetime.now().isoformat()
                rev_cr = rev.get("raw_curr")
                pat_cr = pat.get("raw_curr")

                cursor.execute("""
                    INSERT INTO quarterly_results (
                        symbol, company, company_name, exchange, quarter, quarter_label, period_ended, period_date, headline, filing_date, filing_date_iso, pdf_url, filing_url, unit, updated_at,
                        revenue, revenue_cr, revenue_prior, revenue_yoy, revenue_yoy_pct, revenue_qoq_pct,
                        ebitda, ebitda_prior, ebitda_yoy, ebitda_yoy_pct, ebitda_qoq_pct, opm_pct,
                        pat, pat_cr, pat_prior, pat_yoy, pat_yoy_pct, pat_qoq_pct, npm_pct,
                        eps, eps_prior, eps_yoy, eps_yoy_pct, eps_qoq_pct,
                        pe, pe_pre, market_cap, roe, roce, cfo, debt_to_equity, price_to_book,
                        study_score, is_study, is_turnaround, is_margin_exp, is_op_leverage, is_high_growth, opm_bps_yoy, leverage_ratio,
                        raw_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(symbol, quarter) DO UPDATE SET
                        company = excluded.company,
                        company_name = excluded.company_name,
                        quarter_label = excluded.quarter_label,
                        period_ended = excluded.period_ended,
                        revenue_cr = excluded.revenue_cr,
                        pat_cr = excluded.pat_cr,
                        filing_url = excluded.filing_url,
                        exchange = excluded.exchange,
                        headline = excluded.headline,
                        filing_date = excluded.filing_date,
                        filing_date_iso = excluded.filing_date_iso,
                        pdf_url = excluded.pdf_url,
                        updated_at = excluded.updated_at,
                        revenue = excluded.revenue,
                        revenue_prior = excluded.revenue_prior,
                        revenue_yoy = excluded.revenue_yoy,
                        revenue_yoy_pct = excluded.revenue_yoy_pct,
                        revenue_qoq_pct = excluded.revenue_qoq_pct,
                        ebitda = excluded.ebitda,
                        ebitda_prior = excluded.ebitda_prior,
                        ebitda_yoy = excluded.ebitda_yoy,
                        ebitda_yoy_pct = excluded.ebitda_yoy_pct,
                        ebitda_qoq_pct = excluded.ebitda_qoq_pct,
                        opm_pct = excluded.opm_pct,
                        pat = excluded.pat,
                        pat_prior = excluded.pat_prior,
                        pat_yoy = excluded.pat_yoy,
                        pat_yoy_pct = excluded.pat_yoy_pct,
                        pat_qoq_pct = excluded.pat_qoq_pct,
                        npm_pct = excluded.npm_pct,
                        eps = excluded.eps,
                        eps_prior = excluded.eps_prior,
                        eps_yoy = excluded.eps_yoy,
                        eps_yoy_pct = excluded.eps_yoy_pct,
                        eps_qoq_pct = excluded.eps_qoq_pct,
                        pe = excluded.pe,
                        pe_pre = excluded.pe_pre,
                        market_cap = excluded.market_cap,
                        roe = excluded.roe,
                        roce = excluded.roce,
                        cfo = excluded.cfo,
                        debt_to_equity = excluded.debt_to_equity,
                        price_to_book = excluded.price_to_book,
                        study_score = excluded.study_score,
                        is_study = excluded.is_study,
                        is_turnaround = excluded.is_turnaround,
                        is_margin_exp = excluded.is_margin_exp,
                        is_op_leverage = excluded.is_op_leverage,
                        is_high_growth = excluded.is_high_growth,
                        opm_bps_yoy = excluded.opm_bps_yoy,
                        leverage_ratio = excluded.leverage_ratio,
                        raw_json = excluded.raw_json
                """, (
                    item.get("symbol"),
                    comp_name,
                    comp_name,
                    item.get("exchange", "NSE"),
                    q_val,
                    q_label,
                    p_ended,
                    item.get("quarter_raw"),
                    item.get("headline"),
                    f_date,
                    item.get("filing_date_iso"),
                    item.get("pdf_url"),
                    f_url,
                    item.get("unit"),
                    up_at,
                    rev.get("raw_curr"),
                    rev_cr,
                    rev.get("raw_prior"),
                    rev.get("raw_yoy"),
                    _parse_pct(rev.get("yoy_pct")),
                    _parse_pct(rev.get("qoq_pct")),
                    ebitda.get("raw_curr"),
                    ebitda.get("raw_prior"),
                    ebitda.get("raw_yoy"),
                    _parse_pct(ebitda.get("yoy_pct")),
                    _parse_pct(ebitda.get("qoq_pct")),
                    _parse_pct(opm.get("curr")),
                    pat.get("raw_curr"),
                    pat_cr,
                    pat.get("raw_prior"),
                    pat.get("raw_yoy"),
                    _parse_pct(pat.get("yoy_pct")),
                    _parse_pct(pat.get("qoq_pct")),
                    _parse_pct(npm.get("curr")),
                    eps.get("raw_curr"),
                    eps.get("raw_prior"),
                    eps.get("raw_yoy"),
                    _parse_pct(eps.get("yoy_pct")),
                    _parse_pct(eps.get("qoq_pct")),
                    val.get("post_pe"),
                    val.get("pre_pe"),
                    val.get("market_cap_cr"),
                    val.get("roe"),
                    val.get("roce"),
                    val.get("cfo"),
                    val.get("debt_to_equity"),
                    val.get("price_to_book"),
                    std.get("score"),
                    1 if std.get("is_study") else 0,
                    1 if std.get("is_turnaround") else 0,
                    1 if std.get("is_margin_exp") else 0,
                    1 if std.get("is_op_leverage") else 0,
                    1 if std.get("is_high_growth") else 0,
                    std.get("opm_bps_yoy"),
                    std.get("leverage_ratio"),
                    json.dumps(item)
                ))
            conn.commit()
    except Exception as e:
        logger.error(f"Error in batch upserting quarterly results to DB: {e}")


def _upsert_result_into_db(item: Dict[str, Any]):
    """Upserts a single structured quarterly result into SQLite results.db for screening and querying."""
    _upsert_batch_into_db([item])


def query_results_screener(
    min_rev_yoy: Optional[float] = None,
    min_pat_yoy: Optional[float] = None,
    min_ebitda_yoy: Optional[float] = None,
    min_opm: Optional[float] = None,
    min_roe: Optional[float] = None,
    min_roce: Optional[float] = None,
    max_pe: Optional[float] = None,
    min_mcap: Optional[float] = None,
    min_cfo: Optional[float] = None,
    quarter: Optional[str] = None,
    only_study: bool = False,
    only_turnaround: bool = False,
    only_margin_exp: bool = False,
    only_op_leverage: bool = False,
    only_high_growth: bool = False,
    min_score: Optional[float] = None,
    sort_by: str = "filing_date",
    limit: int = 100
) -> List[Dict[str, Any]]:
    """Runs high-performance screener queries on persistently stored quarterly earnings and fundamental valuation data."""
    init_results_db()
    with closing(get_db_connection()) as conn:
        cursor = conn.cursor()

        conditions = []
        params = []
        if quarter:
            conditions.append("quarter = ?")
            params.append(quarter)
        if only_study:
            conditions.append("is_study = 1")
        if only_turnaround:
            conditions.append("is_turnaround = 1")
        if only_margin_exp:
            conditions.append("is_margin_exp = 1")
        if only_op_leverage:
            conditions.append("is_op_leverage = 1")
        if only_high_growth:
            conditions.append("is_high_growth = 1")
        if min_score is not None:
            conditions.append("study_score >= ?")
            params.append(min_score)

        if min_rev_yoy is not None:
            conditions.append("revenue_yoy_pct >= ?")
            params.append(min_rev_yoy)
        if min_pat_yoy is not None:
            conditions.append("pat_yoy_pct >= ?")
            params.append(min_pat_yoy)
        if min_ebitda_yoy is not None:
            conditions.append("ebitda_yoy_pct >= ?")
            params.append(min_ebitda_yoy)
        if min_opm is not None:
            conditions.append("opm_pct >= ?")
            params.append(min_opm)
        if min_roe is not None:
            conditions.append("roe >= ?")
            params.append(min_roe)
        if min_roce is not None:
            conditions.append("roce >= ?")
            params.append(min_roce)
        if max_pe is not None:
            conditions.append("pe <= ? AND pe > 0")
            params.append(max_pe)
        if min_mcap is not None:
            conditions.append("market_cap >= ?")
            params.append(min_mcap)
        if min_cfo is not None:
            conditions.append("cfo >= ?")
            params.append(min_cfo)

        where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""

        order_by = "COALESCE(filing_date_iso, '') DESC, id DESC"
        if sort_by == "pat_yoy":
            order_by = "pat_yoy_pct DESC, revenue_yoy_pct DESC"
        elif sort_by == "rev_yoy":
            order_by = "revenue_yoy_pct DESC, pat_yoy_pct DESC"
        elif sort_by == "margin_exp":
            order_by = "opm_bps_yoy DESC, opm_pct DESC"
        elif sort_by == "score":
            order_by = "study_score DESC, pat_yoy_pct DESC"
        elif sort_by in ["filing_date", "date"]:
            order_by = "COALESCE(filing_date_iso, '') DESC, id DESC"

        query = f"""
            SELECT * FROM quarterly_results
            {where_clause}
            ORDER BY {order_by}
            LIMIT ?
        """
        params.append(limit)

        cursor.execute(query, tuple(params))
        rows = cursor.fetchall()
    results = []
    seen_symbols = set()
    for r in rows:
        sym = (r["symbol"] or "").strip().upper()
        if sym in seen_symbols:
            continue
        seen_symbols.add(sym)
        item = None
        if r["raw_json"]:
            try:
                item = json.loads(r["raw_json"])
            except Exception:
                pass
        if not item:
            item = dict(r)
        if r["filing_date"]:
            item["filing_date"] = r["filing_date"]
            item["date"] = r["filing_date"]
        if r["filing_date_iso"]:
            item["filing_date_iso"] = r["filing_date_iso"]
        if r["pdf_url"]:
            item["pdf_url"] = r["pdf_url"]
        if r["headline"]:
            item["headline"] = r["headline"]
        if not item.get("study") or not isinstance(item.get("study"), dict):
            item["study"] = compute_result_study_metrics(item)
        if not item.get("pead") or not isinstance(item.get("pead"), dict) or "car_pct" not in item["pead"]:
            item["pead"] = compute_result_pead(item)
        results.append(item)
    return results


def extract_result_announcement_date_from_xbrl(xbrl_url: str, session: Any = None) -> Optional[str]:
    """
    Parses an NSE/BSE SEBI XBRL XML filing and extracts the exact financial results
    approval / board meeting date (e.g. DateOfBoardMeetingWhenFinancialResultsWereApproved).
    Returns canonical 'YYYY-MM-DD HH:MM:SS' or None.
    """
    if not xbrl_url or not str(xbrl_url).startswith("http"):
        return None
    try:
        if session is None:
            from curl_cffi import requests as cffi_requests
            session = cffi_requests.Session(impersonate="chrome120")
        resp = session.get(xbrl_url, timeout=10)
        if not resp or resp.status_code != 200 or len(resp.text) < 200:
            return None
        xml_txt = resp.text
        for tag in [
            "DateOfBoardMeetingWhenFinancialResultsWereApproved",
            "DateOfEndOfBoardMeeting",
            "DateOfStartOfBoardMeeting",
            "DateOfApprovalOfFinancialResults",
            "DateAndTimeOfSubmission",
            "DateOfFiling",
        ]:
            m = re.search(rf"<[^:>]*:?{tag}[^>]*>\s*([^<\s]+)\s*</", xml_txt, re.I)
            if m:
                raw_val = m.group(1).strip()
                iso = parse_to_iso(raw_val)
                if iso and len(iso) >= 10:
                    return iso
    except Exception as e:
        logger.debug(f"XBRL date extraction failed for {xbrl_url}: {e}")
    return None


def extract_result_announcement_date_from_pdf_text(txt: str) -> Optional[str]:
    """
    Extracts the result approval / board meeting / announcement date from extracted PDF text.
    Returns canonical 'YYYY-MM-DD HH:MM:SS' or None.
    """
    if not txt:
        return None
    date_pat = r"(\d{1,2}(?:st|nd|rd|th)?\s+[A-Za-z]{3,9},?\s+\d{4}|\d{1,2}[-/]\d{1,2}[-/]\d{4}|\d{4}-\d{2}-\d{2})"
    patterns = [
        rf"(?:board\s+of\s+directors|board\s+meeting)[^\n]{{0,120}}?(?:held\s+on|dated|on)\s+{date_pat}",
        rf"(?:approved|adopted|taken\s+on\s+record)[^\n]{{0,120}}?\s+on\s+{date_pat}",
        rf"(?:^|\n)\s*Date\s*[:\-]\s*{date_pat}",
    ]
    for pat in patterns:
        m = re.search(pat, txt, re.I)
        if m:
            raw_d = re.sub(r"(\d+)(?:st|nd|rd|th)\b", r"\1", m.group(1).replace(",", "").strip())
            iso = parse_to_iso(raw_d)
            if iso and len(iso) >= 10:
                return iso
    return None


def extract_result_announcement_date_from_pdf(pdf_url: str) -> Optional[str]:
    """Downloads a results PDF and extracts the announcement/approval date from its first 3 pages."""
    if not pdfplumber or not pdf_url or not str(pdf_url).startswith("http"):
        return None
    try:
        from market_data_engine import gateway_get
        resp = gateway_get(pdf_url, headers={"User-Agent": "Mozilla/5.0"}, timeout=10)
        if not resp or resp.status_code != 200 or len(resp.content) < 1000:
            return None
        with pdfplumber.open(io.BytesIO(resp.content)) as pdf:
            combined_txt = "\n".join((p.extract_text() or "") for p in pdf.pages[:3])
            return extract_result_announcement_date_from_pdf_text(combined_txt)
    except Exception as e:
        logger.debug(f"PDF date extraction failed for {pdf_url}: {e}")
    return None


_NSE_RES_SESSION = None
_NSE_RES_SESSION_TIME = 0.0


def _get_nse_results_session():
    global _NSE_RES_SESSION, _NSE_RES_SESSION_TIME
    now = time.time()
    if _NSE_RES_SESSION is None or (now - _NSE_RES_SESSION_TIME) > 600:
        from curl_cffi import requests as cffi_requests
        s = cffi_requests.Session(impersonate="chrome120")
        s.get("https://www.nseindia.com", headers={"User-Agent": "Mozilla/5.0"}, timeout=8)
        _NSE_RES_SESSION = s
        _NSE_RES_SESSION_TIME = now
    return _NSE_RES_SESSION


def fetch_nse_financial_result_date(symbol: str, session: Any = None) -> Optional[Dict[str, Any]]:
    """
    Fetches the authoritative financial results filing date & XBRL URL for a symbol from NSE:
    1. integrated-filing-results (Financials) -> broadcast_Date / creation_Date / XBRL XML
    2. corporates-financial-results (Quarterly) -> broadCastDate / filingDate / XBRL XML
    """
    clean_sym = str(symbol or "").replace(".NS", "").replace(".BO", "").strip().upper()
    if not clean_sym:
        return None
    try:
        s = session or _get_nse_results_session()
        r = s.get(f"https://www.nseindia.com/api/integrated-filing-results?index=equities&symbol={clean_sym}", timeout=10)
        if r.status_code == 200:
            data = r.json()
            rows = data.get("data", data) if isinstance(data, dict) else data
            fin_rows = [
                x for x in (rows or [])
                if "financial" in str(x.get("type", "")).lower()
            ]
            if fin_rows:
                rec = fin_rows[0]
                raw_dt = rec.get("broadcast_Date") or rec.get("creation_Date")
                xbrl_url = rec.get("xbrl")
                iso = parse_to_iso(raw_dt) if raw_dt else None
                if not iso and xbrl_url:
                    iso = extract_result_announcement_date_from_xbrl(xbrl_url, session=s)
                if iso:
                    return {
                        "announcement_date_iso": iso,
                        "xbrl_url": xbrl_url,
                        "pdf_url": rec.get("pdf_attach") if rec.get("pdf_attach") and "null" not in str(rec.get("pdf_attach")) else None,
                        "qe_date": rec.get("qe_Date"),
                        "source": "nse_integrated_xbrl",
                    }

        r2 = s.get(f"https://www.nseindia.com/api/corporates-financial-results?index=equities&symbol={clean_sym}&period=Quarterly", timeout=10)
        if r2.status_code == 200:
            rows2 = r2.json()
            if isinstance(rows2, list) and rows2:
                rec2 = rows2[0]
                raw_dt2 = rec2.get("broadCastDate") or rec2.get("filingDate")
                xbrl_url2 = rec2.get("xbrl")
                iso2 = parse_to_iso(raw_dt2) if raw_dt2 else None
                if not iso2 and xbrl_url2:
                    iso2 = extract_result_announcement_date_from_xbrl(xbrl_url2, session=s)
                if iso2:
                    return {
                        "announcement_date_iso": iso2,
                        "xbrl_url": xbrl_url2,
                        "pdf_url": None,
                        "qe_date": rec2.get("toDate"),
                        "source": "nse_financial_results",
                    }
    except Exception as e:
        logger.debug(f"fetch_nse_financial_result_date error for {clean_sym}: {e}")
    return None


def extract_pdf_earnings_disclosures(pdf_url: str) -> Optional[Dict[str, Any]]:
    """
    Immaculately extracts numerical earnings highlights from regulatory filing PDFs:
    Extracts Revenue, EBITDA, PAT, EPS, and computed ratios.
    """
    if not pdfplumber or not pdf_url or not pdf_url.startswith("http"):
        return None

    try:
        import io
        from market_data_engine import gateway_get
        headers = {"User-Agent": "Mozilla/5.0"}
        resp = gateway_get(pdf_url, headers=headers, timeout=10)
        if not resp or resp.status_code != 200 or len(resp.content) < 1000:
            return None

        def clean_num(s):
            if not s: return None
            s = str(s).replace(',', '').replace('(', '-').replace(')', '').replace('%', '').strip()
            try:
                return float(s)
            except ValueError:
                return None

        with pdfplumber.open(io.BytesIO(resp.content)) as pdf:
            header_txt = "\n".join((p.extract_text() or "") for p in pdf.pages[:3])
            ann_date_iso = extract_result_announcement_date_from_pdf_text(header_txt)
            for page in pdf.pages[:35]:
                txt = page.extract_text() or ''
                lower = txt.lower()
                if any(k in lower for k in ['revenue from operations', 'revenues', 'sales', 'total income']) and any(k in lower for k in ['ebitda', 'pat', 'net profit', 'operating margin']):
                    lines = [l.strip() for l in txt.split('\n') if l.strip()]
                    data = {}
                    if ann_date_iso:
                        data['announcement_date_iso'] = ann_date_iso
                    for line in lines:
                        l_lower = line.lower()
                        if any(l_lower.startswith(k) or re.match(r'^(?:1|i|\*|\-|\.)?\s*' + k, l_lower) for k in ['revenue', 'revenues', 'sales', 'total income', 'income from operations']) and 'revenue' not in data:
                            nums = [clean_num(t) for t in line.split() if clean_num(t) is not None]
                            if nums:
                                data['revenue'] = nums[0]
                                if len(nums) > 1: data['revenue_prior'] = nums[1]
                                if len(nums) > 3: data['revenue_yoy'] = nums[3]
                        elif any(l_lower.startswith(k) or re.match(r'^(?:2|ii|\*|\-|\.)?\s*' + k, l_lower) for k in ['ebitda', 'operating profit', 'operating margin']) and 'ebitda' not in data:
                            nums = [clean_num(t) for t in line.split() if clean_num(t) is not None]
                            if nums:
                                data['ebitda'] = nums[0]
                                if len(nums) > 1: data['ebitda_prior'] = nums[1]
                                if len(nums) > 3: data['ebitda_yoy'] = nums[3]
                        elif any(l_lower.startswith(k) or re.match(r'^(?:3|iii|4|iv|\*|\-|\.)?\s*' + k, l_lower) for k in ['pat', 'net profit', 'profit for the period', 'profit after tax']) and 'pat' not in data:
                            nums = [clean_num(t) for t in line.split() if clean_num(t) is not None]
                            if nums:
                                data['pat'] = nums[0]
                                if len(nums) > 1: data['pat_prior'] = nums[1]
                                if len(nums) > 3: data['pat_yoy'] = nums[3]
                        elif any(l_lower.startswith(k) for k in ['eps', 'basic eps', 'diluted eps', 'adjusted eps']) and 'eps' not in data:
                            nums = [clean_num(t) for t in line.split() if clean_num(t) is not None]
                            if nums:
                                data['eps'] = nums[0]
                                if len(nums) > 1: data['eps_prior'] = nums[1]
                                if len(nums) > 3: data['eps_yoy'] = nums[3]
                    if 'revenue' in data or 'pat' in data:
                        return data
    except Exception as e:
        logger.debug(f"PDF extraction error for {pdf_url}: {e}")
    return None


def deduplicate_results_items(items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Strictly ensures each stock ticker appears only ONCE in the results view."""
    seen = set()
    deduped = []
    for item in items:
        if not isinstance(item, dict):
            continue
        sym = item.get("symbol", "").strip().upper()
        if sym and sym not in seen:
            seen.add(sym)
            deduped.append(item)
    return deduped


def load_persisted_results() -> List[Dict[str, Any]]:
    """Loads locally saved results feed from SQLite results.db or JSON feed with strict schema normalization, deduplication, and study indicators."""
    # 1. Prefer SQLite results.db as primary structured storage
    if db.get_db_path().exists():
        try:
            with closing(get_db_connection()) as conn:
                conn.row_factory = sqlite3.Row
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT symbol, filing_date, filing_date_iso, pdf_url, headline, raw_json FROM quarterly_results 
                    ORDER BY 
                        COALESCE(filing_date_iso, '') DESC,
                        id DESC
                """)
                rows = cursor.fetchall()
            items = []
            for r in rows:
                if r["raw_json"]:
                    try:
                        it = json.loads(r["raw_json"])
                        if r["filing_date"]:
                            it["filing_date"] = r["filing_date"]
                            it["date"] = r["filing_date"]
                        if r["filing_date_iso"]:
                            it["filing_date_iso"] = r["filing_date_iso"]
                        if r["pdf_url"]:
                            it["pdf_url"] = r["pdf_url"]
                        if r["headline"]:
                            it["headline"] = r["headline"]
                        if not it.get("study") or not it.get("pead") or "pead_alignment" not in (it.get("study") or {}).get("score_breakdown", {}) or "is_half_yearly" not in it:
                            it = normalize_result_widget(it)
                        else:
                            _ensure_widget_valuation(it, is_half_yearly=bool(it.get("is_half_yearly")))
                        val = it.get("valuation") or {}
                        if val:
                            if val.get("cmp"): it["cmp"] = val["cmp"]
                            if val.get("day_pct") is not None: it["day_pct"] = val["day_pct"]
                            if val.get("prev_close"): it["prev_close"] = val["prev_close"]

                        sym_raw = (it.get("symbol") or "").strip().upper()
                        if not it.get("cmp") or it.get("cmp") <= 0 or it.get("cmp") == 450.0:
                            try:
                                import quote_service
                                cq = quote_service.get_canonical_price_info(sym_raw, fetch_network=False)
                                if cq.get("cmp") and float(cq["cmp"]) > 0:
                                    it["cmp"] = float(cq["cmp"])
                                    it["day_pct"] = cq.get("change_pct")
                                    it["prev_close"] = cq.get("prev_close")
                                    if "valuation" in it:
                                        it["valuation"]["cmp"] = cq["cmp"]
                                        it["valuation"]["cmp_formatted"] = cq.get("cmp_formatted")
                                        it["valuation"]["day_pct"] = cq.get("change_pct")
                                        it["valuation"]["prev_close"] = cq.get("prev_close")
                            except Exception:
                                pass

                        items.append(it)
                    except Exception:
                        pass
            if items:
                deduped = deduplicate_results_items(items)
                deduped.sort(key=lambda x: str(x.get("filing_date_iso") or ""), reverse=True)
                return deduped
        except Exception as e:
            logger.debug(f"Error loading from results.db: {e}")

    # 2. Fallback to results_feed.json
    if RESULTS_FILE.exists():
        try:
            with open(RESULTS_FILE, "r") as f:
                data = json.load(f)
                if isinstance(data, list) and len(data) > 0:
                    normalized = []
                    for it in data:
                        if isinstance(it, dict):
                            it = normalize_result_widget(it)
                            val = it.get("valuation") or {}
                            if val:
                                if val.get("cmp"): it["cmp"] = val["cmp"]
                                if val.get("day_pct") is not None: it["day_pct"] = val["day_pct"]
                                if val.get("prev_close"): it["prev_close"] = val["prev_close"]

                            sym_raw = (it.get("symbol") or "").strip().upper()
                            if not it.get("cmp") or it.get("cmp") <= 0:
                                try:
                                    import quote_service
                                    cq = quote_service.get_canonical_price_info(sym_raw)
                                    if cq.get("cmp"):
                                        it["cmp"] = cq["cmp"]
                                        it["day_pct"] = cq.get("change_pct")
                                        it["prev_close"] = cq.get("prev_close")
                                        if "valuation" in it:
                                            it["valuation"]["cmp"] = cq["cmp"]
                                            it["valuation"]["cmp_formatted"] = cq["cmp_formatted"]
                                            it["valuation"]["day_pct"] = cq.get("change_pct")
                                            it["valuation"]["prev_close"] = cq.get("prev_close")
                                except Exception:
                                    pass
                            normalized.append(it)
                    deduped = deduplicate_results_items(normalized)
                    deduped.sort(key=lambda x: str(x.get("filing_date_iso") or ""), reverse=True)
                    return deduped
        except Exception as e:
            logger.error(f"Error reading {RESULTS_FILE}: {e}")
    return []


def save_persisted_results(items: List[Dict[str, Any]]) -> bool:
    """Saves results feed locally to disk strictly deduplicated and upserts into SQLite results.db."""
    try:
        normalized_items = []
        for it in items:
            if isinstance(it, dict):
                normalized_items.append(normalize_result_widget(it))
        deduped = deduplicate_results_items(normalized_items)
        deduped.sort(key=lambda x: str(x.get("filing_date_iso") or ""), reverse=True)
        try:
            with open(RESULTS_FILE, "w") as f:
                json.dump(deduped, f, indent=2)
        except Exception as e:
            logger.warning(f"Error writing {RESULTS_FILE}: {e}")

        # Provision into SQLite results.db in batch
        _upsert_batch_into_db(deduped)
        return True
    except Exception as e:
        logger.error(f"Error saving persisted results: {e}")
        return False


def to_fy_quarter(label: str) -> str:
    """Converts a month-year label like 'Sep 2026' to Indian FY quarter, e.g. 'Q2 FY27'."""
    parts = label.strip().split()
    if len(parts) == 2:
        m, y_str = parts[0][:3].title(), parts[1]
        if y_str.isdigit():
            y = int(y_str)
            if m in ["Apr", "May", "Jun"]:
                return f"Q1 FY{str(y+1)[2:]}"
            elif m in ["Jul", "Aug", "Sep"]:
                return f"Q2 FY{str(y+1)[2:]}"
            elif m in ["Oct", "Nov", "Dec"]:
                return f"Q3 FY{str(y+1)[2:]}"
            elif m in ["Jan", "Feb", "Mar"]:
                return f"Q4 FY{str(y)[2:]}"
    return label


def _parse_period_year_month(period_label: Any) -> Optional[int]:
    """Parses period labels like 'Sep 2025', 'Sep 2025 (H1 FY26)', '2025-09-30', or 'Q2 FY26' to total months."""
    if not period_label:
        return None
    s = str(period_label).strip()
    month_map = {
        "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
        "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
    }
    m = re.search(r"\b(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*[\s\-]+(\d{4})\b", s, re.I)
    if m:
        mon = month_map[m.group(1)[:3].lower()]
        yr = int(m.group(2))
        return yr * 12 + mon
    m_iso = re.search(r"\b(\d{4})-(\d{2})(?:-\d{2})?\b", s)
    if m_iso:
        yr, mon = int(m_iso.group(1)), int(m_iso.group(2))
        if 1 <= mon <= 12:
            return yr * 12 + mon
    m_fq = re.search(r"\bQ([1-4])\s*FY\s*(\d{2,4})\b", s, re.I)
    if m_fq:
        q_num = int(m_fq.group(1))
        fy_raw = int(m_fq.group(2))
        fy = fy_raw if fy_raw >= 1000 else 2000 + fy_raw
        if q_num == 1:
            return (fy - 1) * 12 + 6
        if q_num == 2:
            return (fy - 1) * 12 + 9
        if q_num == 3:
            return (fy - 1) * 12 + 12
        return fy * 12 + 3
    return None


def extract_widget_for_stock(symbol: str, filing_meta: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
    """
    Constructs a complete, deterministic quarterly results highlight widget for a stock.
    Matches standard exchange press release format:
    Revenue, EBITDA, EBITDA Margin %, PAT, PAT Margin %, EPS with YoY% and QoQ%.
    """
    clean_sym = symbol.replace(".NS", "").replace(".BO", "").strip().upper()
    now = time.time()

    if clean_sym in _SINGLE_RESULT_CACHE:
        cache_time, cached_val = _SINGLE_RESULT_CACHE[clean_sym]
        if now - cache_time < 3600:
            return cached_val

    # 1. Fast in-memory lookup across cached results feed (exact symbol match first)
    with _RESULTS_LOCK:
        cached_items = _RESULTS_CACHE.get("items") or []
        for it in cached_items:
            s_sym = (it.get("symbol") or "").upper()
            if s_sym == clean_sym:
                _SINGLE_RESULT_CACHE[clean_sym] = (now, it)
                return it
        for it in cached_items:
            s_sym = (it.get("symbol") or "").upper()
            s_name = (it.get("company") or it.get("name") or "").upper()
            if clean_sym in s_sym or clean_sym in s_name:
                _SINGLE_RESULT_CACHE[clean_sym] = (now, it)
                return it

    # 2. Fast SQLite database lookup before expensive external fetch (exact symbol match first)
    if db.get_db_path().exists():
        try:
            with closing(get_db_connection()) as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT raw_json FROM quarterly_results 
                    WHERE symbol = ?
                    ORDER BY id DESC LIMIT 1
                """, (clean_sym,))
                row = cursor.fetchone()
                if not row:
                    cursor.execute("""
                        SELECT raw_json FROM quarterly_results 
                        WHERE symbol LIKE ? OR company LIKE ? 
                        ORDER BY id DESC LIMIT 1
                    """, (f"{clean_sym}%", f"%{clean_sym}%"))
                    row = cursor.fetchone()
            if row and row[0]:
                it = json.loads(row[0])
                it = normalize_result_widget(it)
                _SINGLE_RESULT_CACHE[clean_sym] = (now, it)
                return it
        except Exception as e:
            logger.debug(f"SQLite direct lookup error for {clean_sym}: {e}")

    # Fetch authoritative open-source fundamentals from data_service (yfinance & official exchanges)
    stock_detail = data_service.get_stock_details(f"{clean_sym}.NS")
    if not stock_detail:
        return None

    q = stock_detail.get("quarterly_results")
    if not q or not q.get("periods"):
        return None
    periods = q.get("periods", [])
    if len(periods) < 2:
        return None

    curr_idx = len(periods) - 1

    # Dynamically match reporting period to actual filing date if available
    filing_d_str = str((filing_meta or {}).get("dateTime") or (filing_meta or {}).get("iso") or (filing_meta or {}).get("filing_date_iso") or (filing_meta or {}).get("date") or (filing_meta or {}).get("filing_date") or "")
    f_month, f_year = None, None
    for fmt in ["%Y-%m-%d %H:%M:%S", "%d-%b-%Y %H:%M:%S", "%d %b %Y %H:%M:%S", "%Y-%m-%d", "%d %b %Y", "%d-%b-%Y", "%d/%m/%Y"]:
        try:
            p_dt = datetime.strptime(filing_d_str[:19].strip(), fmt)
            f_month, f_year = p_dt.month, p_dt.year
            break
        except Exception:
            pass
    exp_quarter = exp_prior = exp_yoy = None
    if f_month and f_year:
        if f_month in [10, 11, 12]:
            exp_quarter = f"Sep {f_year}"
            exp_prior = f"Jun {f_year}"
            exp_yoy = f"Sep {f_year - 1}"
        elif f_month in [1, 2, 3]:
            exp_quarter = f"Dec {f_year - 1}"
            exp_prior = f"Sep {f_year - 1}"
            exp_yoy = f"Dec {f_year - 2}"
        elif f_month in [4, 5, 6]:
            exp_quarter = f"Mar {f_year}"
            exp_prior = f"Dec {f_year - 1}"
            exp_yoy = f"Mar {f_year - 1}"
        else:
            exp_quarter = f"Jun {f_year}"
            exp_prior = f"Mar {f_year}"
            exp_yoy = f"Jun {f_year - 1}"

        if exp_quarter in periods:
            curr_idx = periods.index(exp_quarter)

    curr_p = periods[curr_idx]

    prior_idx: Optional[int] = None
    if exp_quarter and exp_quarter in periods and exp_prior and exp_prior in periods:
        cand_prior = periods.index(exp_prior)
        if cand_prior < curr_idx:
            prior_idx = cand_prior
    if prior_idx is None and curr_idx >= 1:
        prior_idx = curr_idx - 1
    prior_p = periods[prior_idx] if prior_idx is not None else curr_p

    # Match prior-year YoY quarter by period/date (~12 months prior) rather than blindly indexing [-5]
    yoy_idx: Optional[int] = None
    if exp_quarter and exp_quarter in periods and exp_yoy and exp_yoy in periods:
        cand_yoy = periods.index(exp_yoy)
        if cand_yoy < curr_idx:
            yoy_idx = cand_yoy

    if yoy_idx is None:
        curr_ym = _parse_period_year_month(curr_p)
        if curr_ym is not None:
            best_score = None
            for idx in range(curr_idx):
                p_ym = _parse_period_year_month(periods[idx])
                if p_ym is None:
                    continue
                months_diff = curr_ym - p_ym
                if 11 <= months_diff <= 13:
                    score = (abs(months_diff - 12), -idx)
                    if best_score is None or score < best_score:
                        best_score = score
                        yoy_idx = idx
        else:
            if curr_idx >= 4:
                yoy_idx = curr_idx - 4
            elif curr_idx >= 1:
                yoy_idx = 0

    yoy_p = periods[yoy_idx] if yoy_idx is not None else None

    curr_q_label = to_fy_quarter(curr_p)
    prior_q_label = to_fy_quarter(prior_p)
    yoy_q_label = to_fy_quarter(yoy_p) if yoy_p else "YoY Qtr"

    row_map = {r["metric"].lower(): r["values"] for r in q.get("rows", [])}

    def parse_metric_row(candidate_names: List[str], is_pct: bool = False) -> Optional[Dict[str, Any]]:
        vals = None
        for name in candidate_names:
            if name in row_map:
                vals = row_map[name]
                break
        if not vals or len(vals) < 2:
            return None

        v_curr_raw = vals[curr_idx] if curr_idx < len(vals) else "-"
        v_prior_raw = vals[prior_idx] if (prior_idx is not None and prior_idx < len(vals)) else "-"
        v_yoy_raw = vals[yoy_idx] if (yoy_idx is not None and yoy_idx < len(vals)) else "-"

        try:
            c = _clean_num(v_curr_raw)
            p = _clean_num(v_prior_raw) if v_prior_raw != "-" else None
            y = _clean_num(v_yoy_raw) if v_yoy_raw != "-" else None

            if is_pct:
                # Percentage margins (OPM / NPM): calculate basis points (bps) difference
                yoy_bps = round((c - y) * 100) if (c is not None and y is not None) else None
                qoq_bps = round((c - p) * 100) if (c is not None and p is not None) else None
                yoy_str = f"{yoy_bps:+d} bps" if yoy_bps is not None else "-"
                qoq_str = f"{qoq_bps:+d} bps" if qoq_bps is not None else "-"
                is_yoy_pos = (yoy_bps >= 0) if yoy_bps is not None else (c >= 0 if c is not None else True)
                is_qoq_pos = (qoq_bps >= 0) if qoq_bps is not None else (c >= 0 if c is not None else True)
                # Negative operating margin or margin contraction is strictly negative
                if c is not None and c < 0:
                    is_yoy_pos = False
                    is_qoq_pos = False
            else:
                yoy_chg = round(((c - y) / abs(y)) * 100, 1) if (c is not None and y is not None and y != 0) else None
                qoq_chg = round(((c - p) / abs(p)) * 100, 1) if (c is not None and p is not None and p != 0) else None
                yoy_str = f"{'+' if yoy_chg > 0 else ''}{yoy_chg:.0f}%" if yoy_chg is not None else "-"
                qoq_str = f"{'+' if qoq_chg > 0 else ''}{qoq_chg:.0f}%" if qoq_chg is not None else "-"
                is_yoy_pos = (yoy_chg >= 0) if yoy_chg is not None else True
                is_qoq_pos = (qoq_chg >= 0) if qoq_chg is not None else True

            def fmt_val(num: Optional[float]) -> str:
                if num is None:
                    return "-"
                if is_pct:
                    return f"{num:.1f}%"
                if abs(num) >= 100:
                    return f"{num:,.0f}"
                return f"{num:,.2f}"

            return {
                "curr": fmt_val(c) if not is_pct else (f"{c:.1f}%" if c is not None else v_curr_raw),
                "prior": fmt_val(p) if (p is not None and not is_pct) else (f"{p:.1f}%" if p is not None else v_prior_raw),
                "yoy": fmt_val(y) if (y is not None and not is_pct) else (f"{y:.1f}%" if y is not None else v_yoy_raw),
                "yoy_pct": yoy_str,
                "qoq_pct": qoq_str,
                "is_yoy_pos": is_yoy_pos,
                "is_qoq_pos": is_qoq_pos,
                "raw_curr": c,
                "raw_prior": p,
                "raw_yoy": y
            }
        except Exception:
            return {
                "curr": v_curr_raw,
                "prior": v_prior_raw,
                "yoy": v_yoy_raw,
                "yoy_pct": "-",
                "qoq_pct": "-",
                "is_yoy_pos": True,
                "is_qoq_pos": True,
                "raw_curr": None,
                "raw_prior": None,
                "raw_yoy": None
            }

    rev = parse_metric_row(["sales", "revenue", "operating revenue"])
    ebitda = parse_metric_row(["operating profit", "ebitda", "operating income"])
    opm = parse_metric_row(["opm %", "ebitda margin %", "operating margin %"], is_pct=True)
    pat = parse_metric_row(["net profit", "pat", "profit after tax"])
    eps = parse_metric_row(["eps in rs", "eps", "diluted eps"])

    # Compute PAT Margin (NPM %)
    npm = None
    if rev and pat and rev.get("raw_curr") and pat.get("raw_curr"):
        try:
            rc = rev["raw_curr"]
            rp = rev["raw_prior"]
            ry = rev["raw_yoy"]
            pc = pat["raw_curr"]
            pp = pat["raw_prior"]
            py = pat["raw_yoy"]

            npm_c = (pc / rc) * 100 if rc and rc > 0 else 0.0
            npm_p = (pp / rp) * 100 if rp and rp > 0 else 0.0
            npm_y = (py / ry) * 100 if ry and ry > 0 else 0.0

            npm = {
                "curr": f"{npm_c:.1f}%",
                "prior": f"{npm_p:.1f}%" if rp else "-",
                "yoy": f"{npm_y:.1f}%" if ry else "-",
                "yoy_pct": "-",
                "qoq_pct": "-",
                "is_yoy_pos": True,
                "is_qoq_pos": True
            }
        except Exception:
            pass

    # Company name resolution
    comp_name = (filing_meta or {}).get("company") or clean_sym
    if comp_name == clean_sym:
        # Check master
        stocks = data_service.load_nse_master()
        for s in stocks:
            if s["symbol"].upper() in [clean_sym, f"{clean_sym}.NS"]:
                comp_name = s.get("name") or clean_sym
                break

    raw_meta_dt = (filing_meta or {}).get("dateTime") or (filing_meta or {}).get("iso") or (filing_meta or {}).get("filing_date_iso") or (filing_meta or {}).get("date") or (filing_meta or {}).get("filing_date")
    nse_res_meta = fetch_nse_financial_result_date(clean_sym)
    pdf_url = (
        (nse_res_meta or {}).get("pdf_url")
        or (filing_meta or {}).get("pdf_url")
        or (filing_meta or {}).get("attachment")
        or f"https://www.bseindia.com/corporates/ann.html?curpg=1&annscrip={clean_sym}"
    )
    if nse_res_meta and nse_res_meta.get("announcement_date_iso"):
        filing_iso = nse_res_meta["announcement_date_iso"]
    elif raw_meta_dt:
        filing_iso = parse_to_iso(raw_meta_dt)
    else:
        pdf_iso = extract_result_announcement_date_from_pdf(pdf_url)
        filing_iso = pdf_iso or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        meta_date = datetime.strptime(filing_iso[:10], "%Y-%m-%d").strftime("%d %b %Y")
    except Exception:
        meta_date = (filing_meta or {}).get("date") or datetime.now().strftime("%d %b %Y")
    exchange = (filing_meta or {}).get("exchange") or "NSE"

    widget = {
        "symbol": clean_sym,
        "raw_symbol": f"{clean_sym}.NS",
        "company": comp_name,
        "exchange": exchange,
        "quarter": curr_q_label,
        "quarter_raw": curr_p,
        "headline": f"{comp_name} announces Financial Results for {curr_q_label} ({curr_p})",
        "date": meta_date,
        "filing_date": meta_date,
        "filing_date_iso": filing_iso,
        "filing_time": f"{filing_iso[11:19]} IST" if len(filing_iso) >= 19 else "12:00:00 IST",
        "pdf_url": pdf_url,
        "unit": "Amount in ₹ Crores",
        "periods": {
            "curr": f"{curr_q_label}",
            "prior": f"{prior_q_label}",
            "yoy": f"{yoy_q_label}",
            "curr_sub": curr_p,
            "prior_sub": prior_p,
            "yoy_sub": yoy_p or "-"
        },
        "highlights": {
            "revenue": rev,
            "ebitda": ebitda,
            "opm": opm,
            "pat": pat,
            "npm": npm,
            "eps": eps
        }
    }

    # Extract valuation ratios: Market Cap, Pre/Post P/E, ROE, ROCE, CFO, D/E, P/B
    widget["valuation"] = get_stock_valuation_summary(clean_sym, stock_detail=stock_detail, widget_highlights=widget["highlights"])

    # Compute study metrics: turnaround, margin expansion, operating leverage, study score, badges
    widget["study"] = compute_result_study_metrics(widget)

    # Compute PEAD metrics: SUE, CAR, PEAV, holding window, archetypes
    widget["pead"] = compute_result_pead(widget)

    _SINGLE_RESULT_CACHE[clean_sym] = (now, widget)
    return widget


def _refresh_remaining_worker(remaining_filings: List[tuple]):
    """Background worker that continuously ingests remaining unseen filings into SQLite without blocking UI."""
    global _IS_BACKGROUND_REFRESHING
    try:
        def _extract_one(item):
            s, meta = item
            try:
                return extract_widget_for_stock(s, filing_meta=meta)
            except Exception:
                return None

        chunk_size = 15
        max_to_process = min(len(remaining_filings), 90)
        for i in range(0, max_to_process, chunk_size):
            chunk = remaining_filings[i:i+chunk_size]
            new_chunk_widgets = []
            with ThreadPoolExecutor(max_workers=8) as executor:
                results_gen = executor.map(_extract_one, chunk)
                for w in results_gen:
                    if w and w.get("highlights", {}).get("revenue"):
                        new_chunk_widgets.append(w)

            if new_chunk_widgets:
                with _RESULTS_LOCK:
                    current = list(_RESULTS_CACHE["items"]) if _RESULTS_CACHE["items"] else load_persisted_results()
                    existing_syms = {nw["symbol"] for nw in new_chunk_widgets}
                    combined = deduplicate_results_items(new_chunk_widgets + [w for w in current if w.get("symbol") not in existing_syms])
                    _RESULTS_CACHE["items"] = combined
                    _RESULTS_CACHE["time"] = time.time()
                    save_persisted_results(combined)
    except (RuntimeError, Exception) as e:
        if "interpreter shutdown" not in str(e).lower():
            logger.warning(f"Error during background remaining filings ingestion: {e}")
    finally:
        _IS_BACKGROUND_REFRESHING = False


def refresh_results_sync(batch_size: int = 25, days_back: int = 45) -> List[Dict[str, Any]]:
    """
    Synchronously discovers and ingests new quarterly & half-yearly results disclosures from exchange filings.
    Uses a 45-day lookback window by default so all companies announced in the current quarter/half-year
    are discovered and persisted locally in data/terminal.db.
    """
    global _IS_BACKGROUND_REFRESHING
    try:
        _SINGLE_RESULT_CACHE.clear()

        # 1. Fetch fresh filings from exchanges across the current quarter announcement window
        all_filings = filings_service.get_all_filings(force_refresh=True, days_back=days_back)
        results_filings = [
            f for f in all_filings 
            if f.get("category") == "Financial Results" or any(k in (str(f.get("headline", "")) + " " + str(f.get("details", "")) + " " + str(f.get("desc", ""))).lower() for k in ["financial result", "quarterly result", "unaudited", "outcome of board", "q2", "q1", "q3", "q4"])
        ]

        with _RESULTS_LOCK:
            persisted = list(_RESULTS_CACHE["items"]) if _RESULTS_CACHE["items"] else load_persisted_results()
        
        # Build map of existing symbol -> latest filing date / iso
        existing_filings = {}
        for w in persisted:
            sym = w.get("symbol")
            if sym:
                existing_filings[sym] = str(w.get("filing_date_iso") or w.get("date") or "")

        # Strict replacement rule: results only get replaced when a new result is out
        unseen_filings = []
        for f in results_filings:
            sym = f.get("symbol", "").strip().upper().replace(".NS", "").replace(".BO", "")
            if not sym:
                continue
            raw_dt = f.get("dateTime") or f.get("iso") or f.get("date") or ""
            f_iso = parse_to_iso(raw_dt) if raw_dt else ""
            existing_d = existing_filings.get(sym, "")
            # Only ingest if symbol is brand new, or incoming filing date is strictly newer than stored
            if sym not in existing_filings or (f_iso and f_iso > existing_d):
                unseen_filings.append((sym, f))
                existing_filings[sym] = f_iso

        new_widgets = []
        if unseen_filings:
            batch_to_process = unseen_filings[:batch_size]
            remaining_filings = unseen_filings[batch_size:]

            def _extract_one(item):
                s, meta = item
                try:
                    return extract_widget_for_stock(s, filing_meta=meta)
                except Exception:
                    return None

            with ThreadPoolExecutor(max_workers=10) as executor:
                results_gen = executor.map(_extract_one, batch_to_process)
                for w in results_gen:
                    if w and w.get("highlights", {}).get("revenue"):
                        new_widgets.append(w)

            if new_widgets:
                with _RESULTS_LOCK:
                    existing_syms = {nw["symbol"] for nw in new_widgets}
                    combined = deduplicate_results_items(new_widgets + [w for w in persisted if w.get("symbol") not in existing_syms])
                    _RESULTS_CACHE["items"] = combined
                    _RESULTS_CACHE["time"] = time.time()
                    save_persisted_results(combined)
                    persisted = combined

            # If there are remaining filings to ingest, launch background thread
            if remaining_filings and not _IS_BACKGROUND_REFRESHING:
                _IS_BACKGROUND_REFRESHING = True
                t = threading.Thread(target=_refresh_remaining_worker, args=(remaining_filings,), daemon=True)
                t.start()
        else:
            with _RESULTS_LOCK:
                _RESULTS_CACHE["time"] = time.time()

        return persisted
    except Exception as e:
        logger.error(f"Error during synchronous results refresh: {e}")
        return load_persisted_results()


def _refresh_results_worker():
    """Background worker that rapidly ingests new filing disclosures in parallel without blocking UI."""
    global _IS_BACKGROUND_REFRESHING
    try:
        with _RESULTS_LOCK:
            existing_count = len(_RESULTS_CACHE["items"]) if _RESULTS_CACHE["items"] else len(load_persisted_results())
        lookback_days = 90 if existing_count < 50 else 7
        all_filings = filings_service.get_all_filings(force_refresh=True, days_back=lookback_days)
        results_filings = [
            f for f in all_filings 
            if f.get("category") == "Financial Results" or any(k in (str(f.get("headline", "")) + " " + str(f.get("details", "")) + " " + str(f.get("desc", ""))).lower() for k in ["financial result", "quarterly result", "unaudited", "outcome of board", "q2", "q1", "q3", "q4"])
        ]

        with _RESULTS_LOCK:
            persisted = list(_RESULTS_CACHE["items"]) if _RESULTS_CACHE["items"] else load_persisted_results()
        existing_filings = {}
        for w in persisted:
            sym = w.get("symbol")
            if sym:
                existing_filings[sym] = str(w.get("filing_date_iso") or w.get("date") or "")

        unseen_filings = []
        for f in results_filings:
            sym = f.get("symbol", "").strip().upper().replace(".NS", "").replace(".BO", "")
            if not sym:
                continue
            raw_dt = f.get("dateTime") or f.get("iso") or f.get("date") or ""
            f_iso = parse_to_iso(raw_dt) if raw_dt else ""
            existing_d = existing_filings.get(sym, "")
            if sym not in existing_filings or (f_iso and f_iso > existing_d):
                unseen_filings.append((sym, f))
                existing_filings[sym] = f_iso

        if unseen_filings:
            _refresh_remaining_worker(unseen_filings)
    except Exception as e:
        logger.warning(f"Error during background results ingestion: {e}")
    finally:
        _IS_BACKGROUND_REFRESHING = False


def get_latest_filing_date_for_symbol(symbol: str) -> Optional[float]:
    """Returns epoch timestamp of latest ingested filing for symbol, if any."""
    try:
        clean = symbol.replace(".NS", "").replace(".BO", "").strip().upper()
        with closing(get_db_connection()) as conn:
            cur = conn.cursor()
            cur.execute("SELECT MAX(filing_time) FROM results WHERE symbol = ?", (clean,))
            row = cur.fetchone()
        if row and row[0]:
            from datetime import datetime
            dt = datetime.fromisoformat(str(row[0]).strip())
            return dt.timestamp()
    except Exception:
        pass
    return None


def get_recent_results_widgets(limit: int = 2000, force_refresh: bool = False) -> List[Dict[str, Any]]:
    """
    Returns the latest quarterly results announcements structured into short widget-style cards.
    Loads locally stored results feed for instant retrieval without recomputing every time.
    When force_refresh=True, performs rapid live synchronization and returns fresh results.
    """
    global _IS_BACKGROUND_REFRESHING
    now = time.time()

    # 1. Force refresh: execute rapid synchronous refresh immediately, then queue full background ingestion
    if force_refresh:
        with _RESULTS_LOCK:
            _RESULTS_CACHE["items"] = []
            _RESULTS_CACHE["time"] = 0
        items = refresh_results_sync(batch_size=15)
        if not _IS_BACKGROUND_REFRESHING:
            _IS_BACKGROUND_REFRESHING = True
            threading.Thread(target=_refresh_results_worker, daemon=True).start()
        return items[:limit]

    # 2. Check in-memory cache (Instant < 5ms)
    if _RESULTS_CACHE["items"] and (now - _RESULTS_CACHE["time"]) < 3600:
        return _RESULTS_CACHE["items"][:limit]

    # 3. Check local disk persistence
    prev_cache_time = _RESULTS_CACHE.get("time", 0)
    persisted = load_persisted_results()
    if persisted:
        with _RESULTS_LOCK:
            _RESULTS_CACHE["items"] = persisted
            _RESULTS_CACHE["time"] = now

        # If cache was older than 300s, trigger background sync
        if (now - prev_cache_time) >= 300 and not _IS_BACKGROUND_REFRESHING:
            _IS_BACKGROUND_REFRESHING = True
            t = threading.Thread(target=_refresh_results_worker, daemon=True)
            t.start()

        return persisted[:limit]

    # 4. Cold start with no saved results: synchronously extract EXPANDED_UNIVERSE
    widgets: List[Dict[str, Any]] = []
    seen_symbols = set()
    for sym in EXPANDED_UNIVERSE[:30]:
        try:
            w = extract_widget_for_stock(sym)
            if w and w.get("highlights", {}).get("revenue"):
                widgets.append(w)
                seen_symbols.add(sym)
        except Exception:
            pass

    if widgets:
        with _RESULTS_LOCK:
            _RESULTS_CACHE["items"] = widgets
            _RESULTS_CACHE["time"] = now
            save_persisted_results(widgets)

    return widgets[:limit]


def get_all_listed_quarterly_results(
    quarter: Optional[str] = None,
    sector: Optional[str] = None,
    search: Optional[str] = None,
    min_sales_yoy: Optional[float] = None,
    min_pat_yoy: Optional[float] = None,
    sort_by: str = "filing_date",
    sort_order: str = "desc",
    page: int = 1,
    page_size: int = 50,
    universe: str = "ALL_NSE_EQ"
) -> Dict[str, Any]:
    """
    Returns all listed companies reporting quarterly earnings from SQLite (quarterly_results LEFT JOIN technical_snapshot).
    Supports multi-axis filtering, pagination (50/page), inline CMP & % Change ('TRENT ₹6,420.50 (+2.45%)'),
    and zero synthetic data.
    """
    import math
    init_results_db()
    limit = max(1, min(page_size, 200))
    offset = max(0, (page - 1) * limit)

    with closing(get_db_connection()) as conn:
        cursor = conn.cursor()

        conditions = ["1=1"]
        params: List[Any] = []

        # Universe scoping
        try:
            u_syms = db.get_universe_symbols(conn, universe)
            if u_syms:
                placeholders = ",".join(["?"] * len(u_syms))
                conditions.append(f"q.symbol IN ({placeholders})")
                params.extend(u_syms)
        except Exception as e:
            logger.debug(f"Universe filtering: {e}")

        if quarter and quarter != "ALL":
            conditions.append("(q.quarter_label = ? OR q.quarter = ?)")
            params.extend([quarter, quarter])

        if sector and sector != "ALL":
            conditions.append("s.sector = ?")
            params.append(sector)

        if search:
            s_term = f"%{search.strip().upper()}%"
            conditions.append("(q.symbol LIKE ? OR q.company_name LIKE ? OR q.company LIKE ?)")
            params.extend([s_term, s_term, s_term])

        if min_sales_yoy is not None:
            conditions.append("q.revenue_yoy_pct >= ?")
            params.append(float(min_sales_yoy))

        if min_pat_yoy is not None:
            conditions.append("q.pat_yoy_pct >= ?")
            params.append(float(min_pat_yoy))

        where_clause = " AND ".join(conditions)

        # Count total matching rows
        cursor.execute(f"""
            SELECT COUNT(*) as total
            FROM quarterly_results q
            LEFT JOIN symbols s
              ON s.symbol = COALESCE(
                  (SELECT s2.symbol FROM symbols s2 WHERE s2.symbol IN (q.symbol, q.symbol || '.NS') ORDER BY LENGTH(s2.symbol) ASC LIMIT 1),
                  q.symbol
              )
            LEFT JOIN technical_snapshot t ON q.symbol = t.symbol
            WHERE {where_clause}
        """, params)
        total = cursor.fetchone()["total"]

        # Allowed sort fields
        sort_mapping = {
            "filing_date": "COALESCE(q.filing_date_iso, q.filing_date)",
            "symbol": "q.symbol",
            "revenue": "COALESCE(q.revenue_cr, q.revenue)",
            "revenue_yoy": "q.revenue_yoy_pct",
            "pat": "COALESCE(q.pat_cr, q.pat)",
            "pat_yoy": "q.pat_yoy_pct",
            "eps": "q.eps",
            "cmp": "t.close"
        }
        sort_col = sort_mapping.get(sort_by, "COALESCE(q.filing_date_iso, q.filing_date)")
        direction = "ASC" if sort_order.lower() == "asc" else "DESC"

        query = f"""
            SELECT 
                q.id,
                q.symbol,
                COALESCE(q.company_name, q.company, q.symbol) as company_name,
                COALESCE(q.quarter_label, q.quarter, 'Q2 FY27') as quarter_label,
                q.period_ended,
                COALESCE(q.filing_date_iso, q.filing_date) as filing_date,
                q.result_type,
                COALESCE(q.revenue_cr, q.revenue) as revenue_cr,
                q.revenue_yoy_pct,
                COALESCE(q.pat_cr, q.pat) as pat_cr,
                q.pat_yoy_pct,
                q.eps,
                COALESCE(q.filing_url, q.pdf_url) as filing_url,
                COALESCE(q.exchange, 'NSE') as exchange,
                COALESCE(s.sector, 'Other') as sector,
                s.industry,
                s.segment,
                t.close as cmp,
                t.day_pct
            FROM quarterly_results q
            LEFT JOIN symbols s
              ON s.symbol = COALESCE(
                  (SELECT s2.symbol FROM symbols s2 WHERE s2.symbol IN (q.symbol, q.symbol || '.NS') ORDER BY LENGTH(s2.symbol) ASC LIMIT 1),
                  q.symbol
              )
            LEFT JOIN technical_snapshot t ON q.symbol = t.symbol
            WHERE {where_clause}
            ORDER BY {sort_col} {direction}
            LIMIT ? OFFSET ?
        """
        cursor.execute(query, params + [limit, offset])
        rows = cursor.fetchall()

    results = []
    rows_list = [dict(r) for r in rows]

    # Batch-resolve announcement-day close from market_cache.db daily_bars
    ann_price_map: Dict[str, float] = {}
    bars_by_sym: Dict[str, List[tuple]] = {}
    try:
        import market_data_engine
        syms_to_lookup = sorted({
            str(d.get("symbol") or "").replace(".NS", "").replace(".BO", "").strip().upper()
            for d in rows_list if d.get("symbol") and d.get("filing_date")
        })
        if syms_to_lookup:
            ph = ",".join("?" for _ in syms_to_lookup)
            with closing(market_data_engine.get_db_connection()) as mconn:
                bar_rows = mconn.execute(
                    f"SELECT symbol, bar_date, close FROM daily_bars WHERE symbol IN ({ph}) AND close > 0 ORDER BY bar_date ASC",
                    syms_to_lookup,
                ).fetchall()
            for br in bar_rows:
                bars_by_sym.setdefault(br[0], []).append((br[1], float(br[2])))
            for d in rows_list:
                csym = str(d.get("symbol") or "").replace(".NS", "").replace(".BO", "").strip().upper()
                fdate = str(d.get("filing_date") or "")[:10]
                if not csym or len(fdate) < 10:
                    continue
                for bdate, bclose in bars_by_sym.get(csym, []):
                    if bdate >= fdate:
                        ann_price_map[f"{csym}:{fdate}"] = bclose
                        break
    except Exception as e:
        logger.debug(f"Disclosures announcement price batch lookup: {e}")

    sec_map = _get_canonical_sector_map()
    for d in rows_list:
        csym = str(d.get("symbol") or "").replace(".NS", "").replace(".BO", "").strip().upper()
        if not d.get("sector") or d.get("sector") == "Other":
            d["sector"] = sec_map.get(csym) or d.get("sector") or "Other"
        sym_bars = bars_by_sym.get(csym, [])
        cmp = d.get("cmp")
        if (cmp is None or float(cmp) <= 0) and sym_bars:
            cmp = sym_bars[-1][1]
            d["cmp"] = round(cmp, 2)
        chg = d.get("day_pct") or 0.0
        if cmp:
            chg_sign = "+" if chg >= 0 else ""
            inline_display = f"{d['symbol']} ₹{cmp:,.2f} ({chg_sign}{chg:.2f}%)"
        else:
            inline_display = d["symbol"]
        d["inline_display"] = inline_display

        fdate = str(d.get("filing_date") or "")[:10]
        p_ann = ann_price_map.get(f"{csym}:{fdate}")
        d["price_announce"] = round(p_ann, 2) if p_ann else None
        d["since_announce_pct"] = (
            round(((float(cmp) - p_ann) / p_ann) * 100.0, 2)
            if (p_ann and p_ann > 0 and cmp and float(cmp) > 0)
            else None
        )
        results.append(d)

    total_pages = math.ceil(total / limit) if total > 0 else 1

    return {
        "data": results,
        "meta": {
            "total": total,
            "page": page,
            "page_size": limit,
            "total_pages": total_pages,
            "universe": universe,
            "as_of": datetime.now(IST).isoformat(),
            "source": "quarterly_results (NSE/BSE filings archive)"
        }
    }

"""
Data Service for Indian Stocks.
Extracts comprehensive yfinance data, normalizes into Indian financial standard
(₹ Crores, per-share ₹, Indian comma grouping, % margins),
and formats in authentic institutional financial terminal style using 100% open-source APIs.
"""

import os
import json
import math
import time
import logging
import threading
from pathlib import Path

logger = logging.getLogger(__name__)
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from typing import Dict, Any, List, Optional
import requests
from bs4 import BeautifulSoup
import re
import pandas as pd
import numpy as np
import yfinance as yf

from aliases import COMMON_ALIASES
from peer_data import get_peers_for_stock
from index_service import compute_multi_period_sparklines
from formatter import (
    safe_float,
    format_indian_num,
    format_crores,
    format_inr_price,
    format_percent,
    format_ratio,
)
from search_service import load_nse_master
from shareholding_service import get_stock_shareholding

# In-memory stock details cache (symbol -> (timestamp, data))
_DATA_CACHE: Dict[str, tuple[float, Dict[str, Any]]] = {}
CACHE_TTL = 300  # 5 minutes cache for fast personal browsing

def flush_data_cache(symbol: Optional[str] = None) -> int:
    """Flushes stock details cache for all or a specific symbol."""
    global _DATA_CACHE
    if symbol:
        norm = normalize_symbol(symbol)
        cnt = 0
        if norm in _DATA_CACHE:
            _DATA_CACHE.pop(norm, None)
            cnt += 1
        clean = symbol.strip().upper().replace(".NS", "").replace(".BO", "")
        for k in list(_DATA_CACHE.keys()):
            if clean in k:
                _DATA_CACHE.pop(k, None)
                cnt += 1
        return cnt
    else:
        cnt = len(_DATA_CACHE)
        _DATA_CACHE.clear()
        return cnt

# USD to INR currency rate cache (for ADR/USD-reporting companies like Infosys, HCL Tech)
_USDINR_CACHE = {"rate": 86.5, "timestamp": 0.0}

def get_usdinr_rate() -> float:
    """Returns cached or live USD/INR exchange rate for currency normalization."""
    now = time.time()
    if (now - _USDINR_CACHE["timestamp"]) < 3600:
        return _USDINR_CACHE["rate"]
    try:
        t = yf.Ticker("USDINR=X")
        h = t.history(period="3d")
        if not h.empty:
            rate = float(h["Close"].iloc[-1])
            if 65.0 <= rate <= 110.0:
                _USDINR_CACHE["rate"] = round(rate, 2)
                _USDINR_CACHE["timestamp"] = now
                return _USDINR_CACHE["rate"]
    except Exception:
        pass
    return _USDINR_CACHE["rate"]


# Corporate actions & demerger mappings for ticker changes
TICKER_MIGRATIONS = {
    "GUJGASLTD.NS": "GUJENERGY.NS",
    "GUJGASLTD.BO": "GUJENERGY.NS",
    "GUJGASLTD": "GUJENERGY.NS",
    "GUJGAS.NS": "GUJENERGY.NS",
    "HPCL.NS": "HINDPETRO.NS",
    "HPCL.BO": "HINDPETRO.NS",
    "HPCL": "HINDPETRO.NS",
    "ZOMATO.NS": "ETERNAL.NS",
    "ZOMATO.BO": "ETERNAL.NS",
    "ZOMATO": "ETERNAL.NS",
    "TATAMOTORS.NS": "TMCV.NS",
    "TATAMOTORS.BO": "TMCV.NS",
    "TATAMOTORS": "TMCV.NS",
}


def normalize_symbol(symbol: str) -> str:
    """Ensures Indian stock symbol has .NS or .BO suffix, resolves demerged/renamed tickers, and normalizes exchange series suffixes."""
    sym = symbol.strip().upper()
    if sym in TICKER_MIGRATIONS:
        return TICKER_MIGRATIONS[sym]

    # Check aliases for raw ticker without suffix
    clean_sym = sym.replace(".NS", "").replace(".BO", "")
    if clean_sym in TICKER_MIGRATIONS:
        return TICKER_MIGRATIONS[clean_sym]

    clean_lower = clean_sym.lower()
    if clean_lower in COMMON_ALIASES:
        resolved = COMMON_ALIASES[clean_lower]
        return TICKER_MIGRATIONS.get(resolved, resolved)

    if sym.startswith("^"):
        return sym

    # Strip exchange series suffixes like -SM, -ST, -BE, -BZ, -EQ, -RE, -BL, -IL, -IT
    # Preserves genuine corporate tickers like BAJAJ-AUTO, NAM-INDIA
    clean_ticker = re.sub(r'-(?:SM|ST|BE|BZ|EQ|BL|IL|IT|RE)$', '', clean_sym)
    suffix = ".BO" if sym.endswith(".BO") else ".NS"
    return f"{clean_ticker}{suffix}"


def resolve_peer_symbol(query: str) -> str:
    """
    Resolves any query (ticker, company name, brand) to its proper Indian symbol (.NS or .BO).
    """
    q = query.strip()
    if not q:
        return ""
    upper_q = q.upper()
    if upper_q.endswith(".NS") or upper_q.endswith(".BO"):
        return normalize_symbol(upper_q)
    lower_q = q.lower()
    if lower_q in COMMON_ALIASES:
        return normalize_symbol(COMMON_ALIASES[lower_q])

    # Search master list / aliases
    try:
        from search_service import search_stocks
        results = search_stocks(q, limit=1)
        if results:
            return normalize_symbol(results[0]["symbol"])
    except Exception:
        pass

    return normalize_symbol(f"{upper_q}.NS")


def clean_date_label(col) -> str:
    """Converts a DataFrame column (Timestamp, date, or str) into 'Mar 2024' or '2024-03'."""
    try:
        ts = pd.to_datetime(col)
        return ts.strftime("%b %Y")
    except Exception:
        return str(col)[:10]


def extract_series_value(series: Optional[pd.Series], idx: int) -> Optional[float]:
    """Extracts a numeric float value from a series at position idx."""
    if series is None or idx >= len(series):
        return None
    val = series.iloc[idx]
    if pd.isna(val):
        return None
    try:
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    except Exception:
        return None


def get_first_matching_series(df: pd.DataFrame, possible_keys: List[str]) -> Optional[pd.Series]:
    """Finds first matching row from possible keys in a DataFrame."""
    if df is None or df.empty:
        return None
    for key in possible_keys:
        if key in df.index:
            return df.loc[key]
    return None


def calculate_compounded_segment(ticker_obj, fin: pd.DataFrame, bs: pd.DataFrame) -> Dict[str, Dict[str, str]]:
    """
    Computes compounded growth tables directly from yfinance data:
    1. Compounded Sales Growth (10Y, 5Y, 3Y, TTM)
    2. Compounded Profit Growth (10Y, 5Y, 3Y, TTM)
    3. Stock Price CAGR (10Y, 5Y, 3Y, 1Y)
    4. Return on Equity (10Y, 5Y, 3Y, Last Year)
    """
    results = {
        "sales": {"10y": "-", "5y": "-", "3y": "-", "ttm": "-"},
        "profit": {"10y": "-", "5y": "-", "3y": "-", "ttm": "-"},
        "stock_cagr": {"10y": "-", "5y": "-", "3y": "-", "1y": "-"},
        "roe": {"10y": "-", "5y": "-", "3y": "-", "last": "-"}
    }

    # 1. Stock Price CAGR directly from yfinance historical prices (10-12 years)
    try:
        hist_prices = ticker_obj.history(period="12y")
        if hist_prices is not None and not hist_prices.empty:
            hist_clean = hist_prices.dropna(subset=["Close"])
            if not hist_clean.empty:
                latest_date = hist_clean.index[-1]
                latest_price = float(hist_clean["Close"].iloc[-1])

                for years, key in [(1, "1y"), (3, "3y"), (5, "5y"), (10, "10y")]:
                    target_date = latest_date - pd.DateOffset(years=years)
                    sub = hist_clean[hist_clean.index <= target_date]
                    if not sub.empty:
                        past_price = float(sub["Close"].iloc[-1])
                        if past_price > 0 and latest_price > 0:
                            cagr = ((latest_price / past_price) ** (1.0 / years) - 1.0) * 100
                            results["stock_cagr"][key] = f"{cagr:.1f}%"
    except Exception:
        pass

    # 2. Compounded Sales Growth
    try:
        rev_series = None
        for k in ["Total Revenue", "Operating Revenue"]:
            if fin is not None and k in fin.index:
                rev_series = fin.loc[k].dropna()
                break

        cagr_3 = None
        cagr_5 = None
        if rev_series is not None and len(rev_series) >= 2:
            latest_rev = float(rev_series.iloc[0])
            prev_rev = float(rev_series.iloc[1])
            if prev_rev > 0 and latest_rev > 0:
                ttm_g = ((latest_rev / prev_rev) - 1.0) * 100
                results["sales"]["ttm"] = f"{ttm_g:.1f}%"

            if len(rev_series) >= 4:
                past_3 = float(rev_series.iloc[3])
                if past_3 > 0 and latest_rev > 0:
                    cagr_3 = ((latest_rev / past_3) ** (1.0 / 3) - 1.0) * 100
                    results["sales"]["3y"] = f"{cagr_3:.1f}%"
            elif len(rev_series) >= 2:
                past_n = float(rev_series.iloc[-1])
                n_yrs = len(rev_series) - 1
                if past_n > 0 and latest_rev > 0 and n_yrs > 0:
                    cagr_3 = ((latest_rev / past_n) ** (1.0 / n_yrs) - 1.0) * 100
                    results["sales"]["3y"] = f"{round(cagr_3)}%"

            if len(rev_series) >= 6:
                past_5 = float(rev_series.iloc[5])
                if past_5 > 0 and latest_rev > 0:
                    cagr_5 = ((latest_rev / past_5) ** (1.0 / 5) - 1.0) * 100
                    results["sales"]["5y"] = f"{round(cagr_5)}%"
            elif len(rev_series) >= 5:
                past_5 = float(rev_series.iloc[4])
                if past_5 > 0 and latest_rev > 0:
                    cagr_5 = ((latest_rev / past_5) ** (1.0 / 4) - 1.0) * 100
                    results["sales"]["5y"] = f"{round(cagr_5)}%"

            if len(rev_series) >= 11:
                past_10 = float(rev_series.iloc[10])
                if past_10 > 0 and latest_rev > 0:
                    cagr_10 = ((latest_rev / past_10) ** (1.0 / 10) - 1.0) * 100
                    results["sales"]["10y"] = f"{round(cagr_10)}%"
            elif len(rev_series) >= 10:
                past_10 = float(rev_series.iloc[9])
                if past_10 > 0 and latest_rev > 0:
                    cagr_10 = ((latest_rev / past_10) ** (1.0 / 9) - 1.0) * 100
                    results["sales"]["10y"] = f"{round(cagr_10)}%"
    except Exception:
        pass

    # 3. Compounded Profit Growth
    try:
        ni_series = None
        for k in ["Net Income", "Net Income Common Stockholders"]:
            if fin is not None and k in fin.index:
                ni_series = fin.loc[k].dropna()
                break

        cagr_3_p = None
        cagr_5_p = None
        if ni_series is not None and len(ni_series) >= 2:
            latest_ni = float(ni_series.iloc[0])
            prev_ni = float(ni_series.iloc[1])
            if prev_ni > 0 and latest_ni > 0:
                ttm_pg = ((latest_ni / prev_ni) - 1.0) * 100
                results["profit"]["ttm"] = f"{round(ttm_pg)}%"

            if len(ni_series) >= 4:
                past_3_ni = float(ni_series.iloc[3])
                if past_3_ni > 0 and latest_ni > 0:
                    cagr_3_p = ((latest_ni / past_3_ni) ** (1.0 / 3) - 1.0) * 100
                    results["profit"]["3y"] = f"{round(cagr_3_p)}%"
            elif len(ni_series) >= 2:
                past_n_ni = float(ni_series.iloc[-1])
                n_yrs = len(ni_series) - 1
                if past_n_ni > 0 and latest_ni > 0 and n_yrs > 0:
                    cagr_3_p = ((latest_ni / past_n_ni) ** (1.0 / n_yrs) - 1.0) * 100
                    results["profit"]["3y"] = f"{round(cagr_3_p)}%"

            if len(ni_series) >= 6:
                past_5_ni = float(ni_series.iloc[5])
                if past_5_ni > 0 and latest_ni > 0:
                    cagr_5_p = ((latest_ni / past_5_ni) ** (1.0 / 5) - 1.0) * 100
                    results["profit"]["5y"] = f"{round(cagr_5_p)}%"
            elif len(ni_series) >= 5:
                past_5_ni = float(ni_series.iloc[4])
                if past_5_ni > 0 and latest_ni > 0:
                    cagr_5_p = ((latest_ni / past_5_ni) ** (1.0 / 4) - 1.0) * 100
                    results["profit"]["5y"] = f"{round(cagr_5_p)}%"

            if len(ni_series) >= 11:
                past_10_ni = float(ni_series.iloc[10])
                if past_10_ni > 0 and latest_ni > 0:
                    cagr_10_p = ((latest_ni / past_10_ni) ** (1.0 / 10) - 1.0) * 100
                    results["profit"]["10y"] = f"{round(cagr_10_p)}%"
            elif len(ni_series) >= 10:
                past_10_ni = float(ni_series.iloc[9])
                if past_10_ni > 0 and latest_ni > 0:
                    cagr_10_p = ((latest_ni / past_10_ni) ** (1.0 / 9) - 1.0) * 100
                    results["profit"]["10y"] = f"{round(cagr_10_p)}%"
    except Exception:
        pass

    # 4. Return on Equity (ROE) Trend
    try:
        eq_series = None
        for k in ["Stockholders Equity", "Common Stock Equity", "Total Equity Gross Minority Interest"]:
            if bs is not None and k in bs.index:
                eq_series = bs.loc[k].dropna()
                break

        if ni_series is not None and eq_series is not None:
            roes = []
            for i in range(min(len(ni_series), len(eq_series))):
                ni = ni_series.iloc[i]
                eq = eq_series.iloc[i]
                if ni is not None and eq is not None and eq > 0 and not pd.isna(ni) and not pd.isna(eq):
                    roes.append(float(ni / eq) * 100)

            if roes:
                results["roe"]["last"] = f"{roes[0]:.1f}%"
            if len(roes) >= 3:
                results["roe"]["3y"] = f"{sum(roes[:3]) / 3:.1f}%"
            elif roes:
                results["roe"]["3y"] = f"{sum(roes) / len(roes):.1f}%"

            if len(roes) >= 5:
                results["roe"]["5y"] = f"{sum(roes[:5]) / 5:.1f}%"
            elif roes:
                results["roe"]["5y"] = f"{sum(roes) / len(roes):.1f}%"

            if len(roes) >= 10:
                results["roe"]["10y"] = f"{sum(roes[:10]) / 10:.1f}%"
            elif roes:
                results["roe"]["10y"] = f"{sum(roes) / len(roes):.1f}%"
    except Exception:
        pass

    # Provide alias keys for frontend compatibility
    results["sales_growth"] = results["sales"]
    results["profit_growth"] = results["profit"]
    results["price_cagr"] = results["stock_cagr"]

    return results


def calculate_compounded_growth(series: List[Optional[float]], years: int) -> Optional[float]:
    """Calculates CAGR over a given number of years from a time series (latest first)."""
    if not series or len(series) <= years:
        return None
    latest = series[0]
    past = series[years]
    if latest is None or past is None or past <= 0 or latest <= 0:
        return None
    try:
        cagr = ((latest / past) ** (1.0 / years) - 1.0) * 100
        return round(cagr, 1)
    except Exception:
        return None


def generate_pros_and_cons(info: Dict[str, Any], fin: pd.DataFrame, bs: pd.DataFrame, roe: Optional[float], roce: Optional[float]) -> Dict[str, List[str]]:
    """
    Generates fundamental Pros and Cons based on quantitative criteria.
    """
    pros = []
    cons = []

    # 1. Debt & Leverage
    debt_equity = safe_float(info.get("debtToEquity"))
    total_debt = safe_float(info.get("totalDebt"))
    if debt_equity is not None:
        # yfinance debtToEquity is in % (e.g. 15.2 means 0.152x)
        ratio = debt_equity / 100.0 if debt_equity > 2 else debt_equity
        if ratio < 0.1 or total_debt == 0:
            pros.append("Company is almost debt free.")
        elif ratio < 0.5:
            pros.append(f"Company has maintained a low debt-to-equity ratio ({ratio:.2f}x).")
        elif ratio > 1.5:
            cons.append(f"Company has a high debt to equity ratio ({ratio:.2f}x).")
    elif total_debt == 0:
        pros.append("Company is almost debt free.")

    # 2. Valuation & Book Value
    pb = safe_float(info.get("priceToBook"))
    if pb is not None:
        if pb > 4.0:
            cons.append(f"Stock is trading at {pb:.2f} times its book value.")
        elif pb < 1.0 and pb > 0:
            pros.append(f"Stock is trading at an attractive valuation below book value ({pb:.2f}x BV).")

    pe = safe_float(info.get("trailingPE"))
    if pe is not None:
        if pe > 50:
            cons.append(f"Stock is trading at a high P/E ratio of {pe:.1f}x.")
        elif pe < 15 and pe > 0:
            pros.append(f"Stock is trading at an attractive P/E of {pe:.1f}x.")

    # 3. Dividend
    div_yield = safe_float(info.get("dividendYield"))
    if div_yield is not None:
        # Normalize: if decimal like 0.045, it is 4.5%
        yield_pct = div_yield * 100 if div_yield < 0.2 else div_yield
        if yield_pct >= 2.0:
            pros.append(f"Stock is providing a good dividend yield of {yield_pct:.2f}%.")
        elif yield_pct == 0:
            cons.append("Company has not reported dividend payout in recent periods.")

    # 4. ROE & ROCE track record
    if roe is not None:
        if roe >= 15.0:
            pros.append(f"Company has a healthy Return on Equity (ROE) track record: {roe:.1f}%.")
        elif roe < 8.0 and roe > 0:
            cons.append(f"Company has delivered a low Return on Equity (ROE) of {roe:.1f}%.")
        elif roe < 0:
            cons.append("Company has reported negative Return on Equity (ROE).")

    if roce is not None and roce >= 18.0:
        pros.append(f"Company generates a strong Return on Capital Employed (ROCE) of {roce:.1f}%.")

    # 5. Operating Margins & Profit Growth
    opm = safe_float(info.get("operatingMargins"))
    if opm is not None:
        opm_pct = (opm * 100) if abs(opm) <= 1.0 else opm
        if opm_pct >= 20.0:
            pros.append(f"Company maintains strong operating margins ({opm_pct:.1f}%).")
        elif opm_pct < 5.0:
            cons.append(f"Company has weak operating profit margins ({opm_pct:.1f}%).")

    growth = safe_float(info.get("earningsGrowth"))
    if growth is not None:
        g_pct = growth * 100 if abs(growth) < 5.0 else growth
        if g_pct >= 15.0:
            pros.append(f"Company has delivered good profit growth of {g_pct:.1f}% YoY.")
        elif g_pct < -5.0:
            cons.append(f"Earnings have declined by {abs(g_pct):.1f}% YoY.")

    # 6. Liquidity (Current Ratio / Quick Ratio)
    cr = safe_float(info.get("currentRatio"))
    if cr is not None and cr >= 1.5:
        pros.append(f"Company maintains a comfortable liquidity position (Current Ratio: {cr:.2f}).")

    # 7. Cash Flow Check
    fcf = safe_float(info.get("freeCashflow"))
    if fcf is not None and fcf > 0:
        pros.append(f"Company is generating healthy positive Free Cash Flow ({format_crores(fcf, decimals=0, include_symbol=True)}).")

    # Ensure at least 1-2 default pros/cons if scarce
    if not pros:
        pros.append("Company has maintained regular corporate filings on the exchange.")
    if not cons:
        cons.append("Stock price may be subject to broader market volatility.")

    return {"pros": pros, "cons": cons}


def parse_balance_sheet(bs: pd.DataFrame) -> Dict[str, Any]:
    """
    Parses balance sheet dataframe accurately according to Indian equity standard accounting format:
    Columns are sorted chronologically (past to present).
    Liabilities & Equity:
      1. Equity Capital (Common Stock / Capital Stock)
      2. Reserves (Stockholders Equity - Equity Capital)
      3. Borrowings (Total Debt / Long Term Debt + Short Term Debt)
      4. Other Liabilities (Total Liabilities - Borrowings)
      5. Total Liabilities (Stockholders Equity + Total Liabilities Net Minority Interest)
    Assets:
      6. Fixed Assets (Net PPE)
      7. CWIP (Construction In Progress)
      8. Investments (Investment in Financial Assets / Available For Sale Securities / Other Investments)
      9. Other Assets (Total Assets - Fixed Assets - CWIP - Investments)
      10. Total Assets (Total Assets)
    """
    if bs is None or bs.empty:
        return {"periods": [], "rows": []}

    # Sort columns chronologically (oldest on left, newest on right)
    raw_cols = sorted(list(bs.columns))

    def get_val(keys, col_name):
        for k in keys:
            if k in bs.index:
                s = bs.loc[k]
                v = s.get(col_name) if hasattr(s, "get") else None
                if v is not None and pd.notna(v):
                    return float(v)
        return 0.0

    # Filter out columns where Total Assets is missing or 0
    valid_cols = []
    for c in raw_cols:
        ta = get_val(["Total Assets"], c)
        if ta > 0:
            valid_cols.append(c)

    # Fallback to raw_cols if filter removed everything
    cols = valid_cols if valid_cols else raw_cols
    periods = [clean_date_label(c) for c in cols]

    eq_cap_row, reserves_row, borrowings_row, other_liab_row, total_liab_row = [], [], [], [], []
    fixed_assets_row, cwip_row, invest_row, other_assets_row, total_assets_row = [], [], [], [], []

    for c in cols:
        total_assets = get_val(["Total Assets"], c)
        
        # If the whole column has no assets, mark as unavailable
        if total_assets == 0.0:
            for r in [eq_cap_row, reserves_row, borrowings_row, other_liab_row, total_liab_row,
                      fixed_assets_row, cwip_row, invest_row, other_assets_row, total_assets_row]:
                r.append("-")
            continue

        eq_cap = get_val(["Capital Stock", "Common Stock"], c)
        stockholders_equity = get_val(["Stockholders Equity", "Common Stock Equity"], c)
        if stockholders_equity == 0.0 and eq_cap > 0:
            retained = get_val(["Retained Earnings"], c)
            apic = get_val(["Additional Paid In Capital"], c)
            stockholders_equity = eq_cap + retained + apic

        reserves = max(stockholders_equity - eq_cap, 0.0) if stockholders_equity else get_val(["Retained Earnings"], c)
        borrowings = get_val(["Total Debt", "Long Term Debt And Capital Lease Obligation", "Long Term Debt"], c)
        total_net_liab = get_val(["Total Liabilities Net Minority Interest"], c)
        
        # If total_net_liab is not directly present, liabilities = total_assets - stockholders_equity
        if total_net_liab == 0.0:
            total_net_liab = max(total_assets - stockholders_equity, 0.0)

        other_liab = max(total_net_liab - borrowings, 0.0)
        total_liab_equity = total_assets  # In double-entry balance sheets, Total Assets == Total Liabilities + Equity

        fixed_assets = get_val(["Net PPE", "Gross PPE"], c)
        cwip = get_val(["Construction In Progress"], c)
        investments = get_val([
            "Investmentin Financial Assets", "Available For Sale Securities",
            "Trading Securities", "Other Investments", "Investments And Advances", "Long Term Equity Investment"
        ], c)
        other_assets = max(total_assets - (fixed_assets + cwip + investments), 0.0)

        eq_cap_row.append(format_indian_num(eq_cap / 1e7, decimals=1))
        reserves_row.append(format_indian_num(reserves / 1e7, decimals=1))
        borrowings_row.append(format_indian_num(borrowings / 1e7, decimals=1))
        other_liab_row.append(format_indian_num(other_liab / 1e7, decimals=1))
        total_liab_row.append(format_indian_num(total_liab_equity / 1e7, decimals=1))

        fixed_assets_row.append(format_indian_num(fixed_assets / 1e7, decimals=1))
        cwip_row.append(format_indian_num(cwip / 1e7, decimals=1))
        invest_row.append(format_indian_num(investments / 1e7, decimals=1))
        other_assets_row.append(format_indian_num(other_assets / 1e7, decimals=1))
        total_assets_row.append(format_indian_num(total_assets / 1e7, decimals=1))

    rows = [
        {"metric": "Equity Capital", "values": eq_cap_row, "is_highlight": False},
        {"metric": "Reserves", "values": reserves_row, "is_highlight": False},
        {"metric": "Borrowings", "values": borrowings_row, "is_highlight": False},
        {"metric": "Other Liabilities", "values": other_liab_row, "is_highlight": False},
        {"metric": "Total Liabilities", "values": total_liab_row, "is_highlight": True},
        {"metric": "Fixed Assets", "values": fixed_assets_row, "is_highlight": False},
        {"metric": "CWIP", "values": cwip_row, "is_highlight": False},
        {"metric": "Investments", "values": invest_row, "is_highlight": False},
        {"metric": "Other Assets", "values": other_assets_row, "is_highlight": False},
        {"metric": "Total Assets", "values": total_assets_row, "is_highlight": True},
    ]

    return {"periods": periods, "rows": rows}


def parse_financial_statement(df: pd.DataFrame, metric_definitions: List[tuple], reverse_chronological: bool = False) -> Dict[str, Any]:
    """
    Parses an income statement or cashflow dataframe into standard Indian format in ₹ Crores.
    Columns are sorted chronologically (past to present).
    Reconciles missing fields mathematically (Expenses = Sales - Operating Profit, etc.)
    """
    if df is None or df.empty:
        return {"periods": [], "rows": []}

    # Sort columns chronologically: oldest on left, newest on right
    raw_cols = sorted(list(df.columns))

    # Pre-extract matching series for each label
    cached_series = {}
    for label, keys, is_crores, is_percent in metric_definitions:
        if keys:
            cached_series[label] = get_first_matching_series(df, keys)

    # Filter out columns where all primary metrics are entirely NaN or empty
    valid_cols = []
    s_series_check = cached_series.get("Sales")
    np_series_check = cached_series.get("Net Profit")
    cf_series_check = cached_series.get("Operating Cash Flow")
    for c in raw_cols:
        s_val = s_series_check.get(c) if s_series_check is not None else None
        np_val = np_series_check.get(c) if np_series_check is not None else None
        cf_val = cf_series_check.get(c) if cf_series_check is not None else None
        has_val = False
        for val in [s_val, np_val, cf_val]:
            if val is not None and pd.notna(val):
                try:
                    f = float(val)
                    if not math.isnan(f) and f != 0.0:
                        has_val = True
                        break
                except Exception:
                    pass
        if has_val:
            valid_cols.append(c)

    cols = valid_cols if valid_cols else raw_cols
    periods = [clean_date_label(c) for c in cols]

    # Store computed values per column: { col: { label: float } }
    computed_col_data = {c: {} for c in cols}

    for c in cols:
        def get_series_val(lbl):
            s = cached_series.get(lbl)
            if s is None:
                return None
            v = s.get(c) if hasattr(s, "get") else None
            return float(v) if (v is not None and pd.notna(v)) else None

        sales_val = get_series_val("Sales")
        op_val = get_series_val("Operating Profit")
        exp_val = get_series_val("Expenses")
        oi_val = get_series_val("Other Income") or 0.0
        int_val = get_series_val("Interest") or 0.0
        dep_val = get_series_val("Depreciation") or 0.0
        pbt_val = get_series_val("Profit before tax")
        tax_val = get_series_val("Tax Provision")
        np_val = get_series_val("Net Profit")
        eps_val = get_series_val("EPS in Rs")

        # Mathematical reconciliation of P&L fields
        if sales_val is not None:
            if op_val is not None and exp_val is None:
                exp_val = sales_val - op_val
            elif exp_val is not None and op_val is None:
                op_val = sales_val - exp_val

        # If Operating Profit is still None (e.g. Banks), derive from PBT or Net Profit
        if op_val is None:
            if pbt_val is not None:
                op_val = pbt_val - oi_val + int_val + dep_val
            elif np_val is not None:
                op_val = np_val

        if pbt_val is None and op_val is not None:
            pbt_val = op_val + oi_val - int_val - dep_val

        if pbt_val is not None:
            if np_val is not None and tax_val is None:
                tax_val = max(0.0, pbt_val - np_val)
            elif tax_val is not None and np_val is None:
                np_val = pbt_val - tax_val

        computed_col_data[c] = {
            "Sales": sales_val,
            "Expenses": exp_val,
            "Operating Profit": op_val,
            "Other Income": oi_val,
            "Interest": int_val,
            "Depreciation": dep_val,
            "Profit before tax": pbt_val,
            "Tax Provision": tax_val,
            "Net Profit": np_val,
            "EPS in Rs": eps_val,
        }

    # Now construct the rows according to metric_definitions
    rows = []
    for label, keys, is_crores, is_percent in metric_definitions:
        row_values = []
        raw_numeric_values = []

        for c in cols:
            val_num = None
            if label == "OPM %":
                s = computed_col_data[c].get("Sales")
                op = computed_col_data[c].get("Operating Profit")
                if s is not None and op is not None and s > 0:
                    val_num = (op / s) * 100
            elif label == "Tax %":
                pbt = computed_col_data[c].get("Profit before tax")
                t = computed_col_data[c].get("Tax Provision")
                if pbt and t and pbt > 0:
                    val_num = (t / pbt) * 100
            elif label in computed_col_data[c] and computed_col_data[c][label] is not None:
                val_num = computed_col_data[c][label]
            elif label in cached_series and cached_series[label] is not None:
                s = cached_series[label]
                raw_v = s.get(c) if hasattr(s, "get") else None
                if raw_v is not None and pd.notna(raw_v):
                    val_num = float(raw_v)

            raw_numeric_values.append(val_num)

            if val_num is None:
                formatted_str = "-"
            elif is_crores:
                formatted_str = format_indian_num(val_num / 1e7, decimals=1)
            elif is_percent:
                formatted_str = f"{val_num:.1f}%"
            elif label == "EPS in Rs":
                formatted_str = format_indian_num(val_num, decimals=2)
            else:
                formatted_str = format_indian_num(val_num, decimals=2)

            row_values.append(formatted_str)

        rows.append({
            "metric": label,
            "values": row_values,
            "raw": raw_numeric_values,
            "is_highlight": label in ["Sales", "Operating Profit", "Net Profit", "Total Assets", "Total Liabilities", "Operating Cash Flow"]
        })

    return {"periods": periods, "rows": rows}


def fetch_company_news(symbol: str, company_name: str) -> List[Dict[str, Any]]:
    """
    Fetches latest corporate news for an Indian stock via Google News RSS.
    """
    news_items = []
    clean_name = company_name.replace("Limited", "").replace("Ltd", "").strip()
    ticker = symbol.replace(".NS", "").replace(".BO", "")
    query = f'"{clean_name}" NSE stock'
    encoded_q = urllib.parse.quote(query)
    url = f"https://news.google.com/rss/search?q={encoded_q}&hl=en-IN&gl=IN&ceid=IN:en"

    from market_data_engine import gateway_get
    try:
        resp = gateway_get(url, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}, timeout=8)
        if resp and resp.status_code == 200:
            xml_data = resp.content
            root = ET.fromstring(xml_data)
            items = root.findall(".//item")
            for item in items[:6]:
                title = item.find("title").text if item.find("title") is not None else ""
                link = item.find("link").text if item.find("link") is not None else "#"
                pub_date = item.find("pubDate").text if item.find("pubDate") is not None else ""
                source_elem = item.find("source")
                source = source_elem.text if source_elem is not None else "Financial Media"

                # Clean pubDate (e.g. 'Wed, 28 Oct 2026 12:30:00 GMT' -> '28 Oct 2026')
                if len(pub_date) > 16:
                    pub_date = pub_date[5:16]

                news_items.append({
                    "title": title,
                    "link": link,
                    "publisher": source,
                    "date": pub_date
                })
    except Exception as e:
        # Safe fallback if network error
        pass

    return news_items


from app_paths import get_bundle_path, get_data_path

_SME_FUNDAMENTALS_CACHE = None
_KNOWN_SME_TICKERS = {"PRIZOR", "K2INFRA", "ALPEXSOLAR", "TAC", "CGRAPHICS", "TGL", "DCG", "VIVIDEL"}

_SCREENER_CACHE: Dict[str, Any] = {}
SCREENER_CACHE_FILE = get_data_path("screener_cache.json")

def _load_screener_cache() -> Dict[str, Any]:
    global _SCREENER_CACHE
    if not _SCREENER_CACHE:
        p = SCREENER_CACHE_FILE
        if not p.exists() or p.stat().st_size < 100:
            p_bundle = get_bundle_path("screener_cache.json")
            if p_bundle.exists():
                p = p_bundle
        if p.exists():
            try:
                with open(p, "r", encoding="utf-8") as f:
                    _SCREENER_CACHE = json.load(f)
            except Exception:
                _SCREENER_CACHE = {}
    return _SCREENER_CACHE

_SCREENER_CACHE_LOCK = threading.Lock()

def _write_screener_cache_worker(cache_copy: Dict[str, Any]):
    temp_path = str(SCREENER_CACHE_FILE) + ".tmp"
    try:
        with open(temp_path, "w", encoding="utf-8") as f:
            json.dump(cache_copy, f, ensure_ascii=False)
        os.replace(temp_path, str(SCREENER_CACHE_FILE))
    except Exception:
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except Exception:
                pass

def _save_screener_cache_entry(clean_ticker: str, data: Dict[str, Any]):
    global _SCREENER_CACHE
    with _SCREENER_CACHE_LOCK:
        cache = _load_screener_cache()
        if isinstance(data, dict):
            data["updated_at"] = time.time()
        cache[clean_ticker] = data
        cache_snapshot = dict(cache)
    # Offload large JSON serialization and disk write to background daemon thread
    t = threading.Thread(target=_write_screener_cache_worker, args=(cache_snapshot,), daemon=True)
    t.start()

def ensure_chronological_statement(stmt: Dict[str, Any]) -> Dict[str, Any]:
    """Ensures statement periods and row values are sorted chronologically (oldest on left, newest on right)."""
    if not stmt or not isinstance(stmt, dict) or not stmt.get("periods") or not stmt.get("rows"):
        return stmt
    periods = stmt["periods"]
    def extract_year(p_str):
        nums = re.findall(r'\d{4}', str(p_str))
        return int(nums[0]) if nums else 0

    y_first = extract_year(periods[0])
    y_last = extract_year(periods[-1])
    if y_first > 0 and y_last > 0 and y_first > y_last:
        rev_periods = list(reversed(periods))
        rev_rows = []
        for r in stmt["rows"]:
            r_copy = dict(r)
            if "values" in r_copy and isinstance(r_copy["values"], list):
                r_copy["values"] = list(reversed(r_copy["values"]))
            if "raw" in r_copy and isinstance(r_copy["raw"], list):
                r_copy["raw"] = list(reversed(r_copy["raw"]))
            rev_rows.append(r_copy)
        return {"periods": rev_periods, "rows": rev_rows}
    return stmt

def fetch_screener_financials_full(ticker: str, company_name: str = "") -> Optional[Dict[str, Any]]:
    """
    Scrapes Screener.in for Indian stocks to obtain authentic 10-12 years data:
    - quarterly_results (up to 13 quarters)
    - profit_and_loss (up to 13 years + TTM)
    - balance_sheet (up to 13 years)
    - cash_flows (up to 12 years, chronologically sorted)
    - ratios_table (up to 12 years)
    - shareholding pattern (up to 12 quarters)
    - compounded_growth (Sales, Profit, Stock CAGR, ROE matching Screener 1:1)
    Enforces a 7-day TTL and auto-invalidates if results_service has a newer filing.
    """
    clean_t = ticker.replace(".NS", "").replace(".BO", "").replace("-SM", "").strip().upper()
    cache = _load_screener_cache()
    if clean_t in cache and cache[clean_t].get("compounded_growth"):
        entry = cache[clean_t]
        entry_updated = entry.get("updated_at")
        now = time.time()
        is_stale = False
        # 7-day TTL check
        if entry_updated and (now - float(entry_updated) > 7 * 86400):
            is_stale = True
        # Check if newer filing exists in results_service
        if not is_stale and entry_updated:
            try:
                import results_service
                latest_filing = results_service.get_latest_filing_date_for_symbol(clean_t)
                if latest_filing and latest_filing > float(entry_updated):
                    is_stale = True
            except Exception:
                pass
        if not is_stale:
            return entry

    headers = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)"}
    # Prioritize consolidated statements if available, then standalone
    urls = [
        f"https://www.screener.in/company/{clean_t}/consolidated/",
        f"https://www.screener.in/company/{clean_t}/"
    ]

    # Search Screener search endpoint as resilient fallback if clean_t has a demerged/special URL slug
    from market_data_engine import gateway_get
    try:
        sr = gateway_get(f"https://www.screener.in/api/company/search/?q={urllib.parse.quote(clean_t)}", headers=headers, timeout=5)
        hits = sr.json() if (sr and sr.status_code == 200) else []
        if not hits and company_name:
            clean_name = re.sub(r'(?i)\b(ltd|limited|corp|corporation|inc)\b', '', company_name).strip()
            sr2 = gateway_get(f"https://www.screener.in/api/company/search/?q={urllib.parse.quote(clean_name)}", headers=headers, timeout=5)
            if sr2 and sr2.status_code == 200:
                hits = sr2.json()
        if hits and isinstance(hits, list) and len(hits) > 0:
            rel_url = hits[0].get("url")
            if rel_url:
                full_url = f"https://www.screener.in{rel_url}"
                if full_url not in urls:
                    urls.append(full_url)
    except Exception:
        pass

    for url in urls:
        try:
            r = gateway_get(url, headers=headers, timeout=6)
            if not r or r.status_code != 200:
                continue

            soup = BeautifulSoup(r.text, "html.parser")
            data = {}

            # 1. Parse all primary financial tables
            sec_map = [
                ("quarters", "quarterly_results"),
                ("profit-loss", "profit_and_loss"),
                ("balance-sheet", "balance_sheet"),
                ("cash-flow", "cash_flows"),
                ("ratios", "ratios_table"),
                ("shareholding", "shareholding")
            ]
            for sec_id, key in sec_map:
                sec = soup.find("section", id=sec_id)
                if not sec:
                    continue
                tbl = sec.find("table")
                if not tbl:
                    continue
                thead = tbl.find("thead")
                th_elems = thead.find_all("th") if thead else []
                periods = [th.text.strip() for th in th_elems[1:] if th.text.strip() and th.text.strip() != "Raw PDF"]

                tbody = tbl.find("tbody")
                if not tbody:
                    continue
                rows = []
                for tr in tbody.find_all("tr"):
                    tds = tr.find_all(["td", "th"])
                    if not tds:
                        continue
                    metric_raw = tds[0].text.strip()
                    metric_clean = re.sub(r"[\+\s]+", " ", metric_raw).strip()
                    if "Raw PDF" in metric_clean or "YoY" in metric_clean:
                        continue
                    vals = []
                    raw_vals = []
                    for td in tds[1:len(periods)+1]:
                        txt = td.text.strip()
                        vals.append(txt)
                        raw_vals.append(safe_float(txt))

                    is_hl = metric_clean in [
                        "Sales", "Operating Profit", "Net Profit", "Revenue",
                        "Total Assets", "Cash from Operating Activity", "ROCE %", "Promoters"
                    ]
                    is_bold = is_hl or "Total" in metric_clean
                    rows.append({
                        "metric": metric_clean,
                        "name": metric_clean,
                        "values": vals,
                        "raw": raw_vals,
                        "is_bold": is_bold,
                        "is_highlight": is_hl
                    })

                if periods and rows:
                    data[key] = ensure_chronological_statement({"periods": periods, "rows": rows})

            # 2. Parse ranges-table for Compounded Growth
            ranges = soup.find_all("table", class_="ranges-table")
            compounded = {
                "sales": {"10y": "-", "5y": "-", "3y": "-", "ttm": "-"},
                "profit": {"10y": "-", "5y": "-", "3y": "-", "ttm": "-"},
                "stock_cagr": {"10y": "-", "5y": "-", "3y": "-", "1y": "-"},
                "roe": {"10y": "-", "5y": "-", "3y": "-", "last": "-"}
            }
            for tbl in ranges:
                th = tbl.find("th")
                title = th.text.strip().lower() if th else ""
                k = None
                if "sales" in title: k = "sales"
                elif "profit" in title: k = "profit"
                elif "stock" in title or "cagr" in title: k = "stock_cagr"
                elif "roe" in title or "equity" in title: k = "roe"

                if k:
                    for tr in tbl.find_all("tr"):
                        tds = tr.find_all("td")
                        if len(tds) >= 2:
                            plabel = tds[0].text.strip().lower()
                            vstr = tds[1].text.strip()
                            if "10" in plabel: compounded[k]["10y"] = vstr
                            elif "5" in plabel: compounded[k]["5y"] = vstr
                            elif "3" in plabel: compounded[k]["3y"] = vstr
                            elif "ttm" in plabel: compounded[k]["ttm"] = vstr
                            elif "1 year" in plabel or "1y" in plabel: compounded[k]["1y"] = vstr
                            elif "last" in plabel: compounded[k]["last"] = vstr
            data["compounded_growth"] = compounded

            # 3. Shareholding slices for donut chart
            if "shareholding" in data and data["shareholding"]["rows"]:
                sh_rows = data["shareholding"]["rows"]
                sh_periods = data["shareholding"]["periods"]
                slices = []
                color_map = {
                    "promoters": "#2563eb",
                    "fiis": "#10b981",
                    "diis": "#8b5cf6",
                    "government": "#64748b",
                    "public": "#f59e0b",
                    "others": "#ec4899"
                }
                for r in sh_rows:
                    m_lower = r["metric"].lower()
                    if m_lower in color_map and r["values"]:
                        last_val_str = r["values"][-1].replace("%", "").strip()
                        try:
                            pct_val = float(last_val_str)
                            if pct_val > 0:
                                slices.append({
                                    "label": r["metric"],
                                    "percent": f"{pct_val:.2f}",
                                    "color": color_map[m_lower]
                                })
                        except Exception:
                            pass
                data["shareholding"]["slices"] = slices
                data["shareholding"]["quarters"] = sh_periods

            if data and data.get("quarterly_results"):
                _save_screener_cache_entry(clean_t, data)
                return data

        except Exception as e:
            logger.debug(f"Screener scrape error for {clean_t} at {url}: {e}")

    return None

def fetch_screener_financials_fallback(ticker: str) -> Optional[Dict[str, Any]]:
    """Legacy alias routing to full screener parser."""
    return fetch_screener_financials_full(ticker)

def _load_sme_fundamentals() -> Dict[str, Any]:
    global _SME_FUNDAMENTALS_CACHE
    if _SME_FUNDAMENTALS_CACHE is None:
        p = get_bundle_path("sme_fundamentals.json")
        if p.exists():
            try:
                with open(p, "r", encoding="utf-8") as f:
                    _SME_FUNDAMENTALS_CACHE = json.load(f)
            except Exception:
                _SME_FUNDAMENTALS_CACHE = {}
        else:
            _SME_FUNDAMENTALS_CACHE = {}
    return _SME_FUNDAMENTALS_CACHE


# NIFTY 50 and Midcap 100 benchmark classifications
NIFTY_50_TICKERS = {
    "ADANIENT", "ADANIPORTS", "APOLLOHOSP", "ASIANPAINT", "AXISBANK", "BAJAJ-AUTO", "BAJFINANCE", "BAJAJFINSV",
    "BPCL", "BHARTIARTL", "BRITANNIA", "CIPLA", "COALINDIA", "DIVISLAB", "DRREDDY", "EICHERMOT", "GRASIM",
    "HCLTECH", "HDFCBANK", "HDFCLIFE", "HEROMOTOCO", "HINDALCO", "HINDUNILVR", "ICICIBANK", "ITC", "INDUSINDBK",
    "INFY", "JSWSTEEL", "KOTAKBANK", "LT", "LTIM", "M&M", "MARUTI", "NTPC", "NESTLEIND", "ONGC", "POWERGRID",
    "RELIANCE", "SBILIFE", "SHRIRAMFIN", "SBIN", "SUNPHARMA", "TCS", "TATACONSUM", "TATAMOTORS", "TATASTEEL",
    "TECHM", "TITAN", "ULTRACEMCO", "WIPRO"
}

_MIDCAP_100_SET = None


def _get_midcap_100_set() -> set:
    global _MIDCAP_100_SET
    if _MIDCAP_100_SET is not None:
        return _MIDCAP_100_SET
    _MIDCAP_100_SET = set()
    try:
        from app_paths import get_data_path
        p = get_data_path("ind_niftymidcap100list.csv")
        if p.exists():
            df = pd.read_csv(p)
            if "Symbol" in df.columns:
                _MIDCAP_100_SET = set(df["Symbol"].astype(str).str.strip().str.upper())
    except Exception:
        pass
    if not _MIDCAP_100_SET:
        _MIDCAP_100_SET = {"PERSISTENT", "COFORGE", "FEDERALBNK", "POLYCAB", "DIXON", "TRENT", "MPHASIS"}
    return _MIDCAP_100_SET


def get_stock_benchmark(symbol: str) -> str:
    """
    Determines primary benchmark for a stock:
    - 'NSE SME EMERGE' for SME equities (-SM series or KNOWN_SME_TICKERS)
    - 'NIFTY 50' for NIFTY 50 large-cap constituents
    - 'NIFTY MIDCAP 100' for Midcap 100 constituents
    - 'NIFTY 500' for broader equities
    """
    if not symbol:
        return "NIFTY 500"
    clean = symbol.upper().replace(".NS", "").replace(".BO", "").strip()

    # Check SME
    try:
        from quote_service import KNOWN_SME_TICKERS
        if clean in KNOWN_SME_TICKERS or clean.endswith("-SM") or clean.endswith("-ST"):
            return "NSE SME EMERGE"
    except Exception:
        pass
    if clean in {"PRIZOR", "WOMANCART", "ALPEXSOLAR", "TAC", "CGRAPHICS", "VIVIDEL"}:
        return "NSE SME EMERGE"

    if clean in NIFTY_50_TICKERS:
        return "NIFTY 50"

    midcaps = _get_midcap_100_set()
    if clean in midcaps:
        return "NIFTY MIDCAP 100"

    return "NIFTY 500"


def _overlay_canonical_live_price(data: Dict[str, Any], symbol: str) -> Dict[str, Any]:
    """Overlays fresh canonical live price, change, volume, high, low into stock detail dict."""
    if not isinstance(data, dict):
        return data
    try:
        import quote_service
        lq = quote_service.get_canonical_price_info(symbol, fetch_network=False)
        if not lq or not lq.get("cmp"):
            return data

        cmp = float(lq["cmp"])
        p = data.setdefault("price", {})
        prev_close = float(lq.get("prev_close") or (p.get("previousClose") or cmp))
        change = float(lq.get("change")) if lq.get("change") is not None else (cmp - prev_close)
        change_pct = float(lq.get("change_pct")) if lq.get("change_pct") is not None else ((change / prev_close) * 100 if prev_close else 0.0)

        p["cmp"] = cmp
        p["cmp_formatted"] = format_inr_price(cmp)
        p["previousClose"] = prev_close
        p["change"] = round(change, 2)
        p["change_formatted"] = ("+" if change > 0 else "") + format_indian_num(change, decimals=2)
        p["changePercent"] = round(change_pct, 2)
        p["changePercent_formatted"] = ("+" if change_pct > 0 else "") + f"{change_pct:.2f}%"
        p["is_positive"] = change >= 0

        if lq.get("day_high") is not None:
            p["dayHigh"] = float(lq["day_high"])
            p["dayHigh_formatted"] = format_inr_price(lq["day_high"])
        if lq.get("day_low") is not None:
            p["dayLow"] = float(lq["day_low"])
            p["dayLow_formatted"] = format_inr_price(lq["day_low"])
        if lq.get("volume") is not None:
            p["volume"] = int(lq["volume"])
            p["volume_formatted"] = format_indian_num(lq["volume"], decimals=0)

        r = data.setdefault("ratios", {})
        r["currentPrice"] = cmp
        r["currentPrice_formatted"] = format_inr_price(cmp)

        bv = safe_float(r.get("bookValue"))
        if bv and bv > 0:
            r["priceToBook"] = round(cmp / bv, 2)
            r["priceToBook_formatted"] = format_ratio(r["priceToBook"])
    except Exception:
        pass
    return data


def get_stock_details(symbol: str, force_refresh: bool = False) -> Dict[str, Any]:
    """
    Fetches full fundamental dataset for an Indian stock powered by open-source yfinance.
    """
    norm_symbol = normalize_symbol(symbol)
    now = time.time()

    ticker = norm_symbol.replace(".NS", "").replace(".BO", "")
    sme_registry = _load_sme_fundamentals()
    sme_data = (
        sme_registry.get(norm_symbol)
        or sme_registry.get(norm_symbol.replace("-SM", ""))
        or sme_registry.get(norm_symbol.replace(".NS", "-SM.NS"))
        or sme_registry.get(ticker)
        or sme_registry.get(ticker.replace("-SM", ""))
    )

    import quote_service
    is_mkt_open = quote_service.is_indian_market_open()
    effective_data_ttl = CACHE_TTL if is_mkt_open else 86400.0

    if not force_refresh and norm_symbol in _DATA_CACHE:
        cache_time, cached_data = _DATA_CACHE[norm_symbol]
        if now - cache_time < effective_data_ttl:
            if "quant_matrix" not in cached_data or not cached_data.get("quant_matrix"):
                try:
                    import quant_service
                    cached_data["quant_matrix"] = quant_service.compute_quant_matrix(cached_data)
                except Exception:
                    pass
            if sme_data and "peer_symbols" in sme_data:
                cached_data["peer_symbols"] = sme_data["peer_symbols"]
            else:
                sec = cached_data.get("profile", {}).get("sector", "")
                ind = cached_data.get("profile", {}).get("industry", "")
                cached_data["peer_symbols"] = get_peers_for_stock(norm_symbol, sec, ind)
            return _overlay_canonical_live_price(cached_data, norm_symbol)

    t = yf.Ticker(norm_symbol)
    try:
        info = t.info or {}
    except Exception:
        info = {}

    # Check for SME or series ticker counterpart (e.g. TICKER-SM.NS)
    # Yahoo Finance stores live quotes under -SM.NS for SME stocks, but financials and history under .NS
    info_sm = {}
    t_sm = None
    if norm_symbol.endswith(".NS"):
        clean_raw = symbol.strip().upper().replace(".NS", "").replace(".BO", "")
        # Probe -SM if symbol had -SM, or quoteType is MUTUALFUND (Yahoo unmanaged clean ticker), or regularMarketPrice is missing/stale
        if clean_raw.endswith("-SM") or info.get("quoteType") == "MUTUALFUND" or not info.get("regularMarketPrice") or sme_data:
            try:
                t_cand = yf.Ticker(f"{ticker}-SM.NS")
                i_cand = t_cand.info or {}
                if i_cand.get("regularMarketPrice") or i_cand.get("shortName"):
                    t_sm = t_cand
                    info_sm = i_cand
            except Exception:
                pass

    # Extract basic profile
    raw_name = info_sm.get("shortName") or info_sm.get("longName") or info.get("longName") or info.get("shortName")
    if (not raw_name or raw_name == norm_symbol) and sme_data:
        raw_name = sme_data.get("name")
    if not raw_name or raw_name == norm_symbol:
        stocks = load_nse_master()
        for s in stocks:
            if s.get("ticker", "").upper() == ticker or s.get("symbol", "").upper() == norm_symbol:
                raw_name = s.get("name")
                break
    raw_name = raw_name or norm_symbol

    exchange = "BSE" if norm_symbol.endswith(".BO") else "NSE"

    # Fetch 2y history
    hist_stock = t.history(period="2y")
    if hist_stock is not None:
        hist_stock = hist_stock.dropna(subset=["Close"])

    # Fallback to counterpart exchange if history is sparse (< 15 trading days)
    if hist_stock is None or len(hist_stock) < 15:
        try:
            alt_sym = norm_symbol.replace(".BO", ".NS") if norm_symbol.endswith(".BO") else (norm_symbol.replace(".NS", ".BO") if norm_symbol.endswith(".NS") else f"{norm_symbol}.NS")
            t_alt = yf.Ticker(alt_sym)
            h_alt = t_alt.history(period="2y")
            if h_alt is not None and not h_alt.empty:
                h_alt = h_alt.dropna(subset=["Close"])
                if len(h_alt) >= 15:
                    hist_stock = h_alt
        except Exception as e:
            logger.warning(f"Counterpart history fallback for {norm_symbol} failed: {e}")

    # If t_sm has recent sessions, merge them
    if t_sm:
        try:
            h_sm = t_sm.history(period="5d")
            if h_sm is not None and not h_sm.empty:
                h_sm = h_sm.dropna(subset=["Close"])
                if not h_sm.empty and (hist_stock is None or hist_stock.empty or h_sm.index[-1] > hist_stock.index[-1]):
                    hist_stock = pd.concat([hist_stock, h_sm]) if (hist_stock is not None and not hist_stock.empty) else h_sm
                    hist_stock = hist_stock[~hist_stock.index.duplicated(keep="last")].sort_index()
        except Exception:
            pass

    hist_last_close = float(hist_stock["Close"].iloc[-1]) if (hist_stock is not None and not hist_stock.empty) else None
    hist_prev_close = float(hist_stock["Close"].iloc[-2]) if (hist_stock is not None and len(hist_stock) >= 2) else None

    # Per-share prices: prioritize live series price or latest historical close over stale listing price
    cmp = safe_float(info_sm.get("regularMarketPrice") or info.get("currentPrice") or info.get("regularMarketPrice"))
    prev_close = safe_float(info_sm.get("previousClose") or info.get("previousClose") or info.get("regularMarketPreviousClose"))

    canonical_change = None
    canonical_change_pct = None
    try:
        import quote_service
        lq = quote_service.get_canonical_price_info(norm_symbol, fetch_network=True)
        if lq and lq.get("cmp"):
            cmp = float(lq["cmp"])
            if lq.get("prev_close"):
                prev_close = float(lq["prev_close"])
            if lq.get("change") is not None:
                canonical_change = float(lq["change"])
            if lq.get("change_pct") is not None:
                canonical_change_pct = float(lq["change_pct"])
    except Exception:
        pass

    if hist_last_close and (cmp is None or cmp <= 0):
        cmp = hist_last_close
    if hist_prev_close and (prev_close is None or prev_close <= 0 or (abs(prev_close - cmp) < 1e-4 and hist_prev_close != cmp)):
        prev_close = hist_prev_close

    if cmp and prev_close and prev_close > 0:
        if canonical_change is not None:
            change_rs = canonical_change
            change_pct = canonical_change_pct if canonical_change_pct is not None else ((change_rs / prev_close) * 100)
        else:
            change_rs = cmp - prev_close
            change_pct = (change_rs / prev_close) * 100
    else:
        change_rs = None
        change_pct = None

    # Calculate 1-Week, 1-Month percentage movements and multi-period sparklines & TheWrap TA
    week_pct = None
    month_pct = None
    stock_sparklines = {"1m": [], "3m": [], "6m": [], "12m": []}
    thewrap_data = None
    try:
        if hist_stock is not None and not hist_stock.empty and "Close" in hist_stock:
            s_close = hist_stock["Close"].dropna()
            stock_sparklines = compute_multi_period_sparklines(s_close.tolist())
            stk_sec = info.get("sector") or (sme_data.get("sector") if sme_data else "") or ""
            stk_ind = info.get("industry") or (sme_data.get("industry") if sme_data else "") or ""
            stk_raw_mcap = safe_float(info.get("marketCap")) or 0.0
            stk_mcap_cr = (stk_raw_mcap / 1e7) if stk_raw_mcap > 0 else (safe_float(sme_data.get("mcap_cr")) if sme_data else 0.0)
            thewrap_data = compute_thewrap_and_stage(
                hist_stock, cmp,
                symbol=norm_symbol,
                mcap_cr=stk_mcap_cr,
                sector=stk_sec,
                industry=stk_ind
            )
            if len(s_close) >= 2:
                idx_w = -6 if len(s_close) >= 6 else 0
                pw = float(s_close.iloc[idx_w])
                if pw > 0 and cmp:
                    week_pct = round(((cmp - pw) / pw) * 100, 2)
                idx_m = -22 if len(s_close) >= 22 else 0
                pm = float(s_close.iloc[idx_m])
                if pm > 0 and cmp:
                    month_pct = round(((cmp - pm) / pm) * 100, 2)
    except Exception as e:
        logger.warning(f"Error computing thewrap for {norm_symbol}: {e}")

    # Ensure robust fallback if sparklines are empty (< 2 points)
    if not stock_sparklines.get("1m") or len(stock_sparklines.get("1m", [])) < 2:
        clean_key = norm_symbol.replace(".NS", "").replace(".BO", "")
        for cache_fn in ["index_cache_BSE-500.json", "index_cache_BSE-100.json", "closing_breadth_cache.json"]:
            cp = get_data_path(cache_fn)
            if cp.exists():
                try:
                    with open(cp, "r") as cf:
                        c_data = json.load(cf)
                        const_list = c_data.get("data", {}).get("constituents", []) or c_data.get("drilldowns", {}).get("all_constituents", [])
                        for item in const_list:
                            if item.get("cleanSymbol") == clean_key or item.get("symbol") in (norm_symbol, clean_key):
                                cached_sp = item.get("sparklines")
                                if cached_sp and cached_sp.get("1m") and len(cached_sp["1m"]) >= 2:
                                    stock_sparklines = cached_sp
                                    break
                                elif item.get("sparkline") and len(item["sparkline"]) >= 2:
                                    pts = item["sparkline"]
                                    stock_sparklines = {"1m": pts, "3m": pts, "6m": pts, "12m": pts}
                                    break
                        if stock_sparklines.get("1m") and len(stock_sparklines["1m"]) >= 2:
                            break
                except Exception:
                    pass

        # Final defensive fallback: flat trend at current cmp so frontend never breaks
        if (not stock_sparklines.get("1m") or len(stock_sparklines.get("1m", [])) < 2) and cmp and cmp > 0:
            flat_pts = [round(float(cmp), 2)] * 15
            stock_sparklines = {"1m": flat_pts, "3m": flat_pts, "6m": flat_pts, "12m": flat_pts}

    if thewrap_data is None:
        stk_sec = info.get("sector") or (sme_data.get("sector") if sme_data else "") or ""
        stk_ind = info.get("industry") or (sme_data.get("industry") if sme_data else "") or ""
        stk_raw_mcap = safe_float(info.get("marketCap")) or 0.0
        stk_mcap_cr = (stk_raw_mcap / 1e7) if stk_raw_mcap > 0 else (safe_float(sme_data.get("mcap_cr")) if sme_data else 0.0)
        thewrap_data = compute_thewrap_and_stage(None, cmp, symbol=norm_symbol, mcap_cr=stk_mcap_cr, sector=stk_sec, industry=stk_ind)

    # Key Valuation and Performance Ratios
    raw_info_price = safe_float(info.get("regularMarketPrice"))
    price_was_corrected = bool(raw_info_price and cmp and abs(cmp - raw_info_price) / raw_info_price > 0.2)

    shares = safe_float(info.get("sharesOutstanding") or info.get("impliedSharesOutstanding"))
    if price_was_corrected and shares and cmp:
        market_cap = shares * cmp
    else:
        market_cap = safe_float(info.get("marketCap")) or safe_float(info_sm.get("marketCap"))
        if not market_cap and shares and cmp:
            market_cap = shares * cmp

    high_52 = safe_float(info.get("fiftyTwoWeekHigh"))
    low_52 = safe_float(info.get("fiftyTwoWeekLow"))
    if hist_stock is not None and not hist_stock.empty:
        if not high_52 or (cmp and cmp > high_52):
            high_52 = float(hist_stock["Close"].max())
        if not low_52 or (cmp and cmp < low_52):
            low_52 = float(hist_stock["Close"].min())

    eps_ttm = safe_float(info.get("epsTrailingTwelveMonths"))
    if price_was_corrected and cmp and eps_ttm and eps_ttm > 0:
        trailing_pe = round(cmp / eps_ttm, 2)
    else:
        trailing_pe = safe_float(info.get("trailingPE")) or safe_float(info_sm.get("trailingPE"))
        if not trailing_pe and cmp and eps_ttm and eps_ttm > 0:
            trailing_pe = round(cmp / eps_ttm, 2)

    forward_pe = safe_float(info.get("forwardPE"))
    book_value = safe_float(info.get("bookValue")) or safe_float(info_sm.get("bookValue"))
    if price_was_corrected and cmp and book_value and book_value > 0:
        pb = round(cmp / book_value, 2)
    else:
        pb = safe_float(info.get("priceToBook")) or safe_float(info_sm.get("priceToBook"))
        if not pb and cmp and book_value and book_value > 0:
            pb = round(cmp / book_value, 2)
    div_yield = safe_float(info.get("dividendYield"))
    if div_yield is not None and div_yield < 0.2:
        div_yield_pct = div_yield * 100
    else:
        div_yield_pct = div_yield

    ev = safe_float(info.get("enterpriseValue"))
    ev_ebitda = safe_float(info.get("enterpriseToEbitda"))
    debt_equity = safe_float(info.get("debtToEquity"))
    debt_equity_ratio = (debt_equity / 100.0) if (debt_equity and debt_equity > 2) else debt_equity
    opm = safe_float(info.get("operatingMargins"))
    opm_pct = (opm * 100) if (opm is not None and abs(opm) <= 1.0) else opm
    npm = safe_float(info.get("profitMargins"))
    npm_pct = (npm * 100) if (npm is not None and abs(npm) <= 1.0) else npm

    # If SME or new listing data available, enrich missing valuation metrics
    if sme_data:
        if not market_cap:
            sh = sme_data.get("shares_outstanding")
            market_cap = (sh * cmp) if (sh and cmp) else sme_data.get("marketCap")
        if not book_value:
            book_value = safe_float(sme_data.get("bookValue"))
        if not trailing_pe:
            trailing_pe = safe_float(sme_data.get("stockPE"))
        if not pb and book_value and cmp:
            pb = round(cmp / book_value, 2)
        elif not pb:
            pb = safe_float(sme_data.get("priceToBook"))
        if not debt_equity_ratio and sme_data.get("debtToEquity") is not None:
            debt_equity_ratio = safe_float(sme_data.get("debtToEquity"))
        if not opm_pct and sme_data.get("opm") is not None:
            opm_pct = safe_float(sme_data.get("opm"))
        if not ev_ebitda and sme_data.get("evToEbitda") is not None:
            ev_ebitda = safe_float(sme_data.get("evToEbitda"))

    # Financial Dataframes
    try:
        fin = t.financials
        q_fin = t.quarterly_financials
        bs = t.balance_sheet
        q_bs = t.quarterly_balance_sheet
        cf = t.cashflow
        q_cf = t.quarterly_cashflow
    except Exception:
        fin = q_fin = bs = q_bs = cf = q_cf = None

    # Check if reported in USD and normalize to INR (e.g. Infosys, HCL Tech)
    is_usd = (info.get("financialCurrency") == "USD")
    if is_usd:
        usd_rate = get_usdinr_rate()
        if fin is not None and not fin.empty: fin = fin * usd_rate
        if q_fin is not None and not q_fin.empty: q_fin = q_fin * usd_rate
        if bs is not None and not bs.empty: bs = bs * usd_rate
        if q_bs is not None and not q_bs.empty: q_bs = q_bs * usd_rate
        if cf is not None and not cf.empty: cf = cf * usd_rate
        if q_cf is not None and not q_cf.empty: q_cf = q_cf * usd_rate

    # Calculate YoY Quarterly Sales & Profit Variations
    qtr_sales_var = None
    qtr_profit_var = None
    if q_fin is not None and not q_fin.empty:
        rev_s = get_first_matching_series(q_fin, ["Total Revenue", "Operating Revenue"])
        ni_s = get_first_matching_series(q_fin, ["Net Income", "Net Income Common Stockholders"])

        if rev_s is not None and not rev_s.empty:
            valid_revs = rev_s.dropna()
            if len(valid_revs) >= 2:
                latest = float(valid_revs.iloc[0])
                prior = float(valid_revs.iloc[4]) if len(valid_revs) >= 5 else float(valid_revs.iloc[1])
                if prior > 0:
                    qtr_sales_var = round(((latest - prior) / prior) * 100, 1)

        if ni_s is not None and not ni_s.empty:
            valid_nis = ni_s.dropna()
            if len(valid_nis) >= 2:
                latest = float(valid_nis.iloc[0])
                prior = float(valid_nis.iloc[4]) if len(valid_nis) >= 5 else float(valid_nis.iloc[1])
                if prior != 0:
                    qtr_profit_var = round(((latest - prior) / abs(prior)) * 100, 1)

    def format_var_pct(val: Optional[float]) -> str:
        if val is None:
            return "-"
        prefix = "+" if val > 0 else ""
        return f"{prefix}{val:.1f}%"

    # Calculate ROE & ROCE directly from balance sheet & P&L if missing or verify
    computed_roe = None
    computed_roce = None
    face_value = safe_float(info.get("faceValue") or 10.0)

    try:
        if bs is not None and not bs.empty and fin is not None and not fin.empty:
            net_income_s = get_first_matching_series(fin, ["Net Income", "Net Income Common Stockholders"])
            equity_s = get_first_matching_series(bs, ["Stockholders Equity", "Common Stock Equity", "Total Equity Gross Minority Interest"])
            ebit_s = get_first_matching_series(fin, ["EBIT", "Operating Income"])
            tot_assets_s = get_first_matching_series(bs, ["Total Assets"])
            curr_liab_s = get_first_matching_series(bs, ["Current Liabilities"])

            ni = extract_series_value(net_income_s, 0)
            eq = extract_series_value(equity_s, 0)
            ebit = extract_series_value(ebit_s, 0)
            assets = extract_series_value(tot_assets_s, 0)
            liab = extract_series_value(curr_liab_s, 0)

            if ni is not None and eq is not None and eq > 0:
                computed_roe = (ni / eq) * 100

            if ebit is not None and assets is not None and liab is not None:
                cap_employed = assets - liab
                if cap_employed > 0:
                    computed_roce = (ebit / cap_employed) * 100
    except Exception as e:
        pass

    # Use info ROE if available, else computed
    info_roe = safe_float(info.get("returnOnEquity"))
    if info_roe is not None:
        roe = info_roe * 100 if abs(info_roe) < 1.0 else info_roe
    else:
        roe = computed_roe

    roce = computed_roce

    # Fallback from SME registry if missing
    if (roe is None or roe == 0) and sme_data and sme_data.get("roe") is not None:
        roe = safe_float(sme_data.get("roe"))
    if (roce is None or roce == 0) and sme_data and sme_data.get("roce") is not None:
        roce = safe_float(sme_data.get("roce"))
    if not face_value and sme_data and sme_data.get("faceValue") is not None:
        face_value = safe_float(sme_data.get("faceValue"))

    if qtr_sales_var is None and sme_data and "quarterly_results" in sme_data:
        try:
            q_rows = sme_data["quarterly_results"].get("rows", [])
            for r in q_rows:
                if r.get("metric") == "Sales" and len(r.get("values", [])) >= 3:
                    vals = [float(v) for v in r["values"]]
                    if len(vals) >= 3 and vals[-3] > 0:
                        qtr_sales_var = round(((vals[-1] - vals[-3]) / vals[-3]) * 100, 1)
                elif r.get("metric") == "Net Profit" and len(r.get("values", [])) >= 3:
                    vals = [float(v) for v in r["values"]]
                    if len(vals) >= 3 and vals[-3] != 0:
                        qtr_profit_var = round(((vals[-1] - vals[-3]) / abs(vals[-3])) * 100, 1)
        except Exception:
            pass

    # Look up Face Value from NSE master database if possible
    stocks = load_nse_master()
    for s in stocks:
        if s["symbol"].upper() == norm_symbol:
            fv = safe_float(s.get("faceValue"))
            if fv:
                face_value = fv
            break

    # Automated Pros & Cons
    pros_cons = generate_pros_and_cons(info, fin, bs, roe, roce)

    # 1. Quarterly Results Table Definition
    income_metrics = [
        ("Sales", ["Total Revenue", "Operating Revenue"], True, False),
        ("Expenses", ["Total Expenses", "Operating Expense"], True, False),
        ("Operating Profit", ["Operating Income", "EBIT", "Normalized EBITDA"], True, False),
        ("OPM %", None, False, True),
        ("Other Income", ["Other Non Operating Income Expenses", "Interest Income Non Operating", "Special Income Charges"], True, False),
        ("Interest", ["Interest Expense", "Total Other Finance Cost", "Net Interest Income"], True, False),
        ("Depreciation", ["Reconciled Depreciation", "Depreciation And Amortization In Income Statement", "Depreciation Income Statement"], True, False),
        ("Profit before tax", ["Pretax Income"], True, False),
        ("Tax Provision", ["Tax Provision"], True, False),
        ("Tax %", None, False, True),
        ("Net Profit", ["Net Income Common Stockholders", "Net Income"], True, False),
        ("EPS in Rs", ["Diluted EPS", "Basic EPS"], False, False),
    ]

    quarterly_results = parse_financial_statement(q_fin, income_metrics)

    # 2. Profit & Loss (Annual) Definition
    annual_pnl_metrics = income_metrics + [
        ("Dividend Payout %", ["Cash Dividends Paid", "Common Stock Dividend Paid"], False, True)
    ]
    profit_and_loss = parse_financial_statement(fin, annual_pnl_metrics)

    # Compounded Growth Segment (Accurately computed from yfinance historical prices and statements)
    compounded_growth = calculate_compounded_segment(t, fin, bs)

    # 3. Balance Sheet Definition
    balance_sheet = parse_balance_sheet(bs)

    # 4. Cash Flows Definition
    cashflow_metrics = [
        ("Operating Cash Flow", ["Operating Cash Flow"], True, False),
        ("Investing Cash Flow", ["Investing Cash Flow"], True, False),
        ("Financing Cash Flow", ["Financing Cash Flow"], True, False),
        ("Net Cash Flow", ["Changes In Cash", "End Cash Position"], True, False),
        ("Free Cash Flow", ["Free Cash Flow"], True, False),
    ]
    cash_flows = parse_financial_statement(cf, cashflow_metrics)

    # 5. Financial Ratios Table over time
    ratios_periods = []
    ratios_rows = []
    if fin is not None and not fin.empty and bs is not None and not bs.empty:
        common_cols = [c for c in fin.columns if c in bs.columns]
        ratios_periods = [clean_date_label(c) for c in common_cols]

        roce_vals = []
        roe_vals = []
        debtor_days_vals = []
        inv_days_vals = []
        wc_days_vals = []

        rev_series = get_first_matching_series(fin, ["Total Revenue", "Operating Revenue"])
        cogs_series = get_first_matching_series(fin, ["Cost Of Revenue", "Reconciled Cost Of Revenue"])
        ebit_series = get_first_matching_series(fin, ["EBIT", "Operating Income"])
        ni_series = get_first_matching_series(fin, ["Net Income", "Net Income Common Stockholders"])

        eq_series = get_first_matching_series(bs, ["Stockholders Equity", "Common Stock Equity"])
        assets_series = get_first_matching_series(bs, ["Total Assets"])
        liab_series = get_first_matching_series(bs, ["Current Liabilities"])
        ar_series = get_first_matching_series(bs, ["Accounts Receivable", "Receivables"])
        inv_series = get_first_matching_series(bs, ["Inventory", "Finished Goods"])
        wc_series = get_first_matching_series(bs, ["Working Capital"])

        for i in range(len(common_cols)):
            # ROCE
            e = extract_series_value(ebit_series, i)
            a = extract_series_value(assets_series, i)
            l = extract_series_value(liab_series, i)
            if e and a and l and (a - l) > 0:
                roce_vals.append(f"{(e / (a - l)) * 100:.1f}%")
            else:
                roce_vals.append("-")

            # ROE
            n = extract_series_value(ni_series, i)
            eq_val = extract_series_value(eq_series, i)
            if n and eq_val and eq_val > 0:
                roe_vals.append(f"{(n / eq_val) * 100:.1f}%")
            else:
                roe_vals.append("-")

            # Debtor Days
            rev = extract_series_value(rev_series, i)
            ar = extract_series_value(ar_series, i)
            if rev and ar and rev > 0:
                debtor_days_vals.append(format_indian_num((ar / rev) * 365, decimals=0))
            else:
                debtor_days_vals.append("-")

            # Inventory Days
            cogs = extract_series_value(cogs_series, i)
            inv = extract_series_value(inv_series, i)
            if cogs and inv and cogs > 0:
                inv_days_vals.append(format_indian_num((inv / cogs) * 365, decimals=0))
            else:
                inv_days_vals.append("-")

            # Working Capital Days
            wc = extract_series_value(wc_series, i)
            if rev and wc and rev > 0:
                wc_days_vals.append(format_indian_num((wc / rev) * 365, decimals=0))
            else:
                wc_days_vals.append("-")

        ratios_rows = [
            {"metric": "ROCE %", "values": roce_vals},
            {"metric": "ROE %", "values": roe_vals},
            {"metric": "Debtor Days", "values": debtor_days_vals},
            {"metric": "Inventory Days", "values": inv_days_vals},
            {"metric": "Working Capital Days", "values": wc_days_vals},
        ]

    ratios_table = {"periods": ratios_periods, "rows": ratios_rows}

    # 6. Shareholding Pattern (SEBI Regulation 31 from official NSE disclosures)
    shareholding = get_stock_shareholding(norm_symbol)

    # 7. Officers / Management
    officers = []
    for off in info.get("companyOfficers", [])[:5]:
        officers.append({
            "name": off.get("name", "Executive"),
            "title": off.get("title", ""),
            "age": off.get("age"),
            "totalPay": format_crores(off.get("totalPay"), decimals=2, include_symbol=True) if off.get("totalPay") else "-"
        })

    # 8. Analyst Target & Consensus
    target_high = safe_float(info.get("targetHighPrice"))
    target_low = safe_float(info.get("targetLowPrice"))
    target_mean = safe_float(info.get("targetMeanPrice"))
    recommendation = (info.get("recommendationKey") or "hold").upper().replace("_", " ")

    # 9. Sector Peers List
    sector = info.get("sectorDisp") or info.get("sector") or ""
    industry = info.get("industryDisp") or info.get("industry") or ""
    if not sector or not industry:
        try:
            import quote_service
            atlas_m = quote_service._get_atlas_cache()
            ent = atlas_m.get(ticker) or atlas_m.get(norm_symbol.split(".")[0])
            if ent:
                sector = sector or ent.get("sector", "")
                industry = industry or ent.get("industry", "")
        except Exception:
            pass

    # Enrich missing statements and profile from SME registry if available
    if sme_data:
        sector = sector or sme_data.get("sector", "Capital Goods")
        industry = industry or sme_data.get("industry", "Electrical Equipment")
        if not quarterly_results or not quarterly_results.get("periods"):
            if "quarterly_results" in sme_data:
                quarterly_results = sme_data["quarterly_results"]
        if not profit_and_loss or not profit_and_loss.get("periods"):
            if "profit_and_loss" in sme_data:
                profit_and_loss = sme_data["profit_and_loss"]
        if not balance_sheet or not balance_sheet.get("periods"):
            if "balance_sheet" in sme_data:
                balance_sheet = sme_data["balance_sheet"]
        if not cash_flows or not cash_flows.get("periods"):
            if "cash_flows" in sme_data:
                cash_flows = sme_data["cash_flows"]
        if not ratios_table or not ratios_table.get("periods"):
            if "ratios_table" in sme_data:
                ratios_table = sme_data["ratios_table"]
        if "shareholding" in sme_data:
            shareholding = sme_data["shareholding"]
        if "compounded_growth" in sme_data:
            compounded_growth = sme_data["compounded_growth"]

    # Screener.in integration: fetch authentic 10-12 years financial statements and verified CAGR
    screener_full = fetch_screener_financials_full(ticker, company_name=raw_name)
    if screener_full:
        if screener_full.get("quarterly_results") and (
            not quarterly_results or not quarterly_results.get("periods") or
            len(screener_full["quarterly_results"]["periods"]) >= len(quarterly_results.get("periods", [])) or
            "sep 2026" in str(screener_full["quarterly_results"]["periods"][-1]).lower()
        ):
            quarterly_results = screener_full["quarterly_results"]

        if screener_full.get("profit_and_loss") and len(screener_full["profit_and_loss"].get("periods", [])) >= len(profit_and_loss.get("periods", [])):
            profit_and_loss = screener_full["profit_and_loss"]

        if screener_full.get("balance_sheet") and len(screener_full["balance_sheet"].get("periods", [])) >= len(balance_sheet.get("periods", [])):
            balance_sheet = screener_full["balance_sheet"]

        if screener_full.get("cash_flows") and len(screener_full["cash_flows"].get("periods", [])) >= len(cash_flows.get("periods", [])):
            cash_flows = screener_full["cash_flows"]

        if screener_full.get("ratios_table") and len(screener_full["ratios_table"].get("periods", [])) >= len(ratios_table.get("periods", [])):
            ratios_table = screener_full["ratios_table"]

        if screener_full.get("shareholding"):
            shareholding = screener_full["shareholding"]

        if screener_full.get("compounded_growth"):
            compounded_growth = screener_full["compounded_growth"]

    # Compute quarterly variation metrics if still None
    if (qtr_sales_var is None or qtr_profit_var is None) and quarterly_results and quarterly_results.get("rows"):
        try:
            for r in quarterly_results["rows"]:
                m = r.get("metric", "")
                raw_vals = [float(v.replace("%", "").replace(",", "")) for v in r.get("values", []) if v and v != "-"]
                if m == "Sales" and len(raw_vals) >= 2 and qtr_sales_var is None:
                    idx_comp = -3 if len(raw_vals) >= 3 else -2
                    base = raw_vals[idx_comp]
                    if base > 0:
                        qtr_sales_var = round(((raw_vals[-1] - base) / base) * 100, 1)
                elif m == "Net Profit" and len(raw_vals) >= 2 and qtr_profit_var is None:
                    idx_comp = -3 if len(raw_vals) >= 3 else -2
                    base = raw_vals[idx_comp]
                    if base != 0:
                        qtr_profit_var = round(((raw_vals[-1] - base) / abs(base)) * 100, 1)
        except Exception:
            pass

    if sme_data and "peer_symbols" in sme_data:
        peer_symbols = sme_data["peer_symbols"]
    else:
        peer_symbols = get_peers_for_stock(norm_symbol, sector, industry, company_name=raw_name)

    # 10. News
    news = fetch_company_news(norm_symbol, raw_name)

    # 11. Enrich Hierarchical Relative Momentum (14D RSI vs Sector, Cap Tier & Benchmark)
    try:
        from rsi_service import compute_relative_rsi_hierarchy
        mcap_cr = (market_cap / 1e7) if market_cap else 0.0
        s_closes_list = hist_stock["Close"].dropna().tolist() if (hist_stock is not None and not hist_stock.empty and "Close" in hist_stock) else []
        hierarchical_rsi = compute_relative_rsi_hierarchy(
            symbol=norm_symbol,
            hist_stock_closes=s_closes_list,
            mcap_cr=mcap_cr,
            sector=sector,
            industry=industry
        )
        if thewrap_data and isinstance(thewrap_data, dict):
            thewrap_data["rsi_relative_matrix"] = hierarchical_rsi
    except Exception as e:
        logger.debug(f"Hierarchical RSI enrichment note for {norm_symbol}: {e}")

    # Construct the complete response
    data = {
        "profile": {
            "name": raw_name,
            "symbol": norm_symbol,
            "ticker": ticker,
            "exchange": exchange,
            "currency": "INR",
            "sector": sector,
            "industry": industry,
            "website": info.get("website") or (sme_data.get("website", "") if sme_data else ""),
            "description": info.get("longBusinessSummary") or (sme_data.get("description", "") if sme_data else ""),
            "city": info.get("city") or (sme_data.get("city", "") if sme_data else ""),
            "state": info.get("state") or (sme_data.get("state", "") if sme_data else ""),
            "country": info.get("country", "India"),
            "fullTimeEmployees": format_indian_num(info.get("fullTimeEmployees"), decimals=0) if info.get("fullTimeEmployees") else "-",
            "officers": officers or (sme_data.get("officers", []) if sme_data else []),
        },
        "price": {
            "cmp": cmp,
            "cmp_formatted": format_inr_price(cmp),
            "previousClose": prev_close,
            "change": round(change_rs, 2) if change_rs is not None else None,
            "change_formatted": ("+" if (change_rs and change_rs > 0) else "") + format_indian_num(change_rs, decimals=2) if change_rs is not None else "-",
            "changePercent": round(change_pct, 2) if change_pct is not None else None,
            "changePercent_formatted": ("+" if (change_pct and change_pct > 0) else "") + f"{change_pct:.2f}%" if change_pct is not None else "-",
            "weekPercent": week_pct,
            "weekPercent_formatted": (("+" if (week_pct and week_pct > 0) else "") + f"{week_pct:.2f}%") if week_pct is not None else "-",
            "monthPercent": month_pct,
            "monthPercent_formatted": (("+" if (month_pct and month_pct > 0) else "") + f"{month_pct:.2f}%") if month_pct is not None else "-",
            "is_positive": (change_rs >= 0) if change_rs is not None else True,
            "sparklines": stock_sparklines,
            "sparkline": stock_sparklines.get("1m", []),
        },
        "thewrap": thewrap_data,
        "stage_analysis": thewrap_data,
        "ratios": {
            "marketCap": market_cap,
            "marketCap_formatted": format_crores(market_cap, decimals=0, include_symbol=True),
            "currentPrice": cmp,
            "currentPrice_formatted": format_inr_price(cmp),
            "fiftyTwoWeekHigh": high_52,
            "fiftyTwoWeekLow": low_52,
            "highLow_formatted": f"₹ {format_indian_num(high_52, decimals=1)} / ₹ {format_indian_num(low_52, decimals=1)}",
            "stockPE": trailing_pe,
            "stockPE_formatted": format_ratio(trailing_pe),
            "bookValue": book_value,
            "bookValue_formatted": format_inr_price(book_value),
            "dividendYield": div_yield_pct,
            "dividendYield_formatted": format_percent(div_yield_pct),
            "roce": roce,
            "roce_formatted": format_percent(roce),
            "roe": roe,
            "roe_formatted": format_percent(roe),
            "faceValue": face_value,
            "faceValue_formatted": format_inr_price(face_value, decimals=0),
            "debtToEquity": debt_equity_ratio,
            "debtToEquity_formatted": format_ratio(debt_equity_ratio),
            "enterpriseValue": ev,
            "enterpriseValue_formatted": format_crores(ev, decimals=0, include_symbol=True),
            "evToEbitda": ev_ebitda,
            "evToEbitda_formatted": format_ratio(ev_ebitda),
            "opm": opm_pct,
            "opm_formatted": format_percent(opm_pct),
            "priceToBook": pb,
            "priceToBook_formatted": format_ratio(pb),
            "qtrSalesVar": qtr_sales_var,
            "qtrSalesVar_formatted": format_var_pct(qtr_sales_var),
            "qtrProfitVar": qtr_profit_var,
            "qtrProfitVar_formatted": format_var_pct(qtr_profit_var),
        },
        "pros_cons": pros_cons,
        "quarterly_results": ensure_chronological_statement(quarterly_results),
        "profit_and_loss": ensure_chronological_statement(profit_and_loss),
        "compounded_growth": compounded_growth,
        "growth_metrics": {
            "sales_3y": (compounded_growth.get("sales") or {}).get("3y", "-"),
            "sales_5y": (compounded_growth.get("sales") or {}).get("5y", "-"),
            "profit_3y": (compounded_growth.get("profit") or {}).get("3y", "-"),
            "profit_5y": (compounded_growth.get("profit") or {}).get("5y", "-"),
        },
        "balance_sheet": ensure_chronological_statement(balance_sheet),
        "cash_flows": ensure_chronological_statement(cash_flows),
        "ratios_table": ensure_chronological_statement(ratios_table),
        "shareholding": shareholding,
        "analyst": {
            "targetHigh": format_inr_price(target_high) if target_high else "-",
            "targetMean": format_inr_price(target_mean) if target_mean else "-",
            "targetLow": format_inr_price(target_low) if target_low else "-",
            "recommendation": recommendation,
            "numberOfAnalysts": info.get("numberOfAnalystOpinions", "-"),
        },
        "peer_symbols": peer_symbols,
        "news": news,
        # Provide raw dictionary keys for geek mode / inspector
        "raw_keys_count": len(info),
        "raw_info": {k: str(v) for k, v in list(info.items())[:60]}  # Preview sample
    }

    # Attach Quant Strategy Matrix (5-Engine Valuation & Quality Analysis)
    try:
        import quant_service
        data["quant_matrix"] = quant_service.compute_quant_matrix(data)
    except Exception as e:
        logger.warning(f"Could not compute quant matrix for {norm_symbol}: {e}")
        data["quant_matrix"] = None

    # Cache result
    _DATA_CACHE[norm_symbol] = (now, data)
    return _overlay_canonical_live_price(data, norm_symbol)


_CHART_CACHE: Dict[str, tuple[float, Dict[str, Any]]] = {}


def compute_historical_valuations(t, hist, norm_symbol: str) -> Dict[str, Any]:
    """
    Computes historical valuation metrics (PE, PB, EV/EBITDA, Mcap/Sales)
    along with their period medians, ranges, and current levels.
    """
    empty_val = {
        'pe': [], 'pb': [], 'ev_ebitda': [], 'mcap_sales': [],
        'medians': {'pe': None, 'pb': None, 'ev_ebitda': None, 'mcap_sales': None},
        'current': {'pe': None, 'pb': None, 'ev_ebitda': None, 'mcap_sales': None},
        'min': {'pe': None, 'pb': None, 'ev_ebitda': None, 'mcap_sales': None},
        'max': {'pe': None, 'pb': None, 'ev_ebitda': None, 'mcap_sales': None}
    }
    if hist is None or hist.empty or norm_symbol.startswith("^"):
        return empty_val

    dates = [str(d)[:10] for d in hist.index]
    prices = [round(float(p), 2) for p in hist['Close']]
    if not prices:
        return empty_val
    latest_p = prices[-1]

    info = t.info or {}
    cur_pe = info.get('trailingPE')
    cur_pb = info.get('priceToBook')
    cur_ev_ebitda = info.get('enterpriseToEbitda')
    cur_ps = info.get('priceToSalesTrailing12Months')
    shares = info.get('sharesOutstanding') or 1

    fin = t.financials
    bs = t.balance_sheet

    def extract_series(df, keys):
        if df is None or df.empty:
            return {}
        for k in keys:
            if k in df.index:
                s = df.loc[k].dropna()
                res = {}
                for col_d, v in s.items():
                    try:
                        d_str = str(col_d)[:10]
                        val = float(v)
                        if not np.isnan(val) and val != 0:
                            res[d_str] = val
                    except Exception:
                        pass
                if res:
                    return res
        return {}

    net_incomes = extract_series(fin, ['Net Income', 'Net Income Common Stockholders', 'Normalized Income'])
    revenues = extract_series(fin, ['Total Revenue', 'Operating Revenue'])
    ebitdas = extract_series(fin, ['EBITDA', 'Normalized EBITDA', 'Operating Income'])
    bvs = extract_series(bs, ['Stockholders Equity', 'Common Stock Equity', 'Total Equity Gross Minority Interest'])
    debts = extract_series(bs, ['Total Debt'])
    cashes = extract_series(bs, ['Cash And Cash Equivalents', 'Cash Cash Equivalents And Short Term Investments'])

    def get_latest_before(val_dict, date_str, default_val=None):
        avail = [d for d in val_dict.keys() if d <= date_str]
        if avail:
            latest_d = max(avail)
            return val_dict[latest_d]
        if val_dict:
            earliest_d = min(val_dict.keys())
            return val_dict[earliest_d]
        return default_val

    latest_date = dates[-1]
    latest_ni = get_latest_before(net_incomes, latest_date)
    latest_rev = get_latest_before(revenues, latest_date)
    latest_ebitda = get_latest_before(ebitdas, latest_date)
    latest_bv = get_latest_before(bvs, latest_date)
    latest_debt = get_latest_before(debts, latest_date, 0)
    latest_cash = get_latest_before(cashes, latest_date, 0)

    latest_eps = (latest_ni / shares) if (latest_ni and shares) else ((latest_p / cur_pe) if cur_pe else None)
    latest_bvps = (latest_bv / shares) if (latest_bv and shares) else ((latest_p / cur_pb) if cur_pb else None)
    latest_sps = (latest_rev / shares) if (latest_rev and shares) else ((latest_p / cur_ps) if cur_ps else None)

    # Alignment factors to anchor latest point to official trailing multiples
    pe_align = (cur_pe / (latest_p / latest_eps)) if (cur_pe and latest_eps and latest_eps > 0 and latest_p) else 1.0
    pb_align = (cur_pb / (latest_p / latest_bvps)) if (cur_pb and latest_bvps and latest_bvps > 0 and latest_p) else 1.0
    ps_align = (cur_ps / (latest_p / latest_sps)) if (cur_ps and latest_sps and latest_sps > 0 and latest_p) else 1.0

    latest_ev = (latest_p * shares) + latest_debt - latest_cash
    ev_eb_align = (cur_ev_ebitda / (latest_ev / latest_ebitda)) if (cur_ev_ebitda and latest_ebitda and latest_ebitda > 0 and latest_ev) else 1.0

    pe_arr, pb_arr, ev_ebitda_arr, mcap_sales_arr = [], [], [], []

    for d, p in zip(dates, prices):
        # 1. Price-to-Earnings (P/E)
        ni = get_latest_before(net_incomes, d, latest_ni)
        eps = (ni / shares) if (ni and shares) else latest_eps
        if eps and eps > 0:
            pe_val = round((p / eps) * pe_align, 2)
        elif cur_pe and latest_p:
            pe_val = round(cur_pe * (p / latest_p), 2)
        else:
            pe_val = None
        pe_arr.append(pe_val)

        # 2. Price-to-Book (P/B)
        bv = get_latest_before(bvs, d, latest_bv)
        bvps = (bv / shares) if (bv and shares) else latest_bvps
        if bvps and bvps > 0:
            pb_val = round((p / bvps) * pb_align, 2)
        elif cur_pb and latest_p:
            pb_val = round(cur_pb * (p / latest_p), 2)
        else:
            pb_val = None
        pb_arr.append(pb_val)

        # 3. Market Cap to Sales (Mcap / Sales)
        rev = get_latest_before(revenues, d, latest_rev)
        sps = (rev / shares) if (rev and shares) else latest_sps
        if sps and sps > 0:
            ps_val = round((p / sps) * ps_align, 2)
        elif cur_ps and latest_p:
            ps_val = round(cur_ps * (p / latest_p), 2)
        else:
            ps_val = None
        mcap_sales_arr.append(ps_val)

        # 4. EV / EBITDA
        eb = get_latest_before(ebitdas, d, latest_ebitda)
        debt = get_latest_before(debts, d, latest_debt) or 0
        cash = get_latest_before(cashes, d, latest_cash) or 0
        ev = (p * shares) + debt - cash
        if eb and eb > 0:
            ev_eb_val = round((ev / eb) * ev_eb_align, 2)
        elif cur_ev_ebitda and latest_p:
            ev_eb_val = round(cur_ev_ebitda * (p / latest_p), 2)
        else:
            ev_eb_val = None
        ev_ebitda_arr.append(ev_eb_val)

    def calc_stats(arr):
        valid = [x for x in arr if x is not None and not np.isnan(x) and x > 0]
        if not valid:
            return None, None, None, None
        return round(float(np.median(valid)), 2), min(valid), max(valid), arr[-1]

    med_pe, min_pe, max_pe, cur_pe_val = calc_stats(pe_arr)
    med_pb, min_pb, max_pb, cur_pb_val = calc_stats(pb_arr)
    med_ev, min_ev, max_ev, cur_ev_val = calc_stats(ev_ebitda_arr)
    med_ps, min_ps, max_ps, cur_ps_val = calc_stats(mcap_sales_arr)

    return {
        'pe': pe_arr,
        'pb': pb_arr,
        'ev_ebitda': ev_ebitda_arr,
        'mcap_sales': mcap_sales_arr,
        'medians': {'pe': med_pe, 'pb': med_pb, 'ev_ebitda': med_ev, 'mcap_sales': med_ps},
        'current': {'pe': cur_pe_val, 'pb': cur_pb_val, 'ev_ebitda': cur_ev_val, 'mcap_sales': cur_ps_val},
        'min': {'pe': min_pe, 'pb': min_pb, 'ev_ebitda': min_ev, 'mcap_sales': min_ps},
        'max': {'pe': max_pe, 'pb': max_pb, 'ev_ebitda': max_ev, 'mcap_sales': max_ps}
    }


def compute_thewrap_and_stage(
    hist: pd.DataFrame,
    cmp_val: Optional[float] = None,
    symbol: str = "",
    mcap_cr: float = 0.0,
    sector: str = "",
    industry: str = ""
) -> Dict[str, Any]:
    """
    Computes TheWrap TA Rules Flowchart and Weinstein/Minervini Stage Analysis:
    Flowchart:
      1. Are EMAs converging?
         - If Yes:
             - Has it broken support? -> Exit
             - If No: Has it broken resistance? -> Bullish Signal (Study / Buy) | Else -> Wait / Watch
         - If No:
             - Has it broken 40W EMA? -> Exit
             - If No: Has it broken 20W EMA? -> Be Cautious
             - If No: Has it broken 10W EMA? -> Momentum Fading | Else -> Maintain Position / Add (Study / Buy)
      2. Stage 2 Classification:
         - Price > 40W EMA
         - 10W EMA >= 20W EMA >= 40W EMA
         - 40W EMA slope is positive or neutral (>= -0.05)
         - Price is within 25% of 52-week high
    """
    if hist is None or hist.empty or len(hist) < 5:
        return {
            "signal": "WAIT / WATCH",
            "signal_type": "wait",
            "reason": "Insufficient historical data",
            "action": "Hold",
            "badge_color": "slate",
            "flash": False,
            "decision_path": ["Insufficient historical price data"],
            "is_converging": False,
            "spread_pct": 0.0,
            "support": 0.0,
            "resistance": 0.0,
            "ema10w": 0.0,
            "ema20w": 0.0,
            "ema40w": 0.0,
            "cmp": 0.0,
            "stage": "Stage 1: Basing",
            "is_stage_2": False,
            "stage_desc": "Consolidation or early stage",
            "pullback_engine": {
                "is_applicable": False,
                "is_stage_2": False,
                "setup_type": "INSUFFICIENT_DATA",
                "action_badge": "Insufficient Data",
                "badge_color": "slate",
                "signal_tone": "neutral",
                "is_entry": False,
                "is_exit": False,
                "is_extended": False,
                "pullback_depth_pct": 0.0,
                "peak_price": 0.0,
                "went_higher_from_10w": False,
                "dist_10w_pct": 0.0,
                "dist_20w_pct": 0.0,
                "dist_40w_pct": 0.0,
                "day_pct": 0.0,
                "return_5d": 0.0,
                "vol_ratio": 1.0,
                "entry_zone": "-",
                "suggested_stop_loss": 0.0,
                "headline": "Insufficient historical data",
                "rationale": "Historical candle data is too short to evaluate weekly EMAs and Stage 2 pullback setups.",
                "exit_warning": None
            },
            "rsi_relative_matrix": {
                "stock_rsi": 50.0,
                "sector_rsi": 50.0,
                "market_rsi": 50.0,
                "spread_vs_sector": 0.0,
                "spread_vs_market": 0.0,
                "benchmark_rsi": 50.0,
                "universe_rsi": 50.0,
                "spread_vs_benchmark": 0.0,
                "spread_vs_universe": 0.0,
                "momentum_stance": "Neutral",
                "sector": "Sector"
            },
            "holistic_posture": {
                "health_score": 50,
                "score": 50,
                "posture_label": "Neutral Consolidation Range",
                "badge_color": "slate",
                "action_indicator": "Indicator Ready",
                "diagnostic_table": [
                    {"dimension": "Trend Alignment (EMAs)", "reading": "Neutral", "status": "Base Consolidation", "color": "slate", "icon": "trending-up"},
                    {"dimension": "RSI Momentum (14D)", "reading": "RSI 50.0", "status": "Neutral Equilibrium", "color": "slate", "icon": "activity"},
                    {"dimension": "Relative Strength vs Market", "reading": "0.0 pts", "status": "Market Performing", "color": "slate", "icon": "award"},
                    {"dimension": "Weinstein Stage", "reading": "Stage 1 (Basing)", "status": "Base Consolidation", "color": "slate", "icon": "layers"},
                    {"dimension": "Pullback & Support Setup", "reading": "Consolidation", "status": "Support Intact", "color": "slate", "icon": "shield"},
                    {"dimension": "Risk & Cushion Asymmetry", "reading": "Neutral Zone", "status": "Balanced Risk", "color": "slate", "icon": "target"}
                ]
            }
        }

    if isinstance(hist.columns, pd.MultiIndex):
        hist = hist.copy()
        hist.columns = hist.columns.get_level_values(0)

    # Ensure EMAs are calculated (10W = 50 span, 20W = 100 span, 40W = 200 span)
    if "EMA10W" not in hist.columns:
        hist["EMA10W"] = hist["Close"].ewm(span=50, adjust=False).mean()
    if "EMA20W" not in hist.columns:
        hist["EMA20W"] = hist["Close"].ewm(span=100, adjust=False).mean()
    if "EMA40W" not in hist.columns:
        hist["EMA40W"] = hist["Close"].ewm(span=200, adjust=False).mean()

    last_row = hist.iloc[-1]
    cmp = float(cmp_val if (cmp_val and cmp_val > 0) else last_row["Close"])
    ema10 = float(last_row["EMA10W"])
    ema20 = float(last_row["EMA20W"])
    ema40 = float(last_row["EMA40W"])

    max_ema = max(ema10, ema20, ema40)
    min_ema = min(ema10, ema20, ema40)
    spread_pct = round(((max_ema - min_ema) / cmp) * 100, 2) if cmp > 0 else 0.0
    is_converging = spread_pct <= 3.5

    # 30-day swing support and resistance
    recent_window = min(30, len(hist))
    recent = hist.tail(recent_window)
    support = round(float(recent["Low"].min()), 2)
    resistance = round(float(recent["High"].max()), 2)

    decision_path = []
    if is_converging:
        decision_path.append(f"EMAs Converging (Spread: {spread_pct}% ≤ 3.5%)")
        if cmp < support:
            decision_path.append(f"Broken Support (CMP ₹{cmp:.2f} < Support ₹{support:.2f})")
            decision_path.append("Exit")
            signal = "EXIT"
            signal_type = "exit"
            reason = f"EMAs are tightly converging and price broke below consolidation support of ₹{support:.2f}."
            action = "Exit / Sell"
            badge_color = "rose"
            flash = True
        else:
            decision_path.append(f"Support Intact (CMP ₹{cmp:.2f} ≥ Support ₹{support:.2f})")
            if cmp > resistance:
                decision_path.append(f"Broken Resistance (CMP ₹{cmp:.2f} > Resistance ₹{resistance:.2f})")
                decision_path.append("Bullish Signal (Study / Buy)")
                signal = "BULLISH SIGNAL (STUDY / BUY)"
                signal_type = "buy"
                reason = f"EMAs are converging and price broke out above consolidation resistance of ₹{resistance:.2f}."
                action = "Study / Buy"
                badge_color = "emerald"
                flash = True
            else:
                decision_path.append(f"Within Range (₹{support:.2f} - ₹{resistance:.2f})")
                decision_path.append("Wait / Watch")
                signal = "WAIT / WATCH"
                signal_type = "wait"
                reason = f"EMAs are converging in a consolidation range (₹{support:.2f} - ₹{resistance:.2f}). Awaiting breakout."
                action = "Wait / Watch"
                badge_color = "blue"
                flash = False
    else:
        decision_path.append(f"EMAs Not Converging (Spread: {spread_pct}% > 3.5%)")
        if cmp < ema40:
            decision_path.append(f"Broken 40W EMA (CMP ₹{cmp:.2f} < 40W EMA ₹{ema40:.2f})")
            decision_path.append("Exit")
            signal = "EXIT"
            signal_type = "exit"
            reason = f"Price is below the critical 40-Week EMA (₹{ema40:.2f}). Immediate exit signal."
            action = "Exit / Sell"
            badge_color = "rose"
            flash = True
        elif cmp < ema20:
            decision_path.append(f"Broken 20W EMA (CMP ₹{cmp:.2f} < 20W EMA ₹{ema20:.2f}, holding 40W)")
            decision_path.append("Be Cautious")
            signal = "BE CAUTIOUS"
            signal_type = "caution"
            reason = f"Price breached 20-Week EMA (₹{ema20:.2f}) while holding above 40W EMA. Protect capital / tighten stoploss."
            action = "Be Cautious"
            badge_color = "amber"
            flash = False
        elif cmp < ema10:
            decision_path.append(f"Broken 10W EMA (CMP ₹{cmp:.2f} < 10W EMA ₹{ema10:.2f}, holding 20W)")
            decision_path.append("Momentum Fading")
            signal = "MOMENTUM FADING"
            signal_type = "fading"
            reason = f"Short-term momentum is fading below 10-Week EMA (₹{ema10:.2f}). 20W EMA (₹{ema20:.2f}) is next key test."
            action = "Momentum Fading"
            badge_color = "purple"
            flash = False
        else:
            if ema10 >= ema20 >= ema40:
                decision_path.append(f"Holding Above All EMAs in Full Bull Alignment (10W ₹{ema10:.2f} ≥ 20W ₹{ema20:.2f} ≥ 40W ₹{ema40:.2f})")
            else:
                decision_path.append(f"Holding Above All EMAs (10W ₹{ema10:.2f}, 20W ₹{ema20:.2f}, 40W ₹{ema40:.2f} - Early Reversal / Trend Re-alignment)")
            decision_path.append("Maintain Position / Add (Study / Buy)")
            signal = "MAINTAIN POSITION / ADD (STUDY / BUY)"
            signal_type = "buy"
            reason = f"Price is strongly positioned above 10W, 20W, and 40W EMAs."
            action = "Study / Buy / Add"
            badge_color = "emerald"
            flash = True

    # Stage Analysis
    n_bars = min(20, len(hist))
    slope_ema40 = (ema40 - float(hist["EMA40W"].iloc[-n_bars])) / n_bars if n_bars > 1 else 0.0
    high_52w = float(hist["High"].tail(min(252, len(hist))).max()) if len(hist) > 0 else cmp

    is_stage_2 = bool(
        (cmp > ema40) and
        (ema10 >= ema20 >= ema40) and
        (slope_ema40 >= -0.05) and
        (cmp >= 0.75 * high_52w)
    )

    if is_stage_2:
        stage = "Stage 2: Advancing (Markup)"
        stage_desc = "Strong institutional accumulation & markup phase. Optimal environment for swing/position buying."
    elif cmp < ema40 and (ema10 < ema20 < ema40 or slope_ema40 < -0.1):
        stage = "Stage 4: Markdown (Declining)"
        stage_desc = "Downtrend phase. Institutional distribution complete. Avoid longs / look to exit."
    elif (abs(cmp - ema40) / ema40 < 0.06) and (spread_pct < 4.0):
        stage = "Stage 1: Basing (Accumulation)"
        stage_desc = "Price base building. Volatility compressing near 40W EMA. Watch for stage 2 breakout."
    else:
        stage = "Stage 3: Distribution (Top)"
        stage_desc = "Late cycle or volatile consolidation near highs. High churn, upside momentum waning."

    # Stage 2 weekly transition status (Stan Weinstein / Ledger model)
    prior_idx = -min(10, len(hist))
    was_stage_2_prior = False
    if len(hist) >= 10:
        prior_row = hist.iloc[prior_idx]
        p_close = float(prior_row["Close"])
        p_ema40 = float(prior_row.get("EMA40W", ema40))
        p_ema10 = float(prior_row.get("EMA10W", ema10))
        p_ema20 = float(prior_row.get("EMA20W", ema20))
        was_stage_2_prior = (p_close > p_ema40) and (p_ema10 >= p_ema20 >= p_ema40)

    if is_stage_2:
        stage2_transition = "Continuing" if was_stage_2_prior else "Entered"
    else:
        stage2_transition = "Exited" if was_stage_2_prior else "Outside"

    # =========================================================================
    # STAGE 2 PULLBACK ENTRY & DYNAMIC RISK-MANAGEMENT EXIT ENGINE
    # =========================================================================
    dist_10w = round(((cmp - ema10) / ema10) * 100, 2) if ema10 else 0.0
    dist_20w = round(((cmp - ema20) / ema20) * 100, 2) if ema20 else 0.0
    dist_40w = round(((cmp - ema40) / ema40) * 100, 2) if ema40 else 0.0

    # 1. Day return & 5-day cascade
    prev_close = float(hist["Close"].iloc[-2]) if len(hist) >= 2 else cmp
    day_pct = round(((cmp - prev_close) / prev_close) * 100, 2) if prev_close > 0 else 0.0
    n5 = min(5, len(hist))
    close_5d = float(hist["Close"].iloc[-n5]) if n5 > 1 else cmp
    return_5d = round(((cmp - close_5d) / close_5d) * 100, 2) if close_5d > 0 else 0.0

    # 2. Recent rally peak over last 30-50 trading sessions (6-10 weeks)
    lookback_bars = min(50, len(hist))
    recent_slice = hist.tail(lookback_bars)
    peak_price = round(float(recent_slice["High"].max()), 2)
    pullback_depth_pct = round(((peak_price - cmp) / peak_price) * 100, 2) if peak_price > 0 else 0.0

    # Max distance reached above 10W EMA during recent rally
    if "EMA10W" in recent_slice.columns:
        max_dist_10w_pct = float(((recent_slice["High"] - recent_slice["EMA10W"]) / recent_slice["EMA10W"]).max() * 100)
    else:
        max_dist_10w_pct = 0.0
    went_higher_from_10w = (max_dist_10w_pct >= 4.0) or (pullback_depth_pct >= 2.5)

    # 3. Weekly 40W breakdown: Price below 40W EMA or 5-day average close below 40W
    avg_close_5d = float(recent_slice["Close"].tail(5).mean()) if len(recent_slice) >= 5 else cmp
    below_40w_weekly = (cmp < ema40) or (avg_close_5d < ema40)

    # 4. Abnormal high drop or lower circuit risk detection
    vol_last = float(recent_slice["Volume"].iloc[-1]) if ("Volume" in recent_slice.columns and len(recent_slice) > 0) else 0
    vol_avg20 = float(recent_slice["Volume"].tail(20).mean()) if ("Volume" in recent_slice.columns and len(recent_slice) >= 5) else 1
    vol_ratio = round(vol_last / max(1.0, vol_avg20), 2)
    is_abnormal_drop = (day_pct <= -6.5) or (return_5d <= -12.5) or (day_pct <= -4.5 and vol_ratio >= 2.2)

    pullback_engine = {
        "is_applicable": is_stage_2,
        "is_stage_2": is_stage_2,
        "setup_type": "NEUTRAL",
        "action_badge": "NEUTRAL",
        "badge_color": "slate",
        "signal_tone": "neutral",
        "is_entry": False,
        "is_exit": False,
        "is_extended": False,
        "pullback_depth_pct": pullback_depth_pct,
        "peak_price": peak_price,
        "went_higher_from_10w": went_higher_from_10w,
        "dist_10w_pct": dist_10w,
        "dist_20w_pct": dist_20w,
        "dist_40w_pct": dist_40w,
        "day_pct": day_pct,
        "return_5d": return_5d,
        "vol_ratio": vol_ratio,
        "entry_zone": "-",
        "suggested_stop_loss": 0.0,
        "headline": "",
        "rationale": "",
        "exit_warning": None
    }

    # Evaluate Exits First:
    if below_40w_weekly:
        pullback_engine["setup_type"] = "EXIT_40W_BREAKDOWN"
        pullback_engine["action_badge"] = "🚨 EXIT: Below 40W EMA (Weekly Breakdown)"
        pullback_engine["badge_color"] = "rose"
        pullback_engine["signal_tone"] = "exit"
        pullback_engine["is_exit"] = True
        pullback_engine["headline"] = "Weekly 40W EMA Structural Breakdown"
        pullback_engine["rationale"] = (
            f"Price (₹{cmp:.2f}) has breached below the critical 40-Week EMA (₹{ema40:.2f}) on a weekly basis "
            f"({dist_40w:.1f}% vs 40W). Weinstein Stage 2 bull structure is terminated. Immediate defensive exit is recommended to preserve capital."
        )
        pullback_engine["exit_warning"] = "Below 40W EMA: Stage 2 Invalidated"

    elif is_abnormal_drop:
        pullback_engine["setup_type"] = "EXIT_ABNORMAL_DROP"
        pullback_engine["action_badge"] = "🚨 EXIT: Abnormal Plunge / Lower Circuit Risk"
        pullback_engine["badge_color"] = "rose"
        pullback_engine["signal_tone"] = "exit"
        pullback_engine["is_exit"] = True
        pullback_engine["headline"] = "Severe Volatility Shock / Circuit Threat"
        pullback_engine["rationale"] = (
            f"Severe abnormal price drop detected ({day_pct:+.1f}% today, {return_5d:+.1f}% over 5 sessions, volume {vol_ratio:.1f}x avg). "
            f"Approaching extreme lower circuit danger threshold. Institutional distribution warning triggered; exit or tighten stop-loss."
        )
        pullback_engine["exit_warning"] = f"Abnormal Drop {day_pct:+.1f}%: High Distribution Risk"

    elif not is_stage_2:
        pullback_engine["setup_type"] = "INAPPLICABLE"
        pullback_engine["action_badge"] = "Stage 2 Logic Inapplicable"
        pullback_engine["badge_color"] = "slate"
        pullback_engine["signal_tone"] = "neutral"
        pullback_engine["headline"] = f"Stock is in {stage}"
        pullback_engine["rationale"] = (
            f"Pullback entry rules strictly require an established Stage 2 markup trend (Price > 40W EMA, 10W ≥ 20W ≥ 40W). "
            f"Stock is currently in {stage}. Await Stage 2 confirmation before seeking pullback entries."
        )

    else:
        # STOCK IS IN STAGE 2!
        if dist_10w > 8.0:
            pullback_engine["setup_type"] = "EXTENDED_WAIT"
            pullback_engine["action_badge"] = "⚡ Extended: Wait for Pullback"
            pullback_engine["badge_color"] = "amber"
            pullback_engine["signal_tone"] = "caution"
            pullback_engine["is_extended"] = True
            pullback_engine["headline"] = f"Extended +{dist_10w:.1f}% Above 10W EMA"
            pullback_engine["entry_zone"] = f"₹{ema10:.1f} - ₹{ema10 * 1.025:.1f}"
            pullback_engine["suggested_stop_loss"] = round(ema20 * 0.985, 2)
            pullback_engine["rationale"] = (
                f"Stock has extended strongly (+{dist_10w:.1f}% above 10W EMA, peak ₹{peak_price:.1f}). Reward/Risk is unfavorable for fresh entry. "
                f"Exercise patience: wait for a controlled pullback towards the 10W EMA entry zone (₹{ema10:.1f} - ₹{ema10*1.025:.1f})."
            )

        elif -0.8 <= dist_10w <= 3.5 and went_higher_from_10w:
            stop_loss = round(min(support, ema20 * 0.985), 2)
            pullback_engine["setup_type"] = "ENTRY_10W_PULLBACK"
            pullback_engine["action_badge"] = "🎯 Stage 2: 10W EMA Pullback Buy"
            pullback_engine["badge_color"] = "emerald"
            pullback_engine["signal_tone"] = "buy"
            pullback_engine["is_entry"] = True
            pullback_engine["headline"] = "Low-Risk 10W EMA Cushion Entry Zone"
            pullback_engine["entry_zone"] = f"₹{ema10 * 0.995:.1f} - ₹{ema10 * 1.03:.1f}"
            pullback_engine["suggested_stop_loss"] = stop_loss
            pullback_engine["rationale"] = (
                f"Classic Stage 2 leadership setup: Stock rallied to ₹{peak_price:.1f} and completed an orderly -{pullback_depth_pct:.1f}% "
                f"pullback to test its 10W EMA (₹{ema10:.1f}, currently {dist_10w:+.1f}% away). Outstanding asymmetry with stop-loss at ₹{stop_loss:.2f}."
            )

        elif -1.2 <= dist_20w <= 3.0 and ema20 > ema40:
            stop_loss = round(min(support, ema40 * 0.985), 2)
            pullback_engine["setup_type"] = "ENTRY_20W_PULLBACK"
            pullback_engine["action_badge"] = "🎯 Stage 2: 20W EMA Base Pullback Buy"
            pullback_engine["badge_color"] = "emerald"
            pullback_engine["signal_tone"] = "buy"
            pullback_engine["is_entry"] = True
            pullback_engine["headline"] = "20W EMA Intermediate Support Cushion"
            pullback_engine["entry_zone"] = f"₹{ema20 * 0.99:.1f} - ₹{ema20 * 1.025:.1f}"
            pullback_engine["suggested_stop_loss"] = stop_loss
            pullback_engine["rationale"] = (
                f"Secondary deep pullback in Stage 2: Stock pulled back -{pullback_depth_pct:.1f}% from peak ₹{peak_price:.1f} and is "
                f"holding firm at its 20W EMA (₹{ema20:.1f}, {dist_20w:+.1f}% vs CMP). Stop-loss defined at ₹{stop_loss:.2f}."
            )

        elif -1.0 <= dist_40w <= 3.0 and slope_ema40 >= -0.02:
            stop_loss = round(ema40 * 0.97, 2)
            pullback_engine["setup_type"] = "ENTRY_40W_PULLBACK"
            pullback_engine["action_badge"] = "🎯 Stage 2: 40W EMA Structural Rebound Entry"
            pullback_engine["badge_color"] = "emerald"
            pullback_engine["signal_tone"] = "buy"
            pullback_engine["is_entry"] = True
            pullback_engine["headline"] = "Major 40W EMA Structural Floor"
            pullback_engine["entry_zone"] = f"₹{ema40 * 0.99:.1f} - ₹{ema40 * 1.025:.1f}"
            pullback_engine["suggested_stop_loss"] = stop_loss
            pullback_engine["rationale"] = (
                f"Deep mean-reversion test in Stage 2: Price is testing the structural 40W EMA line (₹{ema40:.1f}, {dist_40w:+.1f}% vs CMP). "
                f"Strict stop-loss at ₹{stop_loss:.2f} just below 40W EMA."
            )

        else:
            pullback_engine["setup_type"] = "STAGE2_HOLD"
            pullback_engine["action_badge"] = "Stage 2: Active Trend (Hold / Watch)"
            pullback_engine["badge_color"] = "blue"
            pullback_engine["signal_tone"] = "neutral"
            pullback_engine["headline"] = "Holding in Stage 2 Markup"
            pullback_engine["entry_zone"] = f"₹{ema10:.1f} - ₹{ema10 * 1.025:.1f}"
            pullback_engine["suggested_stop_loss"] = round(ema40 * 0.985, 2)
            pullback_engine["rationale"] = (
                f"Stock is advancing in Stage 2 (10W ₹{ema10:.1f} > 20W ₹{ema20:.1f} > 40W ₹{ema40:.1f}). "
                f"Currently {dist_10w:+.1f}% from 10W EMA and -{pullback_depth_pct:.1f}% from recent peak ₹{peak_price:.1f}. Maintain existing positions."
            )

    # 6. RSI Relative Strength Matrix & Holistic Posture
    s_close = hist["Close"].dropna().tolist() if "Close" in hist else []
    try:
        import rsi_service
        rsi_hierarchy = rsi_service.compute_relative_rsi_hierarchy(
            symbol=symbol,
            hist_stock_closes=s_close,
            mcap_cr=mcap_cr,
            sector=sector,
            industry=industry
        )
        stock_rsi = float(rsi_hierarchy.get("stock_rsi", 50.0))
        market_rsi = float(rsi_hierarchy.get("market_rsi", 50.0))
        sector_rsi = float(rsi_hierarchy.get("sector_rsi", 50.0))
        spread_vs_sec = float(rsi_hierarchy.get("spread_vs_sector", 0.0))
        spread_vs_mkt = float(rsi_hierarchy.get("spread_vs_market", 0.0))
        rsi_matrix = rsi_hierarchy
    except Exception as e:
        logger.warning(f"Error computing relative RSI hierarchy for {symbol}: {e}")
        stock_rsi = 50.0
        market_rsi = 50.0
        sector_rsi = 50.0
        spread_vs_sec = 0.0
        spread_vs_mkt = 0.0
        rsi_matrix = {
            "stock_rsi": 50.0,
            "sector_rsi": 50.0,
            "market_rsi": 50.0,
            "benchmark_rsi": 50.0,
            "universe_rsi": 50.0,
            "spread_vs_sector": 0.0,
            "spread_vs_market": 0.0,
            "spread_vs_benchmark": 0.0,
            "spread_vs_universe": 0.0,
            "momentum_stance": "Neutral",
            "sector": sector or "Sector",
            "timeframes": {}
        }

    # Holistic Health Score (0 - 100)
    score = 50
    if is_stage_2:
        score += 20
    elif "Stage 1" in stage:
        score += 5
    elif "Stage 4" in stage:
        score -= 20

    if ema10 >= ema20 >= ema40:
        score += 15
    elif cmp > ema40:
        score += 5
    else:
        score -= 10

    if stock_rsi >= 60:
        score += 10
    elif stock_rsi < 40:
        score -= 10

    if spread_vs_mkt > 0:
        score += 5
    else:
        score -= 5

    score = max(5, min(95, score))

    # Synchronize Posture Label and Action with Weinstein Stage
    if is_stage_2:
        if score >= 70:
            posture_label = "Stage 2 Markup Leader"
            posture_color = "emerald"
            action_ind = "Constructive Trend Profile"
        else:
            posture_label = "Stage 2 Early Advance"
            posture_color = "emerald"
            action_ind = "Trend Emerging"
    elif "Stage 1" in stage:
        if score >= 60:
            posture_label = "Stage 1 Accumulation Base"
            posture_color = "blue"
            action_ind = "Consolidation Cushion"
        else:
            posture_label = "Stage 1 Basing Consolidation"
            posture_color = "slate"
            action_ind = "Base Building"
    elif "Stage 3" in stage:
        posture_label = "Stage 3 Distribution Top"
        posture_color = "amber"
        action_ind = "Momentum Exhaustion / Supply"
    else:
        posture_label = "Stage 4 Markdown Trend"
        posture_color = "rose"
        action_ind = "Defensive Markdown Caution"

    # Dimension 5: Pullback & Support Reading Harmonization
    if is_stage_2:
        pb_reading = pullback_engine.get("setup_type", "STAGE2_HOLD")
        pb_status = pullback_engine.get("action_badge", "Active Trend (Hold)")
        pb_color = pullback_engine.get("badge_color", "emerald")
    elif "Stage 1" in stage:
        pb_reading = "Base Structure"
        pb_status = "Support Floor Defended"
        pb_color = "blue"
    elif "Stage 3" in stage:
        pb_reading = "Distribution Top"
        pb_status = "Overhead Supply Zone"
        pb_color = "amber"
    else:
        pb_reading = "Markdown Downside"
        pb_status = "Resistance Capping Trend"
        pb_color = "rose"

    holistic_posture = {
        "health_score": score,
        "score": score,
        "posture_label": posture_label,
        "badge_color": posture_color,
        "action_indicator": action_ind,
        "diagnostic_table": [
            {
                "dimension": "Trend Alignment (EMAs)",
                "reading": "10W > 20W > 40W" if (ema10 >= ema20 >= ema40) else ("Above 40W EMA" if cmp > ema40 else "Below 40W EMA"),
                "status": "Bullish Alignment" if (ema10 >= ema20 >= ema40) else ("Constructive Cushion" if cmp > ema40 else "Trend Breakdown"),
                "color": "emerald" if (ema10 >= ema20 >= ema40) else ("blue" if cmp > ema40 else "rose"),
                "icon": "trending-up"
            },
            {
                "dimension": "RSI Momentum (14D)",
                "reading": f"RSI {stock_rsi:.1f}",
                "status": "Favorable Momentum" if stock_rsi >= 60 else ("Neutral Equilibrium" if stock_rsi >= 40 else "Oversold Pressure"),
                "color": "emerald" if stock_rsi >= 60 else ("slate" if stock_rsi >= 40 else "rose"),
                "icon": "activity"
            },
            {
                "dimension": "Relative Strength vs Market",
                "reading": f"{spread_vs_mkt:+.1f} pts",
                "status": "Outperforming NIFTY" if spread_vs_mkt > 0 else "Lagging Benchmark",
                "color": "emerald" if spread_vs_mkt > 0 else "amber",
                "icon": "award"
            },
            {
                "dimension": "Weinstein Stage",
                "reading": stage.split(":")[0],
                "status": "Markup Phase" if is_stage_2 else ("Basing / Re-accumulation" if "Stage 1" in stage else ("Distribution Phase" if "Stage 3" in stage else "Markdown Phase")),
                "color": "emerald" if is_stage_2 else ("blue" if "Stage 1" in stage else "rose"),
                "icon": "layers"
            },
            {
                "dimension": "Pullback & Support Setup",
                "reading": pb_reading,
                "status": pb_status,
                "color": pb_color,
                "icon": "shield"
            },
            {
                "dimension": "Risk & Cushion Asymmetry",
                "reading": f"Support ₹{support:.1f}" if support else "Dynamic EMAs",
                "status": "Asymmetric Risk Definition",
                "color": "emerald" if (support and cmp > support) else "amber",
                "icon": "target"
            }
        ]
    }

    return {
        "signal": signal,
        "signal_type": signal_type,
        "reason": reason,
        "action": action,
        "badge_color": badge_color,
        "flash": flash,
        "decision_path": decision_path,
        "is_converging": is_converging,
        "spread_pct": spread_pct,
        "support": support,
        "resistance": resistance,
        "ema10w": round(ema10, 2),
        "ema20w": round(ema20, 2),
        "ema40w": round(ema40, 2),
        "dist_ema10w_pct": round(((cmp - ema10) / ema10) * 100, 2) if ema10 else 0.0,
        "dist_ema20w_pct": round(((cmp - ema20) / ema20) * 100, 2) if ema20 else 0.0,
        "dist_ema40w_pct": round(((cmp - ema40) / ema40) * 100, 2) if ema40 else 0.0,
        "cmp": round(cmp, 2),
        "stage": stage,
        "is_stage_2": is_stage_2,
        "stage2_transition": stage2_transition,
        "stage_desc": stage_desc,
        "slope_ema40": round(slope_ema40, 3),
        "high_52w": round(high_52w, 2),
        "pullback_engine": pullback_engine,
        "rsi_relative_matrix": rsi_matrix,
        "holistic_posture": holistic_posture
    }


def get_chart_data(symbol: str, period: str = "1y") -> Dict[str, Any]:
    """
    Fetches historical chart data with OHLC (Candlestick data), 50-DMA, 200-DMA, Volume,
    Weekly EMAs (10W, 20W, 40W), TheWrap TA Analysis, Stage 2 Classification,
    and historical valuation metrics (PE, PB, EV/EBITDA, Mcap/Sales) with period medians.
    """
    norm_symbol = normalize_symbol(symbol)
    clean_ticker = norm_symbol.replace(".NS", "").replace(".BO", "")
    suffix = ".BO" if norm_symbol.endswith(".BO") else ".NS"
    valid_periods = ["1mo", "3mo", "6mo", "1y", "3y", "5y", "max"]
    if period not in valid_periods:
        period = "1y"

    cache_key = f"{norm_symbol}_{period}"
    now = time.time()
    if cache_key in _CHART_CACHE:
        cache_time, cached_res = _CHART_CACHE[cache_key]
        if now - cache_time < 300:  # 5 min cache
            return cached_res

    INDEX_CHART_PROXIES = {
        'NIFTY_MIDCAP_100.NS': 'MID150BEES.NS',
        'BSE-AUTO.BO': '^CNXAUTO',
        'BSE-IT.BO': '^CNXIT',
        'BSE-FMCG.BO': '^CNXFMCG',
        'BSE-METAL.BO': '^CNXMETAL',
        'BSE-REALTY.BO': '^CNXINFRA',
        'BSE-POWER.BO': '^CNXENERGY',
        'BSE-CG.BO': '^CNXINFRA',
        'BSE-PSU.BO': 'CPSEETF.NS',
    }

    t = yf.Ticker(norm_symbol)
    hist = t.history(period=period)
    if hist is not None:
        hist = hist.dropna(subset=["Close"])

    # If sparse index history (e.g. Yahoo has only 1 snapshot point), use scaled sector ETF / index proxy
    if (hist is None or len(hist) <= 2) and norm_symbol in INDEX_CHART_PROXIES:
        proxy_sym = INDEX_CHART_PROXIES[norm_symbol]
        try:
            pt = yf.Ticker(proxy_sym)
            ph = pt.history(period=period)
            if ph is not None and not ph.empty:
                ph = ph.dropna(subset=["Close"])
                if hist is not None and not hist.empty:
                    target_cmp = float(hist["Close"].iloc[-1])
                else:
                    h_snap = t.history(period="5d")
                    target_cmp = float(h_snap["Close"].iloc[-1]) if (h_snap is not None and not h_snap.empty) else float(ph["Close"].iloc[-1])
                proxy_last = float(ph["Close"].iloc[-1])
                scale = target_cmp / proxy_last if proxy_last else 1.0
                ph["Open"] = ph["Open"] * scale
                ph["High"] = ph["High"] * scale
                ph["Low"] = ph["Low"] * scale
                ph["Close"] = ph["Close"] * scale
                hist = ph
        except Exception as e:
            logger.warning(f"Failed to fetch proxy {proxy_sym} for {norm_symbol}: {e}")

    # If daily history is sparse (<= 2 bars), try alternative Indian tickers (.BO or -SM.NS or base)
    if (hist is None or len(hist) <= 2) and norm_symbol not in INDEX_CHART_PROXIES:
        candidates = []
        if suffix == ".NS":
            candidates.append(f"{clean_ticker}.BO")
            candidates.append(f"{clean_ticker}-SM.NS")
        else:
            candidates.append(f"{clean_ticker}.NS")
        for alt in candidates:
            try:
                t_alt = yf.Ticker(alt)
                h_alt = t_alt.history(period=period)
                if h_alt is not None:
                    h_alt = h_alt.dropna(subset=["Close"])
                    if len(h_alt) > 2:
                        hist = h_alt
                        norm_symbol = alt
                        break
            except Exception:
                pass

    # Check if an SME exchange series ticker (e.g. TICKER-SM.NS) has a newer finalized daily session
    # that hasn't synced into the base ticker yet
    if hist is not None and not hist.empty and norm_symbol.endswith(".NS"):
        clean_raw = symbol.strip().upper().replace(".NS", "").replace(".BO", "")
        is_sme = clean_raw.endswith("-SM") or clean_ticker in _KNOWN_SME_TICKERS or clean_ticker in _load_sme_fundamentals()
        if is_sme:
            _KNOWN_SME_TICKERS.add(clean_ticker)
            try:
                t_sm = yf.Ticker(f"{clean_ticker}-SM.NS")
                h_sm = t_sm.history(period="5d")
                if h_sm is not None and not h_sm.empty:
                    h_sm = h_sm.dropna(subset=["Close"])
                    if not h_sm.empty and h_sm.index[-1] > hist.index[-1]:
                        hist = pd.concat([hist, h_sm])
                        hist = hist[~hist.index.duplicated(keep="last")].sort_index()
            except Exception:
                pass

    # ONLY for genuinely new IPOs listed today/yesterday AND period is 1mo or 3mo: fetch 1mo/1h intraday history
    if (hist is None or len(hist) <= 2) and norm_symbol not in INDEX_CHART_PROXIES and period in ["1mo", "3mo"]:
        try:
            h_intra = t.history(period="1mo", interval="1h")
            if h_intra is not None and not h_intra.empty and len(h_intra) > (len(hist) if hist is not None else 0):
                hist = h_intra.dropna(subset=["Close"])
        except Exception as e:
            logger.debug(f"Failed to fetch intraday candles for {norm_symbol}: {e}")

    if hist is None or hist.empty:
        return {
            "dates": [], "prices": [], "closes": [],
            "opens": [], "highs": [], "lows": [], "candles": [],
            "sma50": [], "sma200": [], "volumes": [],
            "high": 0, "low": 0, "avg": 0,
            "timestamps": [],
            "valuations": {
                'pe': [], 'pb': [], 'ev_ebitda': [], 'mcap_sales': [],
                'medians': {'pe': None, 'pb': None, 'ev_ebitda': None, 'mcap_sales': None},
                'current': {'pe': None, 'pb': None, 'ev_ebitda': None, 'mcap_sales': None},
                'min': {'pe': None, 'pb': None, 'ev_ebitda': None, 'mcap_sales': None},
                'max': {'pe': None, 'pb': None, 'ev_ebitda': None, 'mcap_sales': None}
            }
        }

    is_intraday = any((hasattr(d, "hour") and (d.hour or d.minute)) for d in hist.index)

    # Moving averages on Close (calculated strictly on daily data, suppressed for intraday)
    if not is_intraday:
        hist["SMA50"] = hist["Close"].rolling(window=50, min_periods=10).mean()
        hist["SMA200"] = hist["Close"].rolling(window=200, min_periods=30).mean()
        hist["EMA10W"] = hist["Close"].ewm(span=50, adjust=False).mean()
        hist["EMA20W"] = hist["Close"].ewm(span=100, adjust=False).mean()
        hist["EMA40W"] = hist["Close"].ewm(span=200, adjust=False).mean()
    else:
        hist["SMA50"] = [None] * len(hist)
        hist["SMA200"] = [None] * len(hist)
        hist["EMA10W"] = [None] * len(hist)
        hist["EMA20W"] = [None] * len(hist)
        hist["EMA40W"] = [None] * len(hist)

    dates = [str(d)[:16] if is_intraday else str(d)[:10] for d in hist.index]
    timestamps = [int(d.timestamp()) if hasattr(d, "timestamp") else None for d in hist.index]
    closes = [round(float(p), 2) if not pd.isna(p) else None for p in hist["Close"]]
    opens = [round(float(p), 2) if not pd.isna(p) else None for p in hist["Open"]]
    highs = [round(float(p), 2) if not pd.isna(p) else None for p in hist["High"]]
    lows = [round(float(p), 2) if not pd.isna(p) else None for p in hist["Low"]]
    sma50 = [round(float(s), 2) if not pd.isna(s) else None for s in hist["SMA50"]]
    sma200 = [round(float(s), 2) if not pd.isna(s) else None for s in hist["SMA200"]]
    ema10w = [round(float(s), 2) if not pd.isna(s) else None for s in hist["EMA10W"]]
    ema20w = [round(float(s), 2) if not pd.isna(s) else None for s in hist["EMA20W"]]
    ema40w = [round(float(s), 2) if not pd.isna(s) else None for s in hist["EMA40W"]]
    volumes = [int(v) if not pd.isna(v) else 0 for v in hist["Volume"]]

    # Candlestick objects [o, h, l, c]
    candles = []
    for o, h, l, c in zip(opens, highs, lows, closes):
        candles.append({
            "o": o, "h": h, "l": l, "c": c,
            "is_up": (c >= o) if (c is not None and o is not None) else True
        })

    max_c = float(hist["Close"].max()) if not hist.empty else 0
    min_c = float(hist["Close"].min()) if not hist.empty else 0
    avg_c = float(hist["Close"].mean()) if not hist.empty else 0

    # Clean symbol and resolve authentic live CMP
    clean_sym = norm_symbol.split(".")[0].strip().upper()
    live_cmp = None
    try:
        import quote_service
        q = quote_service.get_live_quote(clean_sym)
        if q and q.get("cmp"):
            live_cmp = float(q["cmp"])
    except Exception:
        pass
    if live_cmp is None and closes:
        live_cmp = closes[-1]

    stk_sec = ""
    stk_ind = ""
    stk_mcap = 0.0
    try:
        import quote_service
        atlas_m = quote_service._get_atlas_cache()
        ent = atlas_m.get(clean_sym) or {}
        stk_sec = ent.get("sector") or ""
        stk_ind = ent.get("industry") or ""
        stk_mcap = safe_float(ent.get("mcap_cr")) or 0.0
    except Exception:
        pass

    # TheWrap TA Flowchart & Stage 2 Analysis (strictly using authentic live CMP)
    thewrap_analysis = compute_thewrap_and_stage(
        hist, live_cmp,
        symbol=norm_symbol,
        mcap_cr=stk_mcap,
        sector=stk_sec,
        industry=stk_ind
    )

    # Enrich Hierarchical Relative Momentum (14D RSI vs Sector, Cap Tier & Benchmark)
    try:
        from rsi_service import compute_relative_rsi_hierarchy
        import quote_service
        atlas_m = quote_service._get_atlas_cache()
        ent = atlas_m.get(norm_symbol.split(".")[0]) or {}
        stk_sec = ent.get("sector") or ""
        stk_ind = ent.get("industry") or ""
        stk_mcap = safe_float(ent.get("mcap_cr")) or 0.0
        if thewrap_analysis and isinstance(thewrap_analysis, dict):
            thewrap_analysis["rsi_relative_matrix"] = compute_relative_rsi_hierarchy(
                symbol=norm_symbol,
                hist_stock_closes=closes,
                mcap_cr=stk_mcap,
                sector=stk_sec,
                industry=stk_ind
            )
    except Exception as e:
        logger.debug(f"Hierarchical RSI chart enrichment note for {norm_symbol}: {e}")

    # Compute historical valuations (PE, PB, EV/EBITDA, Mcap/Sales)
    valuations = compute_historical_valuations(t, hist, norm_symbol)

    # Extract corporate actions (Splits, Bonus adjustments)
    corp_actions = []
    try:
        if hasattr(t, "splits") and t.splits is not None and not t.splits.empty:
            for s_date, s_ratio in t.splits.items():
                if s_ratio and s_ratio != 0:
                    dt_str = str(s_date)[:10]
                    corp_actions.append({
                        "date": dt_str,
                        "type": "SPLIT" if s_ratio > 1 else ("REVERSE_SPLIT" if s_ratio < 1 else "BONUS"),
                        "ratio": float(s_ratio),
                        "label": f"Split 1:{int(s_ratio)}" if s_ratio >= 1 else f"Ratio {s_ratio}"
                    })
    except Exception:
        pass

    is_intraday = any((hasattr(d, "hour") and (d.hour or d.minute)) for d in hist.index)

    result = {
        "dates": dates,
        "timestamps": timestamps,
        "is_intraday": is_intraday,
        "prices": closes,
        "closes": closes,
        "opens": opens,
        "highs": highs,
        "lows": lows,
        "candles": candles,
        "sma50": sma50,
        "sma200": sma200,
        "ema10w": ema10w,
        "ema20w": ema20w,
        "ema40w": ema40w,
        "thewrap": thewrap_analysis,
        "stage_analysis": thewrap_analysis,
        "volumes": volumes,
        "high": round(max_c, 2),
        "low": round(min_c, 2),
        "avg": round(avg_c, 2),
        "min_price": round(min_c, 2),
        "max_price": round(max_c, 2),
        "avg_price": round(avg_c, 2),
        "valuations": valuations,
        "corporate_actions": corp_actions,
    }

    _CHART_CACHE[cache_key] = (now, result)
    return result


# Peer metrics cache (symbol -> (timestamp, data))
_PEER_METRICS_CACHE: Dict[str, tuple[float, Dict[str, Any]]] = {}


def fetch_single_peer_data(norm: str) -> Optional[Dict[str, Any]]:
    """Fetches fundamental measurements for a single peer stock from yfinance."""
    now = time.time()
    if norm in _PEER_METRICS_CACHE:
        cache_time, cached = _PEER_METRICS_CACHE[norm]
        if now - cache_time < 600:  # 10 minute TTL
            return cached

    try:
        t = yf.Ticker(norm)
        inf = t.info or {}
        q_fin = t.quarterly_financials
        fin = t.financials
        bs = t.balance_sheet

        cmp = safe_float(inf.get("currentPrice") or inf.get("regularMarketPrice") or inf.get("previousClose"))
        mcap = safe_float(inf.get("marketCap"))
        pe = safe_float(inf.get("trailingPE"))
        pb = safe_float(inf.get("priceToBook"))
        div = safe_float(inf.get("dividendYield"))
        div_pct = (div * 100) if (div and div < 0.2) else div

        # Compute 1-Week and 1-Month performance movements for peer
        week_pct = None
        month_pct = None
        try:
            hist_p = t.history(period="3mo")
            if hist_p is not None and not hist_p.empty and "Close" in hist_p:
                p_s = hist_p["Close"].dropna()
                if len(p_s) >= 2:
                    p_cmp = float(p_s.iloc[-1])
                    if not cmp:
                        cmp = p_cmp
                    idx_w = -6 if len(p_s) >= 6 else 0
                    pw = float(p_s.iloc[idx_w])
                    if pw > 0:
                        week_pct = round(((p_cmp - pw) / pw) * 100, 2)
                    idx_m = -22 if len(p_s) >= 22 else 0
                    pm = float(p_s.iloc[idx_m])
                    if pm > 0:
                        month_pct = round(((p_cmp - pm) / pm) * 100, 2)
        except Exception:
            pass

        de = safe_float(inf.get("debtToEquity"))
        de_ratio = (de / 100.0) if (de and de > 2.0) else de

        # Compute ROE
        roe_val = safe_float(inf.get("returnOnEquity"))
        if roe_val is not None:
            roe_pct = (roe_val * 100) if abs(roe_val) < 1.0 else roe_val
        else:
            roe_pct = None
            if fin is not None and not fin.empty and bs is not None and not bs.empty:
                for k in ["Net Income", "Net Income Common Stockholders"]:
                    if k in fin.index:
                        ni = extract_series_value(fin.loc[k], 0)
                        for ek in ["Stockholders Equity", "Common Stock Equity"]:
                            if ek in bs.index:
                                eq = extract_series_value(bs.loc[ek], 0)
                                if ni and eq and eq > 0:
                                    roe_pct = (ni / eq) * 100
                                break
                        break

        # Compute ROCE
        roce_pct = None
        if fin is not None and not fin.empty and bs is not None and not bs.empty:
            for ek in ["EBIT", "Operating Income"]:
                if ek in fin.index:
                    ebit = extract_series_value(fin.loc[ek], 0)
                    if "Total Assets" in bs.index and "Current Liabilities" in bs.index:
                        assets = extract_series_value(bs.loc["Total Assets"], 0)
                        liab = extract_series_value(bs.loc["Current Liabilities"], 0)
                        if ebit and assets and liab and (assets - liab) > 0:
                            roce_pct = (ebit / (assets - liab)) * 100
                    break

        # USD to INR normalization if needed
        is_usd = (inf.get("financialCurrency") == "USD")
        usd_rate = get_usdinr_rate() if is_usd else 1.0

        # Quarterly Sales, Net Profit & YoY Variations
        sales_qtr = None
        np_qtr = None
        qtr_sales_var = None
        qtr_profit_var = None

        if q_fin is not None and not q_fin.empty:
            rev_s = get_first_matching_series(q_fin, ["Total Revenue", "Operating Revenue"])
            ni_s = get_first_matching_series(q_fin, ["Net Income", "Net Income Common Stockholders"])

            if rev_s is not None and not rev_s.empty:
                raw_rev = extract_series_value(rev_s, 0)
                if raw_rev is not None:
                    sales_qtr = (raw_rev * usd_rate) / 1e7

                valid_revs = rev_s.dropna()
                if len(valid_revs) >= 2:
                    latest = float(valid_revs.iloc[0])
                    prior = float(valid_revs.iloc[4]) if len(valid_revs) >= 5 else float(valid_revs.iloc[1])
                    if prior > 0:
                        qtr_sales_var = round(((latest - prior) / prior) * 100, 1)

            if ni_s is not None and not ni_s.empty:
                raw_ni = extract_series_value(ni_s, 0)
                if raw_ni is not None:
                    np_qtr = (raw_ni * usd_rate) / 1e7

                valid_nis = ni_s.dropna()
                if len(valid_nis) >= 2:
                    latest = float(valid_nis.iloc[0])
                    prior = float(valid_nis.iloc[4]) if len(valid_nis) >= 5 else float(valid_nis.iloc[1])
                    if prior != 0:
                        qtr_profit_var = round(((latest - prior) / abs(prior)) * 100, 1)

        def format_var(v: Optional[float]) -> str:
            if v is None:
                return "-"
            p = "+" if v > 0 else ""
            return f"{p}{v:.1f}%"

        name = inf.get("shortName") or inf.get("longName") or norm
        ticker = norm.replace(".NS", "").replace(".BO", "")

        # Check SME fundamentals registry fallback
        ticker_sym = norm.replace(".NS", "").replace(".BO", "")
        sme_reg = _load_sme_fundamentals()
        sme_item = (
            sme_reg.get(norm)
            or sme_reg.get(norm.replace("-SM", ""))
            or sme_reg.get(ticker_sym)
            or sme_reg.get(ticker_sym.replace("-SM", ""))
        )
        if sme_item:
            if not mcap:
                sh = sme_item.get("shares_outstanding")
                mcap = (sh * cmp) if (sh and cmp) else sme_item.get("marketCap")
            if not pe:
                pe = safe_float(sme_item.get("stockPE"))
            if not pb:
                pb = safe_float(sme_item.get("priceToBook"))
            if roe_pct is None:
                roe_pct = safe_float(sme_item.get("roe"))
            if roce_pct is None:
                roce_pct = safe_float(sme_item.get("roce"))
            if de_ratio is None:
                de_ratio = safe_float(sme_item.get("debtToEquity"))
            if not name or name == norm:
                name = sme_item.get("name", name)

        item = {
            "symbol": norm,
            "ticker": ticker,
            "name": name,
            "cmp": format_indian_num(cmp, decimals=2) if cmp else "-",
            "weekPct": week_pct,
            "weekPct_formatted": format_var(week_pct),
            "monthPct": month_pct,
            "monthPct_formatted": format_var(month_pct),
            "pe": format_ratio(pe) if pe else "-",
            "marketCap": format_indian_num(mcap / 1e7, decimals=0) if mcap else "-",
            "divYield": format_percent(div_pct) if div_pct is not None else "-",
            "pb": format_ratio(pb) if pb else "-",
            "roe": format_percent(roe_pct) if roe_pct is not None else "-",
            "roce": format_percent(roce_pct) if roce_pct is not None else "-",
            "salesQtr": format_indian_num(sales_qtr, decimals=1) if sales_qtr else "-",
            "npQtr": format_indian_num(np_qtr, decimals=1) if np_qtr else "-",
            "qtrSalesVar": qtr_sales_var,
            "qtrSalesVar_formatted": format_var(qtr_sales_var),
            "qtrProfitVar": qtr_profit_var,
            "qtrProfitVar_formatted": format_var(qtr_profit_var),
            # Compatibility aliases
            "quarterlySalesVar_formatted": format_var(qtr_sales_var),
            "quarterlyProfitVar_formatted": format_var(qtr_profit_var),
            "qGrowth": format_var(qtr_profit_var),
            "debtToEquity": format_ratio(de_ratio) if de_ratio is not None else "-",
        }
        _PEER_METRICS_CACHE[norm] = (now, item)
        return item
    except Exception:
        return None


def get_peer_comparison_data(peer_symbols: List[str]) -> List[Dict[str, Any]]:
    """
    Fetches all key ratio measurements in parallel from yfinance for peer companies.
    """
    from concurrent.futures import ThreadPoolExecutor

    clean_symbols = []
    seen = set()

    for raw_s in peer_symbols[:15]:
        norm = resolve_peer_symbol(raw_s)
        if norm and norm not in seen:
            seen.add(norm)
            clean_symbols.append(norm)

    if not clean_symbols:
        return []

    # Parallel fetch across worker threads for superfast load
    with ThreadPoolExecutor(max_workers=min(8, len(clean_symbols))) as executor:
        results = list(executor.map(fetch_single_peer_data, clean_symbols))

    return [r for r in results if r is not None]



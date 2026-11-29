"""
Search Service for Indian Stocks.
Combines:
1. Instant in-memory search across all 2,618+ NSE listed stocks (from nse_master.json)
2. Common Indian brand aliases and abbreviations (from aliases.py)
3. Live yfinance search filtered strictly for Indian exchanges (NSE & BSE)
"""

import json
import os
import re
from typing import List, Dict, Any
import yfinance as yf
from aliases import COMMON_ALIASES, POPULAR_INDIAN_STOCKS
from app_paths import get_bundle_path

NSE_MASTER_FILE = str(get_bundle_path("nse_master.json"))

# In-memory storage of stocks
_NSE_STOCKS: List[Dict[str, str]] = []
_SEARCH_CACHE: Dict[str, List[Dict[str, Any]]] = {}


def load_nse_master():
    """Loads the NSE master stock database."""
    global _NSE_STOCKS
    if _NSE_STOCKS:
        return _NSE_STOCKS
        
    if os.path.exists(NSE_MASTER_FILE):
        try:
            with open(NSE_MASTER_FILE, "r", encoding="utf-8") as f:
                _NSE_STOCKS = json.load(f)
        except Exception as e:
            print(f"Error reading nse_master.json: {e}")
            _NSE_STOCKS = []
    return _NSE_STOCKS


# Preload on module import
load_nse_master()


def normalize_query(q: str) -> str:
    """Cleans search query string while preserving essential stock symbols."""
    return re.sub(r"[^a-zA-Z0-9\s\.\-&']", "", q.strip().lower())


def search_stocks(query: str, limit: int = 10) -> List[Dict[str, Any]]:
    """
    High-speed search across Indian stocks.
    Matches aliases, local NSE database, and live Yahoo Finance Indian equities.
    """
    raw_lower = query.strip().lower()
    clean_q = normalize_query(query)
    if not clean_q:
        return POPULAR_INDIAN_STOCKS[:limit]
        
    if clean_q in _SEARCH_CACHE:
        return _SEARCH_CACHE[clean_q][:limit]

    results: List[Dict[str, Any]] = []
    seen_symbols = set()

    # 1. Check direct alias mapping
    alias_match = COMMON_ALIASES.get(raw_lower) or COMMON_ALIASES.get(clean_q)
    if alias_match:
        # Find in master list or add directly
        stocks = load_nse_master()
        found = False
        for s in stocks:
            if s["symbol"].upper() == alias_match.upper():
                results.append({
                    "symbol": s["symbol"],
                    "ticker": s["ticker"],
                    "name": s["name"],
                    "exchange": s.get("exchange", "NSE"),
                    "score": 1000
                })
                seen_symbols.add(s["symbol"].upper())
                found = True
                break
        if not found:
            results.append({
                "symbol": alias_match,
                "ticker": alias_match.replace(".NS", "").replace(".BO", ""),
                "name": query.title(),
                "exchange": "NSE" if ".NS" in alias_match else "BSE",
                "score": 950
            })
            seen_symbols.add(alias_match.upper())

    # 2. Check if user typed ticker with or without .NS/.BO
    upper_q = clean_q.upper()
    direct_ns = f"{upper_q}.NS"
    direct_bo = f"{upper_q}.BO"

    # 3. Fast match against local NSE master database
    stocks = load_nse_master()
    exact_ticker_matches = []
    prefix_ticker_matches = []
    prefix_name_matches = []
    token_matches = []
    substring_matches = []
    tokens = clean_q.split()

    for s in stocks:
        sym = s["symbol"].upper()
        ticker = s["ticker"].upper()
        name = s["name"].lower()
        
        if sym in seen_symbols:
            continue

        if ticker == upper_q or sym == direct_ns or sym == direct_bo:
            exact_ticker_matches.append({
                "symbol": s["symbol"],
                "ticker": s["ticker"],
                "name": s["name"],
                "exchange": "NSE",
                "score": 900
            })
            seen_symbols.add(sym)
        elif ticker.startswith(upper_q):
            prefix_ticker_matches.append({
                "symbol": s["symbol"],
                "ticker": s["ticker"],
                "name": s["name"],
                "exchange": "NSE",
                "score": 800 - len(ticker)
            })
            seen_symbols.add(sym)
        elif name.startswith(clean_q):
            prefix_name_matches.append({
                "symbol": s["symbol"],
                "ticker": s["ticker"],
                "name": s["name"],
                "exchange": "NSE",
                "score": 700 - len(name)
            })
            seen_symbols.add(sym)
        elif len(tokens) > 1 and all(tok in name or tok in ticker.lower() for tok in tokens):
            token_matches.append({
                "symbol": s["symbol"],
                "ticker": s["ticker"],
                "name": s["name"],
                "exchange": "NSE",
                "score": 600
            })
            seen_symbols.add(sym)
        elif clean_q in name or clean_q in ticker.lower():
            substring_matches.append({
                "symbol": s["symbol"],
                "ticker": s["ticker"],
                "name": s["name"],
                "exchange": "NSE",
                "score": 500
            })
            seen_symbols.add(sym)

    # Sort each tier
    prefix_ticker_matches.sort(key=lambda x: x["score"], reverse=True)
    prefix_name_matches.sort(key=lambda x: x["score"], reverse=True)

    results.extend(exact_ticker_matches)
    results.extend(prefix_ticker_matches)
    results.extend(prefix_name_matches)
    results.extend(token_matches)
    results.extend(substring_matches)

    # 4. If we have fewer than limit results, search live yfinance for Indian symbols
    if len(results) < limit:
        try:
            yf_search = yf.Search(query, max_results=8)
            for quote in yf_search.quotes:
                sym = quote.get("symbol", "").upper()
                ex = quote.get("exchange", "").upper()
                ex_disp = quote.get("exchDisp", "").upper()
                qtype = quote.get("quoteType", "").upper()

                # Filter strictly for Indian exchanges (NSE or BSE)
                is_indian = (
                    sym.endswith(".NS") or
                    sym.endswith(".BO") or
                    ex in ["NSI", "BSE", "NSE"] or
                    ex_disp in ["NSE", "BOMBAY", "BSE"]
                )
                
                if is_indian and qtype in ["EQUITY", "ETF"]:
                    name = quote.get("longname") or quote.get("shortname") or sym
                    raw_ticker = sym.replace(".NS", "").replace(".BO", "")
                    clean_ticker = re.sub(r'-(?:SM|ST|BE|BZ|EQ|BL|IL|IT|RE)$', '', raw_ticker)
                    exchange = "BSE" if (sym.endswith(".BO") or "BOMBAY" in ex_disp or "BSE" in ex) else "NSE"
                    suffix = ".BO" if exchange == "BSE" else ".NS"
                    clean_sym = f"{clean_ticker}{suffix}"

                    if clean_sym not in seen_symbols:
                        results.append({
                            "symbol": clean_sym,
                            "ticker": clean_ticker,
                            "name": name,
                            "exchange": exchange,
                            "sector": quote.get("sectorDisp") or quote.get("sector") or "",
                            "score": 400
                        })
                        seen_symbols.add(clean_sym)
                        seen_symbols.add(sym)
                        if len(results) >= limit:
                            break
        except Exception as e:
            # yfinance network failure or rate limit; safe fallback to local results
            pass

    # Save in cache (keep cache size bounded)
    if len(_SEARCH_CACHE) > 500:
        _SEARCH_CACHE.clear()
    _SEARCH_CACHE[clean_q] = results

    return results[:limit]


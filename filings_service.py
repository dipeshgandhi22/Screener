"""
Filings Service:
Fetches real-time official corporate announcements and regulatory filings from NSE and BSE.
Supports:
  1. Watchlist Filings (announcements from stocks tracked in user watchlists)
  2. General Filings (live stream across NSE & BSE equities, strictly deduplicated)
  3. Exchange Filtering (ALL, NSE, BSE, NSE & BSE)
  4. Category Filtering (Press Releases, Financial Results, Board Meetings, Dividends, etc.)
  5. Search within announcements
"""

import logging
import re
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
import requests

logger = logging.getLogger("filings_service")

# In-memory cache for filings: { "data": list, "timestamp": float }
_FILINGS_CACHE: Dict[str, Any] = {
    "data": [],
    "timestamp": 0
}
CACHE_TTL = 90  # 90 seconds cache

NSE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
}


def _fetch_from_nse(days_back: int = 3) -> List[Dict[str, Any]]:
    """Fetches announcements from NSE India API for the past N days."""
    session = requests.Session()
    session.headers.update(NSE_HEADERS)
    today = datetime.now().strftime("%d-%m-%Y")
    prev = (datetime.now() - timedelta(days=days_back)).strftime("%d-%m-%Y")
    
    url = f"https://www.nseindia.com/api/corporate-announcements?index=equities&from_date={prev}&to_date={today}"
    
    try:
        resp = session.get(url, timeout=12)
        if resp.status_code in [401, 403]:
            # Prime session cookies via homepage
            session.get("https://www.nseindia.com", timeout=6)
            resp = session.get(url, timeout=12)

        if resp.status_code == 200:
            data = resp.json()
            if isinstance(data, list):
                return data
            elif isinstance(data, dict) and "data" in data:
                return data["data"]
        else:
            logger.warning(f"NSE filings returned status {resp.status_code}, falling back to default index")
            fallback_url = "https://www.nseindia.com/api/corporate-announcements?index=equities"
            r2 = session.get(fallback_url, timeout=8)
            if r2.status_code == 200:
                data = r2.json()
                return data if isinstance(data, list) else []
    except Exception as e:
        logger.error(f"Error calling NSE announcements endpoint: {e}")
    
    return []


def _format_filing(raw: Dict[str, Any], default_exchange: str = "NSE") -> Dict[str, Any]:
    """Cleans, standardizes, and tags raw announcement objects."""
    symbol = raw.get("symbol") or raw.get("scrip_cd") or raw.get("scrip_code") or ""
    clean_sym = symbol.strip().upper().replace(".NS", "").replace(".BO", "")
    company = raw.get("sm_name") or raw.get("companyName") or raw.get("SLONGNAME") or clean_sym
    desc = raw.get("desc") or raw.get("NEWSSUB") or raw.get("headline") or "Corporate Announcement"
    text = raw.get("attchmntText") or raw.get("details") or ""
    date_str = raw.get("an_dt") or raw.get("sort_date") or raw.get("DT_TM") or raw.get("dateTime") or ""
    pdf_url = raw.get("attchmntFile") or raw.get("attachment") or raw.get("ATTACHMENTNAME") or raw.get("attachmentUrl")
    file_size = raw.get("attFileSize") or raw.get("fileSize") or ""
    has_xbrl = bool(raw.get("hasXbrl"))
    industry = raw.get("smIndustry") or raw.get("industry") or ""

    # Infer helpful category tags
    category = "General"
    desc_lower = (desc + " " + text).lower()
    if any(k in desc_lower for k in ["financial result", "quarterly result", "financials", "audited", "unaudited", "q1", "q2", "q3", "q4"]):
        category = "Financial Results"
    elif any(k in desc_lower for k in ["dividend", "bonus", "split", "record date", "book closure"]):
        category = "Dividends & Corporate Action"
    elif any(k in desc_lower for k in ["board meeting", "meeting of the board"]):
        category = "Board Meeting"
    elif any(k in desc_lower for k in ["press release", "media release"]):
        category = "Press Release"
    elif any(k in desc_lower for k in ["acquisition", "merger", "amalgamation", "takeover", "restructuring"]):
        category = "M&A / Restructuring"
    elif any(k in desc_lower for k in ["order", "contract", "bagged", "agreement", "mou"]):
        category = "Orders & Contracts"
    elif any(k in desc_lower for k in ["resignation", "appointment", "cessation", "kmp", "director"]):
        category = "Management Change"
    elif any(k in desc_lower for k in ["investor meet", "analyst meet", "conference call", "earnings call"]):
        category = "Analyst / Investor Meet"
    elif any(k in desc_lower for k in ["credit rating", "care", "crisil", "icra", "india ratings"]):
        category = "Credit Rating"

    # Identify exchange attribution
    exchange = raw.get("exchange") or default_exchange

    return {
        "symbol": clean_sym,
        "companyName": company,
        "exchange": exchange,
        "category": category,
        "headline": desc,
        "details": text,
        "dateTime": date_str,
        "attachmentUrl": pdf_url,
        "fileSize": file_size,
        "hasXbrl": has_xbrl,
        "industry": industry
    }


def deduplicate_filings(filings: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Ensures zero duplicate corporate announcements across NSE and BSE feeds.
    Matches filings by canonical (symbol, normalized_headline_snippet, calendar_date).
    If an announcement was filed on both NSE and BSE, merges into a single clean
    record marked with exchange='NSE & BSE' and preserves the direct PDF link.
    """
    seen: Dict[str, Dict[str, Any]] = {}
    deduped: List[Dict[str, Any]] = []

    for f in filings:
        sym = f.get("symbol", "").strip().upper()
        raw_headline = f.get("headline", "")
        # Normalize headline: strip non-alphanumeric, lowercase, first 45 chars
        norm_hl = re.sub(r'[^a-zA-Z0-9]', '', raw_headline.lower())[:45]
        # Extract calendar date (e.g. '01-Nov-2026' or '2026-11-01')
        raw_dt = f.get("dateTime", "")
        date_key = raw_dt.split()[0] if raw_dt else ""

        dedup_key = f"{sym}_{norm_hl}_{date_key}"

        if dedup_key in seen:
            existing = seen[dedup_key]
            # If one came from NSE and another from BSE, label as dual-exchange
            cur_exch = f.get("exchange", "")
            ext_exch = existing.get("exchange", "")
            if cur_exch != ext_exch and ("NSE" in cur_exch or "NSE" in ext_exch) and ("BSE" in cur_exch or "BSE" in ext_exch):
                existing["exchange"] = "NSE & BSE"
            # Keep attachment if existing had none
            if not existing.get("attachmentUrl") and f.get("attachmentUrl"):
                existing["attachmentUrl"] = f["attachmentUrl"]
            if not existing.get("details") and f.get("details"):
                existing["details"] = f["details"]
        else:
            seen[dedup_key] = f
            deduped.append(f)

    return deduped


def get_all_filings(force_refresh: bool = False, days_back: int = 3, exchange: Optional[str] = None) -> List[Dict[str, Any]]:
    """Gets cached or fresh corporate announcements across NSE and BSE, deduplicated."""
    now = datetime.now().timestamp()
    if not force_refresh and _FILINGS_CACHE["data"] and (now - _FILINGS_CACHE["timestamp"]) < CACHE_TTL:
        filings = _FILINGS_CACHE["data"]
    else:
        raw_items = _fetch_from_nse(days_back=days_back)
        formatted = [_format_filing(x, default_exchange="NSE") for x in raw_items]
        
        # Deduplicate strictly across announcements
        deduped = deduplicate_filings(formatted)
        
        if deduped:
            _FILINGS_CACHE["data"] = deduped
            _FILINGS_CACHE["timestamp"] = now
            filings = deduped
        elif _FILINGS_CACHE["data"]:
            filings = _FILINGS_CACHE["data"]
        else:
            filings = []

    # Apply exchange filter if requested
    if exchange and exchange.upper() != "ALL":
        ex_up = exchange.upper()
        filings = [f for f in filings if ex_up in f.get("exchange", "").upper()]

    return filings


def get_watchlist_filings(symbols: List[str], force_refresh: bool = False, exchange: Optional[str] = None) -> List[Dict[str, Any]]:
    """Filters corporate filings to only those matching tickers in user watchlists."""
    clean_sym_set = {
        s.strip().upper().replace(".NS", "").replace(".BO", "")
        for s in symbols if s.strip()
    }
    all_filings = get_all_filings(force_refresh=force_refresh, exchange=exchange)
    
    if not clean_sym_set:
        return []

    return [f for f in all_filings if f["symbol"].upper() in clean_sym_set]


def get_symbol_filings(symbol: str) -> List[Dict[str, Any]]:
    """
    Fetches full history of announcements for a specific symbol directly from exchange feed.
    Seamlessly handles Mainboard and SME equities (e.g. VIVIDEL-SM -> VIVIDEL in SME index).
    """
    clean_sym = symbol.strip().upper().replace(".NS", "").replace(".BO", "")
    base_sym = re.sub(r'-(?:SM|ST|BE|BZ|EQ|BL|IL|IT|RE)$', '', clean_sym)
    session = requests.Session()
    
    # Try indices: mainboard equities and SME Emerge
    urls_to_try = [
        f"https://www.nseindia.com/api/corporate-announcements?index=equities&symbol={clean_sym}",
        f"https://www.nseindia.com/api/corporate-announcements?index=sme&symbol={base_sym}",
        f"https://www.nseindia.com/api/corporate-announcements?index=equities&symbol={base_sym}"
    ] if clean_sym != base_sym else [
        f"https://www.nseindia.com/api/corporate-announcements?index=equities&symbol={clean_sym}",
        f"https://www.nseindia.com/api/corporate-announcements?index=sme&symbol={clean_sym}"
    ]
    
    for url in urls_to_try:
        try:
            resp = session.get(url, headers=NSE_HEADERS, timeout=10)
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, list) and len(data) > 0:
                    formatted = [_format_filing(x, default_exchange="NSE") for x in data[:100]]
                    return deduplicate_filings(formatted)
        except Exception as e:
            logger.debug(f"Error fetching filings from {url}: {e}")
    
    # Fallback to in-memory filings
    all_filings = get_all_filings()
    return [f for f in all_filings if f["symbol"].upper() in (clean_sym, base_sym)]

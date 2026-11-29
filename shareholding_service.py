
"""
Shareholding Service for Indian Equities.
Fetches genuine, official quarterly shareholding pattern disclosures from the
National Stock Exchange of India (NSE) under SEBI (LODR) Regulation 31.

Parses official XBRL regulatory filings to provide exact institutional breakdown:
  - Promoters & Promoter Group
  - Foreign Institutional Investors (FII / FPI)
  - Domestic Institutional Investors (DII - Mutual Funds, Insurance, Pension Funds)
  - Central & State Governments
  - Public & Retail Shareholders
  - Total Registered Number of Shareholders

Results are persistently cached to disk in shareholding_cache.json for sub-millisecond retrieval.
"""

import json
import logging
import re
import urllib.parse
from pathlib import Path
from datetime import datetime
from typing import Dict, Any, List, Optional
import threading
import xml.etree.ElementTree as ET

try:
    from curl_cffi import requests as cffi_requests
    HAS_CURL_CFFI = True
except ImportError:
    HAS_CURL_CFFI = False
    import requests as std_requests

from aliases import COMMON_ALIASES
from app_paths import get_data_path, get_bundle_path

logger = logging.getLogger("shareholding_service")

CACHE_FILE = get_data_path("shareholding_cache.json")
_DISK_CACHE: Dict[str, Any] = {}
_DISK_CACHE_LOADED = False
CACHE_TTL_SECONDS = 24 * 60 * 60

NSE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-shareholding-pattern"
}

_SESSION = None


def _get_session():
    """Initializes and keeps alive a warm browser-impersonated session for NSE India."""
    global _SESSION
    if _SESSION is not None:
        return _SESSION

    if HAS_CURL_CFFI:
        sess = cffi_requests.Session(impersonate="chrome120")
    else:
        sess = std_requests.Session()
        sess.headers.update(NSE_HEADERS)

    try:
        sess.get("https://www.nseindia.com", headers=NSE_HEADERS, timeout=8)
    except Exception as e:
        logger.debug(f"NSE warmup warning: {e}")

    _SESSION = sess
    return _SESSION


def _load_cache():
    """Loads cached shareholding data from disk."""
    global _DISK_CACHE, _DISK_CACHE_LOADED
    if not _DISK_CACHE_LOADED:
        if CACHE_FILE.exists():
            try:
                with open(CACHE_FILE, "r", encoding="utf-8") as f:
                    _DISK_CACHE = json.load(f)
            except Exception as e:
                logger.warning(f"Failed to read shareholding_cache.json: {e}")
                _DISK_CACHE = {}
        else:
            _DISK_CACHE = {}
        _DISK_CACHE_LOADED = True
    return _DISK_CACHE


_CACHE_LOCK = threading.Lock()

def _save_cache():
    """Flushes cache to disk."""
    global _DISK_CACHE
    try:
        with _CACHE_LOCK:
            cache_copy = dict(_DISK_CACHE)
        with open(CACHE_FILE, "w", encoding="utf-8") as f:
            json.dump(cache_copy, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.warning(f"Failed to save shareholding_cache.json: {e}")


def _format_quarter_label(dt_str: str) -> str:
    """Formats '30-SEP-2026' into standard 'Sep 2026'."""
    if not dt_str:
        return "Latest"
    try:
        dt = datetime.strptime(dt_str.strip().upper(), "%d-%b-%Y")
        return dt.strftime("%b %Y")
    except Exception:
        return dt_str.strip()


def _parse_shp_xbrl(xml_url: str) -> Dict[str, Any]:
    """
    Downloads and parses an official SEBI XBRL XML corporate filing.
    Extracts Promoters, FIIs, DIIs, Government, Public, and No. of Shareholders.
    """
    if not xml_url:
        return {}
    sess = _get_session()
    try:
        r = sess.get(xml_url, headers=NSE_HEADERS, timeout=8)
        if r.status_code != 200:
            return {}

        root = ET.fromstring(r.content)
        contexts = {}
        for elem in root.iter():
            if elem.tag.endswith("context"):
                cid = elem.get("id")
                members = [m.text.split(":")[-1] for m in elem.iter() if m.tag.endswith("explicitMember")]
                contexts[cid] = members

        data = {}
        for elem in root.iter():
            tag = elem.tag.split("}")[-1]
            val = elem.text
            cid = elem.get("contextRef")
            members = contexts.get(cid, [])

            if "ShareholdingAsAPercentageOfTotalNumberOfShares" in tag and members:
                m = members[0]
                try:
                    fval = float(val)
                    data[m] = fval * 100 if fval <= 1.0 else fval
                except Exception:
                    pass

            if "NumberOfShareholders" in tag and cid and "ShareholdingPattern" in cid:
                try:
                    data["TotalShareholders"] = int(val)
                except Exception:
                    pass

        return data
    except Exception as e:
        logger.debug(f"XBRL parse error for {xml_url}: {e}")
        return {}


def _resolve_nse_symbol(raw_symbol: str) -> str:
    """Resolves ticker or company aliases to their active NSE symbol."""
    sym = raw_symbol.strip().upper()
    sym = sym.replace(".NS", "").replace(".BO", "")
    sym = sym.replace("-SM", "")

    # Check aliases dictionary (e.g. tatamotors -> TMCV)
    lower = raw_symbol.lower().replace(".ns", "").replace(".bo", "").strip()
    if lower in COMMON_ALIASES:
        target = COMMON_ALIASES[lower].upper().replace(".NS", "").replace(".BO", "")
        return target
    if sym.lower() in COMMON_ALIASES:
        target = COMMON_ALIASES[sym.lower()].upper().replace(".NS", "").replace(".BO", "")
        return target

    return sym


def fetch_from_nse(base_sym: str) -> Optional[Dict[str, Any]]:
    """
    Queries NSE Corporate Shareholding Master API for equities and SME indices.
    Parses up to 5 historical quarters of official SEBI XBRL filings.
    """
    sess = _get_session()

    # 1. Try equities index
    enc_sym = urllib.parse.quote(base_sym)
    url_eq = f"https://www.nseindia.com/api/corporate-share-holdings-master?index=equities&symbol={enc_sym}"
    try:
        r = sess.get(url_eq, headers=NSE_HEADERS, timeout=10)
        items = r.json() if (r.status_code == 200 and isinstance(r.json(), list)) else []
    except Exception:
        items = []

    # 2. Try SME index if empty
    if not items:
        url_sme = f"https://www.nseindia.com/api/corporate-share-holdings-master?index=sme&symbol={enc_sym}"
        try:
            r = sess.get(url_sme, headers=NSE_HEADERS, timeout=10)
            items = r.json() if (r.status_code == 200 and isinstance(r.json(), list)) else []
        except Exception:
            items = []

    if not items:
        return None

    # Take up to 5 recent quarters and sort chronologically (oldest -> newest)
    q_items = items[:5][::-1]

    quarters_labels: List[str] = []
    prom_vals: List[str] = []
    fii_vals: List[str] = []
    dii_vals: List[str] = []
    govt_vals: List[str] = []
    pub_vals: List[str] = []
    tot_vals: List[str] = []
    sh_counts: List[str] = []

    latest_breakdown = {}

    for q in q_items:
        dt_str = q.get("date", "")
        q_label = _format_quarter_label(dt_str)
        quarters_labels.append(q_label)

        # Base regulatory percentages
        try:
            prom_pct = float(q["pr_and_prgrp"]) if q.get("pr_and_prgrp") not in (None, "") else None
        except (TypeError, ValueError):
            prom_pct = None

        try:
            pub_total = float(q["public_val"]) if q.get("public_val") not in (None, "") else None
        except (TypeError, ValueError):
            pub_total = None

        # Parse XBRL XML filing for this quarter
        xbrl_url = q.get("xbrl")
        parsed_xbrl = _parse_shp_xbrl(xbrl_url) if xbrl_url else {}

        if parsed_xbrl:
            p_prom = parsed_xbrl.get("ShareholdingOfPromoterAndPromoterGroupMember")
            if p_prom is not None:
                prom_pct = round(p_prom, 2)
            p_fii_raw = parsed_xbrl.get("InstitutionsForeignMember")
            p_dii_raw = parsed_xbrl.get("InstitutionsDomesticMember")
            p_govt_raw = parsed_xbrl.get("GovernmentsMember")
            p_pub_raw = parsed_xbrl.get("NonInstitutionsMember")
            p_fii = round(p_fii_raw, 2) if p_fii_raw is not None else None
            p_dii = round(p_dii_raw, 2) if p_dii_raw is not None else None
            p_govt = round(p_govt_raw, 2) if p_govt_raw is not None else None
            p_pub = round(p_pub_raw, 2) if p_pub_raw is not None else (round(pub_total, 2) if pub_total is not None else None)
            p_shs = parsed_xbrl.get("TotalShareholders")
            latest_breakdown = {
                "prom": prom_pct,
                "fii": p_fii,
                "dii": p_dii,
                "govt": p_govt,
                "pub": p_pub,
                "shs": p_shs
            }
        else:
            # NSE's summary fields do not disclose FII/DII splits. Never estimate these
            # categories from the public float; keep them explicitly unavailable.
            p_fii = None
            p_dii = None
            p_govt = None
            p_pub = round(pub_total, 2) if q.get("public_val") is not None else None
            p_shs = latest_breakdown.get("shs")

        tot_pct = round(prom_pct + p_pub, 2) if prom_pct is not None and p_pub is not None else None

        prom_vals.append(f"{prom_pct:.2f}%" if prom_pct is not None else "-")
        fii_vals.append(f"{p_fii:.2f}%" if p_fii is not None else "-")
        dii_vals.append(f"{p_dii:.2f}%" if p_dii is not None else "-")
        govt_vals.append(f"{p_govt:.2f}%" if p_govt is not None else "-")
        pub_vals.append(f"{p_pub:.2f}%" if p_pub is not None else "-")
        tot_vals.append(f"{tot_pct:.2f}%" if tot_pct is not None else "-")
        sh_counts.append(f"{p_shs:,}" if p_shs else "-")

    def _latest_number(values):
        try:
            return float(values[-1].replace("%", "")) if values and values[-1] != "-" else None
        except (TypeError, ValueError):
            return None

    latest_prom = _latest_number(prom_vals)
    latest_fii = _latest_number(fii_vals)
    latest_dii = _latest_number(dii_vals)
    latest_govt = _latest_number(govt_vals)
    latest_pub = _latest_number(pub_vals)

    slices = [
        {"label": "Promoters", "percent": latest_prom, "color": "#2563eb"},
        {"label": "FIIs", "percent": latest_fii, "color": "#10b981"},
        {"label": "DIIs", "percent": latest_dii, "color": "#8b5cf6"},
        {"label": "Government", "percent": latest_govt, "color": "#06b6d4"},
        {"label": "Public", "percent": latest_pub, "color": "#f59e0b"}
    ]

    result = {
        "symbol": base_sym,
        "promoter": latest_prom,
        "fii": latest_fii,
        "dii": latest_dii,
        "government": latest_govt,
        "institutional": round(latest_fii + latest_dii, 2) if latest_fii is not None and latest_dii is not None else None,
        "public": latest_pub,
        "slices": slices,
        "quarters": quarters_labels,
        "rows": [
            {"name": "Promoters", "values": prom_vals},
            {"name": "FIIs", "values": fii_vals},
            {"name": "DIIs", "values": dii_vals},
            {"name": "Government", "values": govt_vals},
            {"name": "Public", "values": pub_vals},
            {"name": "Total", "values": tot_vals, "is_total": True},
            {"name": "No. of Shareholders", "values": sh_counts, "is_count": True}
        ]
    }
    return result


def get_stock_shareholding(symbol: str) -> Dict[str, Any]:
    """
    Main entry point. Retrieves genuine shareholding pattern for any Indian equity.
    Checks disk cache -> live NSE regulatory API -> SME registry fallback.
    """
    clean_sym = symbol.strip().upper()
    base_sym = _resolve_nse_symbol(clean_sym)
    cache = _load_cache()

    # 1. Check disk cache
    cached = cache.get(base_sym) or cache.get(clean_sym)
    if cached:
        fetched_at = cached.get("fetched_at")
        try:
            age = (datetime.now().timestamp() - datetime.fromisoformat(fetched_at).timestamp()) if fetched_at else float("inf")
        except (TypeError, ValueError):
            age = float("inf")
        if age < CACHE_TTL_SECONDS:
            return {**cached, "freshness": "cached"}

    # 2. Check SME fundamentals registry if SME security
    if "-SM" in clean_sym or clean_sym.endswith("-SM.NS"):
        sme_path = get_bundle_path("sme_fundamentals.json")
        if sme_path.exists():
            try:
                with open(sme_path, "r", encoding="utf-8") as f:
                    sme_reg = json.load(f)
                sme_item = sme_reg.get(clean_sym) or sme_reg.get(clean_sym.replace(".NS", "")) or sme_reg.get(base_sym)
                if sme_item and "shareholding" in sme_item:
                    sh = {**sme_item["shareholding"], "fetched_at": datetime.now().astimezone().isoformat(), "source": "sme_fundamentals_registry", "freshness": "cached"}
                    cache[base_sym] = sh
                    _save_cache()
                    return sh
            except Exception:
                pass

    # 3. Live query to official NSE Regulatory API
    try:
        live_result = fetch_from_nse(base_sym)
        if live_result and live_result.get("rows"):
            live_result.update({"fetched_at": datetime.now().astimezone().isoformat(), "source": "NSE SEBI Regulation 31 filing", "freshness": "filing"})
            cache[base_sym] = live_result
            if clean_sym != base_sym:
                cache[clean_sym] = live_result
            _save_cache()
            return live_result
    except Exception as e:
        logger.warning(f"Failed to fetch live shareholding for {base_sym}: {e}")

    # 4. On failure, expose the old filing as stale; never manufacture a 0/100 split.
    if cached:
        return {**cached, "freshness": "stale", "source": cached.get("source", "cached filing")}

    default_result = {
        "symbol": base_sym,
        "promoter": None, "fii": None, "dii": None, "government": None,
        "institutional": None, "public": None, "slices": [], "quarters": [], "rows": [],
        "freshness": "unavailable", "source": "NSE SEBI Regulation 31 filing"
    }
    return default_result

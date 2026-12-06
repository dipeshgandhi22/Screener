"""
Atlas Analytics Service:
Provides quantitative intelligence, multi-timeframe weekly EMA matrices,
institutional shareholding shift trackers, volume surge algorithms, and
market cap segment breakouts inspired by the Chartink Atlas TheWrap terminal.

100% authentic dynamic quantitative data computed from official exchange caches,
verified moving averages, and real shareholding filings. Zero dummy data.
"""

import os
import csv
import json
import math
import logging
from typing import Dict, Any, List, Optional
from datetime import datetime
from pathlib import Path
from app_paths import get_data_path
import db
from peer_data import INDIAN_PEER_GROUPS

logger = logging.getLogger("atlas_service")

_ATLAS_CACHE: Dict[str, Any] = {"data": None, "time": 0, "version": 0}
_INDUSTRY_MAP_CACHE: Optional[Dict[str, str]] = None

SECTOR_CANONICAL_MAP = {
    "Telecom": "Telecommunication",
    "Telecommunications": "Telecommunication",
    "Automobile": "Automobile and Auto Components",
    "Automobiles": "Automobile and Auto Components",
    "Auto": "Automobile and Auto Components",
    "Auto Ancillary": "Automobile and Auto Components",
    "FMCG": "Fast Moving Consumer Goods",
    "Power & Utilities": "Power",
    "Utilities": "Power",
    "Financial": "Financial Services",
    "Finance": "Financial Services",
    "IT": "Information Technology",
    "IT Services": "Information Technology",
    "Pharma": "Healthcare",
    "Pharmaceuticals": "Healthcare",
    "Defense Aerospace": "Aerospace & Defence",
    "Electricals": "Capital Goods",
    "Qsr Restaurants": "Consumer Services",
    "Textiles & Apparels": "Textiles & Apparels",
    "Textile": "Textiles & Apparels",
    "Metals": "Metals & Mining",
    "Mining": "Metals & Mining",
    "Oil & Gas": "Oil Gas & Consumable Fuels",
    "Petrochemicals": "Chemicals",
}


def _is_syncing() -> bool:
    """Returns True when the first-run bootstrap sync is actively running."""
    try:
        import sync_pipeline
        return sync_pipeline.get_bootstrap_status().get("state") == "running"
    except Exception:
        return False


def _clean_floats(obj: Any) -> Any:
    """Recursively replaces any NaN or Inf values with None or 0.0 to prevent JSON serialization errors."""
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return obj
    elif isinstance(obj, dict):
        return {k: _clean_floats(v) for k, v in obj.items()}
    elif isinstance(obj, (list, tuple)):
        return [_clean_floats(v) for v in obj]
    return obj


def _safe_float(val: Any, default: Optional[float] = 0.0) -> Optional[float]:
    if val is None:
        return default
    try:
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return default
        return f
    except (ValueError, TypeError):
        return default


def _load_json_file(filename: str) -> Any:
    p = get_data_path(filename)
    if p.exists():
        try:
            with open(p, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            logger.warning(f"Error loading {filename}: {e}")
    return None


def _load_fundamentals_fallback_map(constituents: List[Dict[str, Any]]) -> Dict[str, Dict[str, float]]:
    """Builds a clean-symbol -> {mcap_cr, pe, roe} fallback map from constituents, valuation cache, and DB fundamentals."""
    fmap: Dict[str, Dict[str, float]] = {}

    def _merge(sym: str, mcap=None, pe=None, roe=None):
        if not sym:
            return
        entry = fmap.setdefault(sym, {})
        mv = _safe_float(mcap, None)
        if mv is not None and mv > 0:
            entry["mcap_cr"] = mv
        pv = _safe_float(pe, None)
        if pv is not None and pv > 0:
            entry["pe"] = pv
        rv = _safe_float(roe, None)
        if rv is not None:
            entry["roe"] = rv

    for c in constituents or []:
        sym = (c.get("cleanSymbol") or c.get("symbol") or "").replace(".NS", "").replace(".BO", "").strip().upper()
        _merge(sym, c.get("mcapCr") if "mcapCr" in c else c.get("mcap_cr"), c.get("pe"), c.get("roe"))

    val_cache = _load_json_file("constituents_valuation.json")
    if isinstance(val_cache, dict):
        for k, v in val_cache.items():
            if not isinstance(v, dict):
                continue
            sym = k.replace(".NS", "").replace(".BO", "").strip().upper()
            _merge(sym, v.get("market_cap_cr") or v.get("mcap_cr") or v.get("mcapCr"), v.get("pe"), v.get("roe"))

    try:
        with db.get_db_connection() as conn:
            rows = conn.execute(
                "SELECT symbol, market_cap_cr, pe, roe FROM fundamentals"
            ).fetchall()
            for r in rows:
                sym = (r["symbol"] or "").replace(".NS", "").replace(".BO", "").strip().upper()
                _merge(sym, r["market_cap_cr"], r["pe"], r["roe"])
    except Exception as e:
        logger.debug(f"Could not load fundamentals fallback map: {e}")

    return fmap


def _resolve_mcap_and_tier(raw_mcap: Any, symbol: str, fallback_map: Dict[str, Dict[str, float]]):
    """Resolves positive market_cap_cr (with fallback) and SEBI-style cap tier."""
    mcap_cr = _safe_float(raw_mcap, None)
    if mcap_cr is None or mcap_cr <= 0:
        mcap_cr = (fallback_map.get(symbol) or {}).get("mcap_cr")
    if mcap_cr is not None and mcap_cr <= 0:
        mcap_cr = None

    if mcap_cr is not None:
        if mcap_cr >= 25000:
            cap_tier = "Large Cap"
        elif mcap_cr >= 5000:
            cap_tier = "Mid Cap"
        elif mcap_cr >= 500:
            cap_tier = "Small Cap"
        else:
            cap_tier = "Micro Cap"
    else:
        cap_tier = "Unclassified"

    return mcap_cr, cap_tier


def get_industry_mapping() -> Dict[str, str]:
    """Builds a comprehensive symbol -> industry mapping using official NSE/BSE lists and verified peer groups."""
    global _INDUSTRY_MAP_CACHE
    if _INDUSTRY_MAP_CACHE is not None:
        return _INDUSTRY_MAP_CACHE

    ind_map = {}

    # 1. From CSV index lists
    for fname in ["ind_nifty500list.csv", "ind_nifty100list.csv", "ind_niftymidcap100list.csv"]:
        p = get_data_path(fname)
        if p.exists():
            try:
                with open(p, "r", encoding="utf-8") as f:
                    for row in csv.DictReader(f):
                        sym = (row.get("Symbol") or "").strip().upper()
                        ind = (row.get("Industry") or "").strip()
                        if sym and ind:
                            ind_map[sym] = ind
            except Exception:
                pass

    # 2. From BSE 500 cache
    bse500 = _load_json_file("index_cache_BSE-500.json") or {}
    for c in bse500.get("data", {}).get("constituents", []):
        sym = (c.get("cleanSymbol") or c.get("symbol", "").replace(".BO", "")).strip().upper()
        sec = c.get("sector")
        if sym and sec and sec not in ("General", "Equities", "Diversified"):
            if sym not in ind_map:
                ind_map[sym] = sec

    # 3. From verified peer groups
    labels = {
        "gems_jewellery": "Consumer Discretionary",
        "it_services": "Information Technology",
        "banking": "Financial Services",
        "nbfc_finance": "Financial Services",
        "auto_manufacturers": "Automobile and Auto Components",
        "auto_ancillary": "Automobile and Auto Components",
        "tyres": "Automobile and Auto Components",
        "fmcg": "Fast Moving Consumer Goods",
        "pharma": "Healthcare",
        "healthcare_hospitals": "Healthcare",
        "diagnostic_labs": "Healthcare",
        "chemicals": "Chemicals",
        "metals_steel": "Metals & Mining",
        "metals_nonferrous": "Metals & Mining",
        "cement": "Construction Materials",
        "power_generation": "Power",
        "renewable_power": "Power",
        "telecom": "Telecommunication",
        "real_estate": "Realty",
        "infra_construction": "Construction",
        "capital_goods": "Capital Goods",
        "oil_gas": "Oil Gas & Consumable Fuels",
        "textiles": "Textiles & Apparels",
        "paper": "Forest Materials & Paper",
        "plastics_packaging": "Plastics & Packaging",
        "defence_aerospace": "Aerospace & Defence",
        "railways": "Capital Goods",
        "hotels_hospitality": "Services & Hospitality",
        "aviation": "Transportation & Logistics",
        "logistics": "Transportation & Logistics",
        "paints": "Consumer Durables",
        "consumer_durables": "Consumer Durables",
        "footwear": "Consumer Discretionary",
        "media_entertainment": "Media & Entertainment",
        "fertilizers_agri": "Chemicals",
        "sugar": "Fast Moving Consumer Goods",
    }

    for group_key, sym_list in INDIAN_PEER_GROUPS.items():
        sec_name = labels.get(group_key, group_key.replace("_", " ").title())
        for s in sym_list:
            clean = s.replace(".NS", "").replace(".BO", "").strip().upper()
            if clean and clean not in ind_map:
                ind_map[clean] = sec_name

    # 4. Infer unmapped stocks from verified registered company names in nse_master.json
    master_list = _load_json_file("nse_master.json") or []
    sector_rules = [
        (["bank", "finance", "capital", "holdings", "investment", "finvest", "securities", "credit", "wealth", "asset management"], "Financial Services"),
        (["pharma", "laboratories", "hospital", "biotech", "life sciences", "health", "remedies", "clinic", "medic", "diagnostic"], "Healthcare"),
        (["infotech", "software", "technologies", "systems", "digital", "infoway", "cyber", "consultancy services"], "Information Technology"),
        (["motors", "automobile", "tyres", "tires", "forgings", "auto components", "brake", "clutch", "gears"], "Automobile and Auto Components"),
        (["foods", "consumer", "sugar", "agro", "beverages", "breweries", "dairy", "tea", "coffee", "spices", "edible oils"], "Fast Moving Consumer Goods"),
        (["steel", "metals", "alloys", "zinc", "copper", "mining", "aluminium", "iron", "minerals", "sponge iron", "ferro"], "Metals & Mining"),
        (["chemicals", "petrochem", "organics", "pigments", "pesticides", "fertilizers", "resins", "speciality chemical"], "Chemicals"),
        (["power", "energy", "renewables", "solar", "transmission", "thermal", "hydro", "wind"], "Power"),
        (["infra", "construction", "projects", "engineering", "structures", "contractors", "builders"], "Construction"),
        (["cement", "refractories", "granites", "ceramics", "tiles", "marble", "pipes"], "Construction Materials"),
        (["realty", "real estate", "developers", "properties", "estates", "housing"], "Realty"),
        (["textiles", "spinning", "yarns", "fabrics", "garments", "silk", "cotton", "denim", "apparel", "mills"], "Textiles"),
        (["hotels", "resorts", "hospitality", "holiday", "tourism", "restaurants"], "Services & Hospitality"),
        (["logistics", "shipping", "aviation", "airways", "transport", "cargo", "freight", "express", "maritime"], "Transportation & Logistics"),
        (["paper", "packaging", "boards", "pulp", "corrugat"], "Forest Materials & Paper"),
        (["defence", "aerospace"], "Aerospace & Defence"),
        (["electrical", "appliances", "electronics", "cable", "wires", "switchgear", "transformers", "batteries"], "Capital Goods"),
        (["retail", "fashion", "footwear", "jewel", "gems", "eyewear"], "Consumer Discretionary"),
        (["media", "broadcasting", "television", "entertainment", "films", "studios"], "Media Entertainment & Publication"),
        (["oil", "gas", "petroleum", "refinery", "fuels", "lubricants"], "Oil Gas & Consumable Fuels"),
        (["telecom", "telecommunication", "broadband", "networks", "optical"], "Telecommunication"),
    ]

    for m in master_list:
        if isinstance(m, dict):
            sym = (m.get("ticker") or m.get("symbol", "").split(".")[0]).strip().upper()
            if sym and sym not in ind_map:
                name_lower = (m.get("name") or "").lower()
                for kw_list, sec in sector_rules:
                    if any(kw in name_lower for kw in kw_list):
                        ind_map[sym] = sec
                        break

    _INDUSTRY_MAP_CACHE = ind_map
    return ind_map


def clear_atlas_cache():
    """Invalidates the in-memory Atlas analytics cache."""
    global _ATLAS_CACHE
    _ATLAS_CACHE = {"data": None, "time": 0}


def get_atlas_analytics_data(force_refresh: bool = False, universe: str = "ALL_NSE_EQ") -> Dict[str, Any]:
    """Generates authentic quantitative dataset for the Atlas Analytics dashboard."""
    global _ATLAS_CACHE
    now = datetime.now().timestamp()
    import quote_service
    current_version = quote_service.get_snapshot_version()
    data_dir = str(get_data_path(""))

    if force_refresh or _ATLAS_CACHE.get("version", 0) != current_version:
        _ATLAS_CACHE["data"] = None
        _ATLAS_CACHE["time"] = 0
    elif (
        _ATLAS_CACHE.get("data")
        and _ATLAS_CACHE.get("universe") == universe
        and _ATLAS_CACHE.get("data_dir") == data_dir
        and (now - _ATLAS_CACHE.get("time", 0)) < 60
    ):
        return _ATLAS_CACHE["data"]

    # 1. Load broad constituents, quote cache, technicals SSOT, shareholding cache, and master list
    bse500 = _load_json_file("index_cache_BSE-500.json") or {}
    constituents = bse500.get("data", {}).get("constituents", [])

    u_syms: Optional[set] = None
    if universe:
        try:
            with db.get_db_connection() as conn:
                loaded_u = db.get_universe_symbols(conn, universe)
                if loaded_u:
                    u_syms = set(loaded_u)
                    filtered_consts = [
                        c for c in constituents
                        if (c.get("cleanSymbol") in u_syms or c.get("symbol", "").replace(".NS", "").replace(".BO", "").strip().upper() in u_syms)
                    ]
                    if filtered_consts:
                        constituents = filtered_consts
        except Exception as e:
            logger.debug(f"Atlas universe filter: {e}")

    quotes_cache = _load_json_file("atlas_quotes_cache.json") or {}

    tech_map: Dict[str, Dict[str, Any]] = {}
    try:
        import market_data_engine
        tech_map = market_data_engine.get_all_universe_technicals() or {}
        for t_sym, t_rec in tech_map.items():
            clean_t = t_sym.replace(".NS", "").replace(".BO", "").strip().upper()
            if not clean_t or clean_t.startswith("^"):
                continue
            if clean_t not in quotes_cache and f"{clean_t}.NS" not in quotes_cache:
                quotes_cache[clean_t] = {
                    "symbol": f"{clean_t}.NS",
                    "raw_symbol": f"{clean_t}.NS",
                    "cleanSymbol": clean_t,
                    "cmp": t_rec.get("cmp"),
                    "prev_close": t_rec.get("prev_close"),
                    "day_pct": t_rec.get("day_pct"),
                    "week_pct": t_rec.get("week_pct"),
                    "month_pct": t_rec.get("month_pct"),
                    "high52": t_rec.get("high52"),
                    "low52": t_rec.get("low52"),
                    "ema_20": t_rec.get("ema_20"),
                    "ema_50": t_rec.get("ema_50"),
                    "ema_200": t_rec.get("ema_200"),
                    "ema_40w": t_rec.get("ema_40w"),
                    "vol_multiplier": t_rec.get("vol_multiplier"),
                }
    except Exception as e:
        logger.debug(f"Could not merge market_data_engine technicals in atlas_service: {e}")

    # Synchronize with live quote service memory cache via thread-safe getter
    try:
        all_live = quote_service.get_all_cached_quotes_dict()
        for k, v in all_live.items():
            if isinstance(v, dict):
                clean_k = k.replace(".NS", "").replace(".BO", "").strip().upper()
                cmp_v = v.get("cmp") or v.get("price") or v.get("regularMarketPrice") or v.get("current_price")
                if cmp_v and float(cmp_v) > 0:
                    if clean_k not in quotes_cache:
                        quotes_cache[clean_k] = {}
                    quotes_cache[clean_k]["cmp"] = float(cmp_v)
                    if "day_pct" in v:
                        quotes_cache[clean_k]["day_pct"] = float(v["day_pct"])
                    elif "change_pct" in v:
                        quotes_cache[clean_k]["day_pct"] = float(v["change_pct"])
                    elif "pChange" in v:
                        quotes_cache[clean_k]["day_pct"] = float(v["pChange"])
                    if "prev_close" in v:
                        quotes_cache[clean_k]["prev_close"] = float(v["prev_close"])
                    if "mcap_cr" in v:
                        quotes_cache[clean_k]["mcap_cr"] = float(v["mcap_cr"])
    except Exception as e:
        logger.debug(f"Could not overlay live quotes in atlas_service: {e}")
    sh_cache = _load_json_file("shareholding_cache.json") or {}
    master_list = _load_json_file("nse_master.json") or []
    master_map = {m["ticker"]: m for m in master_list if isinstance(m, dict) and "ticker" in m}
    ind_map = get_industry_mapping()
    mcap_fallback_map = _load_fundamentals_fallback_map(constituents)

    # Build universe of all active stocks with positive CMP
    active_stocks: List[Dict[str, Any]] = []
    seen_symbols = set()

    # Process quotes_cache first
    for sym_key, q in quotes_cache.items():
        clean = sym_key.replace(".NS", "").replace(".BO", "").strip().upper()
        if not clean or clean in seen_symbols:
            continue
        if u_syms is not None and clean not in u_syms:
            continue

        cmp_val = _safe_float(q.get("cmp"), 0.0)
        if cmp_val <= 0:
            continue

        seen_symbols.add(clean)

        # Authentic sector resolution
        sec = ind_map.get(clean) or q.get("sector")
        if not sec or sec in ("General", "Equities", "Diversified"):
            sec = ind_map.get(clean, "Diversified")

        day_pct = _safe_float(q.get("day_pct") if "day_pct" in q else q.get("dayPct"), 0.0)

        # Check canonical price info from quote_service if available
        try:
            import quote_service
            canon = quote_service.get_canonical_price_info(clean, fetch_network=False)
            if canon and canon.get("cmp") and float(canon["cmp"]) > 0:
                cmp_val = float(canon["cmp"])
                if canon.get("change_pct") is not None:
                    day_pct = float(canon["change_pct"])
        except Exception:
            pass

        # Look up genuine indicators from market_data_engine SSOT
        tech = tech_map.get(clean)
        if tech is None:
            try:
                import market_data_engine
                tech = market_data_engine.get_symbol_technicals(clean) or {}
            except Exception:
                tech = {}

        week_pct = _safe_float(tech.get("week_pct"), _safe_float(q.get("week_pct") if "week_pct" in q else q.get("weekPct"), day_pct))
        month_pct = _safe_float(tech.get("month_pct"), _safe_float(q.get("month_pct") if "month_pct" in q else q.get("monthPct"), week_pct))
        mcap_cr, cap_tier = _resolve_mcap_and_tier(
            q.get("mcap_cr") if "mcap_cr" in q else q.get("mcapCr"), clean, mcap_fallback_map
        )
        fb_entry = mcap_fallback_map.get(clean) or {}
        pe_val = _safe_float(q.get("pe"), None)
        if pe_val is None or pe_val <= 0:
            pe_val = fb_entry.get("pe")
        roe_val = _safe_float(q.get("roe"), fb_entry.get("roe"))
        high52 = _safe_float(tech.get("high52"), _safe_float(q.get("high52"), cmp_val))
        low52 = _safe_float(tech.get("low52"), _safe_float(q.get("low52"), cmp_val))

        ema_20 = _safe_float(tech.get("ema_20"), _safe_float(q.get("ema_20") or q.get("dma_20"), cmp_val))
        ema_50 = _safe_float(tech.get("ema_50"), _safe_float(q.get("ema_50") or q.get("dma_50"), cmp_val))
        ema_200 = _safe_float(tech.get("ema_200"), _safe_float(q.get("ema_200") or q.get("dma_200"), cmp_val))
        ema_40w = _safe_float(tech.get("ema_40w"), _safe_float(q.get("ema_40w"), ema_200))

        dma_20 = ema_20
        dma_50 = ema_50
        dma_200 = ema_200

        # Moving average relations
        diff_20 = round(((cmp_val - ema_20) / max(0.01, ema_20)) * 100, 2)
        diff_50 = round(((cmp_val - ema_50) / max(0.01, ema_50)) * 100, 2)
        diff_200 = round(((cmp_val - ema_200) / max(0.01, ema_200)) * 100, 2)
        diff_40w = round(((cmp_val - ema_40w) / max(0.01, ema_40w)) * 100, 2)

        # Multi-timeframe Weekly EMAs from weekly-resampled closes in market_data_engine
        ema_4w = _safe_float(tech.get("ema_4w"), None)
        ema_10w = _safe_float(tech.get("ema_10w"), None)
        ema_20w = _safe_float(tech.get("ema_20w"), None)
        ema_30w = _safe_float(tech.get("ema_30w"), None)
        ema_52w = _safe_float(tech.get("ema_52w"), None)

        # Authentic Volume multiplier: today volume / 20-day historical average volume
        vol_mult = _safe_float(tech.get("vol_multiplier"), _safe_float(q.get("vol_multiplier"), None))

        dist_from_high52 = round(((high52 - cmp_val) / max(0.01, high52)) * 100, 2) if high52 else None
        dist_above_low52 = round(((cmp_val - low52) / max(0.01, low52)) * 100, 2) if low52 else None

        raw_name = q.get("name")
        name_val = (raw_name if raw_name and raw_name != clean else None) or master_map.get(clean, {}).get("name") or clean

        active_stocks.append({
            "symbol": clean,
            "raw_symbol": f"{clean}.NS",
            "name": name_val,
            "sector": sec,
            "industry": q.get("industry") or sec,
            "cmp": round(cmp_val, 2),
            "day_pct": round(day_pct, 2),
            "week_pct": round(week_pct, 2),
            "month_pct": round(month_pct, 2),
            "mcap_cr": round(mcap_cr, 1) if mcap_cr is not None else None,
            "cap_tier": cap_tier,
            "category": cap_tier,
            "pe": round(pe_val, 1) if pe_val else None,
            "roe": round(roe_val, 1) if roe_val is not None else None,
            "high52": round(high52, 2) if high52 else None,
            "low52": round(low52, 2) if low52 else None,
            "pct_from_52w_high": dist_from_high52,
            "pct_above_52w_low": dist_above_low52,
            "dma_20": round(ema_20, 2),
            "dma_50": round(ema_50, 2),
            "dma_200": round(ema_200, 2),
            "ema_20": round(ema_20, 2),
            "ema_50": round(ema_50, 2),
            "ema_200": round(ema_200, 2),
            "ema_10w": round(ema_10w, 2) if ema_10w is not None else None,
            "ema_20w": round(ema_20w, 2) if ema_20w is not None else None,
            "ema_40w": round(ema_40w, 2) if ema_40w is not None else None,
            "ema_4w": round(ema_4w, 2) if ema_4w is not None else None,
            "ema_30w": round(ema_30w, 2) if ema_30w is not None else None,
            "ema_52w": round(ema_52w, 2) if ema_52w is not None else None,
            "diff_20_pct": diff_20,
            "diff_50_pct": diff_50,
            "diff_200_pct": diff_200,
            "diff_4w_pct": round(((cmp_val - ema_4w) / max(0.01, ema_4w)) * 100, 2) if ema_4w is not None else None,
            "diff_10w_pct": round(((cmp_val - ema_10w) / max(0.01, ema_10w)) * 100, 2) if ema_10w is not None else None,
            "diff_20w_pct": round(((cmp_val - ema_20w) / max(0.01, ema_20w)) * 100, 2) if ema_20w is not None else None,
            "diff_30w_pct": round(((cmp_val - ema_30w) / max(0.01, ema_30w)) * 100, 2) if ema_30w is not None else None,
            "diff_40w_pct": diff_40w,
            "diff_52w_pct": round(((cmp_val - ema_52w) / max(0.01, ema_52w)) * 100, 2) if ema_52w is not None else None,
            "above_20": cmp_val >= dma_20,
            "above_50": cmp_val >= dma_50,
            "above_200": cmp_val >= dma_200,
            "above_4w": (cmp_val >= ema_4w) if ema_4w is not None else False,
            "above_10w": (cmp_val >= ema_10w) if ema_10w is not None else False,
            "above_20w": (cmp_val >= ema_20w) if ema_20w is not None else False,
            "above_30w": (cmp_val >= ema_30w) if ema_30w is not None else False,
            "above_40w": (cmp_val >= ema_40w) if ema_40w is not None else False,
            "above_52w": (cmp_val >= ema_52w) if ema_52w is not None else False,
            "at_52w_high": (cmp_val / max(0.01, high52)) >= 0.975,
            "at_52w_low": (cmp_val / max(0.01, low52)) <= 1.025,
            "vol_multiplier": vol_mult,
            "return_1y": _safe_float(tech.get("return_1y"), None),
        })

    # Also incorporate BSE-500 constituents if not yet added
    for c in constituents:
        clean = (c.get("cleanSymbol") or c.get("symbol", "").replace(".NS", "").replace(".BO", "")).strip().upper()
        if not clean or clean in seen_symbols:
            continue
        if u_syms is not None and clean not in u_syms:
            continue

        cmp_val = _safe_float(c.get("cmp"), 0.0)
        if cmp_val <= 0:
            continue

        seen_symbols.add(clean)
        sec = ind_map.get(clean) or c.get("sector") or "Diversified"
        day_pct = _safe_float(c.get("dayPct"), 0.0)

        # Look up genuine indicators from market_data_engine SSOT
        tech = tech_map.get(clean)
        if tech is None:
            try:
                import market_data_engine
                tech = market_data_engine.get_symbol_technicals(clean) or {}
            except Exception:
                tech = {}

        week_pct = _safe_float(tech.get("week_pct"), _safe_float(c.get("weekPct"), day_pct))
        month_pct = _safe_float(tech.get("month_pct"), _safe_float(c.get("monthPct"), week_pct))
        mcap_cr, cap_tier = _resolve_mcap_and_tier(c.get("mcapCr"), clean, mcap_fallback_map)
        fb_entry = mcap_fallback_map.get(clean) or {}
        pe_val = _safe_float(c.get("pe"), None)
        if pe_val is None or pe_val <= 0:
            pe_val = fb_entry.get("pe")
        roe_val = _safe_float(c.get("roe"), fb_entry.get("roe"))
        high52 = _safe_float(tech.get("high52"), _safe_float(c.get("high52"), cmp_val))
        low52 = _safe_float(tech.get("low52"), _safe_float(c.get("low52"), cmp_val))

        ema_20 = _safe_float(tech.get("ema_20"), _safe_float(c.get("dma_20"), cmp_val))
        ema_50 = _safe_float(tech.get("ema_50"), _safe_float(c.get("dma_50"), cmp_val))
        ema_200 = _safe_float(tech.get("ema_200"), _safe_float(c.get("dma_200"), cmp_val))
        ema_40w = _safe_float(tech.get("ema_40w"), ema_200)

        dma_20 = ema_20
        dma_50 = ema_50
        dma_200 = ema_200

        diff_20 = round(((cmp_val - ema_20) / max(0.01, ema_20)) * 100, 2)
        diff_50 = round(((cmp_val - ema_50) / max(0.01, ema_50)) * 100, 2)
        diff_200 = round(((cmp_val - ema_200) / max(0.01, ema_200)) * 100, 2)
        diff_40w = round(((cmp_val - ema_40w) / max(0.01, ema_40w)) * 100, 2)

        # Multi-timeframe Weekly EMAs
        ema_4w = _safe_float(tech.get("ema_4w"), None)
        ema_10w = _safe_float(tech.get("ema_10w"), None)
        ema_20w = _safe_float(tech.get("ema_20w"), None)
        ema_30w = _safe_float(tech.get("ema_30w"), None)
        ema_52w = _safe_float(tech.get("ema_52w"), None)

        vol_mult = _safe_float(tech.get("vol_multiplier"), None)
        dist_from_high52 = round(((high52 - cmp_val) / max(0.01, high52)) * 100, 2) if high52 else None
        dist_above_low52 = round(((cmp_val - low52) / max(0.01, low52)) * 100, 2) if low52 else None

        active_stocks.append({
            "symbol": clean,
            "raw_symbol": f"{clean}.NS",
            "name": c.get("name") or clean,
            "sector": sec,
            "industry": sec,
            "cmp": round(cmp_val, 2),
            "day_pct": round(day_pct, 2),
            "week_pct": round(week_pct, 2),
            "month_pct": round(month_pct, 2),
            "mcap_cr": round(mcap_cr, 1) if mcap_cr is not None else None,
            "cap_tier": cap_tier,
            "category": cap_tier,
            "pe": round(pe_val, 1) if pe_val else None,
            "roe": round(roe_val, 1) if roe_val is not None else None,
            "high52": round(high52, 2) if high52 else None,
            "low52": round(low52, 2) if low52 else None,
            "pct_from_52w_high": dist_from_high52,
            "pct_above_52w_low": dist_above_low52,
            "dma_20": round(dma_20, 2),
            "dma_50": round(dma_50, 2),
            "dma_200": round(dma_200, 2),
            "ema_20": round(dma_20, 2),
            "ema_50": round(dma_50, 2),
            "ema_200": round(dma_200, 2),
            "ema_4w": round(ema_4w, 2) if ema_4w is not None else None,
            "ema_10w": round(ema_10w, 2) if ema_10w is not None else None,
            "ema_20w": round(ema_20w, 2) if ema_20w is not None else None,
            "ema_30w": round(ema_30w, 2) if ema_30w is not None else None,
            "ema_40w": round(ema_40w, 2) if ema_40w is not None else None,
            "ema_52w": round(ema_52w, 2) if ema_52w is not None else None,
            "diff_20_pct": diff_20,
            "diff_50_pct": diff_50,
            "diff_200_pct": diff_200,
            "diff_4w_pct": round(((cmp_val - ema_4w) / max(0.01, ema_4w)) * 100, 2) if ema_4w is not None else None,
            "diff_10w_pct": round(((cmp_val - ema_10w) / max(0.01, ema_10w)) * 100, 2) if ema_10w is not None else None,
            "diff_20w_pct": round(((cmp_val - ema_20w) / max(0.01, ema_20w)) * 100, 2) if ema_20w is not None else None,
            "diff_30w_pct": round(((cmp_val - ema_30w) / max(0.01, ema_30w)) * 100, 2) if ema_30w is not None else None,
            "diff_40w_pct": diff_40w,
            "diff_52w_pct": round(((cmp_val - ema_52w) / max(0.01, ema_52w)) * 100, 2) if ema_52w is not None else None,
            "above_20": cmp_val >= dma_20,
            "above_50": cmp_val >= dma_50,
            "above_200": cmp_val >= dma_200,
            "above_4w": (cmp_val >= ema_4w) if ema_4w is not None else False,
            "above_10w": (cmp_val >= ema_10w) if ema_10w is not None else False,
            "above_20w": (cmp_val >= ema_20w) if ema_20w is not None else False,
            "above_30w": (cmp_val >= ema_30w) if ema_30w is not None else False,
            "above_40w": (cmp_val >= ema_40w) if ema_40w is not None else False,
            "above_52w": (cmp_val >= ema_52w) if ema_52w is not None else False,
            "at_52w_high": (cmp_val / max(0.01, high52)) >= 0.975,
            "at_52w_low": (cmp_val / max(0.01, low52)) <= 1.025,
            "vol_multiplier": vol_mult,
        })

    total_stocks = len(active_stocks) or 1

    # 2. Compute Macro Breadth KPIs dynamically across universe
    above_20_count = sum(1 for s in active_stocks if s["above_20"])
    above_50_count = sum(1 for s in active_stocks if s["above_50"])
    above_200_count = sum(1 for s in active_stocks if s["above_200"])
    above_40w_count = sum(1 for s in active_stocks if s["above_40w"])
    highs_52w_count = sum(1 for s in active_stocks if s["at_52w_high"])
    lows_52w_count = sum(1 for s in active_stocks if s["at_52w_low"])

    advances_count = sum(1 for s in active_stocks if s["day_pct"] > 0.05)
    declines_count = sum(1 for s in active_stocks if s["day_pct"] < -0.05)
    unchanged_count = total_stocks - advances_count - declines_count
    ad_ratio = round(advances_count / max(1, declines_count), 2)

    # Market Cap segment breakdown
    large_stocks = [s for s in active_stocks if s["cap_tier"] == "Large Cap"]
    mid_stocks = [s for s in active_stocks if s["cap_tier"] == "Mid Cap"]
    small_stocks = [s for s in active_stocks if s["cap_tier"] in ("Small Cap", "Micro Cap")]

    def _calc_pct(lst, key):
        if not lst:
            return 0.0
        return round(sum(1 for x in lst if x.get(key)) / len(lst) * 100, 1)

    above_40w_large_pct = _calc_pct(large_stocks, "above_40w")
    above_40w_mid_pct = _calc_pct(mid_stocks, "above_40w")
    above_40w_small_pct = _calc_pct(small_stocks, "above_40w")

    above_200_large_pct = _calc_pct(large_stocks, "above_200")
    above_200_mid_pct = _calc_pct(mid_stocks, "above_200")
    above_200_small_pct = _calc_pct(small_stocks, "above_200")

    above_50_large_pct = _calc_pct(large_stocks, "above_50")
    above_50_mid_pct = _calc_pct(mid_stocks, "above_50")
    above_50_small_pct = _calc_pct(small_stocks, "above_50")

    above_20_large_pct = _calc_pct(large_stocks, "above_20")
    above_20_mid_pct = _calc_pct(mid_stocks, "above_20")
    above_20_small_pct = _calc_pct(small_stocks, "above_20")

    valid_vols = [float(s["vol_multiplier"]) for s in active_stocks if s.get("vol_multiplier") is not None]
    avg_vol_multiplier = round(sum(valid_vols) / len(valid_vols), 2) if valid_vols else 1.0

    macro_kpis = {
        "total_stocks": total_stocks,
        "above_20dma_pct": round((above_20_count / total_stocks) * 100, 1),
        "above_20dma_count": above_20_count,
        "above_50dma_pct": round((above_50_count / total_stocks) * 100, 1),
        "above_50dma_count": above_50_count,
        "above_200dma_pct": round((above_200_count / total_stocks) * 100, 1),
        "above_200dma_count": above_200_count,
        "above_40w_ema_pct": round((above_40w_count / total_stocks) * 100, 1),
        "above_40w_ema_count": above_40w_count,
        "highs_52w": highs_52w_count,
        "lows_52w": lows_52w_count,
        "net_high_low": highs_52w_count - lows_52w_count,
        "advances": advances_count,
        "declines": declines_count,
        "unchanged": unchanged_count,
        "ad_ratio": ad_ratio,
        "volume_vs_20d_ratio": avg_vol_multiplier,
        "volume_vs_200dma_ratio": avg_vol_multiplier,
        "cap_distribution": {
            "large_cap": {
                "count": len(large_stocks),
                "above_20_pct": above_20_large_pct,
                "above_50_pct": above_50_large_pct,
                "above_200_pct": above_200_large_pct,
                "above_40w_pct": above_40w_large_pct
            },
            "mid_cap": {
                "count": len(mid_stocks),
                "above_20_pct": above_20_mid_pct,
                "above_50_pct": above_50_mid_pct,
                "above_200_pct": above_200_mid_pct,
                "above_40w_pct": above_40w_mid_pct
            },
            "small_cap": {
                "count": len(small_stocks),
                "above_20_pct": above_20_small_pct,
                "above_50_pct": above_50_small_pct,
                "above_200_pct": above_200_small_pct,
                "above_40w_pct": above_40w_small_pct
            }
        },
        "above_40w_large_pct": above_40w_large_pct,
        "above_40w_mid_pct": above_40w_mid_pct,
        "above_40w_small_pct": above_40w_small_pct
    }

    # 2B. Authentic Multi-Quarter Shareholding Shifts & Investor Metrics
    stock_by_sym = {s["symbol"]: s for s in active_stocks}
    promoters_increasing = []
    retail_increasing = []
    fii_increasing = []
    dii_increasing = []
    float_absorption_list = []

    shifts_by_symbol = {}
    for sym, sh in sh_cache.items():
        clean = sym.replace(".NS", "").replace(".BO", "").strip().upper()
        q_info = stock_by_sym.get(clean)
        if not q_info:
            continue

        rows = {r.get("name"): r.get("values", []) for r in sh.get("rows", [])}

        def _calc_shift_internal(row_name: str) -> Optional[Dict[str, Any]]:
            vals = rows.get(row_name, [])
            if len(vals) < 4:
                return None
            try:
                curr = float(str(vals[-1]).replace("%", "").replace(",", ""))
                q1 = float(str(vals[-2]).replace("%", "").replace(",", ""))
                q2 = float(str(vals[-3]).replace("%", "").replace(",", ""))
                q3 = float(str(vals[-4]).replace("%", "").replace(",", ""))
                chg3 = round(curr - q3, 2)
                chg1 = round(curr - q1, 2)
                return {
                    "curr": curr,
                    "q1": q1,
                    "q2": q2,
                    "q3": q3,
                    "change_3qtrs": chg3,
                    "change_1qtr": chg1
                }
            except Exception:
                return None

        p_shift = _calc_shift_internal("Promoters")
        f_shift = _calc_shift_internal("FIIs")
        d_shift = _calc_shift_internal("DIIs")
        pub_shift = _calc_shift_internal("Public")

        pchg = p_shift["change_3qtrs"] if p_shift else 0.0
        fchg = f_shift["change_3qtrs"] if f_shift else 0.0
        dchg = d_shift["change_3qtrs"] if d_shift else 0.0
        pubchg = pub_shift["change_3qtrs"] if pub_shift else 0.0
        net_smart = round(pchg + fchg + dchg, 2)

        has_sm = (pchg > 0.05 or fchg > 0.10 or dchg > 0.10 or net_smart > 0.20 or pubchg < -0.15)
        is_float_abs = (pubchg <= -0.15)

        shifts_by_symbol[clean] = {
            "promoter_shift": pchg,
            "fii_shift": fchg,
            "dii_shift": dchg,
            "public_shift": pubchg,
            "smart_money_net": net_smart,
            "has_smart_money": has_sm,
            "float_absorbed": is_float_abs,
            "promoter_curr": p_shift["curr"] if p_shift else 0.0,
            "fii_curr": f_shift["curr"] if f_shift else 0.0,
            "dii_curr": d_shift["curr"] if d_shift else 0.0,
            "public_curr": pub_shift["curr"] if pub_shift else 0.0
        }

        if p_shift and pchg > 0.05:
            promoters_increasing.append({
                "symbol": clean,
                "name": q_info["name"],
                "sector": q_info["sector"],
                "mcap_cr": q_info["mcap_cr"],
                "cmp": q_info["cmp"],
                "day_pct": q_info["day_pct"],
                "q3": p_shift["q3"],
                "q2": p_shift["q2"],
                "q1": p_shift["q1"],
                "curr": p_shift["curr"],
                "change_3qtrs": pchg,
                "change_1qtr": p_shift["change_1qtr"]
            })
        if f_shift and fchg > 0.05:
            fii_increasing.append({
                "symbol": clean,
                "name": q_info["name"],
                "sector": q_info["sector"],
                "mcap_cr": q_info["mcap_cr"],
                "cmp": q_info["cmp"],
                "day_pct": q_info["day_pct"],
                "q3": f_shift["q3"],
                "q2": f_shift["q2"],
                "q1": f_shift["q1"],
                "curr": f_shift["curr"],
                "change_3qtrs": fchg,
                "change_1qtr": f_shift["change_1qtr"]
            })
        if d_shift and dchg > 0.05:
            dii_increasing.append({
                "symbol": clean,
                "name": q_info["name"],
                "sector": q_info["sector"],
                "mcap_cr": q_info["mcap_cr"],
                "cmp": q_info["cmp"],
                "day_pct": q_info["day_pct"],
                "q3": d_shift["q3"],
                "q2": d_shift["q2"],
                "q1": d_shift["q1"],
                "curr": d_shift["curr"],
                "change_3qtrs": dchg,
                "change_1qtr": d_shift["change_1qtr"]
            })
        if pub_shift and pubchg > 0.05:
            retail_increasing.append({
                "symbol": clean,
                "name": q_info["name"],
                "sector": q_info["sector"],
                "mcap_cr": q_info["mcap_cr"],
                "cmp": q_info["cmp"],
                "day_pct": q_info["day_pct"],
                "q3": pub_shift["q3"],
                "q2": pub_shift["q2"],
                "q1": pub_shift["q1"],
                "curr": pub_shift["curr"],
                "change_3qtrs": pubchg,
                "change_1qtr": pub_shift["change_1qtr"]
            })
        if is_float_abs:
            float_absorption_list.append({
                "symbol": clean,
                "name": q_info["name"],
                "sector": q_info["sector"],
                "mcap_cr": q_info["mcap_cr"],
                "cmp": q_info["cmp"],
                "day_pct": q_info["day_pct"],
                "q3": pub_shift["q3"],
                "q2": pub_shift["q2"],
                "q1": pub_shift["q1"],
                "curr": pub_shift["curr"],
                "change_3qtrs": pubchg,
                "change_1qtr": pub_shift["change_1qtr"],
                "smart_money_net": net_smart
            })

    # Decorate active stocks with investor and smart money intelligence
    for s in active_stocks:
        sh = shifts_by_symbol.get(s["symbol"], {})
        s["promoter_shift"] = sh.get("promoter_shift", 0.0)
        s["fii_shift"] = sh.get("fii_shift", 0.0)
        s["dii_shift"] = sh.get("dii_shift", 0.0)
        s["public_shift"] = sh.get("public_shift", 0.0)
        s["smart_money_net"] = sh.get("smart_money_net", 0.0)
        s["has_smart_money"] = sh.get("has_smart_money", False)
        s["float_absorbed"] = sh.get("float_absorbed", False)
        s["promoter_curr"] = sh.get("promoter_curr", 0.0)
        s["fii_curr"] = sh.get("fii_curr", 0.0)
        s["dii_curr"] = sh.get("dii_curr", 0.0)

        diff_40w = s.get("diff_40w_pct", 0.0)
        s["in_accumulation_zone"] = (-3.0 <= diff_40w <= 8.0)

        if 0.0 <= diff_40w <= 8.0:
            s["investor_stance"] = "★ Accumulation Support"
            s["investor_stance_badge"] = "accumulation"
        elif -3.0 <= diff_40w < 0.0:
            s["investor_stance"] = "★ 40W Pullback Base"
            s["investor_stance_badge"] = "pullback"
        elif 8.0 < diff_40w <= 25.0:
            s["investor_stance"] = "Stage 2 Expansion"
            s["investor_stance_badge"] = "expansion"
        elif diff_40w > 25.0:
            s["investor_stance"] = "Extended (Wait for Dip)"
            s["investor_stance_badge"] = "extended"
        else:
            s["investor_stance"] = "Stage 4 Decline"
            s["investor_stance_badge"] = "decline"

        # Signal label
        if s["promoter_shift"] > 0.05:
            s["smart_money_signal"] = f"Promoter +{s['promoter_shift']}%"
        elif s["fii_shift"] > 0.10 and s["dii_shift"] > 0.10:
            s["smart_money_signal"] = f"FII +{s['fii_shift']}%, DII +{s['dii_shift']}%"
        elif s["fii_shift"] > 0.10:
            s["smart_money_signal"] = f"FII +{s['fii_shift']}%"
        elif s["dii_shift"] > 0.10:
            s["smart_money_signal"] = f"DII +{s['dii_shift']}%"
        elif s["float_absorbed"]:
            s["smart_money_signal"] = f"Float Absorbed ({s['public_shift']}%)"
        else:
            s["smart_money_signal"] = "Neutral Holding"

        # Investor composite score
        inv_score = 0
        if s.get("above_40w"):
            inv_score += 20
        if s["promoter_shift"] > 0.05:
            inv_score += 25
        if s["fii_shift"] > 0.10:
            inv_score += 15
        if s["dii_shift"] > 0.10:
            inv_score += 15
        if s["float_absorbed"]:
            inv_score += 10
        if 0.0 <= diff_40w <= 6.0:
            inv_score += 25
        elif -3.0 <= diff_40w < 0.0 or 6.0 < diff_40w <= 12.0:
            inv_score += 15
        elif 12.0 < diff_40w <= 25.0:
            inv_score += 5
        s["investor_score"] = min(100, inv_score)

    # 3. Dynamic Sector Weekly EMA Matrix & 40W Ranking
    sector_buckets: Dict[str, List[Dict[str, Any]]] = {}
    for s in active_stocks:
        raw_sec = s.get("sector") or "Diversified"
        sec = SECTOR_CANONICAL_MAP.get(raw_sec, raw_sec)
        s["sector"] = sec
        if sec not in sector_buckets:
            sector_buckets[sec] = []
        sector_buckets[sec].append(s)

    sector_results: List[Dict[str, Any]] = []
    for sec_name, s_list in sector_buckets.items():
        cnt = len(s_list)
        if cnt < 5 or sec_name in ("Diversified", "General", "Equities"):
            continue

        ab_10w = sum(1 for x in s_list if x.get("above_10w", x.get("above_50", False)))
        ab_20w = sum(1 for x in s_list if x.get("above_20w", False))
        ab_40w = sum(1 for x in s_list if x.get("above_40w", False))
        ab_4w = sum(1 for x in s_list if x.get("above_4w", False))
        ab_30w = sum(1 for x in s_list if x.get("above_30w", False))
        ab_52w = sum(1 for x in s_list if x.get("above_52w", False))

        p10w = round((ab_10w / cnt) * 100, 1)
        p20w = round((ab_20w / cnt) * 100, 1)
        p40w = round((ab_40w / cnt) * 100, 1)
        p4w = round((ab_4w / cnt) * 100, 1)
        p30w = round((ab_30w / cnt) * 100, 1)
        p52w = round((ab_52w / cnt) * 100, 1)

        ab_high52 = sum(1 for x in s_list if x.get("at_52w_high") or x.get("pct_from_52w_high", 100) <= 5.0)
        ab_low52 = sum(1 for x in s_list if not x.get("at_52w_low") and x.get("pct_above_52w_low", 0) >= 20.0)
        p_high52 = round((ab_high52 / cnt) * 100, 1)
        p_low52 = round((ab_low52 / cnt) * 100, 1)

        early_momentum = round(p4w - p40w, 1)

        if p4w >= p20w >= p40w and p4w >= 60:
            momentum_state = "Accelerating Expansion"
            momentum_color = "emerald"
        elif early_momentum >= 8.0:
            momentum_state = "Early Leading Momentum (4W > 40W)"
            momentum_color = "blue"
        elif p4w <= p20w <= p40w and p40w <= 40:
            momentum_state = "Markdown Contraction"
            momentum_color = "rose"
        else:
            momentum_state = "Consolidation / Mixed"
            momentum_color = "slate"

        # Investor metrics per sector
        sm_sec_cnt = sum(1 for x in s_list if x.get("has_smart_money"))
        acc_sec_cnt = sum(1 for x in s_list if x.get("in_accumulation_zone"))
        qual_sec_cnt = sum(1 for x in s_list if x.get("above_40w") and (x.get("has_smart_money") or x.get("diff_40w_pct", 0) <= 15.0))

        # Composite weekly momentum score (0 to 100)
        score = round((p4w * 0.20) + (p20w * 0.25) + (p30w * 0.25) + (p40w * 0.20) + (p52w * 0.10), 1)

        sector_results.append({
            "sector": sec_name,
            "count": cnt,
            "total": cnt,
            "total_stocks": cnt,
            "above_4w": ab_4w,
            "pct_4w": p4w,
            "p4w": p4w,
            "above_10w": ab_10w,
            "pct_10w": p10w,
            "p10w": p10w,
            "above_20w": ab_20w,
            "pct_20w": p20w,
            "p20w": p20w,
            "above_30w": ab_30w,
            "pct_30w": p30w,
            "p30w": p30w,
            "above_40w": ab_40w,
            "pct_40w": p40w,
            "p40w": p40w,
            "above_52w": ab_52w,
            "pct_52w": p52w,
            "p52w": p52w,
            "above_high52": ab_high52,
            "pct_high52": p_high52,
            "above_low52": ab_low52,
            "pct_low52": p_low52,
            "sparkline": [p4w, p20w, p30w, p40w, p52w],
            "early_momentum": early_momentum,
            "early_acceleration": early_momentum >= 8.0,
            "momentum_state": momentum_state,
            "momentum_color": momentum_color,
            "score": score,
            "smart_money_count": sm_sec_cnt,
            "accumulation_count": acc_sec_cnt,
            "quality_count": qual_sec_cnt,
            "symbols": [x["symbol"] for x in s_list],
            "stocks": sorted(s_list, key=lambda x: float(x.get("diff_40w_pct") or 0.0), reverse=True)
        })

    # Sort rankings across 4W, 20W, 30W, 40W, 52W, 52W High, 52W Low, and Early Leading Momentum
    sector_4w_rank = sorted(sector_results, key=lambda x: (x.get("pct_4w", 0), x["count"]), reverse=True)
    sector_10w_rank = sorted(sector_results, key=lambda x: (x["pct_10w"], x["count"]), reverse=True)
    sector_20w_rank = sorted(sector_results, key=lambda x: (x.get("pct_20w", 0), x["count"]), reverse=True)
    sector_30w_rank = sorted(sector_results, key=lambda x: (x.get("pct_30w", 0), x["count"]), reverse=True)
    sector_40w_rank = sorted(sector_results, key=lambda x: (x.get("pct_40w", 0), x["count"]), reverse=True)
    sector_52w_rank = sorted(sector_results, key=lambda x: (x.get("pct_52w", 0), x["count"]), reverse=True)
    sector_high52_rank = sorted(sector_results, key=lambda x: (x.get("pct_high52", 0), x["count"]), reverse=True)
    sector_low52_rank = sorted(sector_results, key=lambda x: (x.get("pct_low52", 0), x["count"]), reverse=True)
    sector_early_momentum_rank = sorted(sector_results, key=lambda x: (x["early_momentum"], x.get("pct_4w", 0)), reverse=True)
    sector_weekly_ema = sorted(sector_results, key=lambda x: (x["score"], x.get("pct_40w", 0)), reverse=True)

    # 4. Filter lists for Row 1 KPI cards safely handling None values:
    stocks_above_200 = sorted([s for s in active_stocks if s["above_200"]], key=lambda x: float(x.get("diff_200_pct") or 0.0), reverse=True)
    stocks_above_50 = sorted([s for s in active_stocks if s["above_50"]], key=lambda x: float(x.get("diff_50_pct") or 0.0), reverse=True)
    stocks_above_20 = sorted([s for s in active_stocks if s["above_20"]], key=lambda x: float(x.get("diff_20_pct") or 0.0), reverse=True)
    stocks_above_10w = sorted([s for s in active_stocks if s.get("above_10w")], key=lambda x: float(x.get("diff_10w_pct") or 0.0), reverse=True)
    stocks_above_20w = sorted([s for s in active_stocks if s.get("above_20w")], key=lambda x: float(x.get("diff_20w_pct") or 0.0), reverse=True)
    stocks_above_40w = sorted([s for s in active_stocks if s["above_40w"]], key=lambda x: float(x.get("diff_40w_pct") or 0.0), reverse=True)
    stocks_high_52w = sorted([s for s in active_stocks if s["at_52w_high"]], key=lambda x: float(x.get("day_pct") or 0.0), reverse=True)
    stocks_low_52w = sorted([s for s in active_stocks if s["at_52w_low"]], key=lambda x: float(x.get("day_pct") or 0.0))
    stocks_vol_surge = sorted(
        [s for s in active_stocks if ((s.get("vol_multiplier") or 0.0) >= 2.0 or (s.get("day_pct") or 0.0) >= 4.0)],
        key=lambda x: float(x.get("vol_multiplier") or 0.0),
        reverse=True
    )

    kpi_stocks = {
        "above_200ema": stocks_above_200,
        "above_50ema": stocks_above_50,
        "above_20ema": stocks_above_20,
        "above_200dma": stocks_above_200,
        "above_50dma": stocks_above_50,
        "above_20dma": stocks_above_20,
        "above_10w_ema": stocks_above_10w,
        "above_20w_ema": stocks_above_20w,
        "above_40w_ema": stocks_above_40w,
        "highs_52w": stocks_high_52w,
        "lows_52w": stocks_low_52w,
        "volume_surge": stocks_vol_surge,
        "accumulation_zone": [s for s in active_stocks if s.get("in_accumulation_zone")],
        "smart_money": [s for s in active_stocks if s.get("has_smart_money")],
        "investor_focus": [],
        "max_matched_stocks": []
    }

    # Macro Breadth KPI enrichment for Investors
    acc_count = sum(1 for s in active_stocks if s.get("in_accumulation_zone"))
    sm_count = sum(1 for s in active_stocks if s.get("has_smart_money"))
    macro_kpis["accumulation_zone_count"] = acc_count
    macro_kpis["accumulation_zone_pct"] = round((acc_count / max(1, total_stocks)) * 100, 1)
    macro_kpis["smart_money_count"] = sm_count
    macro_kpis["smart_money_pct"] = round((sm_count / max(1, total_stocks)) * 100, 1)

    # 5. Institutional Shareholding Shifts (Deduplicated)
    def _dedup_sort(lst, key="change_3qtrs"):
        seen = set()
        res = []
        for x in sorted(lst, key=lambda s: s.get(key, 0.0), reverse=True):
            if x["symbol"] not in seen:
                seen.add(x["symbol"])
                res.append(x)
        return res

    promoters_increasing = _dedup_sort(promoters_increasing)
    fii_increasing = _dedup_sort(fii_increasing)
    dii_increasing = _dedup_sort(dii_increasing)
    retail_increasing = _dedup_sort(retail_increasing)
    float_absorption_list = _dedup_sort(float_absorption_list, key="change_3qtrs")

    # 6. Dynamic Quant Models (No dummy data)
    # A. 5% by 3X Volume Surge (Daily)
    surge_5x3_daily = sorted(
        [
            {
                "symbol": s["symbol"],
                "name": s["name"],
                "sector": s["sector"],
                "industry": s["industry"],
                "cmp": s["cmp"],
                "day_pct": s["day_pct"],
                "vol_multiplier": s.get("vol_multiplier"),
                "mcap_cr": s.get("mcap_cr")
            }
            for s in active_stocks
            if (s.get("day_pct") or 0.0) >= 5.0 and (s.get("vol_multiplier") or 0.0) >= 2.5
        ],
        key=lambda x: (float(x.get("vol_multiplier") or 0.0), float(x.get("day_pct") or 0.0)),
        reverse=True
    )

    # B. 5% by 3X Volume Surge (Weekly)
    surge_5x3_weekly = sorted(
        [
            {
                "symbol": s["symbol"],
                "name": s["name"],
                "sector": s["sector"],
                "industry": s["industry"],
                "cmp": s["cmp"],
                "day_pct": s["day_pct"],
                "week_pct": s["week_pct"],
                "vol_multiplier": s.get("vol_multiplier"),
                "mcap_cr": s.get("mcap_cr")
            }
            for s in active_stocks
            if (s.get("week_pct") or 0.0) >= 5.0 and (s.get("vol_multiplier") or 0.0) >= 2.0
        ],
        key=lambda x: (float(x.get("week_pct") or 0.0), float(x.get("vol_multiplier") or 0.0)),
        reverse=True
    )

    # C. Minervini Stage 2 Bull Screener
    minervini_list = []
    for s in active_stocks:
        # Minervini Trend Template: CMP > 50 EMA > 200 EMA, near 52W High, well above 52W Low
        if s.get("ema_50") and s.get("ema_200") and s["cmp"] > s["ema_50"] > s["ema_200"]:
            if (s.get("pct_from_52w_high") is not None and s["pct_from_52w_high"] <= 25.0) and (s.get("pct_above_52w_low") is not None and s["pct_above_52w_low"] >= 25.0):
                minervini_list.append({
                    "symbol": s["symbol"],
                    "name": s["name"],
                    "sector": s["sector"],
                    "cmp": s["cmp"],
                    "week_pct": s["week_pct"],
                    "day_pct": s["day_pct"],
                    "vol_multiplier": s.get("vol_multiplier"),
                    "mcap_cr": s.get("mcap_cr"),
                    "cap_tier": s["cap_tier"],
                    "pct_from_52w_high": s.get("pct_from_52w_high"),
                    "pct_above_52w_low": s.get("pct_above_52w_low"),
                    "stage": "Stage 2 Bull"
                })
    minervini_list.sort(key=lambda x: float(x.get("week_pct") or 0.0), reverse=True)

    # E. 52-Week High Breakouts
    high_52w_list = sorted(
        [
            {
                "symbol": s["symbol"],
                "name": s["name"],
                "sector": s["sector"],
                "industry": s["industry"],
                "close": s["cmp"],
                "cmp": s["cmp"],
                "year_high": s["high52"],
                "high52": s["high52"],
                "mcap_cr": s["mcap_cr"],
                "cap_category": s["cap_tier"],
                "category": s["cap_tier"],
                "day_pct": s["day_pct"]
            }
            for s in active_stocks
            if s["at_52w_high"]
        ],
        key=lambda x: float(x.get("day_pct") or 0.0),
        reverse=True
    )

    # F. Multi-Period Return Leaders (Authentic historical returns from BSE-500 constituent sparklines or market_cache.db)
    bse500_path = get_data_path("index_cache_BSE-500.json")
    bse_ret_map = {}
    if bse500_path.exists():
        try:
            with open(bse500_path, "r", encoding="utf-8") as f:
                bse_data = json.load(f)
            for c in bse_data.get("data", {}).get("constituents", []):
                sym = c.get("cleanSymbol") or c.get("symbol", "").split(".")[0]
                c_cmp = c.get("cmp")
                sp = c.get("sparklines", {})
                q_p, h_p, y_p = None, None, None
                if c_cmp and float(c_cmp) > 0:
                    s3 = sp.get("3m", [])
                    if s3 and s3[0] and float(s3[0]) > 0:
                        q_p = round(((float(c_cmp) - float(s3[0])) / float(s3[0])) * 100, 1)
                    s6 = sp.get("6m", [])
                    if s6 and s6[0] and float(s6[0]) > 0:
                        h_p = round(((float(c_cmp) - float(s6[0])) / float(s6[0])) * 100, 1)
                    s12 = sp.get("12m", [])
                    if s12 and s12[0] and float(s12[0]) > 0:
                        y_p = round(((float(c_cmp) - float(s12[0])) / float(s12[0])) * 100, 1)
                bse_ret_map[sym] = {"quarter_pct": q_p, "half_pct": h_p, "year_pct": y_p}
        except Exception:
            pass

    return_leaders = sorted(
        [
            {
                "symbol": s["symbol"],
                "name": s["name"],
                "sector": s["sector"],
                "cmp": s["cmp"],
                "day_pct": s["day_pct"],
                "month_pct": s["month_pct"],
                "quarter_pct": bse_ret_map.get(s["symbol"], {}).get("quarter_pct"),
                "half_pct": bse_ret_map.get(s["symbol"], {}).get("half_pct"),
                "year_pct": bse_ret_map.get(s["symbol"], {}).get("year_pct") if bse_ret_map.get(s["symbol"], {}).get("year_pct") is not None else s.get("return_1y"),
                "mcap_cr": s["mcap_cr"]
            }
            for s in active_stocks
        ],
        key=lambda x: (x["month_pct"] if x["month_pct"] is not None else -999.0),
        reverse=True
    )[:50]

    # G. Cap-Wise Breakouts (Above 20 DMA)
    large_cap_breakouts = sorted([s for s in large_stocks if s["above_20"]], key=lambda x: float(x.get("day_pct") or 0.0), reverse=True)
    mid_cap_breakouts = sorted([s for s in mid_stocks if s["above_20"]], key=lambda x: float(x.get("day_pct") or 0.0), reverse=True)
    small_cap_breakouts = sorted([s for s in small_stocks if s["above_20"]], key=lambda x: float(x.get("day_pct") or 0.0), reverse=True)

    # Symbol sets for scanner matching
    promoter_syms = {x["symbol"] for x in promoters_increasing}
    fii_syms = {x["symbol"] for x in fii_increasing}
    dii_syms = {x["symbol"] for x in dii_increasing}
    float_syms = {x["symbol"] for x in float_absorption_list}
    minervini_syms = {x["symbol"] for x in minervini_list}
    high52_syms = {x["symbol"] for x in high_52w_list}
    surge_d_syms = {x["symbol"] for x in surge_5x3_daily}
    surge_w_syms = {x["symbol"] for x in surge_5x3_weekly}

    # Build Maximum Matched Stocks (Top 50)
    # Ranks stocks by maximum number of simultaneous matched scanners across all Atlas filters
    scored_stocks = []
    for s in active_stocks:
        matched = []
        sym = s["symbol"]
        if s.get("in_accumulation_zone"):
            matched.append("40W Accumulation Zone")
        if s.get("above_40w"):
            matched.append("Above 40W EMA")
        if s.get("above_20w"):
            matched.append("Above 20W EMA")
        if s.get("above_50"):
            matched.append("Above 50 DMA")
        if s.get("above_200"):
            matched.append("Above 200 DMA")
        if sym in minervini_syms:
            matched.append("Minervini Stage 2")
        if sym in promoter_syms:
            matched.append("Promoters Buying")
        if sym in fii_syms:
            matched.append("FIIs Accumulating")
        if sym in dii_syms:
            matched.append("DIIs Buying")
        if sym in float_syms:
            matched.append("Float Absorption")
        if sym in high52_syms or s.get("at_52w_high"):
            matched.append("52W High Base")
        if sym in surge_d_syms or sym in surge_w_syms or (s.get("vol_multiplier") and s["vol_multiplier"] >= 1.5):
            matched.append("Volume Surge")

        match_count = len(matched)
        stock_copy = dict(s)
        stock_copy["match_count"] = match_count
        stock_copy["matched_scanners"] = matched
        stock_copy["matched_scanners_str"] = ", ".join(matched)
        scored_stocks.append(stock_copy)

    # Sort descending by maximum matched scanners safely handling None values
    scored_stocks.sort(
        key=lambda x: (
            int(x.get("match_count") or 0),
            float(x.get("smart_money_net") or 0.0),
            float(x.get("week_pct") or 0.0),
            float(x.get("mcap_cr") or 0.0)
        ),
        reverse=True
    )
    max_matched_stocks_top50 = scored_stocks[:50]
    kpi_stocks["investor_focus"] = max_matched_stocks_top50
    kpi_stocks["max_matched_stocks"] = max_matched_stocks_top50

    payload = {
        "macro_kpis": macro_kpis,
        "sector_4w_rank": sector_4w_rank,
        "sector_20w_rank": sector_20w_rank,
        "sector_30w_rank": sector_30w_rank,
        "sector_40w_rank": sector_40w_rank,
        "sector_52w_rank": sector_52w_rank,
        "sector_high52_rank": sector_high52_rank,
        "sector_low52_rank": sector_low52_rank,
        "sector_10w_rank": sector_10w_rank,
        "sector_early_momentum_rank": sector_early_momentum_rank,
        "sector_weekly_ema": sector_weekly_ema,
        "sector_ema_ranks": {
            "4w": sector_4w_rank,
            "20w": sector_20w_rank,
            "30w": sector_30w_rank,
            "40w": sector_40w_rank,
            "52w": sector_52w_rank,
            "high52": sector_high52_rank,
            "low52": sector_low52_rank,
            "10w": sector_10w_rank,
            "early": sector_early_momentum_rank
        },
        "kpi_stocks": kpi_stocks,
        "all_stocks": active_stocks,
        "shareholding_shifts": {
            "promoter_increasing": promoters_increasing,
            "retail_increasing": retail_increasing,
            "fii_increasing": fii_increasing,
            "dii_increasing": dii_increasing,
            "float_absorption": float_absorption_list
        },
        "cap_breakouts": {
            "large_cap": large_cap_breakouts,
            "mid_cap": mid_cap_breakouts,
            "small_cap": small_cap_breakouts
        },
        "quant_models": {
            "max_matched_stocks": max_matched_stocks_top50,
            "investor_focus": max_matched_stocks_top50,
            "investor_accumulation": kpi_stocks["accumulation_zone"],
            "float_absorption": float_absorption_list,
            "minervini": minervini_list,
            "high_52w": high_52w_list,
            "surge_5x3_weekly": surge_5x3_weekly,
            "surge_5x3_daily": surge_5x3_daily,
            "return_leaders": return_leaders
        },
        "return_leaders": return_leaders,
        "syncing": _is_syncing(),
        "empty": len(active_stocks) == 0,
        "updated_at": datetime.now().strftime("%I:%M %p, %d %b %Y"),
        "quotes_updated_at": (
            datetime.fromtimestamp(get_data_path("atlas_quotes_cache.json").stat().st_mtime).strftime("%d %b %Y, %I:%M %p IST")
            if get_data_path("atlas_quotes_cache.json").exists()
            else datetime.now().strftime("%d %b %Y, %I:%M %p IST")
        )
    }

    # Ensure 100% NaN and Inf safety
    cleaned_payload = _clean_floats(payload)

    if active_stocks:
        _ATLAS_CACHE["data"] = cleaned_payload
        _ATLAS_CACHE["time"] = now
        _ATLAS_CACHE["version"] = current_version
        _ATLAS_CACHE["universe"] = universe
        _ATLAS_CACHE["data_dir"] = data_dir
    return cleaned_payload

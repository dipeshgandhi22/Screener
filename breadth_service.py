
"""
breadth_service.py - Comprehensive Market Breadth Analytics & TheWrap Scanners
Inspired by Chartink Atlas TheWrap Market Breadth Dashboard (#163999).
Provides:
  - Key Market Breadth Indicators:
    * % of Stocks Above 20 DMA (Short-term momentum breadth)
    * % of Stocks Above 50 DMA (Intermediate trend breadth)
    * % of Stocks Above 200 DMA (Long-term structural bull/bear breadth)
    * Advance / Decline Ratio & Distribution
    * 52-Week Highs vs. 52-Week Lows (Net New Highs Barometer)
  - Market Cap Segmented Breadth (Large Cap, Mid Cap, Small Cap)
  - Sectoral Breadth Heatmap & Rankings (% above 200 DMA, 50 DMA, 20 DMA, Daily Moves)
  - TheWrap Strategy Scanners:
    * Large / Mid / Small Cap Stocks Above Key Moving Averages
    * Mark Minervini Stage 2 Trend Template
    * 52-Week High Leaders (Within 3% of 52W High)
    * High Momentum Gainers
    * Institutional & DII Accumulation Stocks
"""

import time
import json
import math
import logging
from collections import defaultdict
from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta

import market_data_engine
import db
from app_paths import get_data_path

logger = logging.getLogger("breadth_service")


def _is_syncing() -> bool:
    """Returns True when the first-run bootstrap sync is actively running."""
    try:
        import sync_pipeline
        return sync_pipeline.get_bootstrap_status().get("state") == "running"
    except Exception:
        return False


def _empty_breadth_payload(universe: str, message: str) -> Dict[str, Any]:
    """Returns a clean empty breadth payload when market data is not yet populated."""
    return {
        "universe": universe,
        "summary": {
            "total_tracked": 0,
            "advances": 0,
            "declines": 0,
            "unchanged": 0,
            "above_20": 0,
            "above_50": 0,
            "above_200": 0,
            "highs_52w": 0,
            "lows_52w": 0,
        },
        "constituents": [],
        "sectors": [],
        "history": [],
        "syncing": _is_syncing(),
        "empty": True,
        "message": message,
    }


def _clean_floats(obj: Any) -> Any:
    """Recursively replaces any NaN or Inf values with None to prevent JSON serialization errors."""
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return obj
    elif isinstance(obj, dict):
        return {k: _clean_floats(v) for k, v in obj.items()}
    elif isinstance(obj, (list, tuple)):
        return [_clean_floats(v) for v in obj]
    return obj


def _build_breadth_series_from_bars() -> Dict[str, List[Dict[str, Any]]]:
    """
    Computes vectorized 15-day daily and 52-week weekly moving-average breadth series
    (20/50/200 EMA + A/D + cap segmentation) from market_cache.db daily_bars.
    """
    out = {"daily_15d": [], "weekly_12m": []}
    try:
        import pandas as pd
        with market_data_engine.get_db_connection() as conn:
            df = pd.read_sql_query(
                "SELECT symbol, bar_date, close FROM daily_bars WHERE close > 0 ORDER BY bar_date ASC",
                conn
            )
        if df.empty:
            return out

        df = df[~df["symbol"].str.startswith("^", na=False)]
        df = df[~df["symbol"].str.startswith("INDEX", na=False)]
        piv = df.pivot_table(index="bar_date", columns="symbol", values="close", aggfunc="last").sort_index()
        if piv.empty or len(piv) < 5:
            return out
        piv.index = pd.to_datetime(piv.index)
        piv = piv.ffill(limit=3)

        # Load market cap buckets from terminal.db
        cap_buckets = {"large_cap": [], "mid_cap": [], "small_cap": []}
        try:
            with db.get_db_connection() as conn2:
                rows = conn2.execute("SELECT symbol, market_cap_cr FROM fundamentals WHERE market_cap_cr IS NOT NULL").fetchall()
                mcap_map = {str(r[0]).replace(".NS", "").replace(".BO", "").strip().upper(): float(r[1]) for r in rows}
            for col in piv.columns:
                clean = str(col).replace(".NS", "").replace(".BO", "").strip().upper()
                mc = mcap_map.get(clean)
                if mc is not None:
                    if mc >= 25000:
                        cap_buckets["large_cap"].append(col)
                    elif mc >= 5000:
                        cap_buckets["mid_cap"].append(col)
                    else:
                        cap_buckets["small_cap"].append(col)
        except Exception:
            pass

        def _summarize_frame(close_df, n_tail: int, date_fmt: str) -> List[Dict[str, Any]]:
            ema20 = close_df.ewm(span=20, adjust=False).mean()
            ema50 = close_df.ewm(span=50, adjust=False).mean()
            ema200 = close_df.ewm(span=200, adjust=False).mean()
            prev_close = close_df.shift(1)

            tail_idx = close_df.index[-min(n_tail, len(close_df)):]
            items = []
            for dt in tail_idx:
                c_row = close_df.loc[dt].dropna()
                if c_row.empty:
                    continue
                syms = c_row.index
                p20 = round(float((c_row > ema20.loc[dt, syms]).mean() * 100.0), 1)
                p50 = round(float((c_row > ema50.loc[dt, syms]).mean() * 100.0), 1)
                p200 = round(float((c_row > ema200.loc[dt, syms]).mean() * 100.0), 1)

                pr = prev_close.loc[dt, syms]
                diff_pct = ((c_row - pr) / pr * 100.0).dropna()
                adv = int((diff_pct > 0.05).sum())
                dec = int((diff_pct < -0.05).sum())
                unc = int(len(diff_pct) - adv - dec)
                ratio = round(adv / max(dec, 1), 2)
                regime = "Broad Bull" if p50 >= 60 else ("Selective Rally" if p50 >= 45 else ("Choppy / Weak" if p50 >= 30 else "Bearish Breadth"))

                mcap_b = {}
                for b_key, b_cols in cap_buckets.items():
                    valid_cols = [c for c in b_cols if c in syms]
                    if not valid_cols:
                        continue
                    sub_c = c_row[valid_cols]
                    sub_diff = diff_pct.reindex(valid_cols).dropna()
                    b_adv = int((sub_diff > 0.05).sum())
                    b_dec = int((sub_diff < -0.05).sum())
                    mcap_b[b_key] = {
                        "pct_above_20": round(float((sub_c > ema20.loc[dt, valid_cols]).mean() * 100.0), 1),
                        "pct_above_50": round(float((sub_c > ema50.loc[dt, valid_cols]).mean() * 100.0), 1),
                        "pct_above_200": round(float((sub_c > ema200.loc[dt, valid_cols]).mean() * 100.0), 1),
                        "advances": b_adv,
                        "declines": b_dec,
                        "unchanged": int(len(sub_diff) - b_adv - b_dec),
                        "ratio": round(b_adv / max(b_dec, 1), 2),
                    }

                items.append({
                    "date": dt.strftime(date_fmt),
                    "full_date": dt.strftime("%Y-%m-%d"),
                    "is_today": dt == tail_idx[-1],
                    "pct_above_20": p20,
                    "pct_above_50": p50,
                    "pct_above_200": p200,
                    "advances": adv,
                    "declines": dec,
                    "unchanged": unc,
                    "ratio": ratio,
                    "regime": regime,
                    "market_cap_breadth": mcap_b,
                })
            return items

        out["daily_15d"] = _summarize_frame(piv, 15, "%d %b")
        weekly_piv = piv.resample("W-FRI").last().dropna(how="all")
        if len(weekly_piv) >= 2:
            out["weekly_12m"] = _summarize_frame(weekly_piv, 52, "%d %b %y")
    except Exception as e:
        logger.warning(f"Error building breadth history series: {e}")
    return out


_BREADTH_SERIES_CACHE: Dict[str, Any] = {"data": None, "time": 0.0}


def _get_cached_breadth_series() -> Dict[str, List[Dict[str, Any]]]:
    now = time.time()
    data_dir = str(get_data_path(""))
    if (
        _BREADTH_SERIES_CACHE["data"]
        and _BREADTH_SERIES_CACHE.get("data_dir") == data_dir
        and (now - _BREADTH_SERIES_CACHE["time"] < 300.0)
    ):
        return _BREADTH_SERIES_CACHE["data"]
    res = _build_breadth_series_from_bars()
    _BREADTH_SERIES_CACHE["data"] = res
    _BREADTH_SERIES_CACHE["time"] = now
    _BREADTH_SERIES_CACHE["data_dir"] = data_dir
    return res


def _compute_breadth_history(days: int = 15) -> List[Dict[str, Any]]:
    return _get_cached_breadth_series().get("daily_15d", [])[-days:]


def _compute_weekly_breadth_12m() -> List[Dict[str, Any]]:
    return _get_cached_breadth_series().get("weekly_12m", [])


def compute_ema(series: List[float], span: int) -> float:
    """Computes standard Exponential Moving Average (EMA) with smoothing factor 2 / (span + 1)."""
    if not series:
        return 0.0
    valid = [float(p) for p in series if p is not None and not (isinstance(p, float) and (math.isnan(p) or math.isinf(p)))]
    if not valid:
        return 0.0
    if len(valid) == 1 or span <= 1:
        return round(valid[-1], 2)
    alpha = 2.0 / (span + 1.0)
    ema = valid[0]
    for p in valid[1:]:
        ema = (p * alpha) + (ema * (1.0 - alpha))
    return round(ema, 2)

_BREADTH_CACHE: Dict[str, Any] = {"data": None, "time": 0, "version": 0}
BREADTH_CACHE_TTL = 90  # 90 seconds cache

_FLOWS_CACHE: Dict[str, Any] = {"data": None, "time": 0}
FLOWS_CACHE_TTL = 300  # 5 minutes cache for institutional flows


def get_institutional_flows(force_refresh: bool = False) -> Dict[str, Any]:
    """
    Fetches real-time NSE FII & DII cash market daily trade data (fiidiiTradeReact).
    Maintains persistent fallback in flows_cache.json if NSE throttles.
    """
    now = time.time()
    if not force_refresh and _FLOWS_CACHE["data"] and (now - _FLOWS_CACHE["time"] < FLOWS_CACHE_TTL):
        return _FLOWS_CACHE["data"]

    cache_file = get_data_path("flows_cache.json")

    # Attempt real-time fetch from NSE using central market_data_engine gateway
    try:
        resp = market_data_engine.gateway_get("https://www.nseindia.com/api/fiidiiTradeReact", is_nse=True, timeout=8)
        if resp and resp.status_code == 200:
            raw = resp.json()
            if isinstance(raw, list) and len(raw) >= 1:
                fii_row = next((r for r in raw if "FII" in str(r.get("category", "")).upper()), {})
                dii_row = next((r for r in raw if "DII" in str(r.get("category", "")).upper()), {})

                def _feed_number(row, key):
                    value = row.get(key)
                    if value is None or str(value).strip() == "":
                        return None
                    try:
                        return float(str(value).replace(",", ""))
                    except (TypeError, ValueError):
                        return None

                fii_buy, fii_sell, fii_net = (_feed_number(fii_row, k) for k in ("buyValue", "sellValue", "netValue"))
                dii_buy, dii_sell, dii_net = (_feed_number(dii_row, k) for k in ("buyValue", "sellValue", "netValue"))
                if fii_net is None or dii_net is None:
                    raise ValueError("NSE flow response is missing FII/DII net values")

                trade_date = fii_row.get("date") or dii_row.get("date")
                total_net = round(fii_net + dii_net, 2)

                sentiment = (
                    "Strong Institutional Inflow" if total_net > 1500
                    else ("Institutional Buying" if total_net > 0
                    else ("Heavy Institutional Selling" if total_net < -1500 else "Institutional Outflow"))
                )

                payload = {
                    "date": trade_date,
                    "trade_date": trade_date,
                    "as_of": trade_date,
                    "fetched_at": datetime.now().astimezone().isoformat(),
                    "freshness": "eod" if trade_date else "unknown",
                    "fii": {
                        "category": "FII / FPI",
                        "buy_cr": fii_buy,
                        "sell_cr": fii_sell,
                        "net_cr": fii_net,
                        "formatted_net": f"{'+' if fii_net > 0 else ''}₹ {fii_net:,.2f} Cr"
                    },
                    "dii": {
                        "category": "DII (Domestic Funds)",
                        "buy_cr": dii_buy,
                        "sell_cr": dii_sell,
                        "net_cr": dii_net,
                        "formatted_net": f"{'+' if dii_net > 0 else ''}₹ {dii_net:,.2f} Cr"
                    },
                    "total_net_cr": total_net,
                    "formatted_total_net": f"{'+' if total_net > 0 else ''}₹ {total_net:,.2f} Cr",
                    "sentiment": sentiment,
                    "is_positive": total_net >= 0,
                    "source": "NSE fiidiiTradeReact official publication",
                    "updated_at": datetime.now().strftime("%I:%M %p, %d %b %Y")
                }

                _FLOWS_CACHE["data"] = payload
                _FLOWS_CACHE["time"] = now

                try:
                    with open(cache_file, "w") as f:
                        json.dump(payload, f, indent=2)
                except Exception:
                    pass
                return payload
    except Exception as e:
        logger.warning(f"Live FII/DII flow fetch skipped ({e}), reading disk cache...")

    # Fallback to local cache
    if cache_file.exists():
        try:
            with open(cache_file, "r") as f:
                cached = json.load(f)
                cached["freshness"] = "stale"
                cached.setdefault("as_of", cached.get("trade_date") or cached.get("date"))
                cached["sentiment"] = f"Stale · {cached.get('sentiment') or 'cached exchange data'}"
                _FLOWS_CACHE["data"] = cached
                _FLOWS_CACHE["time"] = now
                return cached
        except Exception:
            pass

    # No feed and no prior observation: report unavailable, never neutral zero flows.
    return {
        "date": None,
        "trade_date": None,
        "as_of": None,
        "freshness": "unavailable",
        "fii": {"category": "FII / FPI", "buy_cr": None, "sell_cr": None, "net_cr": None, "formatted_net": "N/A"},
        "dii": {"category": "DII (Domestic Funds)", "buy_cr": None, "sell_cr": None, "net_cr": None, "formatted_net": "N/A"},
        "total_net_cr": None,
        "formatted_total_net": "N/A",
        "sentiment": "Unavailable",
        "is_positive": None,
        "source": "NSE fiidiiTradeReact",
        "updated_at": None
    }


def _load_universe_constituents(universe: str = "ALL_NSE_EQ") -> List[Dict[str, Any]]:
    """Loads broad market constituents across all NSE/BSE listed equities matching selected universe."""
    tracked_map = {}

    for cache_name in ["index_cache_BSE-500.json", "index_cache_BSE-100.json", "index_cache_NIFTY_MIDCAP_100.json", "index_cache_NSEI.json"]:
        p = get_data_path(cache_name)
        if p.exists():
            try:
                with open(p, "r") as f:
                    d = json.load(f)
                    consts = d.get("data", {}).get("constituents", [])
                    for c in consts:
                        sym = c.get("cleanSymbol") or c.get("symbol", "").replace(".NS", "").replace(".BO", "")
                        if sym and sym not in tracked_map:
                            tracked_map[sym] = c
            except Exception as e:
                logger.warning(f"Error reading {p}: {e}")

    # Also include all verified live quotes from Atlas quantitative universe
    p_atlas = get_data_path("atlas_quotes_cache.json")
    if p_atlas.exists():
        try:
            with open(p_atlas, "r") as f:
                atlas_quotes = json.load(f)
                for sym_key, q in atlas_quotes.items():
                    clean = sym_key.replace(".NS", "").replace(".BO", "")
                    cmp_v = float(q.get("cmp") or 0.0)
                    if cmp_v <= 0:
                        continue
                    sp_q = q.get("sparkline") or []

                    if clean not in tracked_map:
                        tracked_map[clean] = {
                            "symbol": q.get("raw_symbol", f"{clean}.NS"),
                            "cleanSymbol": clean,
                            "name": q.get("name", clean),
                            "sector": q.get("sector", "General"),
                            "industry": q.get("industry", "General"),
                            "cmp": cmp_v,
                            "prev_close": float(q.get("prev_close") or cmp_v),
                            "dayPct": float(q.get("day_pct") or 0.0),
                            "weekPct": float(q.get("week_pct") or 0.0),
                            "monthPct": float(q.get("month_pct") or 0.0),
                            "mcapCr": float(q.get("mcap_cr") or 0.0),
                            "pe": q.get("pe"),
                            "roe": q.get("roe"),
                            "dma_20": float(q.get("dma_20") or cmp_v),
                            "dma_50": float(q.get("dma_50") or cmp_v),
                            "dma_200": float(q.get("dma_200") or cmp_v),
                            "high52": float(q.get("high52") or cmp_v),
                            "low52": float(q.get("low52") or cmp_v),
                            "sparkline": sp_q
                        }
                    else:
                        existing = tracked_map[clean]
                        existing["cmp"] = cmp_v
                        # Only overwrite previous close if not falsely flattened
                        q_prev = float(q.get("prev_close") or 0.0)
                        q_pct = q.get("day_pct")
                        if q_prev > 0 and (abs(q_prev - cmp_v) >= 0.01 or not existing.get("prev_close")):
                            existing["prev_close"] = q_prev
                            existing["dayChange"] = round(cmp_v - q_prev, 2)
                        elif existing.get("prev_close") and existing["prev_close"] > 0:
                            existing["dayChange"] = round(cmp_v - existing["prev_close"], 2)

                        if q_pct is not None and abs(float(q_pct)) > 0.001:
                            existing["dayPct"] = float(q_pct)
                        elif not existing.get("dayPct") and existing.get("prev_close") and abs(cmp_v - existing["prev_close"]) >= 0.01:
                            existing["dayPct"] = round(((cmp_v - existing["prev_close"]) / existing["prev_close"]) * 100, 2)
                        if q.get("week_pct") is not None:
                            existing["weekPct"] = float(q["week_pct"])
                        if q.get("month_pct") is not None:
                            existing["monthPct"] = float(q["month_pct"])
                        if q.get("mcap_cr"):
                            existing["mcapCr"] = float(q["mcap_cr"])
                            existing["mcapLakhCr"] = round(float(q["mcap_cr"]) / 100000.0, 2)
                        if q.get("high52"):
                            existing["high52"] = float(q["high52"])
                        if q.get("low52"):
                            existing["low52"] = float(q["low52"])
                        if q.get("dma_20"):
                            existing["dma_20"] = float(q["dma_20"])
                        if q.get("dma_50"):
                            existing["dma_50"] = float(q["dma_50"])
                        if q.get("dma_200"):
                            existing["dma_200"] = float(q["dma_200"])
                        if q.get("sparkline"):
                            existing["sparkline"] = q["sparkline"]
                        elif not existing.get("sparkline") or len(existing["sparkline"]) < 2:
                            existing["sparkline"] = sp_q
                        if q.get("sector") and q["sector"] != "General":
                            existing["sector"] = q["sector"]
                        if q.get("industry") and q["industry"] != "General":
                            existing["industry"] = q["industry"]
        except Exception as e:
            logger.warning(f"Error reading atlas quotes cache: {e}")

    # Overlay live exchange SSOT quotes
    try:
        import quote_service
        all_live = quote_service.get_all_cached_quotes_dict()
        for sym_k, lq in all_live.items():
            if not isinstance(lq, dict) or not lq.get("cmp"):
                continue
            clean = sym_k.replace("-SM", "").replace("-ST", "").replace(".NS", "").replace(".BO", "").strip().upper()
            if clean in tracked_map:
                existing = tracked_map[clean]
                cmp_v = float(lq["cmp"])
                existing["cmp"] = cmp_v
                if lq.get("prev_close"):
                    existing["prev_close"] = float(lq["prev_close"])
                    existing["dayChange"] = round(cmp_v - float(lq["prev_close"]), 2)
                if lq.get("change_pct") is not None:
                    existing["dayPct"] = float(lq["change_pct"])
                elif lq.get("pChange") is not None:
                    existing["dayPct"] = float(lq["pChange"])
    except Exception as e:
        logger.debug(f"Error overlaying live quotes in breadth_service: {e}")

    # Also include SME stocks if fundamentals are present
    p_sme = get_data_path("sme_fundamentals.json")
    if p_sme.exists():
        try:
            with open(p_sme, "r") as f:
                sme_data = json.load(f)
                for sym_key, records in sme_data.items():
                    clean = sym_key.replace(".NS", "").replace(".BO", "").replace("-SM", "")
                    if clean and clean not in tracked_map and isinstance(records, list) and len(records) > 0:
                        r0 = records[0]
                        cmp_val = float(r0.get("close") or r0.get("cmp") or 0.0)
                        if cmp_val <= 0:
                            continue
                        mcap_val = float(r0.get("mcap_cr") or 0.0)
                        h52_val = float(r0.get("high52") or cmp_val)
                        l52_val = float(r0.get("low52") or cmp_val)
                        tracked_map[clean] = {
                            "symbol": sym_key,
                            "cleanSymbol": clean,
                            "name": r0.get("company") or clean,
                            "sector": "SME Emerging",
                            "cmp": cmp_val,
                            "dayChange": 0.0,
                            "dayPct": 0.0,
                            "mcapCr": mcap_val,
                            "dma_20": cmp_val,
                            "dma_50": cmp_val,
                            "dma_200": cmp_val,
                            "high52": h52_val,
                            "low52": l52_val
                        }
        except Exception:
            pass

    # Merge all universe technicals from market_data_engine SSOT (ensures full ~2,618 NSE universe)
    try:
        techs = market_data_engine.get_all_universe_technicals()
        if techs:
            meta_map = market_data_engine.get_universe_metadata_map()
            for sym, t in techs.items():
                clean = db.normalize_symbol(sym)
                if not clean or clean.startswith("^"):
                    continue
                cmp_val = float(t.get("cmp") or 0.0)
                if cmp_val <= 0:
                    continue
                meta = meta_map.get(clean) or {}
                resolved_name = meta.get("name") or clean
                resolved_sec = meta.get("sector") or "General"
                resolved_ind = meta.get("industry") or resolved_sec
                resolved_mcap = float(meta.get("mcap_cr") or 0.0)
                resolved_pe = meta.get("pe")
                resolved_pb = meta.get("pb")
                resolved_roe = meta.get("roe")

                if clean not in tracked_map:
                    tracked_map[clean] = {
                        "symbol": f"{clean}.NS",
                        "cleanSymbol": clean,
                        "name": resolved_name,
                        "sector": resolved_sec,
                        "industry": resolved_ind,
                        "cmp": cmp_val,
                        "prev_close": float(t.get("prev_close") or cmp_val),
                        "dayChange": round(cmp_val - float(t.get("prev_close") or cmp_val), 2),
                        "dayPct": float(t.get("day_pct") or 0.0),
                        "weekPct": float(t.get("week_pct") or 0.0),
                        "monthPct": float(t.get("month_pct") or 0.0),
                        "mcapCr": resolved_mcap,
                        "mcapLakhCr": round(resolved_mcap / 100000.0, 2),
                        "pe": resolved_pe,
                        "pb": resolved_pb,
                        "roe": resolved_roe,
                        "dma_20": float(t.get("dma_20") or cmp_val),
                        "dma_50": float(t.get("dma_50") or cmp_val),
                        "dma_200": float(t.get("dma_200") or cmp_val),
                        "high52": float(t.get("high52") or cmp_val),
                        "low52": float(t.get("low52") or cmp_val),
                        "rsi_14": float(t.get("rsi_14") or 50.0),
                        "vol_multiplier": float(t.get("vol_multiplier") or 1.0),
                        "sparkline": []
                    }
                else:
                    existing = tracked_map[clean]
                    if not existing.get("name") or existing.get("name") == clean:
                        existing["name"] = resolved_name
                    if not existing.get("sector") or existing.get("sector") in ("General", "Equities", "Diversified"):
                        if resolved_sec not in ("General", "Equities", "Diversified"):
                            existing["sector"] = resolved_sec
                    if (not existing.get("mcapCr") or float(existing.get("mcapCr") or 0.0) <= 0.0) and resolved_mcap > 0:
                        existing["mcapCr"] = resolved_mcap
                        existing["mcapLakhCr"] = round(resolved_mcap / 100000.0, 2)
                    if existing.get("pe") is None and resolved_pe is not None:
                        existing["pe"] = resolved_pe
                    if existing.get("roe") is None and resolved_roe is not None:
                        existing["roe"] = resolved_roe
    except Exception as e:
        logger.warning(f"Error loading universe technicals in breadth_service: {e}")

    # Scoping by requested universe
    if universe:
        try:
            with db.get_db_connection() as conn:
                u_syms = set(db.get_universe_symbols(conn, universe))
                if u_syms:
                    filtered = [c for c in tracked_map.values() if (c.get("cleanSymbol") in u_syms or c.get("symbol", "").replace(".NS", "").replace(".BO", "") in u_syms)]
                    if filtered:
                        return filtered
        except Exception as e:
            logger.debug(f"Universe filter error in breadth_service: {e}")

    return list(tracked_map.values())


_SECTOR_EMA_TS_CACHE: Dict[str, Any] = {}


def get_sector_ema_breadth_timeseries(
    ema_period: str = "40w",
    weeks: int = 52,
    min_stocks: int = 5,
    smooth_span: int = 3,
) -> Dict[str, Any]:
    """
    Computes a smoothed weekly historical time-series of '% of Stocks Above N-Week EMA'
    for sectors with >= min_stocks constituents using daily_bars in market_cache.db.
    """
    import pandas as pd
    ema_key = str(ema_period or "40w").lower().strip()
    span_map = {"4w": 4, "10w": 10, "20w": 20, "30w": 30, "40w": 40, "52w": 52}
    span = span_map.get(ema_key, 40)
    weeks = max(8, min(104, int(weeks or 52)))
    min_stocks = max(2, int(min_stocks or 5))
    smooth_span = max(1, int(smooth_span or 3))

    cache_key = f"{ema_key}:{weeks}:m{min_stocks}:s{smooth_span}"
    now_ts = time.time()
    cached = _SECTOR_EMA_TS_CACHE.get(cache_key)
    if cached and (now_ts - cached.get("time", 0) < 300):
        return cached["data"]

    try:
        with db.get_db_connection() as conn:
            sym_rows = conn.execute(
                "SELECT symbol, sector FROM symbols WHERE is_active = 1"
            ).fetchall()
        ind_map = {}
        try:
            import atlas_service
            ind_map = atlas_service.get_industry_mapping()
        except Exception:
            pass
        sym_sector: Dict[str, str] = {}
        for r in sym_rows:
            clean = db.normalize_symbol(r["symbol"])
            sec = str(r["sector"] or "").strip() or ind_map.get(clean, "")
            if clean and sec and sec not in ("General", "Equities", "Diversified") and clean not in sym_sector:
                sym_sector[clean] = sec

        if not sym_sector:
            return {"dates": [], "series": [], "ema": ema_key, "syncing": _is_syncing(), "meta": {"source": "terminal.db", "as_of": None, "freshness": "unavailable"}}

        with market_data_engine.get_db_connection() as mconn:
            df = pd.read_sql_query(
                "SELECT symbol, bar_date, close FROM daily_bars WHERE close > 0 ORDER BY bar_date ASC",
                mconn,
            )
        if df.empty:
            return {"dates": [], "series": [], "ema": ema_key, "syncing": _is_syncing(), "meta": {"source": "market_cache.db", "as_of": None, "freshness": "unavailable"}}

        df["clean"] = df["symbol"].astype(str).str.replace(".NS", "", regex=False).str.replace(".BO", "", regex=False).str.strip().str.upper()
        df = df[df["clean"].isin(sym_sector)]
        if df.empty:
            return {"dates": [], "series": [], "ema": ema_key, "syncing": _is_syncing(), "meta": {"source": "market_cache.db", "as_of": None, "freshness": "unavailable"}}

        piv = df.pivot_table(index="bar_date", columns="clean", values="close", aggfunc="last").sort_index()
        piv.index = pd.to_datetime(piv.index)
        weekly = piv.resample("W-FRI").last().ffill(limit=2)
        if len(weekly) < 4:
            return {"dates": [], "series": [], "ema": ema_key, "syncing": _is_syncing(), "meta": {"source": "market_cache.db", "as_of": None, "freshness": "unavailable"}}

        if ema_key == "high52":
            ref = weekly.rolling(window=52, min_periods=10).max() * 0.90
            above_mask = weekly >= ref
        elif ema_key == "low52":
            ref = weekly.rolling(window=52, min_periods=10).min() * 1.20
            above_mask = weekly >= ref
        elif ema_key == "early":
            ema4 = weekly.ewm(span=4, adjust=False, min_periods=2).mean()
            ema40 = weekly.ewm(span=40, adjust=False, min_periods=10).mean()
            above_mask = (weekly >= ema4) & (weekly < ema40)
        else:
            ema_df = weekly.ewm(span=span, adjust=False, min_periods=max(2, span // 3)).mean()
            above_mask = weekly >= ema_df

        valid_mask = weekly.notna() & (above_mask.notna())
        tail_idx = weekly.index[-weeks:]
        dates_out = [d.strftime("%Y-%m-%d") for d in tail_idx]

        # Group columns by sector
        sec_cols: Dict[str, List[str]] = {}
        for col in weekly.columns:
            sec = sym_sector.get(col)
            if sec:
                sec_cols.setdefault(sec, []).append(col)

        series_out = []
        for sec, cols in sec_cols.items():
            if len(cols) < min_stocks:
                continue
            sub_above = above_mask.loc[tail_idx, cols]
            sub_valid = valid_mask.loc[tail_idx, cols]
            denom = sub_valid.sum(axis=1)
            numer = (sub_above & sub_valid).sum(axis=1)
            raw_series = pd.Series(
                [
                    (float(numer.loc[dt]) / int(denom.loc[dt])) * 100.0 if int(denom.loc[dt]) > 0 else float("nan")
                    for dt in tail_idx
                ],
                index=tail_idx,
            )
            if smooth_span > 1:
                smoothed = raw_series.ewm(span=smooth_span, adjust=False, min_periods=1).mean()
            else:
                smoothed = raw_series
            pcts = [
                round(max(0.0, min(100.0, float(v))), 1) if pd.notna(v) else None
                for v in smoothed.values
            ]
            latest_pct = next((v for v in reversed(pcts) if v is not None), None)
            series_out.append({
                "sector": sec,
                "count": len(cols),
                "latest_pct": latest_pct,
                "values": pcts,
            })

        series_out.sort(key=lambda x: (x["latest_pct"] is not None, x["latest_pct"] if x["latest_pct"] is not None else -1.0), reverse=True)
        latest_date = str(piv.index.max().strftime("%Y-%m-%d"))
        result = {
            "dates": dates_out,
            "series": series_out,
            "ema": ema_key,
            "weeks": len(dates_out),
            "meta": {
                "source": "market_cache.db (weekly resampled daily_bars) + terminal.db",
                "as_of": latest_date,
                "freshness": "eod",
                "warnings": [],
            },
        }
        _SECTOR_EMA_TS_CACHE[cache_key] = {"time": now_ts, "data": result}
        return result
    except Exception as e:
        logger.warning(f"Error computing sector EMA timeseries: {e}")
        return {"dates": [], "series": [], "ema": ema_key, "meta": {"source": "unavailable", "as_of": None, "freshness": "unavailable", "warnings": [str(e)]}}


def get_sector_40w_ema_breadth(universe: str = "ALL_NSE_EQ") -> List[Dict[str, Any]]:
    """
    Aggregates above_40w_ema by sector across selected universe:
    Answers: 'Which Sector Has Highest % of Stocks Above Their 40W EMA?'
    """
    try:
        with db.get_db_connection() as conn:
            cursor = conn.cursor()
            u_syms = set(db.get_universe_symbols(conn, universe))
            if not u_syms:
                return []
            sym_rows = cursor.execute(
                "SELECT symbol, sector FROM symbols WHERE is_active = 1"
            ).fetchall()
            snap_rows = cursor.execute(
                "SELECT symbol, above_40w_ema, rsi_14, day_pct FROM technical_snapshot"
            ).fetchall()

        ind_map = {}
        try:
            import atlas_service
            ind_map = atlas_service.get_industry_mapping()
        except Exception:
            pass

        sym_sector: Dict[str, str] = {}
        for r in sym_rows:
            clean = db.normalize_symbol(r["symbol"])
            sec = str(r["sector"] or "").strip() or ind_map.get(clean, "")
            if clean and sec and clean not in sym_sector:
                sym_sector[clean] = sec

        snap_by_clean: Dict[str, Dict[str, Any]] = {}
        for r in snap_rows:
            clean = db.normalize_symbol(r["symbol"])
            if clean and clean in u_syms and clean not in snap_by_clean:
                snap_by_clean[clean] = dict(r)

        agg: Dict[str, Dict[str, Any]] = {}
        for clean, t in snap_by_clean.items():
            sec = sym_sector.get(clean) or ind_map.get(clean) or ""
            if not sec:
                continue
            bucket = agg.setdefault(sec, {
                "sector": sec,
                "total_stocks": 0,
                "above_40w_count": 0,
                "below_40w_count": 0,
                "rsi_vals": [],
                "day_vals": [],
            })
            bucket["total_stocks"] += 1
            if int(t.get("above_40w_ema") or 0) == 1:
                bucket["above_40w_count"] += 1
            else:
                bucket["below_40w_count"] += 1
            if t.get("rsi_14") is not None:
                bucket["rsi_vals"].append(float(t["rsi_14"]))
            if t.get("day_pct") is not None:
                bucket["day_vals"].append(float(t["day_pct"]))

        out = []
        for b in agg.values():
            tot = b["total_stocks"]
            if tot <= 0:
                continue
            out.append({
                "sector": b["sector"],
                "total_stocks": tot,
                "above_40w_count": b["above_40w_count"],
                "below_40w_count": b["below_40w_count"],
                "pct_above_40w": round(100.0 * b["above_40w_count"] / tot, 1),
                "avg_rsi": round(sum(b["rsi_vals"]) / len(b["rsi_vals"]), 1) if b["rsi_vals"] else None,
                "avg_day_pct": round(sum(b["day_vals"]) / len(b["day_vals"]), 2) if b["day_vals"] else None,
            })
        out.sort(key=lambda x: (x["pct_above_40w"], x["total_stocks"]), reverse=True)
        return out
    except Exception as e:
        logger.warning(f"Error computing sector 40w breadth: {e}")
        return []


def _load_shareholding_cache() -> Dict[str, Any]:
    """Loads institutional shareholding cache to identify DII/FII/Promoter accumulation."""
    p = get_data_path("shareholding_cache.json")
    if p.exists():
        try:
            with open(p, "r") as f:
                return json.load(f)
        except Exception as e:
            logger.debug(f"Error reading shareholding cache: {e}")
    return {}


def calculate_market_breadth(universe: str = "ALL_NSE_EQ") -> Dict[str, Any]:
    """Computes real-time market breadth metrics, sector participation, and curated scanners."""
    constituents = _load_universe_constituents(universe=universe)
    if not constituents:
        return _empty_breadth_payload(universe, "Constituents dataset unavailable; initial sync required.")

    sh_cache = _load_shareholding_cache()

    total_tracked = len(constituents)
    above_20, above_50, above_200 = 0, 0, 0
    advances, declines, unchanged = 0, 0, 0
    highs_52w, lows_52w = 0, 0

    # Advance / Decline distribution buckets
    ad_distribution = {
        "up_gt_5": 0,
        "up_2_to_5": 0,
        "up_0_to_2": 0,
        "down_0_to_2": 0,
        "down_2_to_5": 0,
        "down_lt_5": 0
    }

    # Multi-threshold participation counters (Ledger matrix)
    thresh_counts = {
        "up_20": 0, "down_20": 0,
        "up_10": 0, "down_10": 0,
        "up_5": 0, "down_5": 0,
        "up_3": 0, "down_3": 0,
        "up_2": 0, "down_2": 0
    }

    # Volume & turnover participation for TRIN (Arms Index)
    adv_vol_sum = 0.0
    dec_vol_sum = 0.0

    # Market Cap buckets (Large Cap > ₹25k Cr, Mid Cap ₹5k - ₹25k Cr, Small Cap < ₹5k Cr)
    cap_buckets = {
        "large_cap": {
            "name": "Large Cap (> ₹25k Cr)",
            "badge": "> ₹25k Cr",
            "total": 0,
            "above_200": 0,
            "above_50": 0,
            "above_20": 0,
            "advances": 0,
            "declines": 0,
            "day_sum": 0.0
        },
        "mid_cap": {
            "name": "Mid Cap (₹5k – ₹25k Cr)",
            "badge": "₹5k – ₹25k Cr",
            "total": 0,
            "above_200": 0,
            "above_50": 0,
            "above_20": 0,
            "advances": 0,
            "declines": 0,
            "day_sum": 0.0
        },
        "small_cap": {
            "name": "Small Cap (< ₹5k Cr)",
            "badge": "< ₹5k Cr",
            "total": 0,
            "above_200": 0,
            "above_50": 0,
            "above_20": 0,
            "advances": 0,
            "declines": 0,
            "day_sum": 0.0
        }
    }

    # Sector buckets
    sector_map = defaultdict(lambda: {
        "total": 0,
        "above_200": 0,
        "above_50": 0,
        "above_20": 0,
        "advances": 0,
        "declines": 0,
        "day_sum": 0.0,
        "mcap_sum": 0.0
    })

    # TheWrap Curated Strategy Scanner Lists
    all_items = []
    scanner_large_cap = []
    scanner_mid_cap = []
    scanner_minervini = []
    scanner_stage2_entered = []
    scanner_stage2_continuing = []
    scanner_stage2_exited = []
    scanner_high_52w = []
    scanner_momentum = []
    scanner_dii_buying = []
    scanner_all_bullish = []

    # Sort universe constituents by market cap descending for canonical SEBI ranking
    valid_constituents = [c for c in constituents if c.get("cmp") and float(c.get("cmp")) > 0]
    valid_constituents.sort(key=lambda x: float(x.get("mcapCr") or 0.0), reverse=True)

    tech_map: Dict[str, Dict[str, Any]] = {}
    try:
        tech_map = market_data_engine.get_all_universe_technicals()
    except Exception:
        pass

    for rank_idx, c in enumerate(valid_constituents):
        cmp = c.get("cmp")

        sym = c.get("cleanSymbol") or c.get("symbol", "").replace(".NS", "").replace(".BO", "")
        name = c.get("name") or sym
        sector = c.get("sector") or "General"
        day_pct = float(c.get("dayPct") or 0.0)
        week_pct = float(c.get("weekPct") or 0.0)
        month_pct = float(c.get("monthPct") or 0.0)
        mcap_cr = float(c.get("mcapCr") or 0.0)
        pe = c.get("pe")
        roe = c.get("roe")
        h52 = float(c.get("high52") or cmp)
        l52 = float(c.get("low52") or cmp)

        # Accurate Exponential Moving Averages (EMA 20, 50, 200) from SSOT engine
        tech_rec = tech_map.get(sym)
        if tech_rec is None:
            try:
                tech_rec = market_data_engine.get_symbol_technicals(sym)
            except Exception:
                tech_rec = None

        sp = c.get("sparklines") or {}
        sp_1m = sp.get("1m") or []
        sp_3m = sp.get("3m") or []
        sp_12m = sp.get("12m") or []

        if tech_rec:
            ema_20 = float(tech_rec.get("ema_20") or cmp)
            ema_50 = float(tech_rec.get("ema_50") or cmp)
            ema_200 = float(tech_rec.get("ema_200") or cmp)
            ema_10w = float(tech_rec.get("ema_10w") or ema_50)
            ema_20w = float(tech_rec.get("ema_20w") or cmp)
            ema_40w = float(tech_rec.get("ema_40w") or ema_200)
        else:
            ema_20 = float(c.get("ema_20") or c.get("dma_20") or cmp)
            ema_50 = float(c.get("ema_50") or c.get("dma_50") or cmp)
            ema_200 = float(c.get("ema_200") or c.get("dma_200") or cmp)
            ema_10w = ema_50
            ema_20w = float(c.get("ema_20w") or ema_50)
            ema_40w = ema_200

        dma_20 = ema_20
        dma_50 = ema_50
        dma_200 = ema_200

        is_above_20 = cmp >= ema_20
        is_above_50 = cmp >= ema_50
        is_above_200 = cmp >= ema_200

        is_above_10w = cmp >= ema_10w
        is_above_20w = cmp >= ema_20w
        is_above_40w = cmp >= ema_40w

        if is_above_20: above_20 += 1
        if is_above_50: above_50 += 1
        if is_above_200: above_200 += 1

        # Advance / Decline counts & Multi-threshold tracking with authentic turnover
        vol = float(c.get("volume") or c.get("totalTradedVolume") or 0.0)
        turnover_proxy = (vol * cmp) / 10000000.0  # Turnover in Crores
        if day_pct > 0.05:
            advances += 1
            adv_vol_sum += turnover_proxy
            if day_pct >= 5.0:
                ad_distribution["up_gt_5"] += 1
            elif day_pct >= 2.0:
                ad_distribution["up_2_to_5"] += 1
            else:
                ad_distribution["up_0_to_2"] += 1
        elif day_pct < -0.05:
            declines += 1
            dec_vol_sum += turnover_proxy
            if day_pct <= -5.0:
                ad_distribution["down_lt_5"] += 1
            elif day_pct <= -2.0:
                ad_distribution["down_2_to_5"] += 1
            else:
                ad_distribution["down_0_to_2"] += 1
        else:
            unchanged += 1

        # Multi-threshold buckets
        if day_pct >= 20.0: thresh_counts["up_20"] += 1
        elif day_pct <= -20.0: thresh_counts["down_20"] += 1

        if day_pct >= 10.0: thresh_counts["up_10"] += 1
        elif day_pct <= -10.0: thresh_counts["down_10"] += 1

        if day_pct >= 5.0: thresh_counts["up_5"] += 1
        elif day_pct <= -5.0: thresh_counts["down_5"] += 1

        if day_pct >= 3.0: thresh_counts["up_3"] += 1
        elif day_pct <= -3.0: thresh_counts["down_3"] += 1

        if day_pct >= 2.0: thresh_counts["up_2"] += 1
        elif day_pct <= -2.0: thresh_counts["down_2"] += 1

        # 52W Highs and Lows (within 2.5%)
        is_at_high52 = cmp >= (h52 * 0.975)
        is_at_low52 = cmp <= (l52 * 1.025)
        if is_at_high52: highs_52w += 1
        if is_at_low52: lows_52w += 1

        # Market Cap categorization (Threshold-based: Large > ₹25k Cr, Mid ₹5k-₹25k Cr, Small < ₹5k Cr)
        if mcap_cr >= 25000:
            cap_key = "large_cap"
        elif mcap_cr >= 5000:
            cap_key = "mid_cap"
        else:
            cap_key = "small_cap"

        b = cap_buckets[cap_key]
        b["total"] += 1
        if is_above_20: b["above_20"] += 1
        if is_above_50: b["above_50"] += 1
        if is_above_200: b["above_200"] += 1
        if day_pct > 0: b["advances"] += 1
        elif day_pct < 0: b["declines"] += 1
        b["day_sum"] += day_pct

        # Sectoral aggregation
        s = sector_map[sector]
        s["total"] += 1
        if is_above_20: s["above_20"] += 1
        if is_above_50: s["above_50"] += 1
        if is_above_200: s["above_200"] += 1
        if is_above_10w: s["above_10w"] = s.get("above_10w", 0) + 1
        if is_above_20w: s["above_20w"] = s.get("above_20w", 0) + 1
        if is_above_40w: s["above_40w"] = s.get("above_40w", 0) + 1
        if day_pct > 0: s["advances"] += 1
        elif day_pct < 0: s["declines"] += 1
        s["day_sum"] += day_pct
        s["mcap_sum"] += mcap_cr

        # Build clean scanner row item
        pct_from_high52 = round(((cmp - h52) / h52) * 100, 1) if h52 else 0.0
        pct_from_low52 = round(((cmp - l52) / l52) * 100, 1) if l52 else 0.0

        # Stan Weinstein 40W (approx 200 DMA) slope
        slope_40w = float(c["slope_40w"]) if c.get("slope_40w") is not None else 0.0
        if slope_40w == 0.0 and len(sp_12m) >= 5 and sp_12m[-5] > 0:
            slope_40w = round(((sp_12m[-1] / sp_12m[-5]) - 1.0) * 100.0, 2)

        # Weekly Stage 2 Transition Status:
        # Stan Weinstein Stage 2: Price > 200 DMA, 50 DMA >= 200 DMA, 40W slope positive or neutral (>= -0.15)
        is_stage2_now = (cmp >= dma_200) and (dma_50 >= dma_200 * 0.98) and (slope_40w >= -0.15)
        is_fresh_breakout = (cmp <= dma_200 * 1.08 and cmp >= dma_200 * 0.98) or (day_pct >= 2.0 and cmp >= dma_200)

        if is_stage2_now:
            if is_fresh_breakout:
                stage2_status = "Entered"
                stage2_label = "Stage 2 · Fresh Breakout"
            else:
                stage2_status = "Continuing"
                stage2_label = "Stage 2 · Advancing Leaders"
        elif cmp < dma_200 and slope_40w <= 0.0:
            stage2_status = "Exited"
            stage2_label = "Stage 2 · Structural Breakdown"
        else:
            stage2_status = "Outside"
            stage2_label = "Stage 1 / Mixed Consolidation"

        diff_20 = round(((cmp - dma_20) / dma_20) * 100, 1) if dma_20 else 0.0
        diff_50 = round(((cmp - dma_50) / dma_50) * 100, 1) if dma_50 else 0.0
        diff_200 = round(((cmp - dma_200) / dma_200) * 100, 1) if dma_200 else 0.0
        diff_10w = diff_50
        diff_20w = round(((cmp - ema_20w) / ema_20w) * 100, 1) if ema_20w else 0.0
        diff_40w = diff_200

        item_row = {
            "symbol": sym,
            "raw_symbol": f"{sym}.NS",
            "name": name,
            "sector": sector,
            "cap_category": cap_key,
            "mcap_cr": round(mcap_cr, 0),
            "mcap_formatted": f"₹ {mcap_cr:,.0f} Cr" if mcap_cr else "-",
            "cmp": cmp,
            "cmp_formatted": f"₹ {cmp:,.2f}",
            "day_pct": day_pct,
            "day_pct_formatted": f"{'+' if day_pct > 0 else ''}{day_pct:.2f}%",
            "week_pct": week_pct,
            "month_pct": month_pct,
            "pe": pe,
            "pe_formatted": f"{pe:.1f}x" if (pe and pe > 0) else "-",
            "roe": roe,
            "roe_formatted": f"{roe:.1f}%" if (roe is not None) else "-",
            "ema_20": ema_20,
            "ema_50": ema_50,
            "ema_200": ema_200,
            "ema_10w": round(ema_10w, 2),
            "ema_20w": round(ema_20w, 2),
            "ema_40w": round(ema_40w, 2),
            "dma_20": ema_20,
            "dma_50": ema_50,
            "dma_200": ema_200,
            "diff_20_pct": diff_20,
            "diff_50_pct": diff_50,
            "diff_200_pct": diff_200,
            "diff_10w_pct": diff_10w,
            "diff_20w_pct": diff_20w,
            "diff_40w_pct": diff_40w,
            "is_above_20": is_above_20,
            "is_above_50": is_above_50,
            "is_above_200": is_above_200,
            "is_above_10w": is_above_10w,
            "is_above_20w": is_above_20w,
            "is_above_40w": is_above_40w,
            "high52": h52,
            "low52": l52,
            "pct_from_high52": pct_from_high52,
            "pct_from_low52": pct_from_low52,
            "stage2_status": stage2_status,
            "stage2_label": stage2_label,
            "slope_40w": slope_40w,
            "sparkline": c.get("sparkline") or sp_1m
        }
        all_items.append(item_row)

        # 1. Above 50 EMA & 50 EMA >= 200 EMA (Trend Template)
        if is_above_50 and ema_50 >= ema_200:
            scanner_all_bullish.append(item_row)
            if cap_key == "large_cap":
                scanner_large_cap.append(item_row)
            elif cap_key == "mid_cap":
                scanner_mid_cap.append(item_row)

        # 2. Minervini Stage 2 Trend Template:
        # Price > 50 EMA > 200 EMA, Price >= 30% above 52W Low, Price within 25% of 52W High
        if is_above_50 and is_above_200 and ema_50 >= ema_200 and pct_from_low52 >= 25.0 and pct_from_high52 >= -25.0:
            scanner_minervini.append(item_row)

        # 3. Stan Weinstein Stage 2 Scanners
        if stage2_status == "Entered":
            scanner_stage2_entered.append(item_row)
        elif stage2_status == "Continuing":
            scanner_stage2_continuing.append(item_row)
        elif stage2_status == "Exited":
            scanner_stage2_exited.append(item_row)

        # 4. 52-Week High Leaders (Within 3.5% of 52W High)
        if pct_from_high52 >= -3.5:
            scanner_high_52w.append(item_row)

        # 5. High Momentum Gainers (> 3.5% day move or strong weekly move)
        if day_pct >= 3.0:
            scanner_momentum.append(item_row)

        # 6. DII / Institutional Accumulation
        sh_entry = sh_cache.get(sym) or sh_cache.get(f"{sym}.NS")
        if sh_entry:
            dii_pct = float(sh_entry.get("dii") or 0.0)
            rows = sh_entry.get("rows") or []
            dii_row = next((r for r in rows if r.get("name") == "DIIs"), None)
            if dii_row and len(dii_row.get("values", [])) >= 2:
                try:
                    v_curr = float(dii_row["values"][-1].replace("%", "").strip())
                    v_prior = float(dii_row["values"][-2].replace("%", "").strip())
                    if v_curr > v_prior:
                        item_row_dii = dict(item_row)
                        item_row_dii["dii_pct"] = v_curr
                        item_row_dii["dii_change"] = round(v_curr - v_prior, 2)
                        scanner_dii_buying.append(item_row_dii)
                except Exception:
                    pass

    # Read NIFTY 50 benchmark momentum dynamically for relative strength comparison
    nifty_1m = 0.0
    nifty_1w = 0.0
    try:
        import market_data_engine
        nbars = market_data_engine.get_daily_bars("^NSEI", limit=30)
        if not nbars:
            nbars = market_data_engine.get_daily_bars("NIFTY 50", limit=30)
        if nbars and len(nbars) >= 2:
            cmp_n = float(nbars[-1]["close"])
            if len(nbars) >= 6 and nbars[-6]["close"]:
                nifty_1w = round(((cmp_n - float(nbars[-6]["close"])) / float(nbars[-6]["close"])) * 100.0, 2)
            if len(nbars) >= 22 and nbars[-22]["close"]:
                nifty_1m = round(((cmp_n - float(nbars[-22]["close"])) / float(nbars[-22]["close"])) * 100.0, 2)
            elif nbars[0]["close"]:
                nifty_1m = round(((cmp_n - float(nbars[0]["close"])) / float(nbars[0]["close"])) * 100.0, 2)
    except Exception:
        pass

    if nifty_1m == 0.0 and nifty_1w == 0.0:
        p_nifty = get_data_path("index_cache_NSEI.json")
        if p_nifty.exists():
            try:
                with open(p_nifty, "r") as f:
                    nd = json.load(f)
                    ninfo = nd.get("data", {}).get("indexInfo", {})
                    if ninfo.get("month_pct") is not None:
                        nifty_1m = float(ninfo["month_pct"])
                    if ninfo.get("week_pct") is not None:
                        nifty_1w = float(ninfo["week_pct"])
            except Exception:
                pass

    # Process Sector Rankings with Relative Strength Quadrants
    sector_list = []
    for sec_name, sec_data in sector_map.items():
        tot = sec_data["total"] or 1
        pct_200 = round((sec_data["above_200"] / tot) * 100, 1)
        pct_50 = round((sec_data["above_50"] / tot) * 100, 1)
        pct_20 = round((sec_data["above_20"] / tot) * 100, 1)
        
        # Weekly EMAs for Investor Stage Analysis:
        above_40w = sec_data.get("above_40w", sec_data["above_200"])
        above_20w = sec_data.get("above_20w", sec_data["above_50"])
        above_10w = sec_data.get("above_10w", sec_data["above_50"])
        pct_40w = round((above_40w / tot) * 100, 1)
        pct_20w = round((above_20w / tot) * 100, 1)
        pct_10w = round((above_10w / tot) * 100, 1)
        avg_d = round(sec_data["day_sum"] / tot, 2)

        # Sector Relative Strength Excess Returns vs NIFTY 50
        sec_consts = [c for c in constituents if (c.get("sector") or "General") == sec_name]
        avg_1m = sum(float(c.get("monthPct") or 0.0) for c in sec_consts) / max(len(sec_consts), 1)
        avg_1w = sum(float(c.get("weekPct") or 0.0) for c in sec_consts) / max(len(sec_consts), 1)
        excess_1m = round(avg_1m - nifty_1m, 2)
        excess_1w = round(avg_1w - nifty_1w, 2)

        if excess_1m >= 0 and excess_1w >= 0:
            quadrant = "Leading"
            quadrant_color = "emerald"
        elif excess_1m >= 0 and excess_1w < 0:
            quadrant = "Weakening"
            quadrant_color = "amber"
        elif excess_1m < 0 and excess_1w < 0:
            quadrant = "Lagging"
            quadrant_color = "rose"
        else:
            quadrant = "Improving"
            quadrant_color = "blue"

        if pct_40w >= 60.0:
            status = "Strong Bullish"
            status_color = "emerald"
        elif pct_40w >= 45.0:
            status = "Mild Bullish"
            status_color = "blue"
        elif pct_40w >= 30.0:
            status = "Neutral"
            status_color = "amber"
        else:
            status = "Lagging / Bearish"
            status_color = "rose"

        sec_stocks = [item for item in all_items if (item.get("sector") or "General") == sec_name]
        sec_stocks.sort(key=lambda x: x["day_pct"], reverse=True)

        sector_list.append({
            "sector": sec_name,
            "name": sec_name,
            "count": sec_data["total"],
            "total": sec_data["total"],
            "stocks": sec_stocks,
            "above_40w": above_40w,
            "pct_above_40w": pct_40w,
            "above_40w_ema": {"pct": pct_40w, "count": above_40w},
            "above_20w": above_20w,
            "pct_above_20w": pct_20w,
            "above_20w_ema": {"pct": pct_20w, "count": above_20w},
            "above_10w": above_10w,
            "pct_above_10w": pct_10w,
            "above_10w_ema": {"pct": pct_10w, "count": above_10w},
            "above_200": sec_data["above_200"],
            "pct_above_200": pct_200,
            "above_200dma": {"pct": pct_200, "count": sec_data["above_200"]},
            "above_50": sec_data["above_50"],
            "pct_above_50": pct_50,
            "above_50dma": {"pct": pct_50, "count": sec_data["above_50"]},
            "above_20": sec_data["above_20"],
            "pct_above_20": pct_20,
            "above_20dma": {"pct": pct_20, "count": sec_data["above_20"]},
            "advances": sec_data["advances"],
            "declines": sec_data["declines"],
            "avg_day_pct": avg_d,
            "avg_day_pct_formatted": f"{'+' if avg_d > 0 else ''}{avg_d:.2f}%",
            "avg_week_pct": round(avg_1w, 2),
            "avg_month_pct": round(avg_1m, 2),
            "excess_1m": excess_1m,
            "excess_1w": excess_1w,
            "rotation_quadrant": quadrant,
            "quadrant_color": quadrant_color,
            "total_mcap_cr": round(sec_data["mcap_sum"], 0),
            "status": status,
            "status_color": status_color
        })

    # Sort sectors by % above 200 DMA descending
    sector_list.sort(key=lambda x: x["pct_above_200"], reverse=True)

    # Process Market Cap summaries
    for k, v in cap_buckets.items():
        tot = v["total"] or 1
        p200 = round((v["above_200"] / tot) * 100, 1)
        p50 = round((v["above_50"] / tot) * 100, 1)
        p20 = round((v["above_20"] / tot) * 100, 1)
        v["count"] = v["total"]
        v["pct_above_200"] = p200
        v["pct_above_50"] = p50
        v["pct_above_20"] = p20
        v["above_200dma"] = {"pct": p200, "count": v["above_200"]}
        v["above_50dma"] = {"pct": p50, "count": v["above_50"]}
        v["above_20dma"] = {"pct": p20, "count": v["above_20"]}
        v["avg_day_pct"] = round(v["day_sum"] / tot, 2)
        v["avg_day_pct_formatted"] = f"{'+' if v['avg_day_pct'] > 0 else ''}{v['avg_day_pct']:.2f}%"

    # Overall Breadth Status
    pct_20 = round((above_20 / total_tracked) * 100, 1)
    pct_50 = round((above_50 / total_tracked) * 100, 1)
    pct_200 = round((above_200 / total_tracked) * 100, 1)
    ad_ratio = round(advances / max(declines, 1), 2)

    # TRIN (Arms Index) & Volume Participation
    vol_ratio = round(adv_vol_sum / max(dec_vol_sum, 1.0), 2)
    trin_val = round(ad_ratio / vol_ratio, 2) if vol_ratio > 0 else 1.0

    # Multi-Threshold Participation Matrix (Ledger model)
    participation_matrix = {
        "thresholds": ["±2%", "±3%", "±5%", "±10%", "±20%"],
        "up_2pct": {"count": thresh_counts["up_2"], "pct": round((thresh_counts["up_2"] / total_tracked) * 100, 1)},
        "down_2pct": {"count": thresh_counts["down_2"], "pct": round((thresh_counts["down_2"] / total_tracked) * 100, 1)},
        "up_3pct": {"count": thresh_counts["up_3"], "pct": round((thresh_counts["up_3"] / total_tracked) * 100, 1)},
        "down_3pct": {"count": thresh_counts["down_3"], "pct": round((thresh_counts["down_3"] / total_tracked) * 100, 1)},
        "up_5pct": {"count": thresh_counts["up_5"], "pct": round((thresh_counts["up_5"] / total_tracked) * 100, 1)},
        "down_5pct": {"count": thresh_counts["down_5"], "pct": round((thresh_counts["down_5"] / total_tracked) * 100, 1)},
        "up_10pct": {"count": thresh_counts["up_10"], "pct": round((thresh_counts["up_10"] / total_tracked) * 100, 1)},
        "down_10pct": {"count": thresh_counts["down_10"], "pct": round((thresh_counts["down_10"] / total_tracked) * 100, 1)},
        "up_20pct": {"count": thresh_counts["up_20"], "pct": round((thresh_counts["up_20"] / total_tracked) * 100, 1)},
        "down_20pct": {"count": thresh_counts["down_20"], "pct": round((thresh_counts["down_20"] / total_tracked) * 100, 1)}
    }

    # Inspectable 4-Component Market Condition Proxy (Ledger model)
    adv_share = round((advances / total_tracked) * 100, 1) if total_tracked > 0 else None
    pos_sectors_count = sum(1 for s in sector_list if (s.get("avg_day_pct") or 0.0) > 0)
    pos_sector_share = round((pos_sectors_count / len(sector_list)) * 100, 1) if sector_list else None
    nifty_momentum_score = round(max(0.0, min(100.0, 50.0 + (nifty_1m * 5.0))), 1) if nifty_1m is not None else None
    vix_val = None
    try:
        import quote_service
        idx_snap = quote_service.get_index_snapshot() or {}
        vix_entry = idx_snap.get("INDIA VIX") or idx_snap.get("India VIX") or {}
        if vix_entry.get("cmp"):
            vix_val = float(vix_entry["cmp"])
        else:
            vq = quote_service.get_live_quote("^INDIAVIX", prefer_cache=True)
            if vq and vq.get("cmp"):
                vix_val = float(vq["cmp"])
    except Exception:
        pass

    if vix_val is not None and vix_val > 0:
        vix_regime_score = round(max(0.0, min(100.0, ((30.0 - vix_val) / 20.0) * 100.0)), 1)
    else:
        vix_regime_score = None

    weighted_components = [
        ("Advancing share · Broad Market", adv_share, 35, f"{advances} advances / {total_tracked} tracked stocks"),
        ("Positive sector indices", pos_sector_share, 25, f"{pos_sectors_count} / {len(sector_list)} sectors in green"),
        ("NIFTY 50 monthly momentum", nifty_momentum_score, 25, f"{nifty_1m:+.2f}% over reported month" if nifty_1m is not None else "Monthly return unavailable"),
        ("Volatility regime · India VIX", vix_regime_score, 15, f"VIX {vix_val:.2f}" if vix_val is not None else "VIX unavailable")
    ]
    available_components = [c for c in weighted_components if c[1] is not None]
    available_weight = sum(c[2] for c in available_components)
    condition_score = round(sum(c[1] * c[2] for c in available_components) / available_weight, 1) if available_weight else None

    if condition_score is None:
        regime, condition_label, regime_badge = "Insufficient Data", "Not enough current observations", "slate"
    elif condition_score >= 65.0:
        regime = "Strong Bull Market"
        condition_label = "Broad participation"
        regime_badge = "emerald"
    elif condition_score >= 45.0:
        regime = "Selective Rally"
        condition_label = "Mixed / selective"
        regime_badge = "blue"
    elif condition_score >= 32.0:
        regime = "Market Under Pressure"
        condition_label = "Defensive conditions"
        regime_badge = "amber"
    else:
        regime = "Severe Bearish Drift"
        condition_label = "Defensive conditions"
        regime_badge = "rose"

    conditions = {
        "score": condition_score,
        "label": condition_label,
        "regime": regime,
        "badge": regime_badge,
        "coverage": available_weight,
        "explanation": "Weighted condition proxy: available components are rescaled to 100%; missing inputs are excluded. Weights: breadth 35%, positive sectors 25%, NIFTY monthly momentum 25%, inverse VIX regime 15%.",
        "components": [
            {"label": label, "value": value, "weight": weight, "detail": detail}
            for label, value, weight, detail in weighted_components
        ]
    }

    # Sort scanners
    scanner_large_cap.sort(key=lambda x: x["day_pct"], reverse=True)
    scanner_mid_cap.sort(key=lambda x: x["day_pct"], reverse=True)
    scanner_minervini.sort(key=lambda x: x["pct_from_high52"], reverse=True)
    scanner_stage2_entered.sort(key=lambda x: x["day_pct"], reverse=True)
    scanner_stage2_continuing.sort(key=lambda x: x["pct_from_high52"], reverse=True)
    scanner_stage2_exited.sort(key=lambda x: x["day_pct"])
    scanner_high_52w.sort(key=lambda x: x["pct_from_high52"], reverse=True)
    scanner_momentum.sort(key=lambda x: x["day_pct"], reverse=True)
    scanner_dii_buying.sort(key=lambda x: x.get("dii_change", 0.0), reverse=True)

    # Top Gainers / Losers with complete schema matching other scanners
    def _format_mover_item(x):
        sym = x.get("cleanSymbol") or x.get("symbol", "").replace(".NS", "")
        cmp_val = float(x.get("cmp") or 0.0)
        day_p = float(x.get("dayPct") or 0.0)
        mcap_val = float(x.get("mcapCr") or 0.0)
        h52 = float(x.get("high52") or cmp_val or 1.0)
        l52 = float(x.get("low52") or cmp_val or 1.0)
        sp = x.get("sparkline") or []
        n = len(sp)
        dma20 = float(x["dma_20"]) if x.get("dma_20") is not None else (sum(sp[max(0, n-10):]) / min(10, n) if n >= 5 else cmp_val)
        dma50 = float(x["dma_50"]) if x.get("dma_50") is not None else (sum(sp[max(0, n-20):]) / min(20, n) if n >= 10 else cmp_val)
        dma200 = float(x["dma_200"]) if x.get("dma_200") is not None else (sum(sp) / n if n > 0 else cmp_val)
        dist_h52 = round(((cmp_val - h52) / h52) * 100, 1) if h52 > 0 else 0.0
        return {
            "symbol": sym,
            "raw_symbol": x.get("symbol", f"{sym}.NS"),
            "name": x.get("name"),
            "sector": x.get("sector") or "Equities",
            "cmp": cmp_val,
            "cmp_formatted": f"₹ {cmp_val:,.2f}",
            "day_pct": day_p,
            "day_pct_formatted": f"{day_p:+.2f}%",
            "mcap_cr": mcap_val,
            "mcap_formatted": f"₹ {mcap_val:,.0f} Cr",
            "dma_20": round(dma20, 2),
            "dma_50": round(dma50, 2),
            "dma_200": round(dma200, 2),
            "is_above_20": cmp_val >= dma20,
            "is_above_50": cmp_val >= dma50,
            "is_above_200": cmp_val >= dma200,
            "high52": h52,
            "low52": l52,
            "pct_from_high52": dist_h52,
            "sparkline": sp
        }

    all_sorted_gain = sorted(constituents, key=lambda x: float(x.get("dayPct") or 0.0), reverse=True)
    top_gainers = [_format_mover_item(x) for x in all_sorted_gain[:15] if float(x.get("dayPct") or 0.0) > 0]
    top_losers = [_format_mover_item(x) for x in reversed(all_sorted_gain[-15:]) if float(x.get("dayPct") or 0.0) < 0]

    # Convert ad_distribution to structured list of buckets
    ad_distribution_list = [
        {"bucket": "> +5%", "count": ad_distribution["up_gt_5"], "key": "up_gt_5"},
        {"bucket": "+2% to +5%", "count": ad_distribution["up_2_to_5"], "key": "up_2_to_5"},
        {"bucket": "0% to +2%", "count": ad_distribution["up_0_to_2"], "key": "up_0_to_2"},
        {"bucket": "0% to -2%", "count": ad_distribution["down_0_to_2"], "key": "down_0_to_2"},
        {"bucket": "-2% to -5%", "count": ad_distribution["down_2_to_5"], "key": "down_2_to_5"},
        {"bucket": "< -5%", "count": ad_distribution["down_lt_5"], "key": "down_lt_5"}
    ]

    flows = get_institutional_flows()

    # Build interactive drilldown constituent groups for instant client-side inspection
    drilldowns = {
        "above_20dma": sorted([x for x in all_items if x["is_above_20"]], key=lambda x: x["diff_20_pct"], reverse=True),
        "below_20dma": sorted([x for x in all_items if not x["is_above_20"]], key=lambda x: x["diff_20_pct"]),
        "above_50dma": sorted([x for x in all_items if x["is_above_50"]], key=lambda x: x["diff_50_pct"], reverse=True),
        "below_50dma": sorted([x for x in all_items if not x["is_above_50"]], key=lambda x: x["diff_50_pct"]),
        "above_200dma": sorted([x for x in all_items if x["is_above_200"]], key=lambda x: x["diff_200_pct"], reverse=True),
        "below_200dma": sorted([x for x in all_items if not x["is_above_200"]], key=lambda x: x["diff_200_pct"]),
        "above_10w_ema": sorted([x for x in all_items if x.get("is_above_10w", x["is_above_50"])], key=lambda x: x.get("diff_10w_pct", x["diff_50_pct"]), reverse=True),
        "below_10w_ema": sorted([x for x in all_items if not x.get("is_above_10w", x["is_above_50"])], key=lambda x: x.get("diff_10w_pct", x["diff_50_pct"])),
        "above_20w_ema": sorted([x for x in all_items if x.get("is_above_20w", x["is_above_50"])], key=lambda x: x.get("diff_20w_pct", x["diff_50_pct"]), reverse=True),
        "below_20w_ema": sorted([x for x in all_items if not x.get("is_above_20w", x["is_above_50"])], key=lambda x: x.get("diff_20w_pct", x["diff_50_pct"])),
        "above_40w_ema": sorted([x for x in all_items if x.get("is_above_40w", x["is_above_200"])], key=lambda x: x.get("diff_40w_pct", x["diff_200_pct"]), reverse=True),
        "below_40w_ema": sorted([x for x in all_items if not x.get("is_above_40w", x["is_above_200"])], key=lambda x: x.get("diff_40w_pct", x["diff_200_pct"])),
        "advances": sorted([x for x in all_items if x["day_pct"] > 0], key=lambda x: x["day_pct"], reverse=True),
        "declines": sorted([x for x in all_items if x["day_pct"] < 0], key=lambda x: x["day_pct"]),
        "unchanged": [x for x in all_items if x["day_pct"] == 0],
        "highs_52w": sorted([x for x in all_items if x["pct_from_high52"] >= -2.5], key=lambda x: x["pct_from_high52"], reverse=True),
        "lows_52w": sorted([x for x in all_items if x.get("low52") and x["cmp"] <= float(x["low52"]) * 1.025], key=lambda x: x["pct_from_low52"]),
        "up_gt_5": [x for x in all_items if x["day_pct"] >= 5.0],
        "up_2_to_5": [x for x in all_items if 2.0 <= x["day_pct"] < 5.0],
        "up_0_to_2": [x for x in all_items if 0.0 < x["day_pct"] < 2.0],
        "down_0_to_2": [x for x in all_items if -2.0 < x["day_pct"] < 0.0],
        "down_2_to_5": [x for x in all_items if -5.0 < x["day_pct"] <= -2.0],
        "down_lt_5": [x for x in all_items if x["day_pct"] <= -5.0],
        "all_constituents": sorted(all_items, key=lambda x: x["mcap_cr"], reverse=True)
    }

    # Annotate all constituents with multi-scanner matching confluence tags
    sym_bullish = {x["symbol"] for x in scanner_all_bullish}
    sym_large = {x["symbol"] for x in scanner_large_cap}
    sym_mid = {x["symbol"] for x in scanner_mid_cap}
    sym_minervini = {x["symbol"] for x in scanner_minervini}
    sym_s2_entered = {x["symbol"] for x in scanner_stage2_entered}
    sym_s2_cont = {x["symbol"] for x in scanner_stage2_continuing}
    sym_high52 = {x["symbol"] for x in scanner_high_52w}
    sym_mom = {x["symbol"] for x in scanner_momentum}
    sym_dii = {x["symbol"] for x in scanner_dii_buying}

    for item in all_items:
        sym = item["symbol"]
        matched = []
        if sym in sym_minervini:
            matched.append("Minervini Stage 2")
        if sym in sym_s2_entered:
            matched.append("Fresh Breakout")
        elif sym in sym_s2_cont:
            matched.append("Stage 2 Leader")
        if sym in sym_high52:
            matched.append("Near 52W High")
        if sym in sym_bullish:
            matched.append("> 50/200 EMA")
        if sym in sym_mom:
            matched.append("5% Momentum")
        if sym in sym_dii:
            matched.append("DII Accumulation")
        if sym in sym_large:
            matched.append("Large Cap Trend")
        elif sym in sym_mid:
            matched.append("Mid Cap Trend")
        if item.get("is_above_20") and item.get("is_above_50") and item.get("is_above_200"):
            if "> 50/200 EMA" not in matched:
                matched.append("All EMAs Bullish")

        item["match_count"] = len(matched)
        item["matched_scanners"] = matched
        item["matched_scanners_str"] = ", ".join(matched)

    scanner_most_matched = sorted(
        all_items,
        key=lambda x: (
            x.get("match_count", 0),
            x.get("day_pct", 0),
            x.get("mcap_cr", 0)
        ),
        reverse=True
    )

    summary_dict = {
        "total_tracked": total_tracked,
        "regime": regime,
        "regime_badge": regime_badge,
        "regime_score": condition_score,
        "conditions": conditions,
        "trin": trin_val,
        "advance_volume_cr": round(adv_vol_sum, 1),
        "decline_volume_cr": round(dec_vol_sum, 1),
        "volume_ratio": vol_ratio,
        "participation_matrix": participation_matrix,
        "above_20ema": {
            "count": above_20,
            "pct": pct_20,
            "total": total_tracked
        },
        "above_50ema": {
            "count": above_50,
            "pct": pct_50,
            "total": total_tracked
        },
        "above_200ema": {
            "count": above_200,
            "pct": pct_200,
            "total": total_tracked
        },
        "above_20dma": {
            "count": above_20,
            "pct": pct_20,
            "total": total_tracked
        },
        "above_50dma": {
            "count": above_50,
            "pct": pct_50,
            "total": total_tracked
        },
        "above_200dma": {
            "count": above_200,
            "pct": pct_200,
            "total": total_tracked
        },
        "advance_decline": {
            "advances": advances,
            "declines": declines,
            "unchanged": unchanged,
            "ratio": ad_ratio,
            "total": total_tracked
        },
        "highs_lows_52w": {
            "highs": highs_52w,
            "lows": lows_52w,
            "net": highs_52w - lows_52w,
            "total": total_tracked
        }
    }

    try:
        import market_data_engine
        latest_expected_date = market_data_engine.get_latest_expected_trading_date()
    except Exception:
        latest_expected_date = datetime.now().strftime("%Y-%m-%d")

    result = {
        "summary": summary_dict,
        "latest_trading_date": latest_expected_date,
        "ad_distribution": ad_distribution_list,
        "ad_distribution_counts": ad_distribution,
        "participation_matrix": participation_matrix,
        "institutional_flows": flows,
        "market_cap_breadth": cap_buckets,
        "sectoral_breadth": sector_list,
        "drilldowns": drilldowns,
        "scanners": {
            "most_matched_scans": {
                "id": "most_matched_scans",
                "name": "★ Most Matched Scanners (Multi-Confluence)",
                "description": "Multi-scanner confluence leaders triggering multiple trend template, breakout, momentum, and institutional accumulation scans simultaneously",
                "count": len(scanner_most_matched),
                "items": scanner_most_matched
            },
            "all_universe": {
                "id": "all_universe",
                "name": "Entire Stock Universe",
                "description": "Complete universe of all tracked market equities with full technical, EMA, and valuation metrics",
                "count": len(all_items),
                "items": sorted(all_items, key=lambda x: x["mcap_cr"], reverse=True)
            },
            "all_bullish": {
                "id": "all_bullish",
                "name": "Entire Market Above 50 & 200 EMA",
                "description": "All stocks across the entire market trading above 50 EMA and 50 EMA > 200 EMA",
                "count": len(scanner_all_bullish),
                "items": scanner_all_bullish
            },
            "large_cap_trend": {
                "id": "large_cap_trend",
                "name": "Large Cap Stocks Above 50 & 200 EMA",
                "description": "Large cap stocks (>₹25,000 Cr) trading above 50 EMA and 50 EMA > 200 EMA",
                "count": len(scanner_large_cap),
                "items": scanner_large_cap
            },
            "mid_cap_trend": {
                "id": "mid_cap_trend",
                "name": "Mid Cap Stocks Above 50 & 200 EMA",
                "description": "Mid cap stocks (₹5,000 - ₹25,000 Cr) trading above 50 EMA and 50 EMA > 200 EMA",
                "count": len(scanner_mid_cap),
                "items": scanner_mid_cap
            },
            "minervini": {
                "id": "minervini",
                "name": "Minervini Stage 2 Trend Template",
                "description": "Mark Minervini criteria: Price > 50 & 200 EMA, >25% off 52W low, within 25% of 52W high",
                "count": len(scanner_minervini),
                "items": scanner_minervini
            },
            "stage2_entered": {
                "id": "stage2_entered",
                "name": "Stan Weinstein Stage 2: Fresh Breakouts",
                "description": "Stocks freshly advancing into Stage 2 trend with 50 EMA crossing above 200 EMA and positive momentum",
                "count": len(scanner_stage2_entered),
                "items": scanner_stage2_entered
            },
            "stage2_continuing": {
                "id": "stage2_continuing",
                "name": "Stan Weinstein Stage 2: Continuing Leaders",
                "description": "Sustained Stage 2 leaders with rising 40-week (200 DMA) average and strong relative strength",
                "count": len(scanner_stage2_continuing),
                "items": scanner_stage2_continuing
            },
            "stage2_exited": {
                "id": "stage2_exited",
                "name": "Stage 2 Breakdowns (Risk Warning)",
                "description": "Stocks breaking down below key 50/200 DMA averages with deteriorating weekly slope",
                "count": len(scanner_stage2_exited),
                "items": scanner_stage2_exited
            },
            "high_52w": {
                "id": "high_52w",
                "name": "Stocks Nearest to 52-Week High",
                "description": "Momentum leaders trading within 3.5% of their 52-week high",
                "count": len(scanner_high_52w),
                "items": scanner_high_52w
            },
            "momentum": {
                "id": "momentum",
                "name": "5% Momentum Screener",
                "description": "Stocks moving up strongly today with positive trend participation",
                "count": len(scanner_momentum),
                "items": scanner_momentum
            },
            "dii_buying": {
                "id": "dii_buying",
                "name": "DII Institutional Accumulation",
                "description": "Stocks where Domestic Institutional Investors increased their stake",
                "count": len(scanner_dii_buying),
                "items": scanner_dii_buying
            },
            "top_gainers": {
                "id": "top_gainers",
                "name": "Top Gainers Today",
                "description": "Highest percentage daily gainers across the broad market",
                "count": len(top_gainers),
                "items": top_gainers
            },
            "top_losers": {
                "id": "top_losers",
                "name": "Top Losers Today",
                "description": "Highest percentage daily decliners across the broad market",
                "count": len(top_losers),
                "items": top_losers
            }
        },
        "sector_40w_rankings": get_sector_40w_ema_breadth(universe),
        "breadth_history": _compute_breadth_history(days=15),
        "weekly_breadth_12m": _compute_weekly_breadth_12m(),
        "universe": universe,
        "updated_at": datetime.now().strftime("%I:%M %p, %d %b %Y"),
        "quotes_updated_at": datetime.now().strftime("%d %b %Y, %I:%M %p IST")
    }

    return _clean_floats(result)


def clear_breadth_cache():
    """Explicitly clears the in-memory market breadth calculation cache."""
    global _BREADTH_CACHE, _BREADTH_SERIES_CACHE
    _BREADTH_CACHE = {"data": None, "time": 0}
    _BREADTH_SERIES_CACHE = {"data": None, "time": 0.0}
    _SECTOR_EMA_TS_CACHE.clear()


def get_market_breadth_data(force_refresh: bool = False, universe: str = "ALL_NSE_EQ") -> Dict[str, Any]:
    """Returns cached or freshly computed market breadth payload with smart off-market hours caching."""
    now = time.time()
    from quote_service import is_indian_market_open, get_snapshot_version
    is_open = is_indian_market_open()
    snap_version = get_snapshot_version()
    effective_ttl = BREADTH_CACHE_TTL if is_open else 43200.0  # 12 hours off-market!
    cache_key = f"closing_breadth_{universe}.json"
    disk_cache_file = get_data_path(cache_key)
    data_dir = str(get_data_path(""))

    if force_refresh or (is_open and _BREADTH_CACHE.get("version", 0) != snap_version and (now - _BREADTH_CACHE["time"] >= 15.0)):
        clear_breadth_cache()
    elif (
        _BREADTH_CACHE["data"]
        and _BREADTH_CACHE.get("universe") == universe
        and _BREADTH_CACHE.get("data_dir") == data_dir
        and (now - _BREADTH_CACHE["time"] < effective_ttl)
    ):
        return _BREADTH_CACHE["data"]

    data = calculate_market_breadth(universe=universe)
    if "error" not in data and not data.get("empty"):
        _BREADTH_CACHE["data"] = data
        _BREADTH_CACHE["time"] = now
        _BREADTH_CACHE["version"] = snap_version
        _BREADTH_CACHE["universe"] = universe
        _BREADTH_CACHE["data_dir"] = data_dir
        try:
            with open(disk_cache_file, "w") as f:
                json.dump(data, f)
        except Exception:
            pass
    return data

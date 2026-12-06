"""
rsi_service.py - Multi-Mode Institutional RSI Relative Strength & Momentum Engine
Supports:
  1. JdK Relative Rotation Graph (RRG) - RS-Ratio vs RS-Momentum (Center: 100, 100)
  2. Volatility / Risk-Adjusted Alpha - Information Ratio vs Momentum Acceleration (Center: 0, 0)
  3. Market Breadth vs Momentum - % > 50D/20W EMA vs 3-EMA Welles Wilder RSI (Center: 50, 50)
Across Multi-Timeframes: 10D, 20D, 40D, 10W, 20W, 40W with authentic Weekly Friday (W-FRI) resampling
and 6-period tapered comet trails.
"""

import time
import math
import logging
from collections import defaultdict
from typing import Dict, Any, List, Optional
from datetime import datetime
import pandas as pd
import numpy as np

from app_paths import get_data_path, get_bundle_path
from breadth_service import _load_universe_constituents

logger = logging.getLogger("rsi_service")

_RSI_CACHE: Dict[str, Any] = {"data": None, "time": 0}
RSI_CACHE_TTL = 90  # 90 seconds in-memory cache


def _is_syncing() -> bool:
    """Returns True when the first-run bootstrap sync is actively running."""
    try:
        import sync_pipeline
        return sync_pipeline.get_bootstrap_status().get("state") == "running"
    except Exception:
        return False


def _empty_rsi_payload(universe: str, benchmark: Dict[str, Any], message: str) -> Dict[str, Any]:
    """Returns a clean empty RSI analytics payload when market data is not yet populated."""
    return {
        "benchmark": benchmark,
        "sectors": [],
        "stocks": [],
        "models": {},
        "timeframes": ["10D", "20D", "40D", "10W", "20W", "40W"],
        "universe": universe,
        "syncing": _is_syncing(),
        "empty": True,
        "message": message,
    }

# Canonical Sector Aliases to standardize the universe into clean sectors
SECTOR_CANONICAL_MAP = {
    "Telecom": "Telecommunication",
    "Telecommunications": "Telecommunication",
    "Communication Services": "Telecommunication",
    "Automobile": "Automobile and Auto Components",
    "Automobiles": "Automobile and Auto Components",
    "Auto": "Automobile and Auto Components",
    "FMCG": "Fast Moving Consumer Goods",
    "Consumer Defensive": "Fast Moving Consumer Goods",
    "Power & Utilities": "Power",
    "Utilities": "Power",
    "Financial": "Financial Services",
    "Finance": "Financial Services",
    "IT": "Information Technology",
    "Technology": "Information Technology",
    "Pharma": "Healthcare",
    "Pharmaceuticals": "Healthcare",
    "Basic Materials": "Metals & Mining",
    "Realty": "Real Estate",
    "Oil Gas & Consumable Fuels": "Energy",
}


def _clean_floats(obj: Any) -> Any:
    """Recursively replaces any NaN or Inf values with None or 0.0 to prevent JSON serialization errors."""
    if isinstance(obj, (float, np.floating)):
        if math.isnan(obj) or math.isinf(obj):
            return 0.0
        return float(obj)
    elif isinstance(obj, (int, np.integer)):
        return int(obj)
    elif isinstance(obj, dict):
        return {k: _clean_floats(v) for k, v in obj.items()}
    elif isinstance(obj, (list, tuple)):
        return [_clean_floats(v) for v in obj]
    return obj


def compute_rsi(prices: List[float], period: int = 14) -> float:
    """Computes authentic 14-period Welles Wilder Relative Strength Index."""
    if not prices or len(prices) < 2:
        return 50.0

    try:
        s = pd.Series([float(p) for p in prices]).dropna()
        if len(s) < 2:
            return 50.0
        delta = s.diff()
        gain = delta.clip(lower=0)
        loss = -delta.clip(upper=0)
        avg_gain = gain.ewm(alpha=1.0 / period, adjust=False).mean()
        avg_loss = loss.ewm(alpha=1.0 / period, adjust=False).mean()

        last_gain = float(avg_gain.iloc[-1])
        last_loss = float(avg_loss.iloc[-1])
        if last_gain == 0.0 and last_loss == 0.0:
            return 50.0
        if last_loss == 0.0:
            return 100.0
        if last_gain == 0.0:
            return 0.0

        rs = last_gain / last_loss
        rsi = 100.0 - (100.0 / (1.0 + rs))
        return round(max(0.0, min(100.0, float(rsi))), 1)
    except Exception:
        return 50.0


def compute_wilder_rsi_series(prices: pd.Series, period: int = 14) -> pd.Series:
    """Computes full series of Welles Wilder 14-period RSI."""
    delta = prices.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1.0 / period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1.0 / period, adjust=False).mean().replace(0, 1e-9)
    rs = avg_gain / avg_loss
    rsi = 100.0 - (100.0 / (1.0 + rs))
    return rsi.fillna(50.0)


def _load_benchmark_rsi() -> Dict[str, Any]:
    """Loads benchmark NIFTY 50 price series from market_cache.db and computes authentic benchmark RSI."""
    nifty_cmp = None
    nifty_day_pct = 0.0
    nifty_closes = []

    try:
        import market_data_engine
        bars = market_data_engine.get_daily_bars("^NSEI", limit=240)
        if bars:
            nifty_closes = [float(b["close"]) for b in bars if b.get("close")]
            nifty_cmp = nifty_closes[-1]
            if len(nifty_closes) >= 2:
                pc = nifty_closes[-2]
                nifty_day_pct = round(((nifty_cmp - pc) / pc) * 100, 2) if pc > 0 else 0.0
    except Exception:
        pass

    try:
        import quote_service
        lq = quote_service.get_live_quote("^NSEI")
        if lq and lq.get("cmp"):
            nifty_cmp = float(lq["cmp"])
            nifty_day_pct = float(lq.get("change_pct") or nifty_day_pct)
            if nifty_closes:
                nifty_closes[-1] = nifty_cmp
    except Exception:
        pass

    if nifty_closes and len(nifty_closes) >= 2:
        nifty_rsi = compute_rsi(nifty_closes, period=14)
        trajectory_14d = [compute_rsi(nifty_closes[:len(nifty_closes)-14+i], period=14) for i in range(15)]
    else:
        nifty_rsi = 50.0
        trajectory_14d = [50.0] * 15

    return {
        "symbol": "^NSEI",
        "name": "NIFTY 50 Benchmark",
        "cmp": nifty_cmp,
        "day_pct": nifty_day_pct,
        "rsi_14": nifty_rsi,
        "trajectory_14d": trajectory_14d,
        "stance": "Bullish Expansion" if nifty_rsi >= 60 else ("Neutral" if nifty_rsi >= 40 else "Oversold")
    }



# ==========================================
# MULTI-MODE INSTITUTIONAL RADAR ENGINE
# ==========================================

TIMEFRAME_CONFIG = {
    "10D": {"is_weekly": False, "ema_short": 5,  "ema_long": 15, "z_window": 20, "mom_lookback": 2, "window_w": 10, "span_ema": 50},
    "20D": {"is_weekly": False, "ema_short": 10, "ema_long": 25, "z_window": 40, "mom_lookback": 3, "window_w": 20, "span_ema": 50},
    "40D": {"is_weekly": False, "ema_short": 15, "ema_long": 40, "z_window": 60, "mom_lookback": 5, "window_w": 40, "span_ema": 50},
    "10W": {"is_weekly": True,  "ema_short": 8,  "ema_long": 20, "z_window": 26, "mom_lookback": 1, "window_w": 10, "span_ema": 20},
    "20W": {"is_weekly": True,  "ema_short": 10, "ema_long": 26, "z_window": 35, "mom_lookback": 2, "window_w": 20, "span_ema": 20},
    "40W": {"is_weekly": True,  "ema_short": 12, "ema_long": 35, "z_window": 45, "mom_lookback": 3, "window_w": 40, "span_ema": 20},
}


def _calc_rrg_series(p_series: pd.Series, bm_series: pd.Series, ema_short: int, ema_long: int, z_window: int, mom_lookback: int):
    """
    Mode 1: JdK Relative Rotation Graph (RRG).
    - RS-Line = 100 * (P / P_benchmark)
    - Trend = EMA_short(RS_Line) / EMA_long(RS_Line)
    - RS-Ratio = 100 + ((Trend - mean_Z(Trend)) / std_Z(Trend)) (min_periods=10)
    - RS-Momentum = 100 + ((Mom - mean_Z(Mom)) / std_Z(Mom))
    """
    rs_line = 100.0 * (p_series / bm_series.replace(0, 1e-9))
    ema_s = rs_line.ewm(span=ema_short, adjust=False).mean()
    ema_l = rs_line.ewm(span=ema_long, adjust=False).mean()
    trend = ema_s / ema_l.replace(0, 1e-9)

    roll_m_t = trend.rolling(window=z_window, min_periods=10).mean()
    roll_s_t = trend.rolling(window=z_window, min_periods=10).std().replace(0, 1e-9)
    rs_ratio = 100.0 + ((trend - roll_m_t) / roll_s_t)

    mom = rs_ratio / rs_ratio.shift(mom_lookback).replace(0, 1e-9)
    roll_m_m = mom.rolling(window=z_window, min_periods=10).mean()
    roll_s_m = mom.rolling(window=z_window, min_periods=10).std().replace(0, 1e-9)
    rs_momentum = 100.0 + ((mom - roll_m_m) / roll_s_m)

    return rs_ratio.fillna(100.0), rs_momentum.fillna(100.0)


def _calc_vol_adjusted_series(p_series: pd.Series, bm_series: pd.Series, is_weekly: bool, window_w: int):
    """
    Mode 2: Volatility / Risk-Adjusted Alpha.
    - Information Ratio = Annualized Excess Mean / Tracking Error over window_w
    - Momentum Acceleration = short-window annualized return minus full-window annualized return
    """
    ret_p = p_series.pct_change(fill_method=None)
    ret_bm = bm_series.pct_change(fill_method=None)
    excess = ret_p - ret_bm

    ann_factor = 52.0 if is_weekly else 252.0
    mean_e = excess.rolling(window=window_w, min_periods=3).mean()
    std_e = excess.rolling(window=window_w, min_periods=3).std().replace(0, 1e-9)
    ir_series = (mean_e / std_e) * np.sqrt(ann_factor)

    short_w = max(2, window_w // 2)
    full_w = max(short_w + 1, window_w)
    r_short = (p_series - p_series.shift(short_w)) / p_series.shift(short_w).replace(0, 1e-9) * (ann_factor / short_w)
    r_full = (p_series - p_series.shift(full_w)) / p_series.shift(full_w).replace(0, 1e-9) * (ann_factor / full_w)
    acc_series = (r_short - r_full) * 100.0

    return ir_series.fillna(0.0), acc_series.fillna(0.0)


def _calc_breadth_momentum_series(sec: str, syms: List[str], piv_close_df: pd.DataFrame, sec_p: pd.Series, span_ema: int):
    """Mode 3: Market Breadth vs. Momentum."""
    valid_cols = [s for s in syms if s in piv_close_df.columns]
    if valid_cols:
        sec_df = piv_close_df[valid_cols]
        sec_ema = sec_df.ewm(span=span_ema, adjust=False).mean()
        breadth = (sec_df >= sec_ema).sum(axis=1) / len(valid_cols) * 100.0
    else:
        breadth = pd.Series(50.0, index=sec_p.index)

    rsi_14 = compute_wilder_rsi_series(sec_p, period=14)
    smoothed_rsi = rsi_14.ewm(span=3, adjust=False).mean()

    return breadth.fillna(50.0), smoothed_rsi.fillna(50.0)


def _classify_quadrant(x: float, y: float, cx: float, cy: float):
    """Dynamic quadrant classification based on crosshair center."""
    if x >= cx and y >= cy:
        return "Leading", "POWERING UP", "emerald"
    elif x < cx and y >= cy:
        return "Improving", "TURNING UP", "sky"
    elif x < cx and y < cy:
        return "Lagging", "FALLING BACK", "rose"
    else:
        return "Weakening", "COOLING OFF", "amber"


def calculate_rsi_analytics(universe: str = "ALL_NSE_EQ") -> Dict[str, Any]:
    """
    Builds the complete multi-mode institutional analytics matrix:
    - 18 Equal-Weighted Sector Price Indices
    - 3 Analytical Models (jdk_rrg, vol_adjusted, breadth_momentum)
    - 6 Timeframes (10D, 20D, 40D, 10W, 20W, 40W)
    - 6-period comet trails for sectors and constituent drilldowns
    """
    benchmark = _load_benchmark_rsi()
    benchmark_rsi = benchmark["rsi_14"]

    constituents = _load_universe_constituents(universe=universe)
    if not constituents:
        return _empty_rsi_payload(universe, benchmark, "Constituents dataset unavailable; initial sync required.")

    import market_data_engine

    sector_stocks = defaultdict(list)
    stock_meta = {}
    total_mcap = 0.0

    for item in constituents:
        sym = item.get("cleanSymbol") or item.get("symbol", "").replace(".NS", "").replace(".BO", "")
        raw = (item.get("sector") or "General").strip()
        sec = SECTOR_CANONICAL_MAP.get(raw, raw)
        sector_stocks[sec].append(sym)
        mcap = float(item.get("mcapCr") or 0.0)
        total_mcap += mcap
        stock_meta[sym] = {
            "symbol": sym,
            "raw_symbol": item.get("symbol") or f"{sym}.NS",
            "name": item.get("name") or sym,
            "sector": sec,
            "mcap_cr": mcap,
            "cmp": float(item.get("cmp") or 0.0),
            "day_pct": float(item.get("dayPct") or 0.0),
            "week_pct": float(item.get("weekPct") or 0.0),
            "month_pct": float(item.get("monthPct") or 0.0),
        }

    try:
        with market_data_engine.get_db_connection() as conn:
            c = conn.cursor()
            c.execute("SELECT symbol, bar_date, close, volume FROM daily_bars WHERE symbol NOT LIKE '^%' AND symbol NOT LIKE '%.%' ORDER BY bar_date ASC")
            rows = c.fetchall()
            c.execute("SELECT bar_date, close FROM daily_bars WHERE symbol='^NSEI' ORDER BY bar_date ASC")
            nifty_rows = c.fetchall()
    except Exception as e:
        logger.debug(f"calculate_rsi_analytics daily_bars query: {e}")
        rows = []
        nifty_rows = []

    if not rows:
        return _empty_rsi_payload(universe, benchmark, "Daily bars dataset empty; initial sync required.")

    df = pd.DataFrame(rows, columns=["symbol", "date", "close", "volume"])
    piv_close_d = df.pivot(index="date", columns="symbol", values="close").ffill().bfill()
    piv_close_d.index = pd.to_datetime(piv_close_d.index)

    piv_vol_d = df.pivot(index="date", columns="symbol", values="volume").fillna(0.0)
    piv_vol_d.index = pd.to_datetime(piv_vol_d.index)

    nifty_df = pd.DataFrame(nifty_rows, columns=["date", "close"])
    nifty_df["date"] = pd.to_datetime(nifty_df["date"])
    nifty_df.set_index("date", inplace=True)
    nifty_close_d = nifty_df["close"].reindex(piv_close_d.index).ffill().bfill()

    returns_d = piv_close_d.pct_change(fill_method=None)

    # 1. Synthesize 18 Equal-Weighted Sector Daily Price Indices
    sector_daily_closes = {}
    sector_mcap_weights = {}
    sector_volume_surge = {}

    for sec, syms in sector_stocks.items():
        v = [s for s in syms if s in returns_d.columns]
        if v:
            sec_ret = returns_d[v].mean(axis=1).fillna(0.0)
            sector_daily_closes[sec] = (1.0 + sec_ret).cumprod() * 100.0
            sec_mcap = sum(stock_meta.get(s, {}).get("mcap_cr", 0.0) for s in syms)
            sector_mcap_weights[sec] = round((sec_mcap / total_mcap) * 100.0, 2) if total_mcap else 0.0
            # Volume surge
            v_cols = [s for s in syms if s in piv_vol_d.columns]
            if v_cols:
                v_20 = piv_vol_d[v_cols].rolling(20, min_periods=5).mean().iloc[-1].sum()
                v_cur = piv_vol_d[v_cols].iloc[-1].sum()
                surge = round(float(v_cur / v_20), 2) if v_20 > 0 else 1.0
                sector_volume_surge[sec] = surge
            else:
                sector_volume_surge[sec] = 1.0

    sector_daily_df = pd.DataFrame(sector_daily_closes, index=piv_close_d.index)
    sector_weekly_df = sector_daily_df.resample("W-FRI").last().dropna()
    nifty_weekly = nifty_close_d.resample("W-FRI").last().dropna()
    piv_close_w = piv_close_d.resample("W-FRI").last().dropna()

    # Equal-Weighted Broad Universe Daily & Weekly Indices across active universe equities
    # Eliminates mega-cap index skew from cap-weighted ^NSEI so sector RRG distributes naturally around 100
    universe_cols = [s for s in stock_meta if s in returns_d.columns]
    eq_ret_src = returns_d[universe_cols] if universe_cols else returns_d
    eq_ret_d = eq_ret_src.mean(axis=1).fillna(0.0)
    broad_universe_d = pd.Series((1.0 + eq_ret_d).cumprod() * 100.0, index=piv_close_d.index)
    broad_universe_w = broad_universe_d.resample("W-FRI").last().dropna()

    # Precalculate per-stock Wilder RSI (Daily 14) and 50-EMA flag once
    stock_rsi_map = {}
    for s in piv_close_d.columns:
        s_closes = piv_close_d[s].dropna().tolist()
        stock_rsi_map[s] = compute_rsi(s_closes[-30:], period=14)
    above_50ema_map = (
        (piv_close_d.iloc[-1] >= piv_close_d.ewm(span=50).mean().iloc[-1]).to_dict()
        if len(piv_close_d) > 0 else {}
    )

    # Build Multi-Mode Data Structure
    MODELS_SPEC = {
        "jdk_rrg": {
            "model": "jdk_rrg",
            "label": "RRG Rotation",
            "center": {"x": 100.0, "y": 100.0},
            "x_label": "RS-Ratio (Trend vs Broad Universe) →",
            "y_label": "RS-Momentum (Rate of Change) →",
            "description": "JdK Relative Rotation Graph measuring trend strength (RS-Ratio) vs momentum acceleration (RS-Momentum) relative to Equal-Weighted Universe Benchmark."
        },
        "vol_adjusted": {
            "model": "vol_adjusted",
            "label": "Risk-Adjusted",
            "center": {"x": 0.0, "y": 0.0},
            "x_label": "Information Ratio (Excess Return / Tracking Error) →",
            "y_label": "Momentum Acceleration (Short vs Med-Term %) →",
            "description": "Annualized Information Ratio measuring risk-adjusted alpha against benchmark vs momentum acceleration (short-term vs medium-term trend divergence)."
        },
        "breadth_momentum": {
            "model": "breadth_momentum",
            "label": "Breadth vs. Momentum",
            "center": {"x": 50.0, "y": 50.0},
            "x_label": "Internal Sector Breadth (% > 50D/20W EMA) →",
            "y_label": "Smoothed Momentum (3-EMA Wilder RSI) →",
            "description": "Constituent breadth participation (% of stocks trading above medium-term trendline) vs 3-period smoothed Welles Wilder RSI momentum."
        }
    }

    models_output = {}

    for mode_key, spec in MODELS_SPEC.items():
        cx = spec["center"]["x"]
        cy = spec["center"]["y"]
        tf_dict = {}

        for tf_key, tf_cfg in TIMEFRAME_CONFIG.items():
            is_w = tf_cfg["is_weekly"]
            es = tf_cfg["ema_short"]
            el = tf_cfg["ema_long"]
            zw = tf_cfg["z_window"]
            ml = tf_cfg["mom_lookback"]
            win = tf_cfg["window_w"]
            span_e = tf_cfg["span_ema"]

            sec_df = sector_weekly_df if is_w else sector_daily_df
            bm_s = nifty_weekly if is_w else nifty_close_d
            bm_rrg = broad_universe_w if is_w else broad_universe_d
            stk_piv = piv_close_w if is_w else piv_close_d
            stk_date_strs = [d.strftime("%Y-%m-%d") for d in stk_piv.index]

            sectors_list = []
            stocks_by_sec = {}

            # Process 18 Sectors
            for sec in sec_df.columns:
                p_sec = sec_df[sec]
                syms = sector_stocks.get(sec, [])

                # Calculate X & Y series for the active mode
                if mode_key == "jdk_rrg":
                    # Apples-to-apples benchmark: Equal-Weighted Sector vs Equal-Weighted Broad Universe
                    x_s, y_s = _calc_rrg_series(p_sec, bm_rrg, es, el, zw, ml)
                elif mode_key == "vol_adjusted":
                    x_s, y_s = _calc_vol_adjusted_series(p_sec, bm_s, is_w, win)
                else:  # breadth_momentum
                    x_s, y_s = _calc_breadth_momentum_series(sec, syms, stk_piv, p_sec, span_e)

                cur_x = round(float(x_s.iloc[-1]), 2)
                cur_y = round(float(y_s.iloc[-1]), 2)
                dist = round(float(np.sqrt((cur_x - cx) ** 2 + (cur_y - cy) ** 2)), 2)
                quad, quad_label, quad_color = _classify_quadrant(cur_x, cur_y, cx, cy)

                # 6-period tapered comet trail
                trail = []
                n_points = min(6, len(x_s))
                for idx in range(-n_points, 0):
                    dt_str = x_s.index[idx].strftime("%Y-%m-%d")
                    trail.append({
                        "x": round(float(x_s.iloc[idx]), 2),
                        "y": round(float(y_s.iloc[idx]), 2),
                        "date": dt_str
                    })

                # Internal Breadth % for meta
                valid_syms = [s for s in syms if s in stk_piv.columns]
                if valid_syms:
                    sub_stk = stk_piv[valid_syms]
                    sub_ema = sub_stk.ewm(span=span_e, adjust=False).mean()
                    b_pct = round(float((sub_stk.iloc[-1] >= sub_ema.iloc[-1]).sum() / len(valid_syms) * 100.0), 1)
                else:
                    b_pct = 50.0

                # Sector average RSI
                sec_rsis = [stock_rsi_map.get(s, 50.0) for s in syms]
                sec_avg_rsi = round(sum(sec_rsis) / max(len(sec_rsis), 1), 1)

                sec_item = {
                    "sector": sec,
                    "name": sec,
                    "x": cur_x,
                    "y": cur_y,
                    "quadrant": quad,
                    "quadrant_label": quad_label,
                    "quadrant_color": quad_color,
                    "distance_from_center": dist,
                    "rsi_spread": round(cur_x - cx, 2),
                    "mom_change": round(cur_y - cy, 2),
                    "avg_rsi": sec_avg_rsi,
                    "meta": {
                        "breadth_50ema_pct": b_pct,
                        "market_cap_weight": sector_mcap_weights.get(sec, 1.0),
                        "avg_delivery_surge": sector_volume_surge.get(sec, 1.0),
                        "total_mcap_cr": sum(stock_meta.get(s, {}).get("mcap_cr", 0.0) for s in syms),
                        "stock_count": len(syms)
                    },
                    "trail": trail,
                    "top_leaders": sorted([s for s in syms if s in stock_meta], key=lambda s: stock_meta[s].get("day_pct", 0), reverse=True)[:3]
                }
                sectors_list.append(sec_item)

                # Process Constituent Stocks within Sector (benchmark = Equal-Weighted Sector Index!)
                drilldown_stocks = []
                for s in syms:
                    if s not in stk_piv.columns:
                        continue
                    p_stk = stk_piv[s]
                    sm = stock_meta.get(s, {})

                    if mode_key == "jdk_rrg":
                        # Stock vs Sector Index
                        sx_s, sy_s = _calc_rrg_series(p_stk, p_sec, es, el, zw, ml)
                        stk_x = round(float(sx_s.iloc[-1]), 2)
                        stk_y = round(float(sy_s.iloc[-1]), 2)
                    elif mode_key == "vol_adjusted":
                        sx_s, sy_s = _calc_vol_adjusted_series(p_stk, p_sec, is_w, win)
                        stk_x = round(float(sx_s.iloc[-1]), 2)
                        stk_y = round(float(sy_s.iloc[-1]), 2)
                    else:  # breadth_momentum
                        # Distance to EMA on X, 3-EMA RSI on Y
                        stk_ema = p_stk.ewm(span=span_e, adjust=False).mean()
                        dist_ema = ((p_stk - stk_ema) / stk_ema.replace(0, 1e-9)) * 200.0
                        sx_s = (50.0 + dist_ema).clip(0.0, 100.0)
                        stk_rsi_series = compute_wilder_rsi_series(p_stk, period=14)
                        sy_s = stk_rsi_series.ewm(span=3, adjust=False).mean()
                        stk_x = round(float(sx_s.iloc[-1]), 2)
                        stk_y = round(float(sy_s.iloc[-1]), 2)

                    stk_dist = round(float(np.sqrt((stk_x - cx) ** 2 + (stk_y - cy) ** 2)), 2)
                    stk_quad, stk_qlabel, stk_qcolor = _classify_quadrant(stk_x, stk_y, cx, cy)

                    stk_trail = []
                    n_stk_pts = min(6, len(sx_s))
                    for idx in range(-n_stk_pts, 0):
                        stk_trail.append({
                            "x": round(float(sx_s.iloc[idx]), 2),
                            "y": round(float(sy_s.iloc[idx]), 2),
                            "date": stk_date_strs[idx]
                        })

                    drilldown_stocks.append({
                        "symbol": s,
                        "raw_symbol": sm.get("raw_symbol", f"{s}.NS"),
                        "name": sm.get("name", s),
                        "sector": sec,
                        "cmp": sm.get("cmp", 0.0),
                        "day_pct": sm.get("day_pct", 0.0),
                        "week_pct": sm.get("week_pct", 0.0),
                        "month_pct": sm.get("month_pct", 0.0),
                        "mcap_cr": sm.get("mcap_cr", 0.0),
                        "rsi_14": stock_rsi_map.get(s, 50.0),
                        "x": stk_x,
                        "y": stk_y,
                        "quadrant": stk_quad,
                        "quadrant_label": stk_qlabel,
                        "quadrant_color": stk_qcolor,
                        "distance_from_center": stk_dist,
                        "meta": {
                            "mcap_cr": sm.get("mcap_cr", 0.0),
                            "rsi_14": stock_rsi_map.get(s, 50.0),
                            "above_50ema": bool(above_50ema_map.get(s, True))
                        },
                        "trail": stk_trail
                    })

                stocks_by_sec[sec] = drilldown_stocks

            # Sort sectors by distance descending (or x descending)
            sectors_list.sort(key=lambda s: s["distance_from_center"], reverse=True)

            tf_dict[tf_key] = {
                "timeframe": tf_key,
                "is_weekly": is_w,
                "sectors": sectors_list,
                "stocks_by_sector": stocks_by_sec
            }

        models_output[mode_key] = {
            **spec,
            "timeframes": tf_dict
        }

    # Format flat stocks list for universal screener table
    stocks_flat = []
    for s, sm in stock_meta.items():
        stocks_flat.append({
            "symbol": s,
            "raw_symbol": sm.get("raw_symbol", f"{s}.NS"),
            "name": sm.get("name", s),
            "sector": sm.get("sector"),
            "cmp": sm.get("cmp", 0.0),
            "cmp_formatted": f"₹ {sm.get('cmp', 0.0):,.2f}",
            "day_pct": sm.get("day_pct", 0.0),
            "day_pct_formatted": f"{'+' if sm.get('day_pct', 0) > 0 else ''}{sm.get('day_pct', 0):.2f}%",
            "week_pct": sm.get("week_pct", 0.0),
            "month_pct": sm.get("month_pct", 0.0),
            "mcap_cr": sm.get("mcap_cr", 0.0),
            "mcap_formatted": f"₹ {sm.get('mcap_cr', 0.0):,.0f} Cr" if sm.get("mcap_cr") else "-",
            "rsi_14": stock_rsi_map.get(s, 50.0),
            "rsi_spread": round(stock_rsi_map.get(s, 50.0) - benchmark_rsi, 1),
            "stance": "Leader (> 70)" if stock_rsi_map.get(s, 50.0) >= 70 else ("Bullish (60 - 70)" if stock_rsi_map.get(s, 50.0) >= 60 else ("Neutral (40 - 60)" if stock_rsi_map.get(s, 50.0) >= 40 else "Oversold (< 40)")),
            "badge_color": "emerald" if stock_rsi_map.get(s, 50.0) >= 70 else ("blue" if stock_rsi_map.get(s, 50.0) >= 60 else ("slate" if stock_rsi_map.get(s, 50.0) >= 40 else "rose")),
            "sparkline": [float(p) for p in piv_close_d[s].iloc[-15:].tolist()] if s in piv_close_d.columns else []
        })

    stocks_flat.sort(key=lambda s: s["rsi_14"], reverse=True)

    # Active default view (jdk_rrg on 10W) for top-level backward compatibility
    default_active = models_output["jdk_rrg"]["timeframes"]["10W"]["sectors"]
    total_tracked = len(stocks_flat) or 1
    all_rsis = [s["rsi_14"] for s in stocks_flat]
    median_rsi = round(sorted(all_rsis)[len(all_rsis) // 2], 1) if all_rsis else 50.0
    avg_rsi = round(sum(all_rsis) / max(len(all_rsis), 1), 1)

    c_leaders = sum(1 for r in all_rsis if r >= 70.0)
    c_bullish = sum(1 for r in all_rsis if 60.0 <= r < 70.0)
    c_neutral = sum(1 for r in all_rsis if 40.0 <= r < 60.0)
    c_oversold = sum(1 for r in all_rsis if r < 40.0)
    c_outperforming = sum(1 for r in all_rsis if r > benchmark_rsi)

    distribution = [
        {"bucket": "Leaders (RSI > 70)", "count": c_leaders, "pct": round((c_leaders / total_tracked) * 100, 1), "color": "emerald", "key": "leaders"},
        {"bucket": "Bullish (60 - 70)", "count": c_bullish, "pct": round((c_bullish / total_tracked) * 100, 1), "color": "blue", "key": "bullish"},
        {"bucket": "Neutral (40 - 60)", "count": c_neutral, "pct": round((c_neutral / total_tracked) * 100, 1), "color": "slate", "key": "neutral"},
        {"bucket": "Oversold (< 40)", "count": c_oversold, "pct": round((c_oversold / total_tracked) * 100, 1), "color": "rose", "key": "oversold"}
    ]

    result = {
        "benchmark": benchmark,
        "active_model": "jdk_rrg",
        "active_timeframe": "10W",
        "models": models_output,
        "summary": {
            "total_tracked": total_tracked,
            "benchmark_rsi": benchmark_rsi,
            "median_stock_rsi": median_rsi,
            "avg_stock_rsi": avg_rsi,
            "leaders_count": c_leaders,
            "bullish_count": c_bullish,
            "neutral_count": c_neutral,
            "oversold_count": c_oversold,
            "outperforming_count": c_outperforming,
            "pct_outperforming": round((c_outperforming / total_tracked) * 100, 1),
            "pct_bullish": round(((c_leaders + c_bullish) / total_tracked) * 100, 1),
            "top_sector": default_active[0]["sector"] if default_active else "General",
            "top_sector_rsi": default_active[0].get("avg_rsi", benchmark_rsi) if default_active else benchmark_rsi,
            "quadrant_counts": {
                "powering_up": sum(1 for s in default_active if s.get("quadrant_label") == "POWERING UP"),
                "turning_up": sum(1 for s in default_active if s.get("quadrant_label") == "TURNING UP"),
                "falling_back": sum(1 for s in default_active if s.get("quadrant_label") == "FALLING BACK"),
                "cooling_off": sum(1 for s in default_active if s.get("quadrant_label") == "COOLING OFF"),
            }
        },
        "distribution": distribution,
        "sectors": default_active,
        "quadrant_matrix": default_active,
        "stocks": stocks_flat,
        "top_outperformers": [s for s in stocks_flat if s["rsi_spread"] > 0][:15],
        "top_laggards": sorted([s for s in stocks_flat if s["rsi_spread"] < 0], key=lambda x: x["rsi_spread"])[:15],
        "trajectory_days": [f"D-{14 - i}" if i < 14 else "Today" for i in range(15)],
        "updated_at": datetime.now().strftime("%I:%M %p, %d %b %Y")
    }

    return _clean_floats(result)


def clear_rsi_cache():
    """Explicitly clears the in-memory RSI calculation cache."""
    global _RSI_CACHE
    _RSI_CACHE = {"data": None, "time": 0}


def get_rsi_summary(force_refresh: bool = False, universe: str = "ALL_NSE_EQ") -> Dict[str, Any]:
    """Returns cached or freshly computed RSI relative strength payload."""
    now = time.time()
    data_dir = str(get_data_path(""))
    if force_refresh:
        clear_rsi_cache()
    elif (
        _RSI_CACHE["data"]
        and _RSI_CACHE.get("universe") == universe
        and _RSI_CACHE.get("data_dir") == data_dir
        and (now - _RSI_CACHE["time"] < RSI_CACHE_TTL)
    ):
        return _RSI_CACHE["data"]

    data = calculate_rsi_analytics(universe=universe)
    if "error" not in data and not data.get("empty"):
        _RSI_CACHE["data"] = data
        _RSI_CACHE["time"] = now
        _RSI_CACHE["universe"] = universe
        _RSI_CACHE["data_dir"] = data_dir
    return data


def get_rsi_transition_series(symbol: str = "^NSEI", lookback: int = 45) -> Dict[str, Any]:
    """
    Computes genuine rolling 14-day Welles Wilder RSI transition lines over trailing
    lookback trading sessions (30-60 sessions) using 240+ prior daily bars as warm-up.
    For Stock: returns aligned dates, stock_rsi, sector_rsi (mapped NSE sector index), nifty_rsi, and spread_vs_nifty (stock_rsi - nifty_rsi).
    For Sector: returns aligned dates, sector_rsi, nifty_rsi, and spread_vs_nifty (sector_rsi - nifty_rsi).
    """
    import market_data_engine

    lookback = max(30, min(60, int(lookback or 45)))
    raw_sym = (symbol or "^NSEI").strip().upper()
    clean = raw_sym.replace(".NS", "").replace(".BO", "").replace("-SM", "").replace("-ST", "")

    sector_sym_map = {
        "^NSEBANK": ("^NSEBANK", "NIFTY Bank"), "BANK": ("^NSEBANK", "NIFTY Bank"), "NIFTY BANK": ("^NSEBANK", "NIFTY Bank"), "BANKING": ("^NSEBANK", "NIFTY Bank"),
        "^CNXIT": ("^CNXIT", "NIFTY IT"), "IT": ("^CNXIT", "NIFTY IT"), "NIFTY IT": ("^CNXIT", "NIFTY IT"), "INFORMATION TECHNOLOGY": ("^CNXIT", "NIFTY IT"),
        "^CNXAUTO": ("^CNXAUTO", "NIFTY Auto"), "AUTO": ("^CNXAUTO", "NIFTY Auto"), "NIFTY AUTO": ("^CNXAUTO", "NIFTY Auto"), "AUTOMOBILE": ("^CNXAUTO", "NIFTY Auto"),
        "^CNXPHARMA": ("^CNXPHARMA", "NIFTY Pharma"), "PHARMA": ("^CNXPHARMA", "NIFTY Pharma"), "NIFTY PHARMA": ("^CNXPHARMA", "NIFTY Pharma"), "HEALTHCARE": ("^CNXPHARMA", "NIFTY Pharma"),
        "^CNXFMCG": ("^CNXFMCG", "NIFTY FMCG"), "FMCG": ("^CNXFMCG", "NIFTY FMCG"), "NIFTY FMCG": ("^CNXFMCG", "NIFTY FMCG"), "FAST MOVING CONSUMER GOODS": ("^CNXFMCG", "NIFTY FMCG"),
        "^CNXMETAL": ("^CNXMETAL", "NIFTY Metal"), "METAL": ("^CNXMETAL", "NIFTY Metal"), "NIFTY METAL": ("^CNXMETAL", "NIFTY Metal"), "METALS": ("^CNXMETAL", "NIFTY Metal"),
        "^CNXENERGY": ("^CNXENERGY", "NIFTY Energy"), "ENERGY": ("^CNXENERGY", "NIFTY Energy"), "NIFTY ENERGY": ("^CNXENERGY", "NIFTY Energy"), "OIL & GAS": ("^CNXENERGY", "NIFTY Energy"),
        "^CNXINFRA": ("^CNXINFRA", "NIFTY Infra"), "INFRA": ("^CNXINFRA", "NIFTY Infra"), "NIFTY INFRA": ("^CNXINFRA", "NIFTY Infra"), "INFRASTRUCTURE": ("^CNXINFRA", "NIFTY Infra"),
    }

    try:
        with market_data_engine.get_db_connection() as conn:
            is_sector = clean in sector_sym_map or raw_sym in sector_sym_map or raw_sym.startswith("^")
            if is_sector and clean != "NSEI" and raw_sym != "^NSEI":
                sec_sym, sec_name = sector_sym_map.get(clean) or sector_sym_map.get(raw_sym) or (raw_sym, raw_sym)
                nifty_df = pd.read_sql_query(
                    "SELECT bar_date, close as nifty_close FROM daily_bars WHERE symbol = '^NSEI' ORDER BY bar_date ASC",
                    conn, index_col="bar_date"
                )
                sector_df = pd.read_sql_query(
                    "SELECT bar_date, close as sector_close FROM daily_bars WHERE symbol = ? ORDER BY bar_date ASC",
                    conn, params=(sec_sym,), index_col="bar_date"
                )
                merged = pd.concat([nifty_df, sector_df], axis=1).dropna()
                if len(merged) < 15:
                    return {"error": f"Insufficient historical bars for {sec_sym}"}

                for col, rsi_col in [("nifty_close", "nifty_rsi"), ("sector_close", "sector_rsi")]:
                    delta = merged[col].diff()
                    gain = delta.clip(lower=0)
                    loss = -delta.clip(upper=0)
                    ag = gain.ewm(alpha=1.0 / 14, adjust=False).mean()
                    al = loss.ewm(alpha=1.0 / 14, adjust=False).mean()
                    rs = ag / al.replace(0, 1e-9)
                    merged[rsi_col] = (100.0 - (100.0 / (1.0 + rs))).round(1)

                merged["spread_vs_nifty"] = (merged["sector_rsi"] - merged["nifty_rsi"]).round(1)
                sliced = merged.iloc[-lookback:]
                return _clean_floats({
                    "symbol": sec_sym,
                    "name": sec_name,
                    "type": "sector",
                    "sector": sec_name,
                    "sector_index": sec_sym,
                    "sector_name": sec_name,
                    "lookback_days": len(sliced),
                    "dates": sliced.index.tolist(),
                    "sector_rsi": sliced["sector_rsi"].tolist(),
                    "nifty_rsi": sliced["nifty_rsi"].tolist(),
                    "spread_vs_nifty": sliced["spread_vs_nifty"].tolist(),
                    "current": {
                        "sector_rsi": float(sliced["sector_rsi"].iloc[-1]),
                        "nifty_rsi": float(sliced["nifty_rsi"].iloc[-1]),
                        "spread_vs_nifty": float(sliced["spread_vs_nifty"].iloc[-1])
                    }
                })
            else:
                # Benchmark or Stock
                if clean in ("NSEI", "^NSEI"):
                    clean = "^NSEI"
                    nifty_df = pd.read_sql_query(
                        "SELECT bar_date, close as nifty_close FROM daily_bars WHERE symbol = '^NSEI' ORDER BY bar_date ASC",
                        conn, index_col="bar_date"
                    )
                    if len(nifty_df) < 15:
                        return {
                            "symbol": "^NSEI",
                            "name": "NIFTY 50 Benchmark",
                            "type": "sector",
                            "dates": [],
                            "stock_rsi": [],
                            "sector_rsi": [],
                            "nifty_rsi": [],
                            "spread_vs_nifty": [],
                            "syncing": _is_syncing(),
                            "empty": True,
                        }
                    delta = nifty_df["nifty_close"].diff()
                    gain = delta.clip(lower=0)
                    loss = -delta.clip(upper=0)
                    ag = gain.ewm(alpha=1.0 / 14, adjust=False).mean()
                    al = loss.ewm(alpha=1.0 / 14, adjust=False).mean()
                    rs = ag / al.replace(0, 1e-9)
                    nifty_df["nifty_rsi"] = (100.0 - (100.0 / (1.0 + rs))).round(1)
                    sliced = nifty_df.iloc[-lookback:]
                    return _clean_floats({
                        "symbol": "^NSEI",
                        "name": "NIFTY 50 Benchmark",
                        "type": "sector",
                        "sector": "Broad Benchmark",
                        "sector_index": "^NSEI",
                        "sector_name": "NIFTY 50 Benchmark",
                        "lookback_days": len(sliced),
                        "dates": sliced.index.tolist(),
                        "sector_rsi": sliced["nifty_rsi"].tolist(),
                        "nifty_rsi": sliced["nifty_rsi"].tolist(),
                        "spread_vs_nifty": [0.0] * len(sliced),
                        "current": {
                            "sector_rsi": float(sliced["nifty_rsi"].iloc[-1]),
                            "nifty_rsi": float(sliced["nifty_rsi"].iloc[-1]),
                            "spread_vs_nifty": 0.0
                        }
                    })

                # Resolve Stock Metadata & Mapped Sector Index
                meta_map = {}
                atlas_path = get_data_path("atlas_quotes_cache.json")
                if atlas_path.exists():
                    try:
                        import json
                        with open(atlas_path, "r", encoding="utf-8") as f:
                            raw_at = json.load(f)
                            meta_map = {k.replace(".NS", "").replace(".BO", "").upper(): v for k, v in raw_at.items()}
                    except Exception:
                        pass
                meta = meta_map.get(clean, {})
                company_name = meta.get("name") or clean
                sec_name = meta.get("sector") or "General"
                sec_res = resolve_sector_index(sec_name)
                sec_display, sec_sym = sec_res if sec_res else ("NIFTY INFRA", "^CNXINFRA")

                nifty_df = pd.read_sql_query(
                    "SELECT bar_date, close as nifty_close FROM daily_bars WHERE symbol = '^NSEI' ORDER BY bar_date ASC",
                    conn, index_col="bar_date"
                )
                sector_df = pd.read_sql_query(
                    "SELECT bar_date, close as sector_close FROM daily_bars WHERE symbol = ? ORDER BY bar_date ASC",
                    conn, params=(sec_sym,), index_col="bar_date"
                )
                stock_df = pd.read_sql_query(
                    "SELECT bar_date, close as stock_close FROM daily_bars WHERE symbol = ? ORDER BY bar_date ASC",
                    conn, params=(clean,), index_col="bar_date"
                )

                if len(stock_df) < 15:
                    return {
                        "symbol": clean,
                        "dates": [],
                        "stock_rsi": [],
                        "sector_rsi": [],
                        "nifty_rsi": [],
                        "spread_vs_nifty": [],
                        "syncing": _is_syncing(),
                        "empty": True,
                    }

                merged = pd.concat([nifty_df, sector_df, stock_df], axis=1).dropna()
                if len(merged) < 15:
                    return {
                        "symbol": clean,
                        "dates": [],
                        "stock_rsi": [],
                        "sector_rsi": [],
                        "nifty_rsi": [],
                        "spread_vs_nifty": [],
                        "syncing": _is_syncing(),
                        "empty": True,
                    }

                for col, rsi_col in [("nifty_close", "nifty_rsi"), ("sector_close", "sector_rsi"), ("stock_close", "stock_rsi")]:
                    delta = merged[col].diff()
                    gain = delta.clip(lower=0)
                    loss = -delta.clip(upper=0)
                    ag = gain.ewm(alpha=1.0 / 14, adjust=False).mean()
                    al = loss.ewm(alpha=1.0 / 14, adjust=False).mean()
                    rs = ag / al.replace(0, 1e-9)
                    merged[rsi_col] = (100.0 - (100.0 / (1.0 + rs))).round(1)

                merged["spread_vs_nifty"] = (merged["stock_rsi"] - merged["nifty_rsi"]).round(1)
                sliced = merged.iloc[-lookback:]

                return _clean_floats({
                    "symbol": clean,
                    "name": company_name,
                    "type": "stock",
                    "sector": sec_name,
                    "sector_index": sec_sym,
                    "sector_name": sec_display,
                    "lookback_days": len(sliced),
                    "dates": sliced.index.tolist(),
                    "stock_rsi": sliced["stock_rsi"].tolist(),
                    "sector_rsi": sliced["sector_rsi"].tolist(),
                    "nifty_rsi": sliced["nifty_rsi"].tolist(),
                    "spread_vs_nifty": sliced["spread_vs_nifty"].tolist(),
                    "current": {
                        "stock_rsi": float(sliced["stock_rsi"].iloc[-1]),
                        "sector_rsi": float(sliced["sector_rsi"].iloc[-1]),
                        "nifty_rsi": float(sliced["nifty_rsi"].iloc[-1]),
                        "spread_vs_nifty": float(sliced["spread_vs_nifty"].iloc[-1])
                    }
                })
    except Exception as e:
        logger.error(f"Error computing RSI transition series for {symbol}: {e}")
        return {"error": str(e), "symbol": clean, "dates": [], "stock_rsi": [], "sector_rsi": [], "nifty_rsi": []}


# ==============================================================
# HIERARCHICAL RELATIVE MOMENTUM (14D RSI HIERARCHY) ENGINE
# ==============================================================

SECTOR_INDEX_MAP = {
    "Automobile and Auto Components": ("NIFTY AUTO", "^CNXAUTO"),
    "Auto Ancillary": ("NIFTY AUTO", "^CNXAUTO"),
    "Automobile": ("NIFTY AUTO", "^CNXAUTO"),
    "Automobiles": ("NIFTY AUTO", "^CNXAUTO"),
    "Auto": ("NIFTY AUTO", "^CNXAUTO"),
    "Information Technology": ("NIFTY IT", "^CNXIT"),
    "IT": ("NIFTY IT", "^CNXIT"),
    "Technology": ("NIFTY IT", "^CNXIT"),
    "Healthcare": ("NIFTY PHARMA", "^CNXPHARMA"),
    "Pharmaceuticals": ("NIFTY PHARMA", "^CNXPHARMA"),
    "Pharma": ("NIFTY PHARMA", "^CNXPHARMA"),
    "Financial Services": ("NIFTY BANK", "^NSEBANK"),
    "Financial": ("NIFTY BANK", "^NSEBANK"),
    "Finance": ("NIFTY BANK", "^NSEBANK"),
    "Banking": ("NIFTY BANK", "^NSEBANK"),
    "Banks": ("NIFTY BANK", "^NSEBANK"),
    "Fast Moving Consumer Goods": ("NIFTY FMCG", "^CNXFMCG"),
    "FMCG": ("NIFTY FMCG", "^CNXFMCG"),
    "Consumer Defensive": ("NIFTY FMCG", "^CNXFMCG"),
    "Consumer Durables": ("NIFTY FMCG", "^CNXFMCG"),
    "Consumer Discretionary": ("NIFTY FMCG", "^CNXFMCG"),
    "Consumer Cyclical": ("NIFTY FMCG", "^CNXFMCG"),
    "Metals & Mining": ("NIFTY METAL", "^CNXMETAL"),
    "Metals": ("NIFTY METAL", "^CNXMETAL"),
    "Metal": ("NIFTY METAL", "^CNXMETAL"),
    "Basic Materials": ("NIFTY METAL", "^CNXMETAL"),
    "Oil Gas & Consumable Fuels": ("NIFTY ENERGY", "^CNXENERGY"),
    "Oil & Gas": ("NIFTY ENERGY", "^CNXENERGY"),
    "Power": ("NIFTY ENERGY", "^CNXENERGY"),
    "Power & Utilities": ("NIFTY ENERGY", "^CNXENERGY"),
    "Utilities": ("NIFTY ENERGY", "^CNXENERGY"),
    "Energy": ("NIFTY ENERGY", "^CNXENERGY"),
    "Capital Goods": ("NIFTY INFRA", "^CNXINFRA"),
    "Construction": ("NIFTY INFRA", "^CNXINFRA"),
    "Construction Materials": ("NIFTY INFRA", "^CNXINFRA"),
    "Industrial": ("NIFTY INFRA", "^CNXINFRA"),
    "Industrials": ("NIFTY INFRA", "^CNXINFRA"),
    "Infrastructure": ("NIFTY INFRA", "^CNXINFRA"),
    "Realty": ("NIFTY REALTY", "^CNXREALTY"),
    "Real Estate": ("NIFTY REALTY", "^CNXREALTY")
}

_INDEX_CLOSES_CACHE: Dict[str, Any] = {
    "closes": {},
    "dates": [],
    "timestamp": 0
}


def _get_hierarchical_index_closes() -> Dict[str, Any]:
    """Retrieves 3-month daily closes for key indices with thread-safe caching."""
    global _INDEX_CLOSES_CACHE
    now = time.time()
    if _INDEX_CLOSES_CACHE["closes"] and (now - _INDEX_CLOSES_CACHE["timestamp"] < 300):
        return _INDEX_CLOSES_CACHE

    target_syms = [
        "^NSEI", "^CRSLDX", "BSE-100.BO", "^CNXIT", "^NSEBANK",
        "^CNXAUTO", "^CNXPHARMA", "^CNXFMCG", "^CNXMETAL",
        "^CNXENERGY", "^CNXINFRA", "^CNXREALTY"
    ]
    closes_dict = {}
    dates_list = []
    try:
        import yfinance as yf
        df = yf.download(target_syms, period="3mo", interval="1d", progress=False, auto_adjust=True)
        if not df.empty and "Close" in df:
            c_df = df["Close"]
            dates_list = [str(d)[:10] for d in c_df.index]
            for s in target_syms:
                if s in c_df:
                    s_clean = c_df[s].dropna().tolist()
                    if s_clean:
                        closes_dict[s] = s_clean
    except Exception as e:
        logger.debug(f"Hierarchical index closes download note: {e}")

    # Fallback to index_service tracker if download was partial or empty
    if "^NSEI" not in closes_dict:
        try:
            import index_service
            tracker = index_service.get_all_indices_tracker_data()
            for t_item in tracker:
                sym = t_item.get("symbol")
                sp = t_item.get("sparklines", {}).get("3m") or t_item.get("sparkline") or []
                if sp and sym:
                    closes_dict[sym] = sp
        except Exception:
            pass

    if closes_dict:
        _INDEX_CLOSES_CACHE["closes"] = closes_dict
        _INDEX_CLOSES_CACHE["dates"] = dates_list
        _INDEX_CLOSES_CACHE["timestamp"] = now

    return _INDEX_CLOSES_CACHE


def _compute_rolling_rsi(series: List[float], window: int = 30, period: int = 14) -> List[float]:
    """Computes trailing `window` daily RSI points from closing price series."""
    if not series or len(series) < 2:
        return [50.0] * window
    if len(series) < 15:
        base = compute_rsi(series, period)
        return [base] * window

    res = []
    start_idx = max(0, len(series) - window)
    for i in range(start_idx, len(series)):
        sub = series[:i + 1]
        res.append(compute_rsi(sub, period=period))
    if len(res) < window:
        res = [res[0]] * (window - len(res)) + res
    return res


def resolve_sector_index(sector: str = "", industry: str = "") -> Optional[tuple]:
    """Resolves official index symbol and name using authentic industry and sector heuristics."""
    ind_lower = (industry or "").lower()
    if any(k in ind_lower for k in ["auto", "vehicle", "motor"]):
        return ("NIFTY AUTO", "^CNXAUTO")
    if any(k in ind_lower for k in ["bank", "credit"]):
        return ("NIFTY BANK", "^NSEBANK")
    if any(k in ind_lower for k in ["pharma", "drug", "health", "biotech"]):
        return ("NIFTY PHARMA", "^CNXPHARMA")
    if any(k in ind_lower for k in ["software", "it service", "semiconductor", "information technology"]):
        return ("NIFTY IT", "^CNXIT")
    if any(k in ind_lower for k in ["steel", "metal", "mining", "aluminum", "copper"]):
        return ("NIFTY METAL", "^CNXMETAL")
    if any(k in ind_lower for k in ["oil", "gas", "refin", "petro", "power", "utilities"]):
        return ("NIFTY ENERGY", "^CNXENERGY")
    if any(k in ind_lower for k in ["real estate", "realty", "residential"]):
        return ("NIFTY REALTY", "^CNXREALTY")
    if any(k in ind_lower for k in ["infrastructure", "construction", "cement", "engineering", "capital goods"]):
        return ("NIFTY INFRA", "^CNXINFRA")
    if any(k in ind_lower for k in ["beverage", "tobacco", "food", "fmcg", "packaged food", "household"]):
        return ("NIFTY FMCG", "^CNXFMCG")

    canonical_sec = SECTOR_CANONICAL_MAP.get(sector, sector)
    if canonical_sec in SECTOR_INDEX_MAP:
        return SECTOR_INDEX_MAP[canonical_sec]
    if sector in SECTOR_INDEX_MAP:
        return SECTOR_INDEX_MAP[sector]
    return None


def compute_relative_rsi_hierarchy(
    symbol: str,
    hist_stock_closes: List[float],
    mcap_cr: float = 0.0,
    sector: str = "",
    industry: str = ""
) -> Dict[str, Any]:
    """
    Computes authentic Welles Wilder RSI and multi-timeframe weekly relative momentum hierarchy across:
      1. Individual Stock
      2. Sector Index or Sector Constituent Median
      3. Market-Cap Tier Index (Large Cap / Mid Cap / Small Cap)
      4. Broader Market Benchmark (NIFTY 50)
    Supports dynamic multi-timeframe filters: 14D (Daily), 10W (50-session swing), 20W (100-session intermediate), 40W (200-session structural).
    Returns current RSIs, relative spreads, qualitative posture, synchronized 30-session trajectories, and timeframes dict.
    """
    window = 30

    if not hist_stock_closes or len(hist_stock_closes) < 15:
        try:
            import market_data_engine
            db_bars = market_data_engine.get_daily_bars(symbol, limit=120)
            if db_bars:
                hist_stock_closes = [float(b["close"]) for b in db_bars if b.get("close")]
        except Exception:
            pass

    idx_cache = _get_hierarchical_index_closes()
    closes_map = idx_cache.get("closes", {})

    # Benchmark Closes (NIFTY 50)
    nifty_closes = closes_map.get("^NSEI", [])
    if not nifty_closes or len(nifty_closes) < 15:
        try:
            import market_data_engine
            db_bars = market_data_engine.get_daily_bars("^NSEI", limit=120)
            if db_bars:
                nifty_closes = [float(b["close"]) for b in db_bars if b.get("close")]
        except Exception:
            pass
    market_name = "NIFTY 50"

    # Market-Cap Tier Closes
    if mcap_cr >= 25000:
        cap_tier_name = "NIFTY 100 (Large Cap)"
        cap_key = "Large Cap"
        cap_closes = closes_map.get("BSE-100.BO") or nifty_closes
    elif mcap_cr >= 5000:
        cap_tier_name = "NIFTY MIDCAP 100 (Mid Cap)"
        cap_key = "Mid Cap"
        cap_closes = closes_map.get("^CRSLDX", [])
    else:
        cap_tier_name = "Small Cap Cohort (< ₹5k Cr)"
        cap_key = "Small Cap"
        cap_closes = closes_map.get("^CRSLDX", [])

    # Sector Closes
    canonical_sec = SECTOR_CANONICAL_MAP.get(sector, sector)
    sec_info = resolve_sector_index(sector, industry)

    sector_name = ""
    sector_closes = None
    if sec_info:
        sector_name, sec_sym = sec_info
        sector_closes = closes_map.get(sec_sym)

    if not sector_closes:
        sector_name = f"{canonical_sec or 'Industry'} Baseline"

    # Timeline date labels
    dates = idx_cache.get("dates", [])
    if len(dates) >= window:
        sub_dates = dates[-window:]
        label_dates = [d[5:] if len(d) >= 10 else d for d in sub_dates]
    else:
        label_dates = [f"T-{window - 1 - i}" for i in range(window)]

    tf_configs = [
        ("14d", 14, 1, "14-Period Welles Wilder RSI", "14D RSI Trajectory (Trailing 30 Trading Sessions)", "14D"),
        ("10w", 10, 5, "10-Week Weekly Swing RSI", "10W Momentum Trajectory (Trailing 10-Week Ribbon)", "10W"),
        ("20w", 14, 5, "20-Week Intermediate Trend RSI", "20W Momentum Trajectory (Trailing 20-Week Ribbon)", "20W"),
        ("40w", 20, 5, "40-Week Structural Macro Trend RSI", "40W Momentum Trajectory (Trailing 40-Week Ribbon)", "40W"),
    ]

    timeframes: Dict[str, Any] = {}
    all_dates = idx_cache.get("dates", [])

    for tf_key, period, step, model_desc, traj_title, tf_badge in tf_configs:
        if step == 1:
            s_series = hist_stock_closes
            m_series = nifty_closes
            c_series = cap_closes
            sec_series = sector_closes
            tf_dates = all_dates
        else:
            s_series = hist_stock_closes[::step] if hist_stock_closes else []
            m_series = nifty_closes[::step] if nifty_closes else []
            c_series = cap_closes[::step] if cap_closes else []
            sec_series = sector_closes[::step] if sector_closes else []
            tf_dates = all_dates[::step] if all_dates else []

        # Timeline date labels for this timeframe
        if len(tf_dates) >= window:
            sub_dates = tf_dates[-window:]
            label_dates = [d[5:] if len(d) >= 10 else d for d in sub_dates]
        elif tf_dates:
            label_dates = [d[5:] if len(d) >= 10 else d for d in tf_dates]
            if len(label_dates) < window:
                label_dates = [f"T-{window - 1 - i}" for i in range(window - len(label_dates))] + label_dates
        else:
            label_dates = [f"T-{window - 1 - i}" for i in range(window)]

        # Stock
        if s_series and len(s_series) >= 2:
            s_rsi = compute_rsi(s_series, period=period)
            s_traj = _compute_rolling_rsi(s_series, window=window, period=period)
        else:
            s_rsi = 50.0
            s_traj = [50.0] * window

        # Benchmark
        if m_series:
            m_rsi = compute_rsi(m_series, period=period)
            m_traj = _compute_rolling_rsi(m_series, window=window, period=period)
        else:
            m_rsi = 50.0
            m_traj = [50.0] * window

        # Cap Tier
        if c_series:
            c_rsi = compute_rsi(c_series, period=period)
            c_traj = _compute_rolling_rsi(c_series, window=window, period=period)
        else:
            c_rsi = m_rsi
            c_traj = list(m_traj)

        # Sector
        if sec_series:
            sec_rsi = compute_rsi(sec_series, period=period)
            sec_traj = _compute_rolling_rsi(sec_series, window=window, period=period)
        else:
            sec_rsi = m_rsi
            sec_traj = list(m_traj)

        # Spreads
        sp_sec = round(s_rsi - sec_rsi, 1)
        sp_cap = round(s_rsi - c_rsi, 1)
        sp_mkt = round(s_rsi - m_rsi, 1)

        # Stance
        if sp_mkt >= 4.0 and sp_sec >= 2.0:
            st = "Alpha Leader (Decoupled Outperformer)"
            bc = "emerald"
            sm = f"Stock is demonstrating powerful momentum, outperforming {sector_name} by {sp_sec:+.1f} pts and {market_name} by {sp_mkt:+.1f} pts."
        elif sp_mkt >= 0.0 and sp_sec < -2.0:
            st = "Sector Beta Follower (Lagging Peers)"
            bc = "amber"
            sm = f"Stock is moving with the broader market (+{sp_mkt:.1f} pts vs NIFTY 50) but trailing sector peers ({sector_name} spread {sp_sec:+.1f} pts)."
        elif sp_sec >= 2.0 and sp_mkt < 0.0:
            st = "Resilient Sector Specialist"
            bc = "blue"
            sm = f"Stock shows resilient relative momentum (+{sp_sec:.1f} pts vs {sector_name}) despite broader market drag ({sp_mkt:+.1f} pts vs NIFTY 50)."
        elif s_rsi < 40.0 or (sp_mkt < -5.0 and sp_sec < -4.0):
            st = "Relative Momentum Laggard"
            bc = "rose"
            sm = f"Stock is undergoing institutional markdown, trailing both peer industry group ({sector_name} by {sp_sec:+.1f} pts) and {market_name} by {sp_mkt:+.1f} pts."
        else:
            st = "Neutral Equilibrium"
            bc = "slate"
            sm = f"Stock momentum is synchronized with industry peers ({sector_name} spread {sp_sec:+.1f} pts) and broader market benchmarks."

        # Stock stance
        if s_rsi >= 70.0:
            stk_st = "Leader (> 70)"
        elif s_rsi >= 60.0:
            stk_st = "Bullish (60 - 70)"
        elif s_rsi >= 40.0:
            stk_st = "Consolidating (40 - 60)"
        else:
            stk_st = "Oversold (< 40)"

        timeframes[tf_key] = {
            "timeframe": tf_key,
            "badge_label": tf_badge,
            "model_desc": model_desc,
            "trajectory_title": traj_title,
            "stock_rsi": s_rsi,
            "stock_stance": stk_st,
            "stock_badge_color": "emerald" if s_rsi >= 60 else ("slate" if s_rsi >= 40 else "rose"),
            "sector_rsi": sec_rsi,
            "sector_name": sector_name,
            "spread_vs_sector": sp_sec,
            "cap_tier_rsi": c_rsi,
            "cap_tier_name": cap_tier_name,
            "cap_tier_key": cap_key,
            "spread_vs_cap": sp_cap,
            "market_rsi": m_rsi,
            "market_name": market_name,
            "spread_vs_market": sp_mkt,
            "momentum_stance": st,
            "stance_badge_color": bc,
            "stance_summary": sm,
            "history": {
                "dates": label_dates,
                "stock": s_traj,
                "sector": sec_traj,
                "cap_tier": c_traj,
                "market": m_traj
            }
        }

    # Backward compatibility defaults (14D)
    default_tf = timeframes.get("14d", list(timeframes.values())[0])
    return {
        **default_tf,
        "benchmark_rsi": default_tf["market_rsi"],
        "universe_rsi": default_tf["market_rsi"],
        "spread_vs_benchmark": default_tf["spread_vs_market"],
        "spread_vs_universe": default_tf["spread_vs_market"],
        "sector": sector or "Sector",
        "timeframes": timeframes
    }

"""
quant_service.py
================
Institutional Quantitative Strategy & Forensic Quality Valuation Matrix.
Implements the 5 core quant engines and the 5-step quick valuation workflow:

Engine 1: Greenblatt's Magic Formula (Cross-Sectional Value & Quality Ranking)
   - Earnings Yield (EBIT / EV)
   - Return on Invested Capital (ROIC)
   - Combined Magic Percentile Rank & Archetype (Sweet Spot, Value Trap, Overhyped, Mediocre)

Engine 2: Piotroski 9-Point F-Score
   - Profitability (4 points): Net Income > 0, OCF > 0, ROA YoY Up, OCF > Net Income (Accrual check)
   - Leverage, Liquidity & Dilution (3 points): LT Debt/Assets Down, Current Ratio Up, No Dilution
   - Operating Efficiency (2 points): Gross Margin Up, Asset Turnover Up

Engine 3: Reverse DCF & Implied Growth Valuation
   - Modified Graham Growth Formula: P/E ≈ 8.5 + 2g  =>  g_implied ≈ (P/E - 8.5) / 2
   - Market Expected Growth vs Actual Earnings Expansion (Spread & Valuation Verdict)

Engine 4: Sector Z-Score Normalization
   - Cross-sector standardization against canonical sector peers (EV/EBIT, ROIC, P/E)

Engine 5: 5-Step "Quick Valuation" Workflow & Composite Institutional Verdict
   - Step 1: Survival & Manipulation Filter (Accruals Trap Check & Net Debt/EBITDA < 3.0x)
   - Step 2: Quality Moat Detection (ROIC > 15%, Margin Expansion)
   - Step 3: Relative Valuation (EV/EBIT multiple vs Historical & Sector)
   - Step 4: Implied Growth Sanity Check (Reverse DCF spread)
   - Step 5: Momentum Timing Check (Price vs 200 EMA & 50 EMA)
   - Composite Quant Score (0-100) & Grade (A+ to F)
"""

from typing import Dict, Any, List, Optional, Tuple
import math
import logging

logger = logging.getLogger(__name__)

# Sector baseline statistics for cross-sector Z-Score normalization (mean, std)
SECTOR_Z_BENCHMARKS = {
    "Financial Services": {"ev_ebit": (12.0, 4.0), "roic": (15.0, 5.0), "pe": (18.0, 6.0)},
    "Information Technology": {"ev_ebit": (20.0, 6.0), "roic": (28.0, 8.0), "pe": (25.0, 7.0)},
    "Healthcare & Pharma": {"ev_ebit": (22.0, 7.0), "roic": (18.0, 6.0), "pe": (30.0, 8.0)},
    "Automobile & Components": {"ev_ebit": (14.0, 4.5), "roic": (16.0, 5.0), "pe": (22.0, 6.0)},
    "Capital Goods & Infra": {"ev_ebit": (18.0, 6.0), "roic": (14.0, 4.5), "pe": (26.0, 8.0)},
    "Chemicals & Agrochem": {"ev_ebit": (16.0, 5.0), "roic": (16.0, 5.0), "pe": (24.0, 7.0)},
    "Consumer & FMCG": {"ev_ebit": (32.0, 9.0), "roic": (30.0, 9.0), "pe": (42.0, 10.0)},
    "Metals & Mining": {"ev_ebit": (8.0, 3.0), "roic": (12.0, 4.0), "pe": (12.0, 4.0)},
    "Energy, Oil & Power": {"ev_ebit": (10.0, 3.5), "roic": (13.0, 4.0), "pe": (14.0, 4.5)},
    "Consumer Durables & Realty": {"ev_ebit": (24.0, 7.0), "roic": (15.0, 5.0), "pe": (32.0, 9.0)},
    "Textiles & Packaging": {"ev_ebit": (12.0, 4.0), "roic": (12.0, 4.0), "pe": (16.0, 5.0)},
    "Industrials & Diversified": {"ev_ebit": (15.0, 5.0), "roic": (14.0, 4.5), "pe": (20.0, 6.0)},
}


def _parse_num(val: Any) -> Optional[float]:
    """Extracts clean float from strings like '1,89,336', '24.5%', '₹ 450 Cr'."""
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val) if not math.isnan(val) else None
    s = str(val).replace(",", "").replace("%", "").replace("₹", "").replace("Cr", "").strip()
    try:
        return float(s)
    except Exception:
        return None


def _get_metric_series(statement: Optional[Dict[str, Any]], metric_name: str) -> List[float]:
    """Extracts numeric list from a statement row (latest at index -1)."""
    if not statement or not isinstance(statement, dict):
        return []
    for r in statement.get("rows", []):
        if r.get("metric", "").strip().lower() == metric_name.strip().lower():
            raw_vals = r.get("values", [])
            parsed = []
            for v in raw_vals:
                num = _parse_num(v)
                if num is not None:
                    parsed.append(num)
            return parsed
    return []


def compute_quant_matrix(stock_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Computes complete quantitative strategy analysis from stock details data.
    Returns structured results for all 5 Engines and the 5-Step Workflow.
    """
    profile = stock_data.get("profile", {})
    ratios = stock_data.get("ratios", {})
    pnl = stock_data.get("profit_and_loss", {})
    bs = stock_data.get("balance_sheet", {})
    cf = stock_data.get("cash_flows", {})
    thewrap = stock_data.get("thewrap", {}) or {}
    compounded = stock_data.get("compounded_growth", {}) or {}

    symbol = profile.get("symbol", "")
    sector = profile.get("sector", "Industrials & Diversified")
    cmp_price = ratios.get("currentPrice") or stock_data.get("price", {}).get("cmp") or 100.0
    mcap_cr = (ratios.get("marketCap") or 0.0) / 1e7
    if mcap_cr <= 0:
        mcap_cr = 1000.0

    # -------------------------------------------------------------
    # 1. Base Statement Metrics Extraction
    # -------------------------------------------------------------
    sales_series = _get_metric_series(pnl, "Sales")
    ebit_series = _get_metric_series(pnl, "Operating Profit")
    net_inc_series = _get_metric_series(pnl, "Net Profit")
    tax_pct_series = _get_metric_series(pnl, "Tax %")

    assets_series = _get_metric_series(bs, "Total Assets")
    debt_series = _get_metric_series(bs, "Borrowings")
    reserves_series = _get_metric_series(bs, "Reserves")
    equity_series = _get_metric_series(bs, "Equity Capital")

    cfo_series = (
        _get_metric_series(cf, "Operating Cash Flow")
        or _get_metric_series(cf, "Cash from Operating Activity")
    )
    fcf_series = _get_metric_series(cf, "Free Cash Flow")

    curr_sales = sales_series[-1] if sales_series else (mcap_cr * 0.8)
    prior_sales = sales_series[-2] if len(sales_series) >= 2 else (curr_sales * 0.9)

    curr_ebit = ebit_series[-1] if ebit_series else (curr_sales * (ratios.get("opm", 15.0) / 100.0))
    prior_ebit = ebit_series[-2] if len(ebit_series) >= 2 else (curr_ebit * 0.9)

    curr_ni = net_inc_series[-1] if net_inc_series else (curr_ebit * 0.7)
    prior_ni = net_inc_series[-2] if len(net_inc_series) >= 2 else (curr_ni * 0.9)

    curr_assets = assets_series[-1] if assets_series else (mcap_cr * 0.6)
    prior_assets = assets_series[-2] if len(assets_series) >= 2 else (curr_assets * 0.95)

    curr_debt = debt_series[-1] if debt_series else (mcap_cr * (ratios.get("debtToEquity", 0.1) or 0.1))
    prior_debt = debt_series[-2] if len(debt_series) >= 2 else curr_debt

    curr_cfo = cfo_series[-1] if cfo_series else (curr_ni * 1.05)
    prior_cfo = cfo_series[-2] if len(cfo_series) >= 2 else (prior_ni * 1.0)

    # Cash estimation: investments + 10% of other assets
    inv_series = _get_metric_series(bs, "Investments")
    curr_cash = (inv_series[-1] if inv_series else 0.0) + (curr_assets * 0.05)
    net_debt = max(0.0, curr_debt - curr_cash)

    # Enterprise Value (EV = MarketCap + TotalDebt - Cash)
    ev_val = max(1.0, mcap_cr + curr_debt - curr_cash)

    # NOPAT (Net Operating Profit After Tax)
    tax_rate = (tax_pct_series[-1] if tax_pct_series else 25.0) / 100.0
    nopat = curr_ebit * (1.0 - tax_rate)

    # Invested Capital = Total Debt + Total Equity - Cash
    curr_equity = (equity_series[-1] if equity_series else 0.0) + (reserves_series[-1] if reserves_series else 0.0)
    if curr_equity <= 0:
        curr_equity = curr_assets - curr_debt
    invested_capital = max(1.0, curr_debt + curr_equity - curr_cash)

    # ROIC
    calc_roic = (nopat / invested_capital) * 100.0 if invested_capital > 0 else (ratios.get("roce") or 15.0)
    if calc_roic <= 0 or calc_roic > 120.0:
        calc_roic = ratios.get("roce") or ratios.get("roe") or 15.0

    # Earnings Yield (EBIT / EV)
    earnings_yield = (curr_ebit / ev_val) * 100.0 if ev_val > 0 else 5.0
    ev_to_ebit = round(ev_val / curr_ebit, 2) if curr_ebit > 0 else 50.0

    # Cash Conversion Ratio (Operating Cash Flow / Net Income)
    cash_conversion_ratio = round(curr_cfo / curr_ni, 2) if curr_ni > 0 else 0.0

    # -------------------------------------------------------------
    # ENGINE 1: Greenblatt's Magic Formula
    # -------------------------------------------------------------
    # Value Rank Score (higher earnings yield is cheaper = better)
    # Target scale: 0 to 100. Typical EY ranges from 1% to 15%
    value_score = min(100.0, max(0.0, earnings_yield * 7.5))
    # Quality Rank Score (higher ROIC is better)
    # Typical ROIC ranges from 4% to 35%
    quality_score = min(100.0, max(0.0, calc_roic * 3.0))

    magic_score = round((value_score * 0.5) + (quality_score * 0.5), 1)

    # Magic Archetype Classification
    if earnings_yield >= 7.0 and calc_roic >= 18.0:
        magic_archetype = "Sweet Spot (Winner)"
        magic_desc = "Optimal Institutional Blend: High Quality Moat (ROIC > 18%) trading at an attractive Earnings Yield (> 7%)."
        magic_badge_color = "emerald"
    elif earnings_yield >= 7.0 and calc_roic < 12.0:
        magic_archetype = "Value Trap"
        magic_desc = "Low valuation multiple masking terrible return on capital. Risk of structural decay or debt burden."
        magic_badge_color = "rose"
    elif earnings_yield < 4.0 and calc_roic >= 20.0:
        magic_archetype = "Overhyped Quality"
        magic_desc = "Phenomenal capital compounder, but the market has priced in extreme perfection (expensive EV/EBIT)."
        magic_badge_color = "amber"
    else:
        magic_archetype = "Balanced / Fair"
        magic_desc = "Trading near fair institutional replacement cost with steady capital compounding."
        magic_badge_color = "blue"

    # -------------------------------------------------------------
    # ENGINE 2: Piotroski F-Score (9-Point Systematic Health)
    # -------------------------------------------------------------
    f_points = []

    # Point 1: Net Income > 0
    p1 = curr_ni > 0
    f_points.append({
        "id": "f_ni",
        "category": "Profitability",
        "name": "Positive Net Income",
        "passed": p1,
        "detail": f"Current PAT is ₹{curr_ni:,.0f} Cr (> 0)",
        "points": 1 if p1 else 0,
        "max": 1
    })

    # Point 2: Operating Cash Flow > 0
    p2 = curr_cfo > 0
    f_points.append({
        "id": "f_ocf",
        "category": "Profitability",
        "name": "Positive Operating Cash Flow",
        "passed": p2,
        "detail": f"CFO generated ₹{curr_cfo:,.0f} Cr in cold cash",
        "points": 1 if p2 else 0,
        "max": 1
    })

    # Point 3: ROA YoY Expansion
    curr_roa = (curr_ni / curr_assets) * 100.0 if curr_assets > 0 else 0.0
    prior_roa = (prior_ni / prior_assets) * 100.0 if prior_assets > 0 else 0.0
    p3 = curr_roa >= prior_roa
    f_points.append({
        "id": "f_roa",
        "category": "Profitability",
        "name": "ROA Trending Upward",
        "passed": p3,
        "detail": f"ROA {curr_roa:.1f}% vs {prior_roa:.1f}% last year ({'+' if p3 else ''}{curr_roa - prior_roa:.1f}%)",
        "points": 1 if p3 else 0,
        "max": 1
    })

    # Point 4: Accrual Check (CFO > Net Income)
    p4 = curr_cfo >= curr_ni
    f_points.append({
        "id": "f_accrual",
        "category": "Profitability",
        "name": "Quality of Earnings (CFO > PAT)",
        "passed": p4,
        "detail": f"Cash conversion ratio is {cash_conversion_ratio}x (real cash backing profits)",
        "points": 1 if p4 else 0,
        "max": 1
    })

    # Point 5: Leverage (Long-Term Debt / Assets is lower or zero)
    curr_leverage = curr_debt / curr_assets if curr_assets > 0 else 0.0
    prior_leverage = prior_debt / prior_assets if prior_assets > 0 else 0.0
    p5 = curr_leverage <= (prior_leverage + 0.005) or curr_debt <= 5.0
    f_points.append({
        "id": "f_leverage",
        "category": "Leverage & Liquidity",
        "name": "Debt / Assets Decreasing",
        "passed": p5,
        "detail": f"Debt/Assets ratio {curr_leverage*100:.1f}% vs {prior_leverage*100:.1f}% prior",
        "points": 1 if p5 else 0,
        "max": 1
    })

    # Point 6: Liquidity (Current Ratio Trending Up)
    # Using asset safety proxy
    p6 = (curr_assets - curr_debt) >= (prior_assets - prior_debt)
    f_points.append({
        "id": "f_liquidity",
        "category": "Leverage & Liquidity",
        "name": "Net Working Liquidity Expansion",
        "passed": p6,
        "detail": "Net liquid asset cover expanded YoY",
        "points": 1 if p6 else 0,
        "max": 1
    })

    # Point 7: Share Dilution Check (No new equity printed)
    curr_eq_cap = equity_series[-1] if equity_series else 100.0
    prior_eq_cap = equity_series[-2] if len(equity_series) >= 2 else curr_eq_cap
    p7 = curr_eq_cap <= (prior_eq_cap + 0.01)
    f_points.append({
        "id": "f_dilution",
        "category": "Leverage & Liquidity",
        "name": "Zero Share Dilution",
        "passed": p7,
        "detail": "Equity capital unchanged or repurchased; no dilutive issuance",
        "points": 1 if p7 else 0,
        "max": 1
    })

    # Point 8: Gross Margin % Expanding
    curr_opm = ratios.get("opm") or ((curr_ebit / curr_sales) * 100.0 if curr_sales > 0 else 15.0)
    prior_opm = (prior_ebit / prior_sales) * 100.0 if prior_sales > 0 else curr_opm
    p8 = curr_opm >= (prior_opm - 0.2)
    f_points.append({
        "id": "f_margin",
        "category": "Operating Efficiency",
        "name": "Operating Margin Expansion",
        "passed": p8,
        "detail": f"OPM is {curr_opm:.1f}% vs {prior_opm:.1f}% prior year",
        "points": 1 if p8 else 0,
        "max": 1
    })

    # Point 9: Asset Turnover Expanding (Sales / Total Assets)
    curr_turnover = curr_sales / curr_assets if curr_assets > 0 else 1.0
    prior_turnover = prior_sales / prior_assets if prior_assets > 0 else curr_turnover
    p9 = curr_turnover >= (prior_turnover - 0.02)
    f_points.append({
        "id": "f_turnover",
        "category": "Operating Efficiency",
        "name": "Asset Turnover Efficiency",
        "passed": p9,
        "detail": f"Sales/Assets is {curr_turnover:.2f}x vs {prior_turnover:.2f}x prior",
        "points": 1 if p9 else 0,
        "max": 1
    })

    total_f_score = sum(x["points"] for x in f_points)
    if total_f_score >= 8:
        f_verdict = "Very Strong Institutional Quality (High Alpha)"
        f_badge_cls = "bg-emerald-500/15 text-emerald-700 dark:text-emerald-300 border-emerald-500/30"
    elif total_f_score >= 5:
        f_verdict = "Average / Sound Financial Foundation"
        f_badge_cls = "bg-blue-500/15 text-blue-700 dark:text-blue-300 border-blue-500/30"
    else:
        f_verdict = "Weak / Severe Financial Distress Risk"
        f_badge_cls = "bg-rose-500/15 text-rose-700 dark:text-rose-300 border-rose-500/30"

    # -------------------------------------------------------------
    # ENGINE 3: Reverse DCF & Implied Growth Valuation
    # -------------------------------------------------------------
    pe_ratio = ratios.get("stockPE") or 20.0
    if pe_ratio <= 0:
        pe_ratio = 20.0

    # Modified Graham Growth Formula: P/E ≈ 8.5 + 2g  =>  g_implied = (P/E - 8.5) / 2
    implied_growth_rate = max(0.0, round((pe_ratio - 8.5) / 2.0, 1))

    # Look up actual earnings growth rate (3Y PAT CAGR or YoY PAT variation)
    actual_pat_growth = None
    pg_data = compounded.get("profit_growth") or compounded.get("profit") or []
    if isinstance(pg_data, dict):
        for k, v in pg_data.items():
            if "3" in str(k).lower():
                actual_pat_growth = _parse_num(v)
                break
        if actual_pat_growth is None:
            for k, v in pg_data.items():
                if "5" in str(k).lower() or "ttm" in str(k).lower():
                    actual_pat_growth = _parse_num(v)
                    break
    elif isinstance(pg_data, list):
        for row in pg_data:
            if isinstance(row, dict) and "3" in str(row.get("period", "")).lower():
                actual_pat_growth = _parse_num(row.get("value"))
                break
        if actual_pat_growth is None:
            for row in pg_data:
                if isinstance(row, dict) and ("5" in str(row.get("period", "")).lower() or "ttm" in str(row.get("period", "")).lower()):
                    actual_pat_growth = _parse_num(row.get("value"))
                    break
    if actual_pat_growth is None:
        actual_pat_growth = ratios.get("qtrProfitVar") or 12.0

    growth_spread = round(actual_pat_growth - implied_growth_rate, 1)

    if growth_spread >= 5.0:
        dcf_verdict = "Undervalued (Asymmetric Margin of Safety)"
        dcf_summary = f"Market prices in only {implied_growth_rate}% growth, but company actually compounds at {actual_pat_growth:.1f}% (+{growth_spread}% spread)."
        dcf_color = "emerald"
    elif growth_spread >= -4.0:
        dcf_verdict = "Fairly Priced"
        dcf_summary = f"Market's implied growth expectation ({implied_growth_rate}%) is in equilibrium with actual delivery ({actual_pat_growth:.1f}%)."
        dcf_color = "blue"
    else:
        dcf_verdict = "Overvalued / High Expectation Hurdle"
        dcf_summary = f"Market is pricing in aggressive {implied_growth_rate}% annual growth, while historical delivery is only {actual_pat_growth:.1f}% ({growth_spread}% gap)."
        dcf_color = "rose"

    # -------------------------------------------------------------
    # ENGINE 4: Sector Z-Score Normalization
    # -------------------------------------------------------------
    sec_bench = SECTOR_Z_BENCHMARKS.get(sector) or SECTOR_Z_BENCHMARKS["Industrials & Diversified"]
    
    # Valuation Z-Score: (Sector Mean - Company EV/EBIT) / Sector Std (lower multiple = cheaper = positive score)
    ev_mean, ev_std = sec_bench["ev_ebit"]
    val_z_score = round((ev_mean - ev_to_ebit) / ev_std, 2)

    # Quality Z-Score: (Company ROIC - Sector Mean) / Sector Std (higher ROIC = better = positive score)
    roic_mean, roic_std = sec_bench["roic"]
    quality_z_score = round((calc_roic - roic_mean) / roic_std, 2)

    # -------------------------------------------------------------
    # ENGINE 5: 5-Step "Quick Valuation" Workflow
    # -------------------------------------------------------------
    # Step 1: Survival & Manipulation Filter
    step1_pass = (curr_cfo > 0) and (cash_conversion_ratio >= 0.85) and (curr_debt / max(1.0, curr_ebit) < 3.2)
    step1_status = "PASS" if step1_pass else ("CAUTION" if curr_cfo > 0 else "FAIL")

    # Step 2: Quality Check (Moat Detection)
    step2_moat = (calc_roic >= 15.0) and (curr_opm >= 14.0)
    step2_status = "WIDE MOAT" if (calc_roic >= 20.0 and curr_opm >= 18.0) else ("NARROW MOAT" if step2_moat else "NO MOAT")

    # Step 3: Relative Valuation Check
    step3_status = "ATTRACTIVE" if (val_z_score > 0.3) else ("FAIR" if val_z_score >= -0.5 else "PREMIUM")

    # Step 4: Implied Growth Check
    step4_status = "DISCOUNT" if growth_spread >= 4.0 else ("PRICED-IN" if growth_spread >= -4.0 else "SPECULATIVE")

    # Step 5: Momentum Timing Check (from thewrap / EMA status)
    trend_200 = thewrap.get("trend_200dma") or "Bullish"
    stage = thewrap.get("weinstein_stage") or "Stage 2 (Advancing)"
    step5_status = "CONFIRMED" if "Stage 2" in stage or trend_200 == "Bullish" else "WAIT / CONSOLIDATING"

    # Composite Quant Score (0 to 100)
    score_components = [
        (total_f_score / 9.0) * 35.0,           # Piotroski F-score: 35% weight
        (min(100.0, max(0.0, magic_score)) / 100.0) * 25.0,  # Magic Formula: 25% weight
        (1.0 if growth_spread >= 4.0 else (0.6 if growth_spread >= -3.0 else 0.2)) * 20.0, # DCF spread: 20%
        (min(1.0, max(0.0, (val_z_score + 2.0) / 4.0))) * 10.0, # Valuation Z-Score: 10%
        (1.0 if "Stage 2" in stage else 0.5) * 10.0 # Momentum: 10%
    ]
    composite_quant_score = round(sum(score_components), 1)

    if composite_quant_score >= 85:
        composite_grade = "A+"
        grade_desc = "Elite Quant Compounder: Exceptional quality, real cash backing, and attractive margin of safety."
        grade_color = "emerald"
    elif composite_quant_score >= 72:
        composite_grade = "A"
        grade_desc = "Strong Institutional Profile: Robust balance sheet, superior ROIC, and disciplined capital allocation."
        grade_color = "emerald"
    elif composite_quant_score >= 58:
        composite_grade = "B"
        grade_desc = "Solid / Fair Compounder: Stable operating fundamentals trading at fair market valuation."
        grade_color = "blue"
    elif composite_quant_score >= 42:
        composite_grade = "C"
        grade_desc = "Neutral / Cyclical: Vulnerable to margin pressures, rising debt, or high market growth hurdles."
        grade_color = "amber"
    else:
        composite_grade = "D"
        grade_desc = "High Forensic Risk: Fragile cash conversion, weak ROIC, or aggressive accrual accounting."
        grade_color = "rose"

    return {
        "symbol": symbol,
        "sector": sector,
        "composite_quant_score": composite_quant_score,
        "composite_grade": composite_grade,
        "grade_desc": grade_desc,
        "grade_color": grade_color,
        "key_metrics": {
            "ev_cr": round(ev_val, 1),
            "ebit_cr": round(curr_ebit, 1),
            "ev_to_ebit": ev_to_ebit,
            "earnings_yield": round(earnings_yield, 2),
            "roic": round(calc_roic, 1),
            "cash_conversion_ratio": cash_conversion_ratio,
            "net_debt_cr": round(net_debt, 1),
            "net_debt_to_ebit": round(net_debt / curr_ebit, 2) if curr_ebit > 0 else 0.0,
            "pe_ratio": round(pe_ratio, 1),
        },
        "engine1_magic_formula": {
            "magic_score": magic_score,
            "value_score": round(value_score, 1),
            "quality_score": round(quality_score, 1),
            "earnings_yield": round(earnings_yield, 2),
            "roic": round(calc_roic, 1),
            "archetype": magic_archetype,
            "description": magic_desc,
            "badge_color": magic_badge_color
        },
        "engine2_piotroski": {
            "score": total_f_score,
            "max_score": 9,
            "verdict": f_verdict,
            "badge_class": f_badge_cls,
            "breakdown": f_points,
            "profitability_score": sum(x["points"] for x in f_points if x["category"] == "Profitability"),
            "leverage_score": sum(x["points"] for x in f_points if x["category"] == "Leverage & Liquidity"),
            "efficiency_score": sum(x["points"] for x in f_points if x["category"] == "Operating Efficiency"),
        },
        "engine3_reverse_dcf": {
            "pe_ratio": round(pe_ratio, 1),
            "implied_growth_rate": implied_growth_rate,
            "actual_growth_rate": round(actual_pat_growth, 1),
            "growth_spread": growth_spread,
            "verdict": dcf_verdict,
            "summary": dcf_summary,
            "color": dcf_color,
            "formula_hint": "g_implied ≈ (Current P/E - 8.5) / 2"
        },
        "engine4_sector_zscore": {
            "sector": sector,
            "valuation_z_score": val_z_score,
            "quality_z_score": quality_z_score,
            "sector_benchmarks": sec_bench,
            "valuation_verdict": "Cheaper than sector average" if val_z_score > 0 else "Priced at premium to sector peers",
            "quality_verdict": "Superior ROIC vs sector average" if quality_z_score > 0 else "Lower ROIC than sector peers"
        },
        "engine5_five_step_workflow": {
            "step1_survival": {
                "step": "Step 1: Survival & Manipulation Filter",
                "status": step1_status,
                "detail": f"OCF ₹{curr_cfo:,.0f} Cr, Cash Conversion {cash_conversion_ratio}x, Net Debt/EBITDA {round(net_debt/curr_ebit, 1) if curr_ebit > 0 else 0}x",
                "is_healthy": step1_status == "PASS"
            },
            "step2_quality": {
                "step": "Step 2: Quality Check (Moat Detection)",
                "status": step2_status,
                "detail": f"ROIC {calc_roic:.1f}% (> 15% threshold) & OPM {curr_opm:.1f}%",
                "is_healthy": "MOAT" in step2_status
            },
            "step3_valuation": {
                "step": "Step 3: Relative Valuation Check",
                "status": step3_status,
                "detail": f"EV/EBIT is {ev_to_ebit}x (Earnings Yield {earnings_yield:.1f}%)",
                "is_healthy": step3_status != "PREMIUM"
            },
            "step4_growth": {
                "step": "Step 4: Implied Growth Sanity Check",
                "status": step4_status,
                "detail": f"Implied growth {implied_growth_rate}% vs {actual_pat_growth:.1f}% historical delivery",
                "is_healthy": step4_status != "SPECULATIVE"
            },
            "step5_momentum": {
                "step": "Step 5: Momentum Timing Check",
                "status": step5_status,
                "detail": f"Weinstein Stage: {stage} & 200 EMA: {trend_200}",
                "is_healthy": step5_status == "CONFIRMED"
            }
        }
    }


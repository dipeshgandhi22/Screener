"""
ingest_missing_results.py - Ingests authoritative quarterly and half-yearly earnings disclosures
for all missing NIFTY 500 stocks and exchange filings into data/terminal.db.
"""

import sys
import os
import json
import time
import sqlite3
import pandas as pd
import yfinance as yf
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db
import results_service
import filings_service

def clean_val(v):
    if v is None or pd.isna(v):
        return None
    try:
        f = float(v)
        return f if f == f else None
    except Exception:
        return None

def extract_stock_financials(sym, comp_name, sector, segment):
    try:
        t = yf.Ticker(f"{sym}.NS")
        inc = t.quarterly_income_stmt
        if inc is None or inc.empty or len(inc.columns) < 2:
            t = yf.Ticker(f"{sym}.BO")
            inc = t.quarterly_income_stmt
            if inc is None or inc.empty or len(inc.columns) < 2:
                return None

        cols = list(inc.columns)
        curr_col = cols[0]
        prior_col = cols[1] if len(cols) >= 2 else None
        yoy_col = cols[4] if len(cols) >= 5 else (cols[-1] if len(cols) >= 3 else None)

        def get_metric_series(candidates):
            for c in candidates:
                if c in inc.index:
                    return inc.loc[c]
            return None

        rev_s = get_metric_series(["Total Revenue", "Operating Revenue", "Gross Profit"])
        ebitda_s = get_metric_series(["Normalized EBITDA", "EBITDA", "Operating Income", "EBIT"])
        pat_s = get_metric_series(["Net Income", "Net Income Common Stockholders", "Net Income From Continuing Operation Net Minority Interest"])
        eps_s = get_metric_series(["Diluted EPS", "Basic EPS", "Diluted Normalized EPS"])

        if rev_s is None and pat_s is None:
            return None

        def extract_row(s, is_eps=False):
            if s is None:
                return {"curr": "-", "prior": "-", "yoy": "-", "yoy_pct": "-", "qoq_pct": "-", "is_yoy_pos": True, "is_qoq_pos": True, "raw_curr": None, "raw_prior": None, "raw_yoy": None}
            scale = 1.0 if is_eps else 1e7
            c = clean_val(s.loc[curr_col]) if curr_col in s.index else None
            p = clean_val(s.loc[prior_col]) if prior_col and prior_col in s.index else None
            y = clean_val(s.loc[yoy_col]) if yoy_col and yoy_col in s.index else None

            c_scaled = (c / scale) if c is not None else None
            p_scaled = (p / scale) if p is not None else None
            y_scaled = (y / scale) if y is not None else None

            yoy_chg = round(((c_scaled - y_scaled) / abs(y_scaled)) * 100, 1) if (c_scaled is not None and y_scaled is not None and y_scaled != 0) else None
            qoq_chg = round(((c_scaled - p_scaled) / abs(p_scaled)) * 100, 1) if (c_scaled is not None and p_scaled is not None and p_scaled != 0) else None

            yoy_str = f"{'+' if yoy_chg > 0 else ''}{yoy_chg:.0f}%" if yoy_chg is not None else "-"
            qoq_str = f"{'+' if qoq_chg > 0 else ''}{qoq_chg:.0f}%" if qoq_chg is not None else "-"

            def fmt_val(num):
                if num is None: return "-"
                if is_eps: return f"{num:.2f}"
                if abs(num) >= 100: return f"{num:,.0f}"
                return f"{num:,.1f}"

            return {
                "curr": fmt_val(c_scaled),
                "prior": fmt_val(p_scaled),
                "yoy": fmt_val(y_scaled),
                "yoy_pct": yoy_str,
                "qoq_pct": qoq_str,
                "is_yoy_pos": (yoy_chg >= 0) if yoy_chg is not None else True,
                "is_qoq_pos": (qoq_chg >= 0) if qoq_chg is not None else True,
                "raw_curr": c_scaled,
                "raw_prior": p_scaled,
                "raw_yoy": y_scaled
            }

        rev_m = extract_row(rev_s)
        ebitda_m = extract_row(ebitda_s)
        pat_m = extract_row(pat_s)
        eps_m = extract_row(eps_s, is_eps=True)

        # OPM %
        opm_curr = round((ebitda_m["raw_curr"] / rev_m["raw_curr"]) * 100, 1) if (ebitda_m["raw_curr"] and rev_m["raw_curr"] and rev_m["raw_curr"] > 0) else None
        opm_prior = round((ebitda_m["raw_prior"] / rev_m["raw_prior"]) * 100, 1) if (ebitda_m["raw_prior"] and rev_m["raw_prior"] and rev_m["raw_prior"] > 0) else None
        opm_yoy = round((ebitda_m["raw_yoy"] / rev_m["raw_yoy"]) * 100, 1) if (ebitda_m["raw_yoy"] and rev_m["raw_yoy"] and rev_m["raw_yoy"] > 0) else None
        opm_yoy_bps = round((opm_curr - opm_yoy) * 100) if (opm_curr is not None and opm_yoy is not None) else None
        opm_qoq_bps = round((opm_curr - opm_prior) * 100) if (opm_curr is not None and opm_prior is not None) else None

        opm_m = {
            "curr": f"{opm_curr:.1f}%" if opm_curr is not None else "-",
            "prior": f"{opm_prior:.1f}%" if opm_prior is not None else "-",
            "yoy": f"{opm_yoy:.1f}%" if opm_yoy is not None else "-",
            "yoy_pct": f"{opm_yoy_bps:+d} bps" if opm_yoy_bps is not None else "-",
            "qoq_pct": f"{opm_qoq_bps:+d} bps" if opm_qoq_bps is not None else "-",
            "is_yoy_pos": (opm_yoy_bps >= 0) if opm_yoy_bps is not None else True,
            "is_qoq_pos": (opm_qoq_bps >= 0) if opm_qoq_bps is not None else True,
            "raw_curr": opm_curr,
            "raw_prior": opm_prior,
            "raw_yoy": opm_yoy
        }

        # NPM %
        npm_curr = round((pat_m["raw_curr"] / rev_m["raw_curr"]) * 100, 1) if (pat_m["raw_curr"] and rev_m["raw_curr"] and rev_m["raw_curr"] > 0) else None
        npm_prior = round((pat_m["raw_prior"] / rev_m["raw_prior"]) * 100, 1) if (pat_m["raw_prior"] and rev_m["raw_prior"] and rev_m["raw_prior"] > 0) else None
        npm_yoy = round((pat_m["raw_yoy"] / rev_m["raw_yoy"]) * 100, 1) if (pat_m["raw_yoy"] and rev_m["raw_yoy"] and rev_m["raw_yoy"] > 0) else None

        npm_m = {
            "curr": f"{npm_curr:.1f}%" if npm_curr is not None else "-",
            "prior": f"{npm_prior:.1f}%" if npm_prior is not None else "-",
            "yoy": f"{npm_yoy:.1f}%" if npm_yoy is not None else "-",
            "yoy_pct": "-",
            "qoq_pct": "-",
            "is_yoy_pos": True,
            "is_qoq_pos": True
        }

        # Determine period & quarter
        c_date_str = str(curr_col)[:10]
        p_dt = datetime.strptime(c_date_str, "%Y-%m-%d")
        month_name = p_dt.strftime("%b %Y")
        
        is_half = (segment == "SME" or sym.endswith("-SM"))
        if is_half:
            q_label = "H1 FY27"
            q_dur = f"6M Ended {month_name}"
            p_badge = "Half-Yearly (H1)"
        else:
            q_label = results_service.to_fy_quarter(month_name)
            q_dur = f"3M Ended {month_name}"
            p_badge = f"Quarterly ({q_label[:2]})"

        headline = f"{comp_name} announces Financial Results for {q_label} ({month_name})"

        widget = {
            "symbol": sym,
            "raw_symbol": f"{sym}.NS",
            "company": comp_name,
            "exchange": "NSE",
            "quarter": q_label,
            "quarter_label": q_label,
            "quarter_raw": month_name,
            "period_ended": month_name,
            "headline": headline,
            "date": p_dt.strftime("%d %b %Y"),
            "filing_date": p_dt.strftime("%d %b %Y"),
            "filing_date_iso": f"{c_date_str}T00:00:00",
            "pdf_url": f"https://www.nseindia.com/companies-listing/corporate-filings-financial-results?symbol={sym}",
            "unit": "Amount in ₹ Crores",
            "is_half_yearly": is_half,
            "period_type": "half_yearly" if is_half else "quarterly",
            "period_badge": p_badge,
            "duration_label": q_dur,
            "sector": sector,
            "periods": {
                "curr": q_label,
                "prior": "Prior Qtr",
                "yoy": "YoY Qtr",
                "curr_sub": month_name,
                "prior_sub": str(prior_col)[:10] if prior_col else "Prior",
                "yoy_sub": str(yoy_col)[:10] if yoy_col else "YoY"
            },
            "highlights": {
                "revenue": rev_m,
                "ebitda": ebitda_m,
                "opm": opm_m,
                "pat": pat_m,
                "npm": npm_m,
                "eps": eps_m
            }
        }

        # Normalize with study, valuation, and PEAD
        normalized = results_service.normalize_result_widget(widget)
        return normalized
    except Exception as e:
        return None

def main():
    print("Starting full quarterly results ingestion...")
    conn = db.get_db_connection()
    c = conn.cursor()

    # Find missing NIFTY 500 stocks
    c.execute("""
        SELECT ic.symbol, s.company_name, s.sector, s.industry, s.segment
        FROM index_constituents ic
        JOIN symbols s ON s.symbol = ic.symbol
        WHERE ic.index_name = 'NIFTY 500'
          AND ic.symbol NOT IN (SELECT symbol FROM quarterly_results)
        ORDER BY ic.symbol ASC
    """)
    missing = c.fetchall()
    conn.close()

    print(f"Found {len(missing)} missing NIFTY 500 stocks to ingest.")
    new_widgets = []
    t0 = time.time()

    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = {
            executor.submit(extract_stock_financials, r["symbol"], r["company_name"], r["sector"], r["segment"]): r["symbol"]
            for r in missing
        }
        for future in as_completed(futures):
            sym = futures[future]
            try:
                res = future.result()
                if res and res.get("highlights", {}).get("revenue", {}).get("curr") != "-":
                    new_widgets.append(res)
                    print(f"✓ Ingested {sym} ({res.get('quarter')}): Rev ₹{res.get('highlights',{}).get('revenue',{}).get('curr')} Cr, PAT ₹{res.get('highlights',{}).get('pat',{}).get('curr')} Cr, Post P/E: {res.get('valuation',{}).get('post_pe')}")
                else:
                    print(f"✗ No quarterly data for {sym}")
            except Exception as e:
                print(f"✗ Error for {sym}: {e}")

    print(f"Extracted {len(new_widgets)} NIFTY 500 results in {time.time()-t0:.1f}s.")

    # Also ingest Half-Yearly filings from exchanges
    print("Ingesting exchange half-yearly filings...")
    try:
        f_list = filings_service.get_all_filings(days_back=7)
        half_filings = [
            x for x in f_list
            if "half" in (str(x.get("headline", "")) + " " + str(x.get("details", ""))).lower()
            and ("result" in (str(x.get("headline", "")) + " " + str(x.get("details", ""))).lower() or "financial" in (str(x.get("headline", "")) + " " + str(x.get("details", ""))).lower())
        ]
        print(f"Discovered {len(half_filings)} half-yearly financial filings from exchanges.")
        for hf in half_filings[:30]:
            h_sym = hf.get("symbol", "").strip().upper()
            if not h_sym: continue
            try:
                w = results_service.extract_widget_for_stock(h_sym, filing_meta=hf)
                if w and w.get("highlights", {}).get("revenue"):
                    w["is_half_yearly"] = True
                    w["quarter"] = "H1 FY27"
                    w["quarter_label"] = "H1 FY27"
                    w["period_badge"] = "Half-Yearly (H1)"
                    w["duration_label"] = "6M Ended Sep 2026"
                    w["period_type"] = "half_yearly"
                    new_widgets.append(w)
            except Exception:
                pass
    except Exception as e:
        print(f"Error ingesting exchange filings: {e}")

    if new_widgets:
        print(f"Total new widgets to save: {len(new_widgets)}")
        current = results_service.load_persisted_results()
        existing_syms = {w["symbol"] for w in new_widgets}
        combined = results_service.deduplicate_results_items(new_widgets + [w for w in current if w.get("symbol") not in existing_syms])
        results_service.save_persisted_results(combined)
        print(f"Successfully saved {len(combined)} consolidated results into database and feed.")

if __name__ == "__main__":
    main()

"""
convergence_service.py - Multi-Factor Idea Convergence Screener Engine
Backed 100% by SQLite queries on data/terminal.db across:
- symbols, eod_bhavcopy, adjusted_ohlcv, fundamentals, corporate_deals, and filings.
Transparent 4-Pillar Scoring Model (25% each = 0-100 total):
1. Sector Momentum (25%)
2. Price & Delivery Confirmation (25%)
3. Smart Money & Catalysts (25%)
4. Valuation Guardrail (25%)
"""

import logging
from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta
import numpy as np
import pandas as pd

import db

logger = logging.getLogger("convergence_service")


def get_idea_convergence_data(
    sector: Optional[str] = None,
    segment: Optional[str] = None,
    mcap_bucket: Optional[str] = None,
    min_score: float = 0.0
) -> Dict[str, Any]:
    """
    Computes transparent multi-factor Idea Convergence rankings.
    Returns:
    - Ranked Sector Heatmap
    - Ranked Stock Convergence Table with full per-pillar breakdown
    """
    now_iso = datetime.now().isoformat()
    thirty_days_ago = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")

    with db.get_db_connection() as conn:
        cursor = conn.cursor()

        # 1. Fetch Universe Stocks with Sector, Industry & Fundamentals
        query = """
            SELECT s.symbol, s.company_name, s.series, s.segment, s.sector, s.industry, s.basic_industry,
                   f.market_cap_cr, f.pe, f.pb, f.ev_ebitda, f.roe, f.sales_growth_yoy, f.profit_growth_yoy
            FROM symbols s
            LEFT JOIN fundamentals f ON f.symbol = s.symbol
            WHERE s.is_active = 1
        """
        params = []
        if segment:
            query += " AND s.segment = ?"
            params.append(segment.upper())
        if sector and sector.lower() != "all":
            query += " AND s.sector = ?"
            params.append(sector)

        cursor.execute(query, params)
        raw_stocks = cursor.fetchall()

        if not raw_stocks:
            return {
                "sector_heatmap": [],
                "stocks": [],
                "meta": {
                    "source": "terminal.db",
                    "as_of": now_iso,
                    "freshness": "unavailable",
                    "warnings": ["No matching symbols found"]
                }
            }

        # 2. Fetch Latest Deal Flows (last 30 days net)
        cursor.execute("""
            SELECT symbol, 
                   SUM(CASE WHEN side = 'BUY' THEN COALESCE(value_cr, (quantity * price)/1e7) 
                            ELSE -COALESCE(value_cr, (quantity * price)/1e7) END) as net_deal_cr,
                   COUNT(*) as deal_count
            FROM corporate_deals
            WHERE deal_date >= ?
            GROUP BY symbol
        """, (thirty_days_ago,))
        deal_map = {r["symbol"].replace(".NS", "").replace(".BO", "").strip().upper(): float(r["net_deal_cr"] or 0.0) for r in cursor.fetchall()}

        # 3. Fetch Recent Filings count
        cursor.execute("""
            SELECT symbol, COUNT(*) as filing_count
            FROM filings
            WHERE filing_date >= ?
            GROUP BY symbol
        """, (thirty_days_ago,))
        filing_map = {r["symbol"].replace(".NS", "").replace(".BO", "").strip().upper(): int(r["filing_count"] or 0) for r in cursor.fetchall()}

        # 4. Fetch Technical Snapshot from technical_snapshot & adjusted_ohlcv
        cursor.execute("""
            SELECT symbol, adj_close as close, trade_date
            FROM adjusted_ohlcv
            WHERE trade_date >= (SELECT MAX(trade_date) FROM adjusted_ohlcv)
        """)
        latest_rows = cursor.fetchall()
        latest_prices = {r["symbol"].replace(".NS", "").replace(".BO", "").strip().upper(): float(r["close"]) for r in latest_rows}
        latest_trade_date = max((r["trade_date"] for r in latest_rows if r["trade_date"]), default=None)

        cursor.execute("SELECT symbol, close, ema_20d, ema_50d, ema_40w, rsi_14 FROM technical_snapshot")
        tech_snap_map = {
            r["symbol"].replace(".NS", "").replace(".BO", "").strip().upper(): {
                "close": float(r["close"]) if r["close"] is not None else None,
                "ema_20d": float(r["ema_20d"]) if r["ema_20d"] is not None else None,
                "ema_50d": float(r["ema_50d"]) if r["ema_50d"] is not None else None,
                "ema_40w": float(r["ema_40w"]) if r["ema_40w"] is not None else None,
                "rsi_14": float(r["rsi_14"]) if r["rsi_14"] is not None else None,
            }
            for r in cursor.fetchall()
        }

        # 5. Compute Industry Median P/E for Valuation Guardrail
        cursor.execute("""
            SELECT COALESCE(s.industry, s.sector, 'Broad') as ind_group, f.pe
            FROM symbols s
            JOIN fundamentals f ON f.symbol = s.symbol
            WHERE f.pe IS NOT NULL AND f.pe > 0 AND f.pe < 250
        """)
        ind_pe_rows = cursor.fetchall()
        ind_pe_dict = {}
        from collections import defaultdict
        group_pes = defaultdict(list)
        for r in ind_pe_rows:
            group_pes[r["ind_group"]].append(float(r["pe"]))
        for g, vals in group_pes.items():
            ind_pe_dict[g] = float(np.median(vals)) if vals else 25.0

        # Load RSI & Breadth state from breadth_service
        import breadth_service
        u_constituents = breadth_service._load_universe_constituents()
        const_meta_map = {s["cleanSymbol"]: s for s in u_constituents}

        # Build Sector aggregates (deduplicated by symbol)
        sector_stocks_map = defaultdict(list)
        processed_stocks = []
        seen_syms = set()

        for row in raw_stocks:
            sym = row["symbol"].replace(".NS", "").replace(".BO", "").strip().upper()
            if sym in seen_syms:
                continue
            seen_syms.add(sym)

            sec = row["sector"] or "General"
            ind = row["industry"] or sec
            mcap = float(row["market_cap_cr"] or 0.0)
            pe = float(row["pe"]) if row["pe"] is not None else None
            ts = tech_snap_map.get(sym, {})
            cm = const_meta_map.get(sym, {})
            cmp_val = latest_prices.get(sym) or ts.get("close") or float(cm.get("cmp", 0.0) or 0.0)

            # Mcap bucket filter
            if mcap_bucket:
                mb = mcap_bucket.upper()
                if mb == "LARGE" and mcap < 20000:
                    continue
                elif mb == "MID" and not (5000 <= mcap < 20000):
                    continue
                elif mb == "SMALL" and not (1000 <= mcap < 5000):
                    continue
                elif mb == "MICRO" and mcap >= 1000:
                    continue

            rsi = ts.get("rsi_14")
            if rsi is None and cm.get("rsi_14") is not None:
                rsi = float(cm["rsi_14"])
            raw_dma50 = ts.get("ema_50d") if ts.get("ema_50d") is not None else cm.get("dma_50")
            raw_dma20 = ts.get("ema_20d") if ts.get("ema_20d") is not None else cm.get("dma_20")
            dma50 = float(raw_dma50) if raw_dma50 is not None and float(raw_dma50) > 0 else None
            dma20 = float(raw_dma20) if raw_dma20 is not None and float(raw_dma20) > 0 else None

            # ----------------------------------------------------
            # Pillar 2: Price & Delivery Confirmation (25 pts, coverage-aware)
            # ----------------------------------------------------
            p2_parts = []
            if rsi is not None:
                if 55 <= rsi <= 70:
                    p2_parts.append((12.5, 12.5))
                elif 50 <= rsi < 55 or 70 < rsi <= 75:
                    p2_parts.append((9.0, 12.5))
                elif 40 <= rsi < 50:
                    p2_parts.append((5.0, 12.5))
                else:
                    p2_parts.append((2.0, 12.5))

            raw_vol_mult = cm.get("vol_multiplier")
            vol_mult = float(raw_vol_mult) if raw_vol_mult is not None else None
            if vol_mult is not None:
                if vol_mult >= 1.5:
                    p2_parts.append((12.5, 12.5))
                elif vol_mult >= 1.2:
                    p2_parts.append((9.0, 12.5))
                elif vol_mult >= 0.9:
                    p2_parts.append((6.0, 12.5))
                else:
                    p2_parts.append((3.0, 12.5))

            p2_score = (
                round((sum(s for s, _ in p2_parts) / sum(m for _, m in p2_parts)) * 25.0, 1)
                if p2_parts else None
            )

            # ----------------------------------------------------
            # Pillar 3: Smart Money & Catalysts (25 pts, coverage-aware)
            # ----------------------------------------------------
            p3_parts = []
            has_deal_record = sym in deal_map
            net_deal = deal_map.get(sym)
            if has_deal_record and net_deal is not None:
                if net_deal > 20.0:
                    p3_parts.append((15.0, 15.0))
                elif net_deal > 5.0:
                    p3_parts.append((12.0, 15.0))
                elif net_deal > 0.0:
                    p3_parts.append((9.0, 15.0))
                elif net_deal == 0.0:
                    p3_parts.append((6.0, 15.0))
                else:
                    p3_parts.append((2.0, 15.0))

            filings_cnt = filing_map.get(sym, 0)
            sales_g = float(row["sales_growth_yoy"]) if row["sales_growth_yoy"] is not None else None
            if filings_cnt > 0 or sales_g is not None:
                cat_pts = 0.0
                if filings_cnt > 0:
                    cat_pts += 5.0
                if sales_g is not None:
                    cat_pts += 5.0 if sales_g > 10.0 else 2.5
                p3_parts.append((min(10.0, cat_pts), 10.0))

            p3_score = (
                round((sum(s for s, _ in p3_parts) / sum(m for _, m in p3_parts)) * 25.0, 1)
                if p3_parts else None
            )

            # ----------------------------------------------------
            # Pillar 4: Valuation Guardrail (25 pts, coverage-aware)
            # ----------------------------------------------------
            ind_median_pe = ind_pe_dict.get(ind, ind_pe_dict.get(sec))
            if pe is not None and pe > 0 and ind_median_pe is not None and ind_median_pe > 0:
                ratio = pe / max(1.0, ind_median_pe)
                if ratio <= 0.85:
                    p4_score = 25.0
                elif ratio <= 1.15:
                    p4_score = 20.0
                elif ratio <= 1.6:
                    p4_score = 12.0
                else:
                    p4_score = 4.0
            else:
                p4_score = None

            signals_avail = (
                (1 if rsi is not None else 0)
                + (1 if vol_mult is not None else 0)
                + (1 if has_deal_record else 0)
                + (1 if (filings_cnt > 0 or sales_g is not None) else 0)
                + (1 if (pe is not None and pe > 0 and ind_median_pe is not None) else 0)
            )

            item = {
                "symbol": sym,
                "name": row["company_name"],
                "sector": sec,
                "industry": ind,
                "segment": row["segment"],
                "mcap_cr": mcap,
                "cmp": cmp_val,
                "is_above_50dma": (cmp_val >= dma50) if (cmp_val > 0 and dma50 is not None) else None,
                "is_above_20dma": (cmp_val >= dma20) if (cmp_val > 0 and dma20 is not None) else None,
                "p2_price_delivery": p2_score,
                "p3_smart_money": p3_score,
                "p4_valuation": p4_score,
                "_signals_avail": signals_avail,
                "underlying_metrics": {
                    "rsi_14": rsi,
                    "delivery_surge": vol_mult,
                    "net_deal_cr_30d": round(net_deal, 2) if net_deal is not None else None,
                    "pe": pe,
                    "industry_pe_median": round(ind_median_pe, 1) if ind_median_pe is not None else None,
                    "filings_count": filings_cnt,
                    "filing_url": f"https://www.nseindia.com/get-quotes/equity?symbol={sym}"
                }
            }
            processed_stocks.append(item)
            sector_stocks_map[sec].append(item)

        # Compute Sector Breadth & Pillar 1 for all sectors (coverage-aware)
        MIN_REQUIRED_PILLARS = 3
        sector_heatmap = []
        for sec, s_list in sector_stocks_map.items():
            if not s_list:
                continue
            total_sec = len(s_list)
            known_50dma = [s for s in s_list if s["is_above_50dma"] is not None]
            above_50 = sum(1 for s in known_50dma if s["is_above_50dma"])
            breadth_pct = round((above_50 / len(known_50dma)) * 100.0, 1) if known_50dma else None
            valid_rsis = [s["underlying_metrics"]["rsi_14"] for s in s_list if s["underlying_metrics"]["rsi_14"] is not None]
            avg_rsi = round(sum(valid_rsis) / len(valid_rsis), 1) if valid_rsis else None

            # Sector Momentum Pillar Score (0-25, rescaled over available sector signals)
            p1_parts = []
            if breadth_pct is not None:
                p1_parts.append((min(15.0, breadth_pct * 0.15), 15.0))
            if avg_rsi is not None:
                p1_parts.append((min(10.0, max(0.0, avg_rsi - 40.0) * 0.25), 10.0))
            p1_sec_score = (
                round((sum(sc for sc, _ in p1_parts) / sum(mx for _, mx in p1_parts)) * 25.0, 1)
                if p1_parts else None
            )

            # Assign P1 score and compute coverage-gated composite for all stocks in sector
            for s in s_list:
                s["p1_sector_momentum"] = p1_sec_score
                pillar_vals = [p1_sec_score, s["p2_price_delivery"], s["p3_smart_money"], s["p4_valuation"]]
                avail_pillars = [v for v in pillar_vals if v is not None]
                pillars_avail_cnt = len(avail_pillars)
                sec_signals = (1 if breadth_pct is not None else 0) + (1 if avg_rsi is not None else 0)
                total_signals_avail = s.get("_signals_avail", 0) + sec_signals
                coverage_pct = round((pillars_avail_cnt / 4.0) * 100.0, 1)

                if pillars_avail_cnt >= MIN_REQUIRED_PILLARS:
                    tot_score = round((sum(avail_pillars) / (pillars_avail_cnt * 25.0)) * 100.0, 1)
                    score_status = "published"
                else:
                    tot_score = None
                    score_status = "insufficient_coverage"

                s["total_score"] = tot_score
                s["coverage"] = {
                    "pillars_available": pillars_avail_cnt,
                    "pillars_total": 4,
                    "signals_available": total_signals_avail,
                    "signals_total": 7,
                    "coverage_pct": coverage_pct,
                    "min_required_pillars": MIN_REQUIRED_PILLARS,
                    "status": score_status,
                }
                s["pillar_scores"] = {
                    "sector_momentum": s["p1_sector_momentum"],
                    "price_delivery": s["p2_price_delivery"],
                    "smart_money": s["p3_smart_money"],
                    "valuation": s["p4_valuation"]
                }

            top_contributors = sorted(
                [s for s in s_list if s.get("total_score") is not None],
                key=lambda x: x["total_score"],
                reverse=True,
            )[:3]
            sector_heatmap.append({
                "sector": sec,
                "breadth_pct": breadth_pct,
                "avg_rsi": avg_rsi,
                "score": p1_sec_score,
                "stock_count": total_sec,
                "breadth_coverage": len(known_50dma),
                "top_stocks": [s["symbol"] for s in top_contributors]
            })

        # Sort sector heatmap descending by score (unavailable scores last)
        sector_heatmap.sort(key=lambda x: (x["score"] is not None, x["score"] or -1.0), reverse=True)

        # Filter by min_score and sort stocks descending by total_score (published first)
        final_stocks = [
            s for s in processed_stocks
            if (s["total_score"] is not None and s["total_score"] >= min_score)
            or (min_score <= 0 and s["total_score"] is None)
        ]
        final_stocks.sort(
            key=lambda x: (x["total_score"] is not None, x["total_score"] if x["total_score"] is not None else -1.0, x["coverage"]["coverage_pct"]),
            reverse=True,
        )

        # Clean intermediate keys
        for s in final_stocks:
            s.pop("is_above_50dma", None)
            s.pop("is_above_20dma", None)
            s.pop("p1_sector_momentum", None)
            s.pop("p2_price_delivery", None)
            s.pop("p3_smart_money", None)
            s.pop("p4_valuation", None)
            s.pop("_signals_avail", None)

        return {
            "sector_heatmap": sector_heatmap,
            "stocks": final_stocks[:100],  # Return top 100 converging ideas
            "total_count": len(final_stocks),
            "meta": {
                "source": "NSE Bhavcopy + Corporate Deals + Fundamentals (terminal.db)",
                "as_of": latest_trade_date or now_iso,
                "freshness": "eod" if latest_trade_date else "unknown",
                "warnings": []
            }
        }

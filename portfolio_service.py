"""
Portfolio Service:
Manages persistent user portfolios (stored in portfolios.json) and calculates real-time
multi-asset portfolio indexes, valuations, returns, holdings (quantity, avg price, invested & current values), and breadths.
"""

import os
import json
import logging
from collections import defaultdict
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
import numpy as np
from app_paths import get_data_path
from index_service import compute_multi_period_sparklines
from watchlist_service import (
    _normalize_sym,
    fetch_watchlist_quotes,
    compute_watchlist_index,
    _HISTORY_CACHE
)

logger = logging.getLogger("portfolio_service")

PORTFOLIOS_FILE = str(get_data_path("portfolios.json"))

_PORTFOLIOS_COMPARISON_CACHE: Dict[str, Any] = {"data": None, "time": 0}

DEFAULT_PORTFOLIOS = [
    {
        "id": "port-core-alpha",
        "name": "Core Alpha Compounders",
        "category": "Large Cap Quality",
        "description": "High ROCE market leaders with strong balance sheets and continuous reinvestment",
        "symbols": ["RELIANCE.NS", "TCS.NS", "HDFCBANK.NS", "INFY.NS", "TITAN.NS", "ASIANPAINT.NS", "BAJFINANCE.NS"],
        "holdings": [
            {"symbol": "RELIANCE.NS", "qty": 50, "avg_price": 2680.0, "purchase_date": "2023-04-12", "transactions": [
                {"type": "BUY", "qty": 30, "price": 2600.0, "date": "2023-04-12", "notes": "Initial core allocation"},
                {"type": "BUY", "qty": 20, "price": 2800.0, "date": "2023-11-20", "notes": "DIP addition"}
            ]},
            {"symbol": "TCS.NS", "qty": 35, "avg_price": 3820.0, "purchase_date": "2023-06-15", "transactions": [
                {"type": "BUY", "qty": 35, "price": 3820.0, "date": "2023-06-15", "notes": "Quality compounder"}
            ]},
            {"symbol": "HDFCBANK.NS", "qty": 100, "avg_price": 1640.0, "purchase_date": "2023-02-10", "transactions": [
                {"type": "BUY", "qty": 100, "price": 1640.0, "date": "2023-02-10", "notes": "Merger accumulation"}
            ]},
            {"symbol": "INFY.NS", "qty": 60, "avg_price": 1780.0, "purchase_date": "2024-01-18", "transactions": [
                {"type": "BUY", "qty": 60, "price": 1780.0, "date": "2024-01-18", "notes": "Tech turnaround"}
            ]},
            {"symbol": "TITAN.NS", "qty": 30, "avg_price": 3320.0, "purchase_date": "2023-09-05", "transactions": [
                {"type": "BUY", "qty": 30, "price": 3320.0, "date": "2023-09-05", "notes": "Consumer moat"}
            ]},
            {"symbol": "ASIANPAINT.NS", "qty": 25, "avg_price": 2840.0, "purchase_date": "2024-03-22", "transactions": [
                {"type": "BUY", "qty": 25, "price": 2840.0, "date": "2024-03-22", "notes": "Decorative leader"}
            ]},
            {"symbol": "BAJFINANCE.NS", "qty": 15, "avg_price": 6850.0, "purchase_date": "2023-05-18", "transactions": [
                {"type": "BUY", "qty": 15, "price": 6850.0, "date": "2023-05-18", "notes": "Consumer lending alpha"}
            ]}
        ]
    },
    {
        "id": "port-high-growth",
        "name": "High Growth Momentum",
        "category": "Midcap Alpha",
        "description": "Fast-growing midcaps breaking out with multi-quarter earnings acceleration",
        "symbols": ["TRENT.NS", "POLYCAB.NS", "DIXON.NS", "PERSISTENT.NS", "COFORGE.NS"],
        "holdings": [
            {"symbol": "TRENT.NS", "qty": 40, "avg_price": 6450.0, "purchase_date": "2023-10-10", "transactions": [
                {"type": "BUY", "qty": 40, "price": 6450.0, "date": "2023-10-10", "notes": "Zudio expansion momentum"}
            ]},
            {"symbol": "POLYCAB.NS", "qty": 30, "avg_price": 6200.0, "purchase_date": "2024-02-14", "transactions": [
                {"type": "BUY", "qty": 30, "price": 6200.0, "date": "2024-02-14", "notes": "Cables & infra"}
            ]},
            {"symbol": "DIXON.NS", "qty": 20, "avg_price": 13200.0, "purchase_date": "2023-12-05", "transactions": [
                {"type": "BUY", "qty": 20, "price": 13200.0, "date": "2023-12-05", "notes": "EMS manufacturing proxy"}
            ]},
            {"symbol": "PERSISTENT.NS", "qty": 35, "avg_price": 5100.0, "purchase_date": "2024-04-10", "transactions": [
                {"type": "BUY", "qty": 35, "price": 5100.0, "date": "2024-04-10", "notes": "Digital engineering"}
            ]},
            {"symbol": "COFORGE.NS", "qty": 25, "avg_price": 7100.0, "purchase_date": "2024-05-15", "transactions": [
                {"type": "BUY", "qty": 25, "price": 7100.0, "date": "2024-05-15", "notes": "BFSI & travel tech"}
            ]}
        ]
    },
    {
        "id": "port-dividend-value",
        "name": "Dividend & Free Cash Flow",
        "category": "Value & Cash Flow",
        "description": "Generous dividend yielders with consistent operational cash flows",
        "symbols": ["ITC.NS", "COALINDIA.NS", "NTPC.NS", "POWERGRID.NS", "VEDL.NS"],
        "holdings": [
            {"symbol": "ITC.NS", "qty": 200, "avg_price": 450.0, "purchase_date": "2023-01-20", "transactions": [
                {"type": "BUY", "qty": 200, "price": 450.0, "date": "2023-01-20", "notes": "High dividend & FMCG"}
            ]},
            {"symbol": "COALINDIA.NS", "qty": 150, "avg_price": 420.0, "purchase_date": "2023-08-11", "transactions": [
                {"type": "BUY", "qty": 150, "price": 420.0, "date": "2023-08-11", "notes": "Cash rich dividend"}
            ]},
            {"symbol": "NTPC.NS", "qty": 180, "avg_price": 370.0, "purchase_date": "2023-11-15", "transactions": [
                {"type": "BUY", "qty": 180, "price": 370.0, "date": "2023-11-15", "notes": "Power demand proxy"}
            ]},
            {"symbol": "POWERGRID.NS", "qty": 250, "avg_price": 290.0, "purchase_date": "2023-07-04", "transactions": [
                {"type": "BUY", "qty": 250, "price": 290.0, "date": "2023-07-04", "notes": "Transmission monopoly"}
            ]},
            {"symbol": "VEDL.NS", "qty": 120, "avg_price": 440.0, "purchase_date": "2024-02-28", "transactions": [
                {"type": "BUY", "qty": 120, "price": 440.0, "date": "2024-02-28", "notes": "High dividend yield"}
            ]}
        ]
    }
]


TAX_RULES_REGISTRY: Dict[str, Dict[str, Any]] = {
    "IN_EQUITY_FY2024_25": {
        "version": "IN_EQUITY_FY2024_25",
        "effective_from": "2024-07-23",
        "ltcg_holding_days_gt": 365,
        "stcg_rate": 0.20,
        "ltcg_rate": 0.125,
        "ltcg_exemption_inr": 125000.0,
        "is_estimate": True,
        "disclaimer": "Estimated using simplified Indian equity rules (effective 2024-07-23); excludes surcharge, cess, grandfathering, and individual tax-slab adjustments.",
    }
}
ACTIVE_TAX_RULE_ID = "IN_EQUITY_FY2024_25"


def get_active_tax_rule() -> Dict[str, Any]:
    """Returns the active versioned tax rule configuration."""
    return dict(TAX_RULES_REGISTRY[ACTIVE_TAX_RULE_ID])


def calculate_xirr(cash_flows: List[float], dates: List[datetime], tol: float = 1e-6, max_iter: int = 100) -> Optional[float]:
    """
    Calculates Extended Internal Rate of Return (XIRR, ACT/365.25) using a bracketed
    safeguarded Newton-bisection solver. Returns None if no unique root is verified.
    """
    if len(cash_flows) < 2 or len(cash_flows) != len(dates):
        return None
    if not (any(cf > 0 for cf in cash_flows) and any(cf < 0 for cf in cash_flows)):
        return None

    paired = sorted(zip(dates, cash_flows), key=lambda x: x[0])
    d0 = paired[0][0]
    years = [(d - d0).days / 365.25 for d, _ in paired]
    flows = [float(cf) for _, cf in paired]
    if max(years) <= 0:
        return None

    scale = max(1.0, sum(abs(cf) for cf in flows))
    npv_tol = max(1e-3, 1e-6 * scale)

    def _npv(rate: float) -> float:
        base = 1.0 + rate
        if base <= 0:
            return float("inf")
        return sum(cf / (base ** y) for cf, y in zip(flows, years))

    def _dnpv(rate: float) -> float:
        base = 1.0 + rate
        if base <= 0:
            return 0.0
        return sum(-y * cf / (base ** (y + 1.0)) for cf, y in zip(flows, years))

    grid = [-0.95, -0.75, -0.5, -0.25, -0.1, 0.0, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0]
    brackets = []
    prev_r = grid[0]
    prev_f = _npv(prev_r)
    if abs(prev_f) <= npv_tol:
        return round(prev_r * 100.0, 2)

    for r_g in grid[1:]:
        f_g = _npv(r_g)
        if abs(f_g) <= npv_tol:
            return round(r_g * 100.0, 2)
        if prev_f * f_g < 0:
            brackets.append((prev_r, r_g, prev_f, f_g))
        prev_r, prev_f = r_g, f_g

    # Require a unique root bracket in [-0.95, 10.0]
    if len(brackets) != 1:
        return None

    lo, hi, f_lo, f_hi = brackets[0]
    r = 0.5 * (lo + hi)
    for _ in range(max_iter):
        f_val = _npv(r)
        if abs(f_val) <= npv_tol or abs(hi - lo) <= tol:
            if abs(f_val) <= npv_tol:
                return round(r * 100.0, 2)
            return None

        if f_lo * f_val < 0:
            hi, f_hi = r, f_val
        else:
            lo, f_lo = r, f_val

        df_val = _dnpv(r)
        cand = (r - f_val / df_val) if abs(df_val) > 1e-12 else (0.5 * (lo + hi))
        if not (lo < cand < hi):
            cand = 0.5 * (lo + hi)
        r = cand

    return round(r * 100.0, 2) if abs(_npv(r)) <= npv_tol else None


def compute_holding_tax_lots(transactions: List[Dict[str, Any]], current_cmp: float = 0.0) -> Dict[str, Any]:
    """
    Computes FIFO cost basis, realized gains, and unrealized lots using the active
    versioned Indian equity tax rule (estimate only).
    """
    from datetime import timedelta
    rule = get_active_tax_rule()
    ltcg_days_gt = int(rule["ltcg_holding_days_gt"])
    now = datetime.now()
    sorted_txs = sorted(transactions or [], key=lambda t: t.get("date", "2024-01-01"))
    buy_lots = []
    realized_trades = []

    realized_stcg = 0.0
    realized_ltcg = 0.0

    for tx in sorted_txs:
        tx_type = tx.get("type", "BUY").upper()
        qty = float(tx.get("qty", 0.0))
        price = float(tx.get("price", 0.0))
        d_str = tx.get("date", now.strftime("%Y-%m-%d"))
        try:
            tx_date = datetime.strptime(d_str[:10], "%Y-%m-%d")
        except Exception:
            tx_date = now - timedelta(days=200)

        if tx_type == "BUY":
            buy_lots.append({
                "qty": qty,
                "price": price,
                "date": tx_date,
                "date_str": d_str[:10],
                "remaining_qty": qty
            })
        elif tx_type == "SELL":
            qty_to_sell = qty
            for lot in buy_lots:
                if lot["remaining_qty"] <= 0:
                    continue
                matched = min(lot["remaining_qty"], qty_to_sell)
                holding_days = (tx_date - lot["date"]).days
                gain = (price - lot["price"]) * matched
                is_lt = holding_days > ltcg_days_gt
                if is_lt:
                    realized_ltcg += gain
                else:
                    realized_stcg += gain

                realized_trades.append({
                    "buy_date": lot["date_str"],
                    "sell_date": d_str[:10],
                    "holding_days": holding_days,
                    "is_ltcg": is_lt,
                    "qty": matched,
                    "buy_price": lot["price"],
                    "sell_price": price,
                    "gain": round(gain, 2)
                })

                lot["remaining_qty"] -= matched
                qty_to_sell -= matched
                if qty_to_sell <= 0:
                    break

    open_lots = [lot for lot in buy_lots if lot["remaining_qty"] > 0]
    total_open_qty = sum(lot["remaining_qty"] for lot in open_lots)
    total_cost = sum(lot["remaining_qty"] * lot["price"] for lot in open_lots)
    weighted_avg_price = total_cost / total_open_qty if total_open_qty > 0 else 0.0

    unrealized_stcg = 0.0
    unrealized_ltcg = 0.0

    for lot in open_lots:
        days = (now - lot["date"]).days
        lot_gain = (current_cmp - lot["price"]) * lot["remaining_qty"]
        if days > ltcg_days_gt:
            unrealized_ltcg += lot_gain
        else:
            unrealized_stcg += lot_gain

    earliest_date = open_lots[0]["date_str"] if open_lots else (sorted_txs[0].get("date") if sorted_txs else "2024-01-01")
    primary_days = (now - open_lots[0]["date"]).days if open_lots else 180

    return {
        "open_qty": round(total_open_qty, 2),
        "avg_price": round(weighted_avg_price, 2),
        "purchase_date": earliest_date,
        "holding_days": primary_days,
        "is_ltcg": primary_days > ltcg_days_gt,
        "realized_stcg": round(realized_stcg, 2),
        "realized_ltcg": round(realized_ltcg, 2),
        "unrealized_stcg": round(unrealized_stcg, 2),
        "unrealized_ltcg": round(unrealized_ltcg, 2),
        "realized_trades": realized_trades,
        "open_lots": [
            {
                "qty": lot["remaining_qty"],
                "price": lot["price"],
                "date": lot["date_str"],
                "days": (now - lot["date"]).days,
                "is_ltcg": (now - lot["date"]).days > ltcg_days_gt
            }
            for lot in open_lots
        ]
    }


def compute_portfolio_cagr_and_xirr(holdings: List[Dict[str, Any]], current_val: float, total_inv: float) -> Dict[str, Any]:
    """Computes annualized CAGR and extended internal rate of return (XIRR)."""
    now = datetime.now()
    all_cash_flows = []
    all_dates = []
    earliest_date = now

    for h in holdings:
        txs = h.get("transactions", [])
        for tx in txs:
            d_str = tx.get("date", "2024-01-01")
            try:
                dt = datetime.strptime(d_str[:10], "%Y-%m-%d")
            except Exception:
                dt = now - timedelta(days=365)
            q = float(tx.get("qty", 0.0))
            p = float(tx.get("price", 0.0))
            if dt < earliest_date:
                earliest_date = dt
            if tx.get("type", "BUY").upper() == "BUY":
                all_cash_flows.append(-1.0 * q * p)
                all_dates.append(dt)
            elif tx.get("type", "BUY").upper() == "SELL":
                all_cash_flows.append(q * p)
                all_dates.append(dt)

    if current_val > 0:
        all_cash_flows.append(current_val)
        all_dates.append(now)

    total_days = max(1, (now - earliest_date).days)
    years = total_days / 365.25

    if total_inv > 0 and current_val > 0 and years >= 0.08:
        cagr = round((((current_val / total_inv) ** (1.0 / years)) - 1.0) * 100.0, 2)
    else:
        pnl_pct = ((current_val - total_inv) / total_inv * 100.0) if total_inv > 0 else 0.0
        cagr = round(pnl_pct, 2)

    xirr = calculate_xirr(all_cash_flows, all_dates)

    return {
        "cagr": cagr,
        "xirr": xirr,
        "xirr_status": "converged" if xirr is not None else "unavailable",
        "xirr_convention": "ACT/365.25",
        "holding_years": round(years, 2),
        "first_investment_date": earliest_date.strftime("%Y-%m-%d")
    }


def load_portfolios() -> List[Dict[str, Any]]:
    """Loads portfolios directly from SQLite (terminal.db)."""
    try:
        import db
        with db.get_db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT id, name, created_at FROM portfolios ORDER BY id ASC;")
            port_rows = cursor.fetchall()
            if not port_rows:
                return []

            cursor.execute("SELECT portfolio_id, symbol, quantity, avg_price, added_at FROM portfolio_holdings ORDER BY id ASC;")
            holdings_rows = cursor.fetchall()
            holdings_by_port = defaultdict(list)
            today_str = datetime.now().strftime("%Y-%m-%d")

            for h in holdings_rows:
                sym = h["symbol"]
                qty = float(h["quantity"] or 0.0)
                price = float(h["avg_price"] or 0.0)
                p_date = (h["added_at"] or today_str)[:10]
                holdings_by_port[h["portfolio_id"]].append({
                    "symbol": sym,
                    "qty": qty,
                    "avg_price": price,
                    "purchase_date": p_date,
                    "transactions": [
                        {
                            "type": "BUY",
                            "qty": qty,
                            "price": price,
                            "date": p_date,
                            "notes": "Position holding"
                        }
                    ] if qty > 0 else []
                })

            res = []
            for r in port_rows:
                p_id = r["id"]
                p_holdings = holdings_by_port.get(p_id, [])
                p_symbols = [h["symbol"] for h in p_holdings]
                res.append({
                    "id": f"port-{p_id}",
                    "numeric_id": p_id,
                    "name": r["name"],
                    "category": "Portfolio",
                    "description": "",
                    "created_at": r["created_at"],
                    "symbols": p_symbols,
                    "holdings": p_holdings
                })
            return res
    except Exception as e:
        logger.error(f"Error reading portfolios from SQLite: {e}")
        return []


def save_portfolios(portfolios: List[Dict[str, Any]]) -> None:
    """Persists portfolios and holdings into SQLite (portfolios & portfolio_holdings)."""
    try:
        import db
        now_iso = datetime.now().isoformat()
        with db.get_db_connection() as conn:
            cursor = conn.cursor()
            kept_ids: List[int] = []
            for p in portfolios:
                name = p.get("name") or "Portfolio"
                num_id = p.get("numeric_id")
                raw_id = p.get("id", "")
                if num_id is None and str(raw_id).startswith("port-"):
                    try:
                        num_id = int(str(raw_id).replace("port-", ""))
                    except Exception:
                        num_id = None

                if num_id is not None:
                    cursor.execute("INSERT OR REPLACE INTO portfolios (id, name, created_at) VALUES (?, ?, ?)",
                                   (num_id, name, p.get("created_at") or now_iso))
                    target_id = num_id
                else:
                    cursor.execute("INSERT INTO portfolios (name, created_at) VALUES (?, ?)",
                                   (name, p.get("created_at") or now_iso))
                    target_id = cursor.lastrowid
                    p["numeric_id"] = target_id
                    p["id"] = f"port-{target_id}"

                kept_ids.append(target_id)

                # Replace holdings
                cursor.execute("DELETE FROM portfolio_holdings WHERE portfolio_id = ?", (target_id,))
                for h in p.get("holdings", []):
                    sym = (h.get("symbol") or "").strip().upper()
                    if sym:
                        qty = float(h.get("qty") or h.get("quantity") or 0.0)
                        avg_p = float(h.get("avg_price") or h.get("price") or 0.0)
                        added = h.get("purchase_date") or now_iso
                        cursor.execute("""
                            INSERT INTO portfolio_holdings (portfolio_id, symbol, quantity, avg_price, added_at)
                            VALUES (?, ?, ?, ?, ?)
                        """, (target_id, sym, qty, avg_p, added))

            if kept_ids:
                placeholders = ", ".join("?" for _ in kept_ids)
                cursor.execute(
                    f"DELETE FROM portfolio_holdings WHERE portfolio_id NOT IN ({placeholders})",
                    kept_ids,
                )
                cursor.execute(
                    f"DELETE FROM portfolios WHERE id NOT IN ({placeholders})",
                    kept_ids,
                )
            else:
                cursor.execute("DELETE FROM portfolio_holdings")
                cursor.execute("DELETE FROM portfolios")

            conn.commit()
            _PORTFOLIOS_COMPARISON_CACHE["time"] = 0
    except Exception as e:
        logger.error(f"Error saving portfolios into SQLite: {e}")


def get_all_portfolios_meta() -> List[Dict[str, Any]]:
    """Returns list of portfolios metadata."""
    ports = load_portfolios()
    return [
        {
            "id": p.get("id"),
            "name": p.get("name"),
            "category": p.get("category", "Portfolio"),
            "description": p.get("description", ""),
            "symbolCount": len(p.get("symbols", [])),
            "symbols": p.get("symbols", []),
            "holdings": p.get("holdings", [])
        }
        for p in ports
    ]


def create_portfolio(name: str, category: str = "Portfolio", description: str = "", symbols: Optional[List[str]] = None) -> Dict[str, Any]:
    """Creates a new portfolio."""
    ports = load_portfolios()
    existing_ids = {p.get("id") for p in ports}
    existing_nums = {p.get("numeric_id") for p in ports if p.get("numeric_id") is not None}
    candidate = int(datetime.now().timestamp() * 1000)
    while candidate in existing_nums or f"port-{candidate}" in existing_ids:
        candidate += 1
    new_id = f"port-{candidate}"
    clean_syms = [_normalize_sym(s) for s in (symbols or []) if s.strip()]
    clean_syms = list(dict.fromkeys(clean_syms))

    today_str = datetime.now().strftime("%Y-%m-%d")
    holdings = []
    for s in clean_syms:
        try:
            q = fetch_watchlist_quotes([s])
            cmp_price = float(q[0].get("cmp", 0.0)) if q else 0.0
        except Exception:
            cmp_price = 0.0
        holdings.append({
            "symbol": s,
            "qty": 0.0,
            "avg_price": round(cmp_price, 2),
            "purchase_date": today_str,
            "transactions": []
        })

    new_port = {
        "id": new_id,
        "name": name.strip() or "New Portfolio",
        "category": category.strip() or "Portfolio",
        "description": description.strip(),
        "symbols": clean_syms,
        "holdings": holdings
    }
    ports.append(new_port)
    save_portfolios(ports)
    return new_port


def update_portfolio(port_id: str, name: Optional[str] = None, category: Optional[str] = None, description: Optional[str] = None, symbols: Optional[List[str]] = None) -> Optional[Dict[str, Any]]:
    """Updates an existing portfolio."""
    ports = load_portfolios()
    target = None
    for p in ports:
        if p.get("id") == port_id:
            target = p
            break
    if not target:
        return None

    if name is not None:
        target["name"] = name.strip()
    if category is not None:
        target["category"] = category.strip()
    if description is not None:
        target["description"] = description.strip()
    if symbols is not None:
        clean_syms = [_normalize_sym(s) for s in symbols if s.strip()]
        target["symbols"] = list(dict.fromkeys(clean_syms))
        # Keep holdings aligned
        existing_h_map = {h["symbol"]: h for h in target.get("holdings", [])}
        today_str = datetime.now().strftime("%Y-%m-%d")
        target["holdings"] = [
            existing_h_map.get(s, {"symbol": s, "qty": 0.0, "avg_price": 0.0, "purchase_date": today_str, "transactions": []})
            for s in target["symbols"]
        ]

    save_portfolios(ports)
    return target


def delete_portfolio(port_id: str) -> bool:
    """Deletes a portfolio by ID."""
    ports = load_portfolios()
    new_ports = [p for p in ports if p.get("id") != port_id]
    if len(new_ports) == len(ports):
        return False
    save_portfolios(new_ports)
    return True


def reorder_portfolios(ordered_ids: List[str]) -> List[Dict[str, Any]]:
    """Reorders portfolios by given list of IDs."""
    ports = load_portfolios()
    port_map = {p.get("id"): p for p in ports}
    reordered = []
    for pid in ordered_ids:
        if pid in port_map:
            reordered.append(port_map.pop(pid))
    for remaining in port_map.values():
        reordered.append(remaining)
    save_portfolios(reordered)
    return reordered


def add_symbol_to_portfolio(port_id: str, symbol: str, qty: float = 10.0, avg_price: Optional[float] = None, purchase_date: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Adds a symbol and holding details to a portfolio."""
    ports = load_portfolios()
    target = next((p for p in ports if p.get("id") == port_id), None)
    if not target:
        return None

    norm = _normalize_sym(symbol)
    clean = norm.replace(".NS", "").replace(".BO", "")
    d_str = (purchase_date or datetime.now().strftime("%Y-%m-%d"))[:10]

    if "symbols" not in target:
        target["symbols"] = []
    if norm not in target["symbols"]:
        target["symbols"].append(norm)

    if "holdings" not in target:
        target["holdings"] = []

    # Update or add holding
    existing = next((h for h in target["holdings"] if h.get("symbol", "").replace(".NS", "").replace(".BO", "") == clean), None)
    if existing:
        existing["qty"] = float(qty)
        if avg_price is not None and avg_price >= 0:
            existing["avg_price"] = float(avg_price)
        if purchase_date:
            existing["purchase_date"] = d_str
        if "transactions" not in existing or not existing["transactions"]:
            h_qty = float(qty)
            h_price = float(existing.get("avg_price", avg_price or 0.0))
            if h_qty > 0 and h_price > 0:
                existing["transactions"] = [
                    {"type": "BUY", "qty": h_qty, "price": h_price, "date": d_str, "notes": "Initial position"}
                ]
            else:
                existing["transactions"] = []
    else:
        if avg_price is None or avg_price <= 0:
            try:
                q = fetch_watchlist_quotes([norm])
                avg_price = float(q[0].get("cmp", 0.0)) if q else 0.0
            except Exception:
                avg_price = 0.0
        
        txs = []
        if float(qty) > 0 and float(avg_price) > 0:
            txs.append({"type": "BUY", "qty": float(qty), "price": round(float(avg_price), 2), "date": d_str, "notes": "Initial position"})

        target["holdings"].append({
            "symbol": norm,
            "qty": float(qty),
            "avg_price": round(float(avg_price), 2),
            "purchase_date": d_str,
            "transactions": txs
        })

    save_portfolios(ports)
    return target


def add_portfolio_transaction(port_id: str, symbol: str, tx_type: str = "BUY", qty: float = 10.0, price: float = 1000.0, date_str: Optional[str] = None, notes: str = "") -> Optional[Dict[str, Any]]:
    """Records a BUY or SELL transaction for a stock in a portfolio, executing FIFO matching."""
    ports = load_portfolios()
    target = next((p for p in ports if p.get("id") == port_id), None)
    if not target:
        return None

    norm = _normalize_sym(symbol)
    clean = norm.replace(".NS", "").replace(".BO", "")
    d_clean = (date_str or datetime.now().strftime("%Y-%m-%d"))[:10]

    if "symbols" not in target:
        target["symbols"] = []
    if norm not in target["symbols"]:
        target["symbols"].append(norm)

    if "holdings" not in target:
        target["holdings"] = []

    h = next((h for h in target["holdings"] if h.get("symbol", "").replace(".NS", "").replace(".BO", "") == clean), None)
    if not h:
        h = {
            "symbol": norm,
            "qty": 0.0,
            "avg_price": float(price),
            "purchase_date": d_clean,
            "transactions": []
        }
        target["holdings"].append(h)

    if "transactions" not in h or not h["transactions"]:
        h["transactions"] = []

    h["transactions"].append({
        "type": tx_type.upper(),
        "qty": float(qty),
        "price": float(price),
        "date": d_clean,
        "notes": notes or ("Additional buy" if tx_type.upper() == "BUY" else "Partial exit")
    })

    # Execute authentic FIFO cost basis matching
    tax_info = compute_holding_tax_lots(h["transactions"], current_cmp=float(price))
    h["qty"] = tax_info["open_qty"]
    h["avg_price"] = tax_info["avg_price"]
    h["purchase_date"] = tax_info["purchase_date"]

    # If completely sold out, clean up or keep 0 position
    if h["qty"] <= 0:
        h["qty"] = 0.0

    save_portfolios(ports)
    return {
        "holding": h,
        "tax_info": tax_info,
        "portfolio": target
    }


def update_portfolio_holding(port_id: str, symbol: str, qty: float, avg_price: float) -> Optional[Dict[str, Any]]:
    """Updates quantity and average buying price for a specific stock in a portfolio."""
    ports = load_portfolios()
    target = next((p for p in ports if p.get("id") == port_id), None)
    if not target:
        return None

    norm = _normalize_sym(symbol)
    clean = norm.replace(".NS", "").replace(".BO", "")

    if "symbols" not in target:
        target["symbols"] = []
    if norm not in target["symbols"]:
        target["symbols"].append(norm)

    if "holdings" not in target:
        target["holdings"] = []

    existing = next((h for h in target["holdings"] if h.get("symbol", "").replace(".NS", "").replace(".BO", "") == clean), None)
    if existing:
        existing["qty"] = float(qty)
        existing["avg_price"] = float(avg_price)
    else:
        target["holdings"].append({
            "symbol": norm,
            "qty": float(qty),
            "avg_price": float(avg_price)
        })

    save_portfolios(ports)
    return target


def remove_symbol_from_portfolio(port_id: str, symbol: str) -> Optional[Dict[str, Any]]:
    """Removes a symbol from portfolio symbols and holdings."""
    ports = load_portfolios()
    target = next((p for p in ports if p.get("id") == port_id), None)
    if not target:
        return None

    norm = _normalize_sym(symbol)
    clean_norm = norm.replace(".NS", "").replace(".BO", "")
    target["symbols"] = [
        s for s in target.get("symbols", [])
        if s != norm and s.replace(".NS", "").replace(".BO", "") != clean_norm
    ]
    if "holdings" in target:
        target["holdings"] = [
            h for h in target["holdings"]
            if h.get("symbol", "").replace(".NS", "").replace(".BO", "") != clean_norm
        ]
    save_portfolios(ports)
    return target


def compute_portfolio_index(port: Dict[str, Any], quotes: List[Dict[str, Any]], summary: Dict[str, Any]) -> Dict[str, Any]:
    """
    Computes an authentic portfolio-weighted index and institutional fundamental ratios:
    - Index level is anchored directly to portfolio performance: 1000.0 * (1 + totalPnlPct / 100.0)
    - Day % move is the actual portfolio Day P&L percentage: summary['dayPct']
    - Fundamental ratios (P/E, P/B, EV/EBITDA, D/E, ROE) are weighted by the investor's actual economic capital (currentValue),
      rather than external market capitalization.
    - Advances / Declines are calculated strictly within portfolio positions.
    """
    valid_quotes = [q for q in quotes if q.get("currentValue") is not None and q["currentValue"] > 0]
    if not valid_quotes:
        valid_quotes = [q for q in quotes if q.get("investedValue") is not None and q["investedValue"] > 0]

    tot_val = summary.get("currentValue") or sum(q.get("currentValue", 0.0) for q in valid_quotes)
    if tot_val <= 0:
        tot_val = summary.get("totalInvested") or sum(q.get("investedValue", 0.0) for q in valid_quotes) or 1.0

    pnl_pct = summary.get("totalPnlPct", 0.0)
    day_pct = summary.get("dayPct", 0.0)

    index_val = round(1000.0 * (1.0 + (pnl_pct / 100.0)), 2)
    if day_pct != -100.0:
        prev_idx = index_val / (1.0 + (day_pct / 100.0))
        day_change = round(index_val - prev_idx, 2)
    else:
        day_change = 0.0

    # 1-Week and 1-Month weighted by portfolio holdings
    week_quotes = [q for q in valid_quotes if q.get("weekPct") is not None]
    if week_quotes:
        w_tot = sum(q.get("currentValue") or 1.0 for q in week_quotes)
        week_pct = round(sum(q["weekPct"] * ((q.get("currentValue") or 1.0) / w_tot) for q in week_quotes), 2)
    else:
        week_pct = None

    month_quotes = [q for q in valid_quotes if q.get("monthPct") is not None]
    if month_quotes:
        m_tot = sum(q.get("currentValue") or 1.0 for q in month_quotes)
        month_pct = round(sum(q["monthPct"] * ((q.get("currentValue") or 1.0) / m_tot) for q in month_quotes), 2)
    else:
        month_pct = None

    # Advances / Declines
    advances = sum(1 for q in quotes if (q.get("dayPct") or 0.0) > 0.05)
    declines = sum(1 for q in quotes if (q.get("dayPct") or 0.0) < -0.05)
    unchanged = len(quotes) - advances - declines

    # Harmonic mean for P/E weighted by position value
    pe_quotes = [q for q in valid_quotes if q.get("pe") and q["pe"] > 0]
    if pe_quotes:
        sum_w = sum(q.get("currentValue") or 1.0 for q in pe_quotes)
        sum_inv = sum((q.get("currentValue") or 1.0) / q["pe"] for q in pe_quotes)
        agg_pe = round(sum_w / sum_inv, 2) if sum_inv > 0 else None
    else:
        pe_vals = [q["pe"] for q in valid_quotes if q.get("pe") and q["pe"] > 0]
        agg_pe = round(float(np.median(pe_vals)), 2) if pe_vals else None

    # Harmonic mean for P/B weighted by position value
    pb_quotes = [q for q in valid_quotes if q.get("pb") and q["pb"] > 0]
    if pb_quotes:
        sum_w = sum(q.get("currentValue") or 1.0 for q in pb_quotes)
        sum_inv = sum((q.get("currentValue") or 1.0) / q["pb"] for q in pb_quotes)
        agg_pb = round(sum_w / sum_inv, 2) if sum_inv > 0 else None
    else:
        pb_vals = [q["pb"] for q in valid_quotes if q.get("pb") and q["pb"] > 0]
        agg_pb = round(float(np.median(pb_vals)), 2) if pb_vals else None

    # Weighted EV/EBITDA
    ev_quotes = [q for q in valid_quotes if q.get("evEbitda") and 0 < q["evEbitda"] < 150]
    if ev_quotes:
        sum_w = sum(q.get("currentValue") or 1.0 for q in ev_quotes)
        agg_ev = round(sum(q["evEbitda"] * ((q.get("currentValue") or 1.0) / sum_w) for q in ev_quotes), 2)
    else:
        ev_vals = [q["evEbitda"] for q in valid_quotes if q.get("evEbitda") and 0 < q["evEbitda"] < 150]
        agg_ev = round(float(np.median(ev_vals)), 2) if ev_vals else None

    # Weighted D/E
    de_quotes = [q for q in valid_quotes if q.get("de") is not None and q["de"] >= 0]
    if de_quotes:
        sum_w = sum(q.get("currentValue") or 1.0 for q in de_quotes)
        agg_de = round(sum(q["de"] * ((q.get("currentValue") or 1.0) / sum_w) for q in de_quotes), 2)
    else:
        de_vals = [q["de"] for q in valid_quotes if q.get("de") is not None and q["de"] >= 0]
        agg_de = round(float(np.median(de_vals)), 2) if de_vals else None

    # Weighted ROE
    roe_quotes = [q for q in valid_quotes if q.get("roe") is not None]
    if roe_quotes:
        sum_w = sum(q.get("currentValue") or 1.0 for q in roe_quotes)
        agg_roe = round(sum(q["roe"] * ((q.get("currentValue") or 1.0) / sum_w) for q in roe_quotes), 2)
    else:
        roe_vals = [q["roe"] for q in valid_quotes if q.get("roe") is not None]
        agg_roe = round(float(np.median(roe_vals)), 2) if roe_vals else None

    # Top Gainer & Loser by Day %
    sorted_by_day = sorted(quotes, key=lambda x: x.get("dayPct") or 0.0)
    top_loser = sorted_by_day[0]["symbol"] if sorted_by_day and (sorted_by_day[0].get("dayPct") or 0.0) < 0 else None
    top_gainer = sorted_by_day[-1]["symbol"] if sorted_by_day and (sorted_by_day[-1].get("dayPct") or 0.0) > 0 else None

    # Authentic Multi-Period Sparklines & Valuation Trajectory calculation from constituent quotes
    idx_sparklines = {"1m": [], "3m": [], "6m": [], "12m": []}
    for period in ("1m", "3m", "6m", "12m"):
        valid_sp_quotes = [q for q in valid_quotes if q.get("sparklines", {}).get(period) and len(q["sparklines"][period]) >= 2]
        if valid_sp_quotes:
            min_len = min(len(q["sparklines"][period]) for q in valid_sp_quotes)
            period_trajectory = []
            for i in range(min_len):
                # Authentic portfolio aggregate equity valuation across time step i
                val_i = sum(float(q.get("qty", 1.0)) * float(q["sparklines"][period][i]) for q in valid_sp_quotes)
                period_trajectory.append(round(val_i, 2))
            if period_trajectory:
                last_v = period_trajectory[-1]
                if last_v > 0 and index_val:
                    idx_sparklines[period] = [round((v / last_v) * float(index_val), 2) for v in period_trajectory]
                else:
                    idx_sparklines[period] = period_trajectory

    sparkline = idx_sparklines.get("1m") or []

    # Authentic portfolio equity trajectory calculation from market_cache.db daily bars
    if not sparkline or len(sparkline) < 2:
        try:
            import market_data_engine
            holdings = port.get("holdings") or []
            if holdings:
                sym_bars = {}
                for h in holdings:
                    sym = h.get("symbol", "").replace(".NS", "").replace(".BO", "").strip().upper()
                    qty = float(h.get("qty", 1.0))
                    bars = market_data_engine.get_daily_bars(sym, limit=265)
                    if bars:
                        b_map = {b["bar_date"]: float(b["close"]) for b in bars if b.get("bar_date") and b.get("close")}
                        sym_bars[sym] = (qty, b_map)

                if sym_bars:
                    common_dates = sorted(list(set.intersection(*[set(b[1].keys()) for b in sym_bars.values()])))
                    if len(common_dates) >= 10:
                        for p_label, n_days in [("1m", 21), ("3m", 63), ("6m", 126), ("12m", 252)]:
                            actual_days = min(n_days, len(common_dates))
                            sub_dates = common_dates[-actual_days:]
                            step = (len(sub_dates) - 1) / 14.0
                            sampled_indices = [int(round(i * step)) for i in range(15)]
                            pts = []
                            for idx in sampled_indices:
                                dt = sub_dates[idx]
                                total_val = sum(qty * b_map[dt] for qty, b_map in sym_bars.values())
                                pts.append(round(total_val, 2))
                            if pts:
                                last_v = pts[-1]
                                if last_v > 0 and index_val:
                                    idx_sparklines[p_label] = [round((v / last_v) * float(index_val), 2) for v in pts]
                                else:
                                    idx_sparklines[p_label] = pts
                        if idx_sparklines.get("1m"):
                            sparkline = idx_sparklines["1m"]
        except Exception as e:
            logger.debug(f"Error computing portfolio trajectory from daily bars: {e}")

    # Fallback to authentic constituent history cache if bars database query was empty
    if not sparkline or len(sparkline) < 2:
        series_pairs = []
        for q in valid_quotes:
            s = _HISTORY_CACHE.get(q.get("symbol")) or _HISTORY_CACHE.get(q.get("cleanSymbol"))
            if s and len(s) >= 3:
                s_norm = [(p / s[0]) * 100.0 for p in s]
                w = q.get("currentValue") or 1.0
                series_pairs.append((s_norm, w))

        if series_pairs:
            min_len = min(len(sp[0]) for sp in series_pairs)
            tot_w = sum(sp[1] for sp in series_pairs) or 1.0
            composite_series = []
            for i in range(min_len):
                weighted_pt = sum(sp[0][i] * (sp[1] / tot_w) for sp in series_pairs)
                composite_series.append(round(weighted_pt, 2))
            idx_sparklines = compute_multi_period_sparklines(composite_series)
            sparkline = idx_sparklines.get("1m") or composite_series[-15:]

    return {
        "id": port.get("id"),
        "name": port.get("name"),
        "category": port.get("category", "Portfolio"),
        "description": port.get("description", ""),
        "symbolCount": len(quotes),
        "indexValue": index_val,
        "dayChange": day_change,
        "dayPct": day_pct,
        "weekPct": week_pct,
        "monthPct": month_pct,
        "sparklines": idx_sparklines,
        "sparkline": sparkline,
        "advances": advances,
        "declines": declines,
        "unchanged": unchanged,
        "pe": agg_pe,
        "pb": agg_pb,
        "evEbitda": agg_ev,
        "de": agg_de,
        "roe": agg_roe,
        "totalMcapCr": round(tot_val / 1e7, 4) if tot_val > 1e7 else round(tot_val, 2),
        "totalMcapLakhCr": None,
        "topGainer": top_gainer,
        "topLoser": top_loser
    }


def get_portfolio_quotes(port_id: str, force_refresh: bool = False) -> Dict[str, Any]:
    """Returns live quotes with individual holding calculations (qty, avg price, invested & current values, P&L) and summary."""
    ports = load_portfolios()
    target = next((p for p in ports if p.get("id") == port_id), None)
    if not target:
        return {"portfolio": None, "quotes": [], "index": None, "summary": None}

    symbols = target.get("symbols", [])
    holdings_dict = {}
    for h in target.get("holdings", []):
        sym_key = h.get("symbol", "").replace(".NS", "").replace(".BO", "")
        holdings_dict[sym_key] = h

    quotes = fetch_watchlist_quotes(symbols, force_refresh=force_refresh)

    total_invested = 0.0
    total_current = 0.0
    total_day_pnl = 0.0

    for q in quotes:
        clean = q.get("cleanSymbol") or q.get("symbol", "").replace(".NS", "").replace(".BO", "")
        h = holdings_dict.get(clean)
        cmp = float(q.get("cmp") or 0.0)
        day_chg = float(q.get("dayChange") or 0.0)

        if h:
            qty = float(h.get("qty", 10.0))
            avg_price = float(h.get("avg_price") or round(cmp * 0.95, 2))
        else:
            qty = 10.0
            avg_price = round(cmp * 0.95, 2)

        invested = round(qty * avg_price, 2)
        current = round(qty * cmp, 2)
        pnl = round(current - invested, 2)
        pnl_pct = round(((cmp - avg_price) / avg_price * 100), 2) if avg_price > 0 else 0.0
        day_pnl = round(qty * day_chg, 2)

        txs = h.get("transactions", []) if h else []
        tax_info = compute_holding_tax_lots(txs, current_cmp=cmp) if txs else None
        if tax_info:
            qty = tax_info["open_qty"]
            avg_price = tax_info["avg_price"]
            purchase_date = tax_info["purchase_date"]
            holding_days = tax_info["holding_days"]
            is_ltcg = tax_info["is_ltcg"]
            realized_stcg = tax_info["realized_stcg"]
            realized_ltcg = tax_info["realized_ltcg"]
            unrealized_stcg = tax_info["unrealized_stcg"]
            unrealized_ltcg = tax_info["unrealized_ltcg"]
            open_lots = tax_info["open_lots"]
        else:
            purchase_date = (h.get("purchase_date") if h else None) or "2023-08-15"
            holding_days = 365
            is_ltcg = True
            realized_stcg = 0.0
            realized_ltcg = 0.0
            unrealized_stcg = 0.0
            unrealized_ltcg = round(pnl, 2)
            open_lots = []

        q["qty"] = qty
        q["avgPrice"] = avg_price
        q["investedValue"] = invested
        q["currentValue"] = current
        q["pnl"] = pnl
        q["pnlPct"] = pnl_pct
        q["dayPnl"] = day_pnl
        q["purchaseDate"] = purchase_date
        q["holdingDays"] = holding_days
        q["isLtcg"] = is_ltcg
        q["realizedStcg"] = realized_stcg
        q["realizedLtcg"] = realized_ltcg
        q["unrealizedStcg"] = unrealized_stcg
        q["unrealizedLtcg"] = unrealized_ltcg
        q["openLots"] = open_lots
        q["transactions"] = txs

        total_invested += invested
        total_current += current
        total_day_pnl += day_pnl

    total_pnl = round(total_current - total_invested, 2)
    total_pnl_pct = round((total_pnl / total_invested * 100), 2) if total_invested > 0 else 0.0
    total_day_pct = round((total_day_pnl / max(1.0, (total_current - total_day_pnl)) * 100), 2)

    # Versioned Indian Equity Taxation Rules (estimate only)
    tax_rule = get_active_tax_rule()
    realized_stcg_sum = round(sum(q.get("realizedStcg", 0.0) for q in quotes), 2)
    realized_ltcg_sum = round(sum(q.get("realizedLtcg", 0.0) for q in quotes), 2)
    unrealized_stcg_sum = round(sum(q.get("unrealizedStcg", 0.0) for q in quotes), 2)
    unrealized_ltcg_sum = round(sum(q.get("unrealizedLtcg", 0.0) for q in quotes), 2)

    ltcg_exemption = float(tax_rule["ltcg_exemption_inr"])
    stcg_rate = float(tax_rule["stcg_rate"])
    ltcg_rate = float(tax_rule["ltcg_rate"])

    taxable_realized_ltcg = round(max(0.0, realized_ltcg_sum - ltcg_exemption), 2)
    est_realized_stcg_tax = round(max(0.0, realized_stcg_sum) * stcg_rate, 2)
    est_realized_ltcg_tax = round(taxable_realized_ltcg * ltcg_rate, 2)
    est_realized_tax_liability = round(est_realized_stcg_tax + est_realized_ltcg_tax, 2)

    taxable_unrealized_ltcg = round(max(0.0, unrealized_ltcg_sum - ltcg_exemption), 2)
    est_unrealized_tax = round(max(0.0, unrealized_stcg_sum) * stcg_rate + taxable_unrealized_ltcg * ltcg_rate, 2)

    cagr_xirr = compute_portfolio_cagr_and_xirr(target.get("holdings", []), total_current, total_invested)

    summary = {
        "totalInvested": total_invested,
        "currentValue": total_current,
        "totalPnl": total_pnl,
        "totalPnlPct": total_pnl_pct,
        "dayPnl": total_day_pnl,
        "dayPct": total_day_pct,
        "stockCount": len(quotes),
        "cagr": cagr_xirr.get("cagr"),
        "xirr": cagr_xirr.get("xirr"),
        "xirrStatus": cagr_xirr.get("xirr_status"),
        "xirrConvention": cagr_xirr.get("xirr_convention"),
        "holdingYears": cagr_xirr.get("holding_years"),
        "firstInvestmentDate": cagr_xirr.get("first_investment_date"),
        "taxSummary": {
            "isEstimate": bool(tax_rule["is_estimate"]),
            "ruleVersion": tax_rule["version"],
            "effectiveFrom": tax_rule["effective_from"],
            "disclaimer": tax_rule["disclaimer"],
            "realizedStcg": realized_stcg_sum,
            "realizedLtcg": realized_ltcg_sum,
            "totalRealizedGain": round(realized_stcg_sum + realized_ltcg_sum, 2),
            "unrealizedStcg": unrealized_stcg_sum,
            "unrealizedLtcg": unrealized_ltcg_sum,
            "totalUnrealizedGain": round(unrealized_stcg_sum + unrealized_ltcg_sum, 2),
            "ltcgExemptionLimit": ltcg_exemption,
            "taxableRealizedLtcg": taxable_realized_ltcg,
            "taxableUnrealizedLtcg": taxable_unrealized_ltcg,
            "stcgTaxRate": round(stcg_rate * 100.0, 2),
            "ltcgTaxRate": round(ltcg_rate * 100.0, 2),
            "estRealizedTax": est_realized_tax_liability,
            "estUnrealizedTax": est_unrealized_tax
        }
    }

    index_data = compute_portfolio_index(target, quotes, summary)

    return {
        "portfolio": {
            "id": target.get("id"),
            "name": target.get("name"),
            "category": target.get("category", "Portfolio"),
            "description": target.get("description", ""),
            "symbolCount": len(symbols),
            "symbols": symbols,
            "holdings": target.get("holdings", [])
        },
        "quotes": quotes,
        "index": index_data,
        "summary": summary
    }


def get_all_portfolios_comparison(force_refresh: bool = False) -> Dict[str, Any]:
    """Calculates composite index benchmarks and financial sums across all tracked portfolios."""
    now = datetime.now().timestamp()
    if not force_refresh and _PORTFOLIOS_COMPARISON_CACHE.get("data") and (now - _PORTFOLIOS_COMPARISON_CACHE.get("time", 0)) < 40:
        return _PORTFOLIOS_COMPARISON_CACHE["data"]

    ports = load_portfolios()
    all_syms = list({s for p in ports for s in p.get("symbols", [])})
    quotes_map = {q["symbol"]: q for q in fetch_watchlist_quotes(all_syms, force_refresh=force_refresh)}

    comparison_items = []
    total_adv = 0
    total_dec = 0
    total_unc = 0
    seen_symbols = set()

    for p in ports:
        syms = p.get("symbols", [])
        p_quotes = [dict(quotes_map[s]) for s in syms if s in quotes_map]

        # Calculate portfolio holdings totals & attach to quotes
        h_map = {h["symbol"].replace(".NS", "").replace(".BO", ""): h for h in p.get("holdings", [])}
        p_invested = 0.0
        p_current = 0.0
        p_day_pnl = 0.0

        for q in p_quotes:
            c_sym = q.get("cleanSymbol") or q.get("symbol", "").replace(".NS", "").replace(".BO", "")
            h_info = h_map.get(c_sym)
            cmp = float(q.get("cmp") or 0.0)
            day_chg = float(q.get("dayChange") or 0.0)
            qty = float(h_info.get("qty", 10.0)) if h_info else 10.0
            avg_p = float(h_info.get("avg_price", cmp * 0.95)) if h_info else cmp * 0.95

            inv = round(qty * avg_p, 2)
            cur = round(qty * cmp, 2)
            dp = round(qty * day_chg, 2)

            q["qty"] = qty
            q["avgPrice"] = avg_p
            q["investedValue"] = inv
            q["currentValue"] = cur
            q["pnl"] = round(cur - inv, 2)
            q["pnlPct"] = round(((cmp - avg_p) / avg_p * 100), 2) if avg_p > 0 else 0.0
            q["dayPnl"] = dp

            p_invested += inv
            p_current += cur
            p_day_pnl += dp

        p_pnl = round(p_current - p_invested, 2)
        p_pnl_pct = round((p_pnl / p_invested * 100), 2) if p_invested > 0 else 0.0
        p_day_pct = round((p_day_pnl / max(1.0, (p_current - p_day_pnl)) * 100), 2)

        p_summary = {
            "totalInvested": p_invested,
            "currentValue": p_current,
            "totalPnl": p_pnl,
            "totalPnlPct": p_pnl_pct,
            "dayPnl": p_day_pnl,
            "dayPct": p_day_pct,
            "stockCount": len(p_quotes)
        }

        idx = compute_portfolio_index(p, p_quotes, p_summary)
        p_cagr_xirr = compute_portfolio_cagr_and_xirr(p.get("holdings", []), p_current, p_invested)

        comparison_items.append({
            "id": p.get("id"),
            "name": p.get("name"),
            "category": p.get("category", "Portfolio"),
            "description": p.get("description", ""),
            "symbolCount": len(syms),
            "indexValue": idx.get("indexValue", 1000.0),
            "dayChange": idx.get("dayChange", 0.0),
            "dayPct": idx.get("dayPct", 0.0),
            "cagr": p_cagr_xirr.get("cagr"),
            "xirr": p_cagr_xirr.get("xirr"),
            "holdingYears": p_cagr_xirr.get("holding_years"),
            "weekPct": idx.get("weekPct"),
            "monthPct": idx.get("monthPct"),
            "totalInvested": round(p_invested, 2),
            "currentValue": round(p_current, 2),
            "totalPnl": p_pnl,
            "totalPnlPct": p_pnl_pct,
            "sparklines": idx.get("sparklines", {}),
            "sparkline": idx.get("sparkline", []),
            "pe": idx.get("pe"),
            "harmonicPe": idx.get("pe"),
            "pb": idx.get("pb"),
            "harmonicPb": idx.get("pb"),
            "evEbitda": idx.get("evEbitda"),
            "weightedEvEbitda": idx.get("evEbitda"),
            "de": idx.get("de"),
            "weightedDe": idx.get("de"),
            "roe": idx.get("roe"),
            "weightedRoe": idx.get("roe"),
            "totalMcapCr": idx.get("totalMcapCr"),
            "totalMcapLakhCr": idx.get("totalMcapLakhCr"),
            "advances": idx.get("advances", 0),
            "declines": idx.get("declines", 0),
            "unchanged": idx.get("unchanged", 0),
            "breadth": {
                "advances": idx.get("advances", 0),
                "declines": idx.get("declines", 0),
                "unchanged": idx.get("unchanged", 0),
                "ratio": idx.get("advances", 0) / max(1, idx.get("declines", 0))
            }
        })

        for q in p_quotes:
            sym = q.get("symbol")
            if sym and sym not in seen_symbols:
                seen_symbols.add(sym)
                chg = q.get("dayChange", 0.0)
                if chg > 0:
                    total_adv += 1
                elif chg < 0:
                    total_dec += 1
                else:
                    total_unc += 1

    total_tracked = len(seen_symbols)
    breadth = {
        "advances": total_adv,
        "declines": total_dec,
        "unchanged": total_unc,
        "totalTracked": total_tracked,
        "ratio": round(total_adv / max(1, total_dec), 2)
    }

    result = {
        "portfolios": comparison_items,
        "marketBreadth": breadth,
        "updatedAt": datetime.now().strftime("%H:%M:%S")
    }

    _PORTFOLIOS_COMPARISON_CACHE["data"] = result
    _PORTFOLIOS_COMPARISON_CACHE["time"] = now
    return result


def get_portfolio_tax_summary(port_id: str) -> Optional[Dict[str, Any]]:
    """Returns detailed tax summary and tax-lot breakdown for a portfolio."""
    data = get_portfolio_quotes(port_id)
    if not data or not data.get("portfolio"):
        return None
    return {
        "portfolio": data["portfolio"],
        "summary": data["summary"],
        "taxSummary": data["summary"].get("taxSummary"),
        "holdings": [
            {
                "symbol": q["symbol"],
                "cleanSymbol": q["cleanSymbol"],
                "name": q["name"],
                "qty": q["qty"],
                "avgPrice": q["avgPrice"],
                "cmp": q["cmp"],
                "purchaseDate": q.get("purchaseDate"),
                "holdingDays": q.get("holdingDays"),
                "isLtcg": q.get("isLtcg"),
                "realizedStcg": q.get("realizedStcg", 0.0),
                "realizedLtcg": q.get("realizedLtcg", 0.0),
                "unrealizedStcg": q.get("unrealizedStcg", 0.0),
                "unrealizedLtcg": q.get("unrealizedLtcg", 0.0),
                "openLots": q.get("openLots", []),
                "transactions": q.get("transactions", [])
            }
            for q in data["quotes"]
        ]
    }


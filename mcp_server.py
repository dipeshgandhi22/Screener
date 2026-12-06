"""
mcp_server.py - Local stdio MCP Server for Indian Stock Terminal.

Exposes 8 read-only, bounded-payload tools wrapping the terminal's
deterministic service modules over stdio transport.
"""

from __future__ import annotations

import logging
import sqlite3
import sys
from typing import Any, Dict, List, Optional

# Ensure all logging goes to stderr so stdout remains clean for MCP JSON-RPC frames.
logging.basicConfig(
    level=logging.WARNING,
    stream=sys.stderr,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("mcp_server")

try:
    from mcp.server.fastmcp import FastMCP
except ImportError:
    from mcp.server.mcpserver import MCPServer as FastMCP

import app_paths  # noqa: F401 - ensures DATA_DIR is resolved on import
import breadth_service
import db
import deals_service
import filings_service
import market_data_engine
import portfolio_service
import quote_service
import results_service
import rsi_service
import watchlist_service

MAX_TOOL_LIMIT = 30

mcp = FastMCP("IndianStockTerminal")

_DB_INITIALIZED = False


def _ensure_db_initialized() -> None:
    """Initialize SQLite WAL databases if they have not been initialized yet."""
    global _DB_INITIALIZED
    if _DB_INITIALIZED:
        return
    try:
        db.init_db()
        market_data_engine.init_db()
        deals_service.init_db()
        _DB_INITIALIZED = True
    except Exception as exc:
        logger.warning("Database initialization warning: %s", exc)


def _clamp_limit(limit: Optional[int], default: int = 15) -> int:
    """Clamp requested item count strictly into [1, 30] to bound context size."""
    if limit is None:
        return min(max(1, default), MAX_TOOL_LIMIT)
    try:
        val = int(limit)
    except (TypeError, ValueError):
        val = default
    return min(max(1, val), MAX_TOOL_LIMIT)


@mcp.tool()
def get_stock_snapshot(symbol: str, fetch_live: bool = False) -> Dict[str, Any]:
    """Get a compact price, day-change, and symbol metadata snapshot for an Indian stock."""
    _ensure_db_initialized()
    sym_clean = (symbol or "").strip().upper()
    if not sym_clean:
        return {"error": "symbol is required"}

    price_info = quote_service.get_canonical_price_info(sym_clean, fetch_network=False)
    live_extra: Dict[str, Any] = {}
    if fetch_live or not price_info.get("cmp"):
        try:
            q = quote_service.get_live_quote(sym_clean)
            if isinstance(q, dict) and not q.get("error"):
                live_extra = q
        except Exception as exc:
            logger.debug("get_live_quote failed for %s: %s", sym_clean, exc)

    meta: Dict[str, Any] = {}
    try:
        base_sym = sym_clean.replace(".NS", "").replace(".BO", "")
        with db.get_db_connection() as conn:
            row = conn.execute(
                "SELECT symbol, company_name, segment, sector, industry FROM symbols WHERE symbol IN (?, ?) LIMIT 1",
                (sym_clean, base_sym),
            ).fetchone()
            if row:
                meta = dict(row)
    except Exception as exc:
        logger.debug("symbols lookup failed for %s: %s", sym_clean, exc)

    market_status = {}
    try:
        ms = quote_service.get_market_status()
        if isinstance(ms, dict):
            market_status = {
                "is_open": ms.get("is_open"),
                "status": (
                    ms.get("session_label")
                    or ms.get("session")
                    or ms.get("status")
                    or ms.get("label")
                ),
            }
    except Exception:
        pass

    return {
        "symbol": price_info.get("symbol") or sym_clean,
        "company_name": meta.get("company_name") or live_extra.get("name"),
        "sector": meta.get("sector"),
        "segment": meta.get("segment"),
        "cmp": price_info.get("cmp") or live_extra.get("cmp"),
        "prev_close": price_info.get("prev_close") or live_extra.get("prev_close"),
        "change": price_info.get("change") if price_info.get("cmp") else live_extra.get("change"),
        "change_pct": price_info.get("change_pct") if price_info.get("cmp") else live_extra.get("change_pct"),
        "day_high": live_extra.get("day_high"),
        "day_low": live_extra.get("day_low"),
        "volume": live_extra.get("volume"),
        "market_status": market_status,
    }


@mcp.tool()
def get_quarterly_results(
    symbol: Optional[str] = None,
    sector: Optional[str] = None,
    quarter: Optional[str] = None,
    limit: int = 15,
) -> Dict[str, Any]:
    """Get bounded quarterly financial results from the local terminal database."""
    _ensure_db_initialized()
    bounded = _clamp_limit(limit, default=15)
    try:
        payload = results_service.get_all_listed_quarterly_results(
            quarter=quarter,
            sector=sector,
            search=symbol,
            page=1,
            page_size=bounded,
        )
        rows = payload.get("data") or []
        compact_rows = [
            {
                "symbol": r.get("symbol"),
                "company_name": r.get("company_name"),
                "sector": r.get("sector"),
                "quarter": r.get("quarter_label"),
                "filing_date": r.get("filing_date"),
                "revenue_cr": r.get("revenue_cr"),
                "revenue_yoy_pct": r.get("revenue_yoy_pct"),
                "pat_cr": r.get("pat_cr"),
                "pat_yoy_pct": r.get("pat_yoy_pct"),
                "eps": r.get("eps"),
                "cmp": r.get("cmp"),
                "day_pct": r.get("day_pct"),
            }
            for r in rows[:bounded]
        ]
        meta = payload.get("meta") or {}
        return {
            "total": meta.get("total", len(compact_rows)),
            "count": len(compact_rows),
            "limit": bounded,
            "results": compact_rows,
        }
    except sqlite3.OperationalError:
        # Fallback for fresh db.init_db() schema without legacy results_service columns
        conditions = ["1=1"]
        params: List[Any] = []
        if quarter and quarter != "ALL":
            conditions.append("q.quarter_label = ?")
            params.append(quarter)
        if sector and sector != "ALL":
            conditions.append("s.sector = ?")
            params.append(sector)
        if symbol and symbol.strip():
            s_term = f"%{symbol.strip().upper()}%"
            conditions.append("(q.symbol LIKE ? OR q.company_name LIKE ?)")
            params.extend([s_term, s_term])
        where_sql = " AND ".join(conditions)
        with db.get_db_connection() as conn:
            total = conn.execute(
                f"SELECT COUNT(*) FROM quarterly_results q LEFT JOIN symbols s ON q.symbol = s.symbol WHERE {where_sql}",
                params,
            ).fetchone()[0]
            rows = conn.execute(
                f"""
                SELECT q.symbol, COALESCE(q.company_name, q.symbol) AS company_name,
                       COALESCE(s.sector, 'Other') AS sector, q.quarter_label AS quarter,
                       q.filing_date, q.revenue_cr, q.revenue_yoy_pct,
                       q.pat_cr, q.pat_yoy_pct, q.eps,
                       t.close AS cmp
                FROM quarterly_results q
                LEFT JOIN symbols s ON q.symbol = s.symbol
                LEFT JOIN technical_snapshot t ON q.symbol = t.symbol
                WHERE {where_sql}
                ORDER BY q.filing_date DESC, q.id DESC
                LIMIT ?
                """,
                params + [bounded],
            ).fetchall()
        compact_rows = [dict(r) for r in rows]
        return {
            "total": total,
            "count": len(compact_rows),
            "limit": bounded,
            "results": compact_rows,
        }


@mcp.tool()
def get_recent_filings(
    symbol: Optional[str] = None,
    exchange: Optional[str] = None,
    days_back: int = 3,
    limit: int = 15,
) -> Dict[str, Any]:
    """Get recent corporate filings/announcements (exchange-wide or for a symbol), bounded to <= 30."""
    _ensure_db_initialized()
    bounded = _clamp_limit(limit, default=15)
    try:
        if symbol and symbol.strip():
            items = filings_service.get_symbol_filings(symbol.strip().upper())
        else:
            items = filings_service.get_all_filings(days_back=max(1, min(int(days_back), 30)), exchange=exchange)
    except Exception as exc:
        logger.warning("get_recent_filings error: %s", exc)
        items = []

    compact = [
        {
            "symbol": f.get("symbol"),
            "company_name": f.get("companyName") or f.get("company_name") or f.get("company"),
            "exchange": f.get("exchange"),
            "date": f.get("dateTime") or f.get("date") or f.get("broadcast_time"),
            "subject": f.get("headline") or f.get("subject") or f.get("desc") or f.get("category"),
            "attachment_url": f.get("attachmentUrl") or f.get("attachment_url") or f.get("attchmntFile"),
        }
        for f in (items or [])[:bounded]
    ]
    return {
        "count": len(compact),
        "limit": bounded,
        "filings": compact,
    }


@mcp.tool()
def screen_rs_leaders(
    universe: str = "ALL_NSE_EQ",
    sector: Optional[str] = None,
    quadrant: Optional[str] = None,
    limit: int = 20,
) -> Dict[str, Any]:
    """Screen top Relative Strength (RSI) leaders for a universe, optionally filtered by sector and/or quadrant."""
    _ensure_db_initialized()
    bounded = _clamp_limit(limit, default=20)
    data = rsi_service.get_rsi_summary(universe=universe)

    stocks: List[Dict[str, Any]] = data.get("stocks") or []
    if sector and sector.strip():
        sec_l = sector.strip().lower()
        stocks = [s for s in stocks if sec_l in str(s.get("sector") or "").lower()]
    if quadrant and quadrant.strip():
        quad_l = quadrant.strip().lower()
        stocks = [
            s for s in stocks
            if quad_l in str(s.get("quadrant_label") or "").lower()
            or quad_l in str(s.get("stance") or "").lower()
        ]

    stocks_sorted = sorted(
        stocks,
        key=lambda x: (x.get("rsi_spread") if x.get("rsi_spread") is not None else -9999.0),
        reverse=True,
    )
    leaders = [
        {
            "symbol": s.get("symbol"),
            "company_name": s.get("company_name") or s.get("name"),
            "sector": s.get("sector"),
            "cmp": s.get("cmp"),
            "rsi": s.get("rsi") if s.get("rsi") is not None else s.get("rsi_14"),
            "rsi_spread": s.get("rsi_spread"),
            "quadrant": s.get("quadrant_label") or s.get("stance"),
        }
        for s in stocks_sorted[:bounded]
    ]
    return {
        "universe": universe,
        "empty": bool(data.get("empty")),
        "syncing": bool(data.get("syncing")),
        "message": data.get("message"),
        "benchmark": data.get("benchmark"),
        "summary": data.get("summary"),
        "count": len(leaders),
        "limit": bounded,
        "leaders": leaders,
    }


@mcp.tool()
def get_market_breadth(universe: str = "ALL_NSE_EQ", limit: int = 15) -> Dict[str, Any]:
    """Get compact market breadth summary, sector 40W EMA rankings, and scanner counts."""
    _ensure_db_initialized()
    bounded = _clamp_limit(limit, default=15)
    data = breadth_service.get_market_breadth_data(universe=universe)

    scanners_raw = data.get("scanners") or {}
    scanner_counts = {
        k: {
            "name": v.get("name"),
            "count": v.get("count", 0),
        }
        for k, v in scanners_raw.items()
        if isinstance(v, dict)
    }

    sector_rankings = (data.get("sector_40w_rankings") or data.get("sectors") or [])[:bounded]

    return {
        "universe": data.get("universe", universe),
        "empty": bool(data.get("empty")),
        "syncing": bool(data.get("syncing")),
        "message": data.get("message"),
        "updated_at": data.get("updated_at"),
        "summary": data.get("summary"),
        "scanner_counts": scanner_counts,
        "sector_rankings": sector_rankings,
        "limit": bounded,
    }


@mcp.tool()
def get_bulk_block_deals(
    symbol: Optional[str] = None,
    deal_type: str = "ALL",
    exchange: str = "ALL",
    tracked_only: bool = False,
    limit: int = 20,
) -> Dict[str, Any]:
    """Get recent bulk/block deals from SQLite, optionally filtered by symbol, exchange, or tracked investors."""
    _ensure_db_initialized()
    bounded = _clamp_limit(limit, default=20)
    rows = deals_service.get_market_deals_filtered(
        exchange=exchange,
        deal_type=deal_type,
        tracked_only=tracked_only,
        search=symbol or "",
        limit=bounded,
        sync_live=False,
    )
    compact = [
        {
            "date": r.get("iso_date") or r.get("date"),
            "exchange": r.get("exchange"),
            "deal_type": r.get("deal_type"),
            "symbol": r.get("symbol"),
            "security_name": r.get("security_name"),
            "client_name": r.get("client_name"),
            "buy_sell": r.get("buy_sell"),
            "quantity": r.get("quantity"),
            "price": r.get("price"),
            "value_cr": r.get("value_cr"),
            "is_tracked": bool(r.get("is_tracked")),
            "tracked_entity_name": r.get("tracked_entity_name"),
        }
        for r in rows[:bounded]
    ]
    return {
        "count": len(compact),
        "limit": bounded,
        "deals": compact,
    }


@mcp.tool()
def get_watchlist(
    watchlist_id: Optional[str] = None,
    include_quotes: bool = False,
    limit: int = 30,
) -> Dict[str, Any]:
    """Get user watchlists (and optionally bounded live quotes for a watchlist)."""
    _ensure_db_initialized()
    bounded = _clamp_limit(limit, default=30)
    lists = watchlist_service.get_all_watchlists_meta()

    if watchlist_id:
        target_l = watchlist_id.strip().lower()
        lists = [
            w for w in lists
            if str(w.get("id", "")).lower() == target_l or str(w.get("name", "")).lower() == target_l
        ]

    out = []
    for wl in lists[:bounded]:
        syms = (wl.get("symbols") or [])[:bounded]
        entry: Dict[str, Any] = {
            "id": wl.get("id"),
            "name": wl.get("name"),
            "symbol_count": wl.get("symbolCount", len(wl.get("symbols") or [])),
            "symbols": syms,
        }
        if include_quotes and syms:
            try:
                quotes = watchlist_service.fetch_watchlist_quotes(syms)
                entry["quotes"] = [
                    {
                        "symbol": q.get("cleanSymbol") or q.get("symbol"),
                        "cmp": q.get("cmp"),
                        "day_change_pct": q.get("dayChangePct") if q.get("dayChangePct") is not None else q.get("dayPct"),
                    }
                    for q in quotes[:bounded]
                ]
            except Exception as exc:
                logger.debug("fetch_watchlist_quotes failed: %s", exc)
                entry["quotes"] = []
        out.append(entry)

    return {
        "count": len(out),
        "limit": bounded,
        "watchlists": out,
    }


@mcp.tool()
def get_portfolio_summary(
    portfolio_id: Optional[str] = None,
    include_quotes: bool = False,
    limit: int = 30,
) -> Dict[str, Any]:
    """Get user portfolios summary (and optionally bounded live holdings valuations)."""
    _ensure_db_initialized()
    bounded = _clamp_limit(limit, default=30)
    ports = portfolio_service.get_all_portfolios_meta()

    if portfolio_id:
        target_l = portfolio_id.strip().lower()
        ports = [
            p for p in ports
            if str(p.get("id", "")).lower() == target_l or str(p.get("name", "")).lower() == target_l
        ]

    out = []
    for p in ports[:bounded]:
        compact_holdings = [
            {
                "symbol": h.get("symbol"),
                "qty": h.get("qty"),
                "avg_price": h.get("avg_price") if h.get("avg_price") is not None else h.get("avgPrice"),
            }
            for h in (p.get("holdings") or [])[:bounded]
        ]
        entry: Dict[str, Any] = {
            "id": p.get("id"),
            "name": p.get("name"),
            "symbol_count": p.get("symbolCount", len(p.get("symbols") or [])),
            "symbols": (p.get("symbols") or [])[:bounded],
            "holdings": compact_holdings,
        }
        if include_quotes and p.get("id"):
            try:
                pq = portfolio_service.get_portfolio_quotes(p["id"])
                entry["summary"] = pq.get("summary")
                entry["quotes"] = [
                    {
                        "symbol": q.get("cleanSymbol") or q.get("symbol"),
                        "cmp": q.get("cmp"),
                        "qty": q.get("qty"),
                        "avg_price": q.get("avg_price") if q.get("avg_price") is not None else q.get("avgPrice"),
                        "current_value": q.get("current_value") if q.get("current_value") is not None else q.get("currentValue"),
                        "pnl": q.get("pnl"),
                        "pnl_pct": q.get("pnl_pct") if q.get("pnl_pct") is not None else q.get("pnlPct"),
                    }
                    for q in (pq.get("quotes") or [])[:bounded]
                ]
            except Exception as exc:
                logger.debug("get_portfolio_quotes failed: %s", exc)
        out.append(entry)

    return {
        "count": len(out),
        "limit": bounded,
        "portfolios": out,
    }


def main() -> None:
    _ensure_db_initialized()
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()

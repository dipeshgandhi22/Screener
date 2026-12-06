
"""
Indian Stock Screener - FastAPI Web Server
Serves REST API and modern open-source financial terminal for Indian equities.
"""

import os
import sys
import json
import time
import signal
import logging
import threading
from datetime import datetime
from typing import Optional, List, Dict, Any
from fastapi import FastAPI, Query, HTTPException, BackgroundTasks, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, JSONResponse
import yfinance as yf
import system_service
import user_prefs

logger = logging.getLogger("main")


def build_freshness_meta(
    source: str,
    as_of: Optional[str] = None,
    freshness: str = "unknown",
    warnings: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Builds a standardized API freshness & provenance metadata block."""
    return {
        "source": source,
        "as_of": as_of,
        "fetched_at": datetime.now().isoformat(),
        "freshness": freshness,
        "warnings": list(warnings or []),
    }

from aliases import POPULAR_INDIAN_STOCKS
from search_service import search_stocks
from data_service import (
    get_stock_details,
    get_chart_data,
    get_peer_comparison_data,
    normalize_symbol,
    resolve_peer_symbol,
    flush_data_cache,
)
from watchlist_service import (
    get_all_watchlists_meta,
    create_watchlist,
    update_watchlist,
    delete_watchlist,
    add_symbol_to_watchlist,
    remove_symbol_from_watchlist,
    fetch_watchlist_quotes,
    load_watchlists,
    compute_watchlist_index,
    get_all_watchlists_comparison,
    reorder_watchlists,
)
import portfolio_service
from filings_service import (
    get_all_filings,
    get_watchlist_filings,
    get_symbol_filings,
)
from deals_service import (
    get_deals_for_symbol,
    get_recent_market_deals,
    get_market_deals_filtered,
    get_tracked_entity_trades,
    get_tracked_entities,
    add_tracked_entity,
    remove_tracked_entity,
    sync_exchange_deals,
    get_deals_summary_stats,
    backfill_historical_exchange_deals,
    get_deal_coverage_summary,
)
from results_service import (
    get_recent_results_widgets,
    extract_widget_for_stock,
    query_results_screener,
    init_results_db,
    get_all_listed_quarterly_results,
)
import breadth_service
import rsi_service
from index_service import (
    get_index_ticker_data,
    get_all_indices_tracker_data,
    get_index_detail_page_data,
    get_index_breadth_summary,
)
from quote_service import (
    get_market_status,
    is_indian_market_open,
    get_live_quote,
    get_live_quotes_batch,
    flush_quote_cache,
    set_special_session_override,
    get_snapshot_version,
    get_all_cached_quotes_dict,
    get_index_snapshot,
    get_exchange_movers_snapshot,
    refresh_exchange_universe_snapshot,
)
from pydantic import BaseModel
from contextlib import asynccontextmanager
from fastapi.responses import StreamingResponse
import asyncio

class AddEntityRequest(BaseModel):
    name: str
    category: Optional[str] = "Super Investor"
    description: Optional[str] = ""

from app_paths import get_bundle_path, get_data_path

BASE_DIR = str(get_bundle_path(""))
STATIC_DIR = str(get_bundle_path("static"))

_MARKET_LOOP_RUNNING = True

async def _realtime_market_loop():
    logger.info("Starting investor market synchronization background loop (15-minute interval).")
    eod_done_date = None
    loop = asyncio.get_running_loop()

    # Initial snapshot warmup & market data reconciliation if behind
    try:
        import sync_pipeline
        if sync_pipeline.get_bootstrap_status().get("state") == "running":
            logger.info("Skipping startup reconciliation while first-run bootstrap is running.")
        else:
            import market_data_engine
            last_sync = market_data_engine.get_last_synced_trading_date()
            expected = market_data_engine.get_latest_expected_trading_date()
            if not last_sync or last_sync < expected:
                logger.info(f"Startup reconciliation needed: {last_sync} < {expected}")
                await loop.run_in_executor(None, market_data_engine.reconcile_market_data_if_needed)
    except Exception as e:
        logger.debug(f"Initial market data reconciliation: {e}")

    try:
        import overview_visuals_service
        await loop.run_in_executor(None, overview_visuals_service.sync_eod_sector_movements, False)
    except Exception as e:
        logger.debug(f"Initial sector movement sync: {e}")

    try:
        await loop.run_in_executor(None, refresh_exchange_universe_snapshot)
    except Exception as e:
        logger.debug(f"Initial universe snapshot refresh: {e}")

    while _MARKET_LOOP_RUNNING:
        try:
            from zoneinfo import ZoneInfo
            mkt_status = get_market_status()
            now_dt = datetime.now(ZoneInfo("Asia/Kolkata"))
            today_str = now_dt.strftime("%Y-%m-%d")

            if mkt_status["is_open"]:
                eod_done_date = None
                await loop.run_in_executor(None, refresh_exchange_universe_snapshot)
                # Investor-grade 15-minute cadence during active market hours
                await asyncio.sleep(900.0)
            else:
                # EOD pass executes once per day strictly after 16:00 IST
                if now_dt.hour >= 16 and eod_done_date != today_str:
                    logger.info("Executing EOD reconciliation pass (post-16:00 IST).")
                    await loop.run_in_executor(None, refresh_exchange_universe_snapshot)
                    try:
                        import sync_pipeline
                        if sync_pipeline.get_bootstrap_status().get("state") != "running":
                            import market_data_engine
                            await loop.run_in_executor(None, market_data_engine.reconcile_market_data_if_needed)
                    except Exception as e:
                        logger.debug(f"EOD market data reconciliation: {e}")
                    try:
                        import overview_visuals_service
                        await loop.run_in_executor(None, overview_visuals_service.sync_eod_sector_movements, True)
                    except Exception as e:
                        logger.debug(f"EOD sector movement sync: {e}")
                    eod_done_date = today_str
                await asyncio.sleep(60.0)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.debug(f"Error in _realtime_market_loop: {e}")
            await asyncio.sleep(30.0)

@asynccontextmanager
async def lifespan(app: FastAPI):
    global _MARKET_LOOP_RUNNING
    try:
        system_service.configure_file_logging()
        system_service.install_excepthook()
    except Exception as e:
        logger.warning(f"Startup logging initialization warning: {e}")

    try:
        import db
        db.init_db()
        import market_data_engine
        market_data_engine.init_db()
        import sync_pipeline
        if sync_pipeline.is_database_empty():
            sync_pipeline.start_bootstrap_async()
        else:
            sync_pipeline.mark_bootstrap_ready()
    except Exception as e:
        logger.warning(f"Startup DB/bootstrap initialization warning: {e}")

    _MARKET_LOOP_RUNNING = True
    bg_task = asyncio.create_task(_realtime_market_loop())
    yield
    _MARKET_LOOP_RUNNING = False
    bg_task.cancel()
    try:
        await bg_task
    except asyncio.CancelledError:
        pass

app = FastAPI(
    title="Indian Stock Screener",
    description="Stock market screener application for Indian Equities powered directly by yfinance",
    version=system_service.get_version(),
    lifespan=lifespan
)


@app.exception_handler(Exception)
async def global_unhandled_exception_handler(request: Request, exc: Exception):
    """Log unhandled route exceptions safely without leaking user home paths."""
    system_service.record_crash(exc, context=f"{request.method} {request.url.path}")
    return JSONResponse(
        status_code=500,
        content={
            "detail": "Internal server error",
            "diagnostics_available": True,
        },
    )

# CORS middleware for personal/local access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
def health_check():
    return {"status": "ok", "service": "Indian Stock Screener"}


@app.get("/api/popular")
def get_popular():
    """Returns curated popular Indian stocks across key sectors."""
    return POPULAR_INDIAN_STOCKS


@app.get("/api/index-ticker")
def get_index_ticker(index: str = Query("NIFTY", description="NIFTY or SENSEX")):
    """
    Returns live benchmark index quote and constituent stocks for real-time header ticker.
    """
    return get_index_ticker_data(index)


@app.get("/api/indices")
@app.get("/api/indices/tracker")
def get_indices_tracker(force_refresh: bool = Query(False, description="Bypass cache and fetch latest")):
    """
    Returns comprehensive index tracker across all NSE & BSE indices:
    CMP, Day Change %, 1-Week %, 1-Month %, 1-Year %, Index P/E, Total Market Cap.
    """
    return get_all_indices_tracker_data(force_refresh=force_refresh)


@app.get("/api/indices/{index_sym}/detail")
def get_index_detail(index_sym: str, force_refresh: bool = Query(False, description="Bypass cache")):
    """
    Returns complete dataset for dedicated Index Detail Page:
    - Index level, points move, 1W %, 1M %, 1Y %, 52W Range, multi-period sparklines
    - Advance / Decline market breadth
    - Composite fundamental multiples (Harmonic P/E, P/B, weighted EV/EBITDA, D/E, ROE, Mcap)
    - Full constituent stocks screener table with multi-period sparklines
    """
    clean = index_sym
    if not clean.startswith("^") and clean in ["NSEI", "BSESN", "NSEBANK", "CNXIT", "CNXPHARMA", "CNXAUTO"]:
        clean = f"^{clean}"
    return get_index_detail_page_data(clean, force_refresh=force_refresh)


@app.get("/api/index/{index_sym}")
@app.get("/api/index/{index_sym}/detail")
def get_index_alias(index_sym: str, force_refresh: bool = Query(False, description="Bypass cache")):
    clean = index_sym
    if not clean.startswith("^") and clean in ["NSEI", "BSESN", "NSEBANK", "CNXIT", "CNXPHARMA", "CNXAUTO"]:
        clean = f"^{clean}"
    return get_index_detail_page_data(clean, force_refresh=force_refresh)


@app.get("/api/search")
def search(q: str = Query("", description="Company name, brand, or NSE/BSE ticker")):
    """
    Autocomplete search endpoint:
    Searches 2,618+ NSE stocks + Indian aliases + live Yahoo Finance Indian equities.
    """
    results = search_stocks(q, limit=10)
    return results


@app.get("/api/market-status")
def api_market_status():
    """
    Returns live Indian stock market session status (NSE & BSE) in IST:
    is_open, session, label, time_ist, date_ist, and next event.
    """
    return get_market_status()


@app.post("/api/market-status/override")
def api_set_market_override(enabled: Optional[bool] = Query(None)):
    """
    Allows setting manual override for market open status (e.g. for Muhurat trading sessions).
    Pass enabled=true to force OPEN, false to force CLOSED, or omit to revert to schedule.
    """
    set_special_session_override(enabled)
    return get_market_status()


@app.get("/api/quote/{symbol}")
def api_live_quote(symbol: str, force: bool = Query(False, description="Bypass in-memory cache")):
    """
    Ultra-fast real-time quote for single stock/index (CMP, Change, %, High/Low, Volume).
    """
    try:
        res = get_live_quote(symbol, force_refresh=force)
        if isinstance(res, dict) and "meta" not in res:
            res["meta"] = build_freshness_meta(
                source="quote_service",
                as_of=res.get("timestamp") or res.get("as_of"),
                freshness=res.get("freshness", "live" if res.get("cmp") else "unavailable"),
            )
        return res
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


class BatchQuotesPayload(BaseModel):
    symbols: List[str]
    force: bool = False


@app.get("/api/quotes/batch")
def api_live_quotes_batch(
    symbols: str = Query(..., description="Comma-separated list of symbols (up to 100)"),
    force: bool = Query(False, description="Bypass in-memory cache")
):
    """
    High-efficiency batch quote endpoint for watchlists, portfolio, and active screener views.
    """
    sym_list = [s.strip() for s in symbols.split(",") if s.strip()]
    if not sym_list:
        return {"quotes": {}, "count": 0, "market_status": get_market_status()}
    try:
        return get_live_quotes_batch(sym_list, force_refresh=force)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/quotes/batch")
def api_live_quotes_batch_post(payload: BatchQuotesPayload):
    """
    High-efficiency POST batch quote endpoint for lazy quotes fetching (up to 100 symbols).
    """
    sym_list = [s.strip() for s in payload.symbols if s.strip()]
    if not sym_list:
        return {"quotes": {}, "count": 0, "market_status": get_market_status()}
    try:
        return get_live_quotes_batch(sym_list, force_refresh=payload.force)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/quotes/flush")
@app.get("/api/quotes/flush")
def flush_quotes_endpoint(symbol: Optional[str] = Query(None, description="Optional single symbol to flush, or all if omitted")):
    """
    Auto-flushes procurement caches for stock prices and details to guarantee zero stale price quotes.
    """
    try:
        q_count = flush_quote_cache(symbol)
        d_count = flush_data_cache(symbol)
        return {
            "status": "success",
            "message": f"Successfully flushed {q_count} quote entries and {d_count} stock details entries",
            "flushed_quotes": q_count,
            "flushed_details": d_count,
            "symbol": symbol or "ALL"
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/stock/{symbol}")
def get_stock(symbol: str, force_refresh: bool = Query(False, description="Bypass cache and fetch fresh live quotes")):
    """
    Fetches full Screener dataset for the specified Indian stock symbol.
    """
    try:
        data = get_stock_details(symbol, force_refresh=force_refresh)
        return data
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to fetch stock details: {str(e)}")


@app.get("/api/chart/{symbol}")
def get_chart(symbol: str, period: str = Query("1y", description="Timeframe: 1mo, 3mo, 6mo, 1y, 3y, 5y, max")):
    """
    Returns historical price chart data with 50-DMA, 200-DMA, and Volume.
    """
    try:
        chart_data = get_chart_data(symbol, period=period)
        return chart_data
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to fetch chart data: {str(e)}")


@app.get("/api/peers/{symbol}")
def get_peers(symbol: str, peers: Optional[str] = Query(None, description="Comma-separated peer symbols")):
    """
    Returns comparative table metrics for peers.
    """
    try:
        norm = resolve_peer_symbol(symbol)
        if peers:
            peer_list = [resolve_peer_symbol(p.strip()) for p in peers.split(",") if p.strip()]
        else:
            stock_data = get_stock_details(norm)
            peer_list = stock_data.get("peer_symbols", [])

        # Include the current stock in comparison as first row
        full_list = [norm] + [p for p in peer_list if p.upper() != norm.upper()]
        peers_data = get_peer_comparison_data(full_list)
        return peers_data
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to fetch peers: {str(e)}")


@app.get("/api/resolve-peer")
def resolve_peer(q: str = Query("", description="Company name or ticker")):
    """Resolves any typed peer to an Indian ticker."""
    resolved = resolve_peer_symbol(q)
    return {"symbol": resolved, "query": q}


# ==========================================
# WATCHLIST API ENDPOINTS
# ==========================================

class CreateWatchlistRequest(BaseModel):
    name: str
    category: Optional[str] = "Custom"
    description: Optional[str] = ""
    symbols: Optional[List[str]] = []


class UpdateWatchlistRequest(BaseModel):
    name: Optional[str] = None
    category: Optional[str] = None
    description: Optional[str] = None
    symbols: Optional[List[str]] = None


class AddSymbolRequest(BaseModel):
    symbol: str
    qty: Optional[float] = 10.0
    avg_price: Optional[float] = None


class UpdateHoldingRequest(BaseModel):
    symbol: str
    qty: float
    avg_price: float


class AddTransactionRequest(BaseModel):
    symbol: str
    type: str = "BUY"
    qty: float
    price: float
    date: Optional[str] = None
    notes: Optional[str] = ""


class ReorderWatchlistsRequest(BaseModel):
    order: List[str]


@app.get("/api/watchlists")
def list_watchlists():
    """Returns list of user watchlists metadata."""
    return get_all_watchlists_meta()


@app.put("/api/watchlists/reorder")
def reorder_all_watchlists(payload: ReorderWatchlistsRequest):
    """Reorders user watchlists according to provided list of IDs."""
    success = reorder_watchlists(payload.order)
    if not success:
        raise HTTPException(status_code=500, detail="Failed to reorder watchlists")
    return {"status": "ok", "order": payload.order}


@app.post("/api/watchlists")
def new_watchlist(payload: CreateWatchlistRequest):
    """Creates a new user watchlist."""
    created = create_watchlist(
        name=payload.name,
        category=payload.category or "Custom",
        description=payload.description or "",
        symbols=payload.symbols or []
    )
    return created


@app.put("/api/watchlists/{wl_id}")
def edit_watchlist(wl_id: str, payload: UpdateWatchlistRequest):
    """Updates a watchlist name, category, or symbols."""
    updated = update_watchlist(
        wl_id=wl_id,
        name=payload.name,
        category=payload.category,
        description=payload.description,
        symbols=payload.symbols
    )
    if not updated:
        raise HTTPException(status_code=404, detail="Watchlist not found")
    return updated


@app.delete("/api/watchlists/{wl_id}")
def remove_watchlist(wl_id: str):
    """Deletes a watchlist."""
    success = delete_watchlist(wl_id)
    if not success:
        raise HTTPException(status_code=404, detail="Watchlist not found")
    return {"status": "deleted", "id": wl_id}


@app.get("/api/watchlists/comparison")
def get_watchlists_comparison_data(force_refresh: bool = Query(False, description="Bypass cache and recalculate")):
    """Returns comparative metrics, synthetic index levels, and sparklines across all saved watchlists."""
    return get_all_watchlists_comparison(force_refresh=force_refresh)


# ==========================================
# PORTFOLIOS MANAGEMENT ENDPOINTS
# ==========================================
@app.get("/api/portfolios")
def list_portfolios():
    """Returns list of user portfolios metadata."""
    return portfolio_service.get_all_portfolios_meta()


@app.put("/api/portfolios/reorder")
def reorder_all_portfolios(payload: ReorderWatchlistsRequest):
    """Reorders user portfolios according to provided list of IDs."""
    reordered = portfolio_service.reorder_portfolios(payload.order)
    return {"status": "ok", "order": payload.order}


@app.post("/api/portfolios")
def new_portfolio(payload: CreateWatchlistRequest):
    """Creates a new user portfolio."""
    created = portfolio_service.create_portfolio(
        name=payload.name,
        category=payload.category or "Portfolio",
        description=payload.description or "",
        symbols=payload.symbols or []
    )
    return created


@app.put("/api/portfolios/{port_id}")
def edit_portfolio(port_id: str, payload: UpdateWatchlistRequest):
    """Updates a portfolio name, category, or symbols."""
    updated = portfolio_service.update_portfolio(
        port_id=port_id,
        name=payload.name,
        category=payload.category,
        description=payload.description,
        symbols=payload.symbols
    )
    if not updated:
        raise HTTPException(status_code=404, detail="Portfolio not found")
    return updated


@app.delete("/api/portfolios/{port_id}")
def remove_portfolio(port_id: str):
    """Deletes a portfolio."""
    success = portfolio_service.delete_portfolio(port_id)
    if not success:
        raise HTTPException(status_code=404, detail="Portfolio not found")
    return {"status": "deleted", "id": port_id}


@app.get("/api/portfolios/comparison")
def get_portfolios_comparison_data(force_refresh: bool = Query(False, description="Bypass cache and recalculate")):
    """Returns comparative metrics, synthetic index levels, and sparklines across all saved portfolios."""
    return portfolio_service.get_all_portfolios_comparison(force_refresh=force_refresh)


@app.get("/api/portfolios/{port_id}/quotes")
def get_portfolio_quotes_endpoint(port_id: str, force_refresh: bool = Query(False, description="Bypass cache and fetch fresh quotes")):
    """Fetches real-time price quotes and fundamental metrics for all stocks in this portfolio."""
    data = portfolio_service.get_portfolio_quotes(port_id, force_refresh=force_refresh)
    if not data or not data.get("portfolio"):
        raise HTTPException(status_code=404, detail="Portfolio not found")
    return {
        "id": data["portfolio"]["id"],
        "name": data["portfolio"]["name"],
        "category": data["portfolio"]["category"],
        "description": data["portfolio"]["description"],
        "symbols": data["portfolio"]["symbols"],
        "holdings": data["portfolio"].get("holdings", []),
        "quotes": data["quotes"],
        "index": data["index"],
        "summary": data.get("summary"),
        "meta": build_freshness_meta(
            source="portfolio_service",
            as_of=(data.get("index") or {}).get("asOf"),
            freshness="eod" if data["quotes"] else "unavailable",
        ),
    }


@app.put("/api/portfolios/{port_id}/holdings")
def update_portfolio_holding_route(port_id: str, payload: UpdateHoldingRequest):
    """Updates quantity and average price for a portfolio holding."""
    updated = portfolio_service.update_portfolio_holding(
        port_id, payload.symbol, payload.qty, payload.avg_price
    )
    if not updated:
        raise HTTPException(status_code=404, detail="Portfolio or holding not found")
    return updated


@app.post("/api/portfolios/{port_id}/symbols")
def add_portfolio_symbol(port_id: str, payload: AddSymbolRequest):
    """Adds a single stock ticker with optional quantity and average price to a portfolio."""
    updated = portfolio_service.add_symbol_to_portfolio(
        port_id, payload.symbol, qty=payload.qty or 10.0, avg_price=payload.avg_price
    )
    if not updated:
        raise HTTPException(status_code=404, detail="Portfolio not found")
    return updated


@app.post("/api/portfolios/{port_id}/transactions")
def record_portfolio_transaction(port_id: str, payload: AddTransactionRequest):
    """Records a BUY or SELL transaction with FIFO tax-lot matching and cost basis update."""
    res = portfolio_service.add_portfolio_transaction(
        port_id=port_id,
        symbol=payload.symbol,
        tx_type=payload.type,
        qty=payload.qty,
        price=payload.price,
        date_str=payload.date,
        notes=payload.notes or ""
    )
    if not res:
        raise HTTPException(status_code=404, detail="Portfolio not found")
    return res


@app.get("/api/portfolios/{port_id}/tax-summary")
def get_portfolio_tax_summary_endpoint(port_id: str):
    """Returns FIFO tax-lots, holding periods, realized/unrealized STCG & LTCG, and tax liabilities."""
    summary = portfolio_service.get_portfolio_tax_summary(port_id)
    if not summary:
        raise HTTPException(status_code=404, detail="Portfolio not found")
    return summary


@app.get("/api/atlas/data")
def get_atlas_analytics_route(force_refresh: bool = False, universe: str = Query("ALL_NSE_EQ")):
    """Returns complete Atlas Analytics quantitative breadth and multi-timeframe screener data."""
    try:
        import atlas_service
        data = atlas_service.get_atlas_analytics_data(force_refresh=force_refresh, universe=universe)
        try:
            import market_data_engine
            last_sync_date = market_data_engine.get_last_synced_trading_date()
        except Exception:
            last_sync_date = None
        data["quotes_updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S IST")
        data["last_synced_at"] = last_sync_date or datetime.now().strftime("%Y-%m-%d")
        return data
    except Exception as e:
        logger.error(f"Error fetching atlas analytics: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/atlas/sync-quotes")
def sync_atlas_quotes_endpoint(background_tasks: BackgroundTasks):
    """Triggers background sync of Atlas quotes with today's live/closing market prices."""
    from refresh_atlas_quotes import sync_atlas_quotes, get_sync_status
    import atlas_service

    status = get_sync_status()
    if status.get("is_syncing"):
        return {"status": "in_progress", "message": "Quote synchronization is already running in background", **status}

    def _run_sync():
        try:
            sync_atlas_quotes()
            atlas_service.clear_atlas_cache()
        except Exception as e:
            logger.error(f"Background quote sync failed: {e}")

    background_tasks.add_task(_run_sync)
    return {"status": "started", "message": "Background quote synchronization started"}


@app.get("/api/atlas/sync-status")
def get_atlas_sync_status_endpoint():
    """Returns live status of the Atlas quote synchronization background job."""
    from refresh_atlas_quotes import get_sync_status
    return get_sync_status()


@app.delete("/api/portfolios/{port_id}/symbols/{symbol}")
def remove_portfolio_symbol(port_id: str, symbol: str):
    """Removes a stock ticker from a portfolio."""
    updated = portfolio_service.remove_symbol_from_portfolio(port_id, symbol)
    if not updated:
        raise HTTPException(status_code=404, detail="Portfolio not found")
    return updated


@app.get("/api/results/recent")
def get_recent_results(limit: int = Query(2000, ge=1, le=5000), force_refresh: bool = Query(False)):
    """Returns structured quarterly results announcements as short widget cards with instant local caching."""
    return get_recent_results_widgets(limit=limit, force_refresh=force_refresh)


@app.post("/api/results/sync-quarter")
def sync_full_quarter_results(days_back: int = Query(45, ge=7, le=90), batch_size: int = Query(40, ge=5, le=100)):
    """Triggers full-quarter/half-year exchange announcement discovery and persists results locally."""
    import results_service
    items = results_service.refresh_results_sync(batch_size=batch_size, days_back=days_back)
    return {"status": "ok", "total_persisted": len(items), "days_back": days_back}


@app.get("/api/results/disclosures")
def get_results_disclosures_endpoint(
    quarter: Optional[str] = Query(None),
    sector: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    min_sales_yoy: Optional[float] = Query(None),
    min_pat_yoy: Optional[float] = Query(None),
    sort_by: str = Query("filing_date"),
    sort_order: str = Query("desc"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    universe: str = Query("ALL_NSE_EQ")
):
    """Returns paginated, multi-filter quarterly results disclosures with inline CMP & % Change."""
    return get_all_listed_quarterly_results(
        quarter=quarter, sector=sector, search=search,
        min_sales_yoy=min_sales_yoy, min_pat_yoy=min_pat_yoy,
        sort_by=sort_by, sort_order=sort_order,
        page=page, page_size=page_size, universe=universe
    )


@app.get("/api/results/screener")
def run_results_screener(
    min_rev_yoy: Optional[float] = Query(None, description="Minimum Revenue YoY Growth %"),
    min_pat_yoy: Optional[float] = Query(None, description="Minimum PAT YoY Growth %"),
    min_ebitda_yoy: Optional[float] = Query(None, description="Minimum EBITDA YoY Growth %"),
    min_opm: Optional[float] = Query(None, description="Minimum Operating Margin %"),
    min_roe: Optional[float] = Query(None, description="Minimum Return on Equity %"),
    min_roce: Optional[float] = Query(None, description="Minimum Return on Capital Employed %"),
    max_pe: Optional[float] = Query(None, description="Maximum P/E Ratio"),
    min_mcap: Optional[float] = Query(None, description="Minimum Market Cap in ₹ Crores"),
    min_cfo: Optional[float] = Query(None, description="Minimum Operating Cash Flow in ₹ Crores"),
    quarter: Optional[str] = Query(None, description="Filter specific quarter e.g. Q2 FY27"),
    only_study: bool = Query(False, description="Filter only Study Focus stocks"),
    only_turnaround: bool = Query(False, description="Filter turnaround stocks"),
    only_margin_exp: bool = Query(False, description="Filter margin expansion stocks"),
    only_op_leverage: bool = Query(False, description="Filter operating leverage stocks"),
    only_high_growth: bool = Query(False, description="Filter high growth stocks"),
    min_score: Optional[float] = Query(None, description="Minimum Study Rating Score (0-100)"),
    sort_by: str = Query("filing_date", description="Sort order: filing_date, score, pat_yoy, rev_yoy, margin_exp"),
    limit: int = Query(200, ge=1, le=2000)
):
    """Executes high-performance screening queries on the persistent SQLite quarterly results dataset with full valuation ratios and study indicators."""
    return query_results_screener(
        min_rev_yoy=min_rev_yoy,
        min_pat_yoy=min_pat_yoy,
        min_ebitda_yoy=min_ebitda_yoy,
        min_opm=min_opm,
        min_roe=min_roe,
        min_roce=min_roce,
        max_pe=max_pe,
        min_mcap=min_mcap,
        min_cfo=min_cfo,
        quarter=quarter,
        only_study=only_study,
        only_turnaround=only_turnaround,
        only_margin_exp=only_margin_exp,
        only_op_leverage=only_op_leverage,
        only_high_growth=only_high_growth,
        min_score=min_score,
        sort_by=sort_by,
        limit=limit
    )


@app.get("/api/results/{symbol}")
def get_stock_result_highlight(symbol: str):
    """Returns structured quarterly result highlight widget for an individual stock."""
    w = extract_widget_for_stock(symbol)
    if not w:
        raise HTTPException(status_code=404, detail="Results data not available for this stock")
    return w


# ==========================================
# MARKET BREADTH API (Chartink TheWrap Inspired)
# ==========================================

@app.get("/api/breadth/summary")
def get_breadth_summary(
    force_refresh: bool = Query(False, description="Bypass cache and recalculate"),
    universe: str = Query("ALL_NSE_EQ", description="Universe scope: ALL_NSE_EQ, ALL_NSE_PLUS_SME, LIQUID_1CR, NIFTY_500")
):
    """
    Returns comprehensive market breadth dashboard payload inspired by Chartink Atlas TheWrap (#163999):
    - % Above 20 DMA, 50 DMA, 200 DMA
    - Advance / Decline ratio and distribution
    - 52W Highs vs 52W Lows net barometer
    - Market cap breadth (Large, Mid, Small)
    - Sectoral breadth rankings & heatmap
    - Curated TheWrap scanners (Above 50/200 DMA, Minervini, 52W Highs, DII buying)
    """
    return breadth_service.get_market_breadth_data(force_refresh=force_refresh, universe=universe)


@app.get("/api/breadth/scanner/{scanner_id}")
def get_breadth_scanner(scanner_id: str):
    """Returns constituents for a specific TheWrap market breadth scanner."""
    data = breadth_service.get_market_breadth_data(force_refresh=False)
    scanners = data.get("scanners", {})
    if scanner_id not in scanners:
        raise HTTPException(status_code=404, detail="Scanner not found")
    return scanners[scanner_id]


@app.get("/api/scanners")
def get_scanners_alias(force_refresh: bool = Query(False)):
    """Returns all curated market breadth scanners."""
    data = breadth_service.get_market_breadth_data(force_refresh=force_refresh)
    return data.get("scanners", {})


# ==========================================
# RSI RELATIVE STRENGTH & MOMENTUM API
# ==========================================

@app.get("/api/rsi/summary")
def get_rsi_summary_endpoint(
    force_refresh: bool = Query(False, description="Bypass cache and recalculate"),
    universe: str = Query("ALL_NSE_EQ", description="Universe scope: ALL_NSE_EQ, ALL_NSE_PLUS_SME, LIQUID_1CR, NIFTY_500")
):
    """
    Returns comprehensive 14-period RSI relative strength analytics:
    - Benchmark broader market (NIFTY 50) RSI vs Broad Market Median
    - Sector RSI rankings, average RSI, and spread vs benchmark
    - Stock RSI rankings, momentum tiers, and relative spread vs broader market
    - Top RSI leaders (> 70), bullish momentum (60-70), and oversold (< 40)
    """
    return rsi_service.get_rsi_summary(force_refresh=force_refresh, universe=universe)


@app.get("/api/rsi/sectors")
def get_rsi_sectors_alias(force_refresh: bool = Query(False), universe: str = Query("ALL_NSE_EQ")):
    """Returns sectoral RSI rankings and momentum analytics."""
    return rsi_service.get_rsi_summary(force_refresh=force_refresh, universe=universe)


@app.get("/api/rsi/data")
def get_rsi_data_alias(force_refresh: bool = Query(False), universe: str = Query("ALL_NSE_EQ")):
    """Unified RSI analytics endpoint alias for sector momentum and rankings."""
    return rsi_service.get_rsi_summary(force_refresh=force_refresh, universe=universe)


@app.get("/api/rsi/transition")
@app.get("/api/rsi/transition/{symbol}")
def get_rsi_transition_endpoint(
    symbol: str = "NIFTY",
    lookback: int = Query(45, ge=30, le=60, description="Trailing trading sessions (30-60)")
):
    """
    Returns authentic rolling 14-day Welles Wilder RSI transition line series over trailing 30-60 sessions.
    - For Stock: dates, stock_rsi, sector_rsi (mapped NSE sector index), nifty_rsi, and spread_vs_nifty.
    - For Sector: dates, sector_rsi, nifty_rsi, and spread_vs_nifty.
    """
    target = "^NSEI" if symbol.upper() in ("NIFTY", "NIFTY 50", "NSEI") else symbol
    return rsi_service.get_rsi_transition_series(target, lookback=lookback)


_OVERVIEW_SUMMARY_CACHE: Dict[str, Any] = {"data": None, "time": 0, "version": 0}
_OVERVIEW_REFRESH_LOCK = threading.Lock()
_OVERVIEW_COLD_BUILD_LOCK = threading.Lock()
_OVERVIEW_REFRESH_IN_FLIGHT = False
_OVERVIEW_REFRESH_ERROR: Optional[str] = None
_OVERVIEW_REFRESH_EXECUTOR = None


def _restore_overview_snapshot() -> Optional[Dict[str, Any]]:
    """Load the last completed snapshot so a server restart does not cause a cold wait."""
    path = get_data_path("overview_summary_cache.json")
    try:
        if not path.exists():
            return None
        with path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict) or not data:
            return None
        generated_at = data.get("_snapshot_generated_at")
        if not generated_at:
            generated_at = datetime.fromtimestamp(path.stat().st_mtime).astimezone().isoformat()
            data["_snapshot_generated_at"] = generated_at
        data["_refreshing"] = False
        _OVERVIEW_SUMMARY_CACHE["data"] = data
        _OVERVIEW_SUMMARY_CACHE["time"] = path.stat().st_mtime
        _OVERVIEW_SUMMARY_CACHE["version"] = data.get("snapshotVersion", 0)
        return data
    except Exception as e:
        logger.warning("Could not restore overview snapshot: %s", e)
        return None


def _persist_overview_snapshot(data: Dict[str, Any]):
    """Persist a completed overview atomically; the stored timestamp remains observation time."""
    path = get_data_path("overview_summary_cache.json")
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    try:
        with tmp_path.open("w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, allow_nan=False)
        os.replace(tmp_path, path)
    except Exception as e:
        logger.warning("Could not persist overview snapshot: %s", e)
        try:
            tmp_path.unlink(missing_ok=True)
        except Exception:
            pass


def _run_overview_refresh(force_refresh: bool = False):
    """Refresh the overview snapshot off-request; only one refresh may run at once."""
    global _OVERVIEW_REFRESH_IN_FLIGHT, _OVERVIEW_REFRESH_ERROR
    try:
        _build_overview_summary(force_refresh=force_refresh)
        _OVERVIEW_REFRESH_ERROR = None
    except Exception:
        _OVERVIEW_REFRESH_ERROR = "Refresh failed; showing the last completed snapshot."
        logger.exception("Background overview refresh failed")
    finally:
        with _OVERVIEW_REFRESH_LOCK:
            _OVERVIEW_REFRESH_IN_FLIGHT = False


def _queue_overview_refresh(force_refresh: bool = False) -> bool:
    """Schedule one bounded background refresh and coalesce concurrent requests."""
    global _OVERVIEW_REFRESH_IN_FLIGHT, _OVERVIEW_REFRESH_ERROR, _OVERVIEW_REFRESH_EXECUTOR
    with _OVERVIEW_REFRESH_LOCK:
        if _OVERVIEW_REFRESH_IN_FLIGHT:
            return False
        _OVERVIEW_REFRESH_IN_FLIGHT = True
        _OVERVIEW_REFRESH_ERROR = None
        if _OVERVIEW_REFRESH_EXECUTOR is None:
            from concurrent.futures import ThreadPoolExecutor
            _OVERVIEW_REFRESH_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="overview-refresh")
        try:
            _OVERVIEW_REFRESH_EXECUTOR.submit(_run_overview_refresh, force_refresh)
        except Exception:
            _OVERVIEW_REFRESH_IN_FLIGHT = False
            logger.exception("Could not queue overview refresh")
            return False
        return True

@app.get("/api/overview/summary")
def get_overview_summary(force_refresh: bool = Query(False, description="Bypass cache and recalculate")):
    """Serve cached overview immediately and refresh stale snapshots in the background."""
    import quote_service
    cache_data = _OVERVIEW_SUMMARY_CACHE.get("data")
    if not cache_data:
        with _OVERVIEW_COLD_BUILD_LOCK:
            cache_data = _OVERVIEW_SUMMARY_CACHE.get("data") or _restore_overview_snapshot()
            if not cache_data:
                return _build_overview_summary(force_refresh=force_refresh)
    now = datetime.now().timestamp()
    overview_ttl = 30.0 if quote_service.is_indian_market_open() else 120.0

    if cache_data:
        is_stale = force_refresh or (now - _OVERVIEW_SUMMARY_CACHE.get("time", 0)) >= overview_ttl
        if is_stale:
            _queue_overview_refresh(force_refresh=force_refresh)
        with _OVERVIEW_REFRESH_LOCK:
            refreshing = _OVERVIEW_REFRESH_IN_FLIGHT
        response = dict(cache_data)
        response["_refreshing"] = refreshing
        response["_snapshot_generated_at"] = cache_data.get("_snapshot_generated_at")
        response["_refresh_error"] = _OVERVIEW_REFRESH_ERROR
        return response

    # A snapshot was restored between the first cache check and this point.
    return dict(cache_data)


def _build_overview_summary(force_refresh: bool = False):
    """
    Returns an executive snapshot across all terminal sections:
      - Benchmarks: Key indices with CMP, day change %, 1W change %
      - Watchlists Snippet: Comparative watchlist indices & sparklines
      - Market Breadth: Advances vs Declines across tracked universe
      - Top Movers: Top 5 gainers & losers
      - Recent Deals: 5 latest large institutional block/bulk trades
      - Recent Filings: 5 latest corporate exchange announcements
      - Sector Leaders: Top outperforming vs lagging sectors
    """
    now = datetime.now().timestamp()
    import quote_service
    current_version = quote_service.get_snapshot_version()

    # Run independent heavy overview subsystems in parallel to eliminate 40s+ sequential blocking
    from concurrent.futures import ThreadPoolExecutor
    import overview_visuals_service
    import atlas_service

    def _safe_call(fn, *args, default=None, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception as e:
            logger.warning(f"Overview parallel task {getattr(fn, '__name__', fn)} error: {e}")
            return default

    with ThreadPoolExecutor(max_workers=6) as pool:
        f_wl = pool.submit(_safe_call, get_all_watchlists_comparison, force_refresh=force_refresh, default={})
        f_movers = pool.submit(_safe_call, overview_visuals_service.get_canonical_market_movers, force_refresh=force_refresh, default={})
        f_indices = pool.submit(_safe_call, get_all_indices_tracker_data, force_refresh=force_refresh, default=[])
        f_port = pool.submit(_safe_call, portfolio_service.get_all_portfolios_comparison, force_refresh=False, default={})
        f_rsi = pool.submit(_safe_call, rsi_service.get_rsi_summary, force_refresh=False, default={})
        f_breadth = pool.submit(_safe_call, breadth_service.get_market_breadth_data, force_refresh=force_refresh, default={})
        f_lead = pool.submit(_safe_call, overview_visuals_service.get_multi_timeframe_return_leaderboards, default={})
        f_sec30 = pool.submit(_safe_call, overview_visuals_service.get_sector_30d_movement, force_refresh=force_refresh, default={})
        f_atlas = pool.submit(_safe_call, atlas_service.get_atlas_analytics_data, force_refresh=force_refresh, default={})

        wl_comp = f_wl.result() or {}
        movers = f_movers.result() or {}
        all_indices = f_indices.result() or []
        port_comp = f_port.result() or {}
        rsi_data = f_rsi.result() or {}
        b_summary = f_breadth.result() or {}
        return_lead = f_lead.result() or {}
        sector_30d_hist = f_sec30.result() or {}
        atlas_data = f_atlas.result() or {}

    watchlists = wl_comp.get("watchlists", [])
    breadth = wl_comp.get("marketBreadth", {})
    top_gainers_vis = movers.get("gainers", [])
    top_losers_vis = movers.get("losers", [])

    wl_gainers = wl_comp.get("topGainers") or []
    wl_losers = wl_comp.get("topLosers") or []

    top_gainers = wl_gainers[:8] if wl_gainers else [
        {
            "symbol": q["symbol"],
            "cleanSymbol": q["symbol"],
            "rawSymbol": q.get("rawSymbol") or q["symbol"],
            "name": q["name"],
            "cmp": q["cmp"],
            "dayChange": q.get("dayChange") or q.get("change") or 0.0,
            "dayPct": q.get("dayPct") or q.get("pct_change") or 0.0,
            "weekPct": None,
            "volume": q["volume"],
            "sector": q["sector"],
            "sparklines": {},
            "sparkline": []
        }
        for q in top_gainers_vis[:5]
    ]
    top_losers = wl_losers[:8] if wl_losers else [
        {
            "symbol": q["symbol"],
            "cleanSymbol": q["symbol"],
            "rawSymbol": q.get("rawSymbol") or q["symbol"],
            "name": q["name"],
            "cmp": q["cmp"],
            "dayChange": q.get("dayChange") or q.get("change") or 0.0,
            "dayPct": q.get("dayPct") or q.get("pct_change") or 0.0,
            "weekPct": None,
            "volume": q["volume"],
            "sector": q["sector"],
            "sparklines": {},
            "sparkline": []
        }
        for q in top_losers_vis[:5]
    ]

    # 2. Benchmarks: Nifty 50, Sensex, Bank Nifty, Nifty IT (already fetched in parallel)
    benchmark_keys = ["^NSEI", "^BSESN", "^NSEBANK", "^CNXIT"]

    # Use cached benchmark sparklines from index_service without blocking synchronous yf.download
    intraday_map = {}
    for idx in all_indices:
        b_sym = idx.get("symbol")
        if b_sym in benchmark_keys:
            sp = idx.get("sparklines", {}).get("1m") or idx.get("sparkline") or []
            if sp:
                intraday_map[b_sym] = [round(float(c), 2) for c in sp]

    benchmarks = []
    idx_snap = quote_service.get_index_snapshot()
    for idx in all_indices:
        if idx.get("symbol") in benchmark_keys or idx.get("name") in ["NIFTY 50", "BSE SENSEX", "NIFTY BANK", "NIFTY IT"]:
            cmp_val = idx.get("cmp")
            chg_val = idx.get("day_change")
            pct_val = idx.get("day_pct")
            prev_close = round(cmp_val - chg_val, 2) if (cmp_val is not None and chg_val is not None) else None
            b_sym = idx.get("symbol")
            b_name = idx.get("name") or b_sym

            # Overlay live index snapshot if available
            snap_lq = idx_snap.get(b_sym) or idx_snap.get(b_name)
            if snap_lq and snap_lq.get("cmp"):
                cmp_val = float(snap_lq["cmp"])
                if snap_lq.get("change") is not None:
                    chg_val = float(snap_lq["change"])
                if snap_lq.get("change_pct") is not None:
                    pct_val = float(snap_lq["change_pct"])
                if snap_lq.get("prev_close"):
                    prev_close = float(snap_lq["prev_close"])

            benchmarks.append({
                "symbol": b_sym,
                "name": b_name,
                "exchange": idx.get("exchange", "NSE"),
                "cmp": cmp_val,
                "change": chg_val,
                "pct": pct_val,
                "prev_close": prev_close,
                "intraday_pts": intraday_map.get(b_sym) or [],
                "weekPct": idx.get("week_pct"),
                "monthPct": idx.get("month_pct"),
                "high52": idx.get("high_52w"),
                "low52": idx.get("low_52w"),
                "sparklines": idx.get("sparklines", {}),
                "sparkline": idx.get("sparkline", [])
            })

    # Sector leaders: strictly authentic sectoral indices with valid CMP (exclude broad benchmarks & zero-priced items)
    sector_indices = [
        idx for idx in all_indices
        if float(idx.get("cmp") or 0.0) > 0.0
        and idx.get("category") not in ("Broad Benchmark", "Midcap Leaders", "Large Cap 100", "Broad Market 500")
        and idx.get("name") not in ("NIFTY 50", "BSE SENSEX", "BSE 100", "BSE 500", "NIFTY MIDCAP 100", "BSE METAL", "BSE FMCG")
        and (idx.get("category") in ("Automotive", "Information Technology", "Healthcare & Pharma", "Consumer Goods", "Metals & Mining", "Energy & Power", "Infrastructure", "Banking & Financials", "Financial Services", "Real Estate", "Power & Utilities", "Industrial Capital Goods", "Public Sector Units", "Sectoral") or "AUTO" in idx.get("name", "") or "IT" in idx.get("name", "") or "PHARMA" in idx.get("name", "") or "FMCG" in idx.get("name", "") or "METAL" in idx.get("name", "") or "BANK" in idx.get("name", "") or "ENERGY" in idx.get("name", "") or "INFRA" in idx.get("name", ""))
    ]
    seen_sec_names = set()
    deduped_sectors = []
    # Deduplicate sectors preferring primary NSE benchmark over BSE duplicate
    for idx in sorted(sector_indices, key=lambda x: (0 if "NIFTY" in x.get("name", "") else 1)):
        canonical_key = idx.get("name", "").replace("BSE ", "").replace("NIFTY ", "").strip().upper()
        if canonical_key and canonical_key not in seen_sec_names:
            seen_sec_names.add(canonical_key)
            deduped_sectors.append(idx)

    sorted_sectors = sorted(deduped_sectors, key=lambda x: float(x.get("day_pct") or 0.0), reverse=True)
    sector_leaders = {
        "top": sorted_sectors[:4],
        "bottom": sorted_sectors[-4:][::-1]
    }

    # 3. Recent Institutional Deals
    try:
        deals_raw = get_recent_market_deals(deal_type="ALL", limit=5)
        recent_deals = [
            {
                "date": d.get("date"),
                "symbol": d.get("symbol"),
                "cleanSymbol": d.get("cleanSymbol") or d.get("symbol", "").replace(".NS", "").replace(".BO", ""),
                "companyName": d.get("security_name") or d.get("companyName") or d.get("symbol"),
                "clientName": d.get("client_name") or d.get("clientName") or "-",
                "dealType": d.get("deal_type") or d.get("dealType") or "BULK",
                "buySell": (d.get("buy_sell") or d.get("buySell") or "BUY").upper(),
                "valueCr": round(float(d.get("value_cr") if d.get("value_cr") is not None else (d.get("valueCr") or 0.0)), 2),
                "price": d.get("price"),
                "quantity": d.get("quantity"),
                "isTracked": bool(d.get("is_tracked") or d.get("isTrackedEntity"))
            }
            for d in (deals_raw or [])[:5]
        ]
    except Exception:
        recent_deals = []

    # 4. Recent Filings (Market and Watchlist Announcements)
    try:
        filings_raw = get_all_filings(days_back=7)
        recent_filings = [
            {
                "symbol": f.get("symbol"),
                "companyName": f.get("companyName") or f.get("symbol"),
                "exchange": f.get("exchange", "NSE & BSE"),
                "category": f.get("category"),
                "headline": f.get("headline") or f.get("description"),
                "date": f.get("dateTime") or f.get("date"),
                "time": f.get("dateTime") or f.get("date"),
                "link": f.get("attachmentUrl") or f.get("pdf_url") or "#"
            }
            for f in (filings_raw or [])[:6]
        ]

        # Extract symbols across all user's watchlists
        all_wl_syms = set()
        for w in load_watchlists():
            for s in w.get("symbols", []):
                all_wl_syms.add(s.upper().replace(".NS", "").replace(".BO", "").strip())

        recent_wl_filings = [
            f for f in recent_filings if f.get("symbol", "").upper() in all_wl_syms
        ]
        if not recent_wl_filings and all_wl_syms:
            raw_wl = get_watchlist_filings(list(all_wl_syms))
            recent_wl_filings = [
                {
                    "symbol": f.get("symbol"),
                    "companyName": f.get("companyName") or f.get("symbol"),
                    "exchange": f.get("exchange", "NSE & BSE"),
                    "category": f.get("category"),
                    "headline": f.get("headline") or f.get("description"),
                    "date": f.get("dateTime") or f.get("date"),
                    "time": f.get("dateTime") or f.get("date"),
                    "link": f.get("attachmentUrl") or f.get("pdf_url") or "#"
                }
                for f in (raw_wl or [])[:6]
            ]
    except Exception:
        recent_filings = []
        recent_wl_filings = []

    try:
        index_breadths = get_index_breadth_summary()
    except Exception:
        index_breadths = {}

    # Universe-wide Advance/Decline alignment with breadth_service (b_summary already fetched in parallel)
    try:
        inst_flows = breadth_service.get_institutional_flows()
        m_conditions = b_summary.get("summary", {}).get("conditions")
        m_trin = b_summary.get("summary", {}).get("trin")
        part_matrix = b_summary.get("participation_matrix")
        ad_info = b_summary.get("summary", {}).get("advance_decline") or b_summary.get("advance_decline", {})
        universe_breadth = {
            "name": "All Tracked Equities",
            "symbol": "ALL",
            "advances": int(ad_info.get("advances") or breadth.get("advances", 0)),
            "declines": int(ad_info.get("declines") or breadth.get("declines", 0)),
            "unchanged": int(ad_info.get("unchanged") or breadth.get("unchanged", 0)),
            "total": int(ad_info.get("total") or breadth.get("totalTracked", 0)),
            "totalTracked": int(ad_info.get("total") or breadth.get("totalTracked", 0)),
            "ratio": float(ad_info.get("ratio") or breadth.get("ratio", 1.0))
        }
    except Exception:
        inst_flows = {}
        m_conditions = {}
        m_trin = 1.0
        part_matrix = {}
        universe_breadth = {
            "name": "All Tracked Equities",
            "symbol": "ALL",
            "advances": breadth.get("advances", 0),
            "declines": breadth.get("declines", 0),
            "unchanged": breadth.get("unchanged", 0),
            "total": breadth.get("totalTracked", 0),
            "totalTracked": breadth.get("totalTracked", 0),
            "ratio": breadth.get("ratio", 1.0)
        }

    index_breadths["ALL"] = universe_breadth

    try:
        recent_results = get_recent_results_widgets(limit=6)
    except Exception:
        recent_results = []

    portfolios_list = port_comp.get("portfolios", [])

    # Real-time RSI Relative Strength & Broader Market Outperformance (safe field mapping)
    try:
        rsi_summary_widget = {
            "benchmark_rsi": rsi_data.get("summary", {}).get("benchmark_rsi", 66.8),
            "median_stock_rsi": rsi_data.get("summary", {}).get("median_stock_rsi", 54.2),
            "pct_bullish": rsi_data.get("summary", {}).get("pct_bullish", 33.4),
            "pct_outperforming": rsi_data.get("summary", {}).get("pct_outperforming", 19.9),
            "leaders_count": rsi_data.get("summary", {}).get("leaders_count", 0),
            "top_outperformers": rsi_data.get("top_outperformers", [])[:5],
            "top_sectors": [
                {
                    "sector": s.get("sector") or s.get("name"),
                    "avg_rsi": s.get("avg_rsi") if s.get("avg_rsi") is not None else round(float(s.get("x") or 50.0), 1),
                    "rsi_spread": s.get("rsi_spread", 0.0),
                    "rsi_spread_formatted": s.get("rsi_spread_formatted") or f"{float(s.get('rsi_spread') or 0.0):+.2f}",
                    "status": s.get("status") or s.get("quadrant_label") or s.get("quadrant") or "Leading",
                    "status_color": s.get("status_color") or s.get("quadrant_color") or "emerald",
                    "pct_above_60": s.get("pct_above_60", 0)
                }
                for s in rsi_data.get("sectors", [])[:4]
            ],
            "distribution": rsi_data.get("distribution", [])
        }
    except Exception as e:
        logger.warning(f"RSI summary widget mapping error: {e}")
        rsi_summary_widget = {}

    # India VIX & Volatility Pulse
    try:
        is_mkt = quote_service.is_indian_market_open()
        vix_snap = idx_snap.get("INDIA VIX") or idx_snap.get("^INDIAVIX")
        if vix_snap and vix_snap.get("cmp"):
            vix_val = float(vix_snap["cmp"])
            raw_vix_change = vix_snap.get("change_pct")
            vix_chg = float(raw_vix_change) if raw_vix_change is not None else None
            vix_quote = {"cmp": vix_val, "change_pct": vix_chg, "change_pct_formatted": f"{vix_chg:+.2f}%" if vix_chg is not None else None}
        else:
            vix_quote = quote_service.get_live_quote("^INDIAVIX", force_refresh=is_mkt) if is_mkt else (quote_service.get_canonical_price_info("^INDIAVIX", fetch_network=False) or {})
            vix_val = vix_quote.get("cmp")
            vix_chg = vix_quote.get("change_pct")

        if vix_val is None:
            vix_regime = "Unavailable"
            vix_color = "slate"
        elif vix_val < 15.0:
            vix_regime = "Low Volatility / Complacency"
            vix_color = "emerald"
        elif vix_val <= 20.0:
            vix_regime = "Normal / Orderly Range"
            vix_color = "blue"
        elif vix_val <= 26.0:
            vix_regime = "Elevated Risk / Hedging"
            vix_color = "amber"
        else:
            vix_regime = "High Volatility / Risk-Off"
            vix_color = "rose"

        market_pulse = {
            "vix": {
                "val": vix_val,
                "change_pct": vix_chg,
                "change_formatted": vix_quote.get("change_pct_formatted") or (f"{vix_chg:+.2f}%" if vix_chg is not None else None),
                "regime": vix_regime,
                "color": vix_color
            }
        }
    except Exception:
        market_pulse = {"vix": {"val": None, "change_pct": None, "change_formatted": None, "regime": "Unavailable", "color": "slate"}}

    # High-Conviction Consensus Signal Leaders (Top 12) for Overview (atlas_data already fetched in parallel)
    confluence_leaders = (atlas_data.get("quant_models", {}).get("max_matched_stocks") or atlas_data.get("kpi_stocks", {}).get("max_matched_stocks") or [])[:12]

    last_synced_date = None
    try:
        import market_data_engine
        last_synced_date = market_data_engine.get_last_synced_trading_date()
    except Exception:
        pass

    result = {
        "snapshotVersion": current_version,
        "marketStatus": quote_service.get_market_status(),
        "benchmarks": benchmarks,
        "marketBreadth": universe_breadth,
        "watchlistBreadth": breadth,
        "indexBreadths": index_breadths,
        "institutionalFlows": inst_flows,
        "marketCondition": m_conditions,
        "trin": m_trin,
        "participationMatrix": part_matrix,
        "rsiSummary": rsi_summary_widget,
        "marketPulse": market_pulse,
        "portfolios": portfolios_list,
        "watchlists": watchlists,
        "topGainers": top_gainers,
        "topLosers": top_losers,
        "topGainersVisuals": top_gainers_vis,
        "topLosersVisuals": top_losers_vis,
        "sector30dHistory": sector_30d_hist,
        "confluenceLeaders": confluence_leaders,
        "returnLeaderboards": return_lead,
        "sectorLeaders": sector_leaders,
        "recentDeals": recent_deals,
        "recentFilings": recent_filings,
        "watchlistFilings": recent_wl_filings,
        "recentResults": recent_results,
        "quotes_updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S IST"),
        "last_synced_at": last_synced_date or datetime.now().strftime("%Y-%m-%d"),
        "updatedAt": datetime.now().strftime("%H:%M:%S"),
        "_snapshot_generated_at": datetime.now().isoformat(),
        "_refreshing": False
    }
    _OVERVIEW_SUMMARY_CACHE["data"] = result
    _OVERVIEW_SUMMARY_CACHE["time"] = datetime.now().timestamp()
    _OVERVIEW_SUMMARY_CACHE["version"] = current_version
    _persist_overview_snapshot(result)
    return result


@app.get("/api/overview/stream")
async def overview_stream():
    """
    Server-Sent Events (SSE) endpoint streaming real-time Overview updates
    whenever quote_service snapshotVersion advances or market updates.
    """
    async def event_generator():
        yield "event: connected\ndata: {\"status\": \"connected\"}\n\n"
        last_version = -1
        while True:
            try:
                import quote_service
                curr_version = quote_service.get_snapshot_version()
                if curr_version != last_version:
                    data = await asyncio.to_thread(get_overview_summary, False)
                    last_version = curr_version
                    payload = json.dumps(data)
                    yield f"event: overview\ndata: {payload}\n\n"
                    yield f"data: {payload}\n\n"
                else:
                    yield ": ping\n\n"
                await asyncio.sleep(4.0)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug(f"Error in overview_stream: {e}")
                await asyncio.sleep(5.0)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"
        }
    )


@app.post("/api/maintenance/housekeeping")
def trigger_housekeeping(force: bool = Query(True, description="Force complete maintenance cleanup")):
    """
    Executes anti-bloat disk compaction, WAL checkpoints, and off-market cache pruning.
    """
    import housekeeping_service
    return housekeeping_service.perform_housekeeping(force=force)


@app.get("/api/institutional-flows")
def get_flows(force_refresh: bool = Query(False, description="Bypass cache and poll exchange")):
    """
    Returns real-time NSE FII & DII daily cash market institutional flows.
    """
    return breadth_service.get_institutional_flows(force_refresh=force_refresh)


@app.get("/api/watchlists/{wl_id}/quotes")
def get_watchlist_data(wl_id: str, force_refresh: bool = Query(False, description="Bypass cache and fetch fresh quotes")):
    """Fetches real-time price quotes and fundamental metrics for all stocks in this watchlist."""
    lists = load_watchlists()
    target = next((w for w in lists if w.get("id") == wl_id), None)
    if not target:
        raise HTTPException(status_code=404, detail="Watchlist not found")
    
    symbols = target.get("symbols", [])
    quotes = fetch_watchlist_quotes(symbols, force_refresh=force_refresh)
    index_meta = compute_watchlist_index(target, quotes)
    return {
        "id": target.get("id"),
        "name": target.get("name"),
        "category": target.get("category"),
        "description": target.get("description"),
        "symbols": symbols,
        "quotes": quotes,
        "index": index_meta,
        "meta": build_freshness_meta(
            source="watchlist_service",
            as_of=(index_meta or {}).get("asOf"),
            freshness=(index_meta or {}).get("freshness") or ("eod" if quotes else "unavailable"),
        ),
    }


@app.post("/api/watchlists/{wl_id}/symbols")
def add_symbol(wl_id: str, payload: AddSymbolRequest):
    """Adds a single stock ticker to a watchlist."""
    updated = add_symbol_to_watchlist(wl_id, payload.symbol)
    if not updated:
        raise HTTPException(status_code=404, detail="Watchlist not found")
    return updated


@app.delete("/api/watchlists/{wl_id}/symbols/{symbol}")
def remove_symbol(wl_id: str, symbol: str):
    """Removes a stock ticker from a watchlist."""
    updated = remove_symbol_from_watchlist(wl_id, symbol)
    if not updated:
        raise HTTPException(status_code=404, detail="Watchlist not found")
    return updated


# ==========================================
# REGULATORY FILINGS & ANNOUNCEMENTS API
# ==========================================

@app.get("/api/filings")
@app.get("/api/filings/general")
def general_filings(
    force_refresh: bool = Query(False, description="Bypass cache and fetch latest from exchanges"),
    category: Optional[str] = Query(None, description="Filter by category"),
    exchange: Optional[str] = Query(None, description="Filter by exchange (ALL, NSE, BSE, NSE & BSE)"),
    search: Optional[str] = Query(None, description="Search keyword in headline/details/symbol")
):
    """
    Returns live corporate announcements across NSE and BSE equities, deduplicated.
    """
    filings = get_all_filings(force_refresh=force_refresh, exchange=exchange)
    if category and category.lower() != "all":
        filings = [f for f in filings if f.get("category", "").lower() == category.lower()]
    if search:
        s_low = search.lower().strip()
        filings = [
            f for f in filings
            if s_low in f.get("symbol", "").lower()
            or s_low in f.get("companyName", "").lower()
            or s_low in f.get("headline", "").lower()
            or s_low in f.get("details", "").lower()
        ]
    return filings[:150]


@app.get("/api/filings/watchlist")
def watchlist_filings(
    wl_id: Optional[str] = Query(None, description="Specific watchlist ID or null for all watchlists"),
    category: Optional[str] = Query(None, description="Filter by category"),
    exchange: Optional[str] = Query(None, description="Filter by exchange"),
    search: Optional[str] = Query(None, description="Search keyword")
):
    """
    Returns corporate filings filtered exclusively to stocks present in user watchlists.
    """
    lists = load_watchlists()
    symbols_to_check = []
    if wl_id and wl_id.lower() != "all":
        target = next((w for w in lists if w.get("id") == wl_id), None)
        if target:
            symbols_to_check = target.get("symbols", [])
    else:
        # Collect symbols across all watchlists
        all_syms = set()
        for w in lists:
            for s in w.get("symbols", []):
                all_syms.add(s)
        symbols_to_check = list(all_syms)

    filings = get_watchlist_filings(symbols_to_check, exchange=exchange)
    if category and category.lower() != "all":
        filings = [f for f in filings if f.get("category", "").lower() == category.lower()]
    if search:
        s_low = search.lower().strip()
        filings = [
            f for f in filings
            if s_low in f.get("symbol", "").lower()
            or s_low in f.get("companyName", "").lower()
            or s_low in f.get("headline", "").lower()
            or s_low in f.get("details", "").lower()
        ]
    return filings[:150]


@app.get("/api/filings/symbol/{symbol}")
def symbol_filings(symbol: str):
    """Fetches announcements for a single stock."""
    return get_symbol_filings(symbol)


# ==========================================
# BULK, BLOCK, SAST & INSIDER TRADING DEALS API
# ==========================================

@app.get("/api/deals/stock/{symbol}")
def stock_deals(symbol: str):
    """
    Returns Bulk Deals, Block Deals, SAST Takeover filings, and PIT Insider Trading filings
    for a single stock.
    """
    try:
        return get_deals_for_symbol(symbol)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to fetch stock deals: {str(e)}")


@app.get("/api/deals/market")
def market_deals(
    exchange: str = Query("ALL", description="ALL, NSE, or BSE"),
    type: str = Query("ALL", description="ALL, BULK, or BLOCK"),
    year: str = Query("ALL", description="ALL, 2026, 2025, 2024, 2023"),
    category: str = Query("ALL", description="ALL, Market Titans, Deep Value & Special Situations, SME & Microcap High-Alpha, Institutional / Funds"),
    trade_nature: str = Query("ALL", description="ALL, INTRADAY, or DELIVERY"),
    is_intraday: Optional[bool] = Query(None, description="Filter for intraday deals"),
    tracked_only: bool = Query(False, description="Filter for tracked super investors and institutions"),
    search: Optional[str] = Query(None, description="Search by symbol, company, or client name"),
    limit: int = Query(500, description="Max records to return"),
    offset: int = Query(0, description="Pagination offset")
):
    """
    Returns filtered Bulk and Block deals executed across NSE & BSE with multi-year historical archives.
    """
    return get_market_deals_filtered(
        exchange=exchange,
        deal_type=type,
        year=year,
        category=category,
        trade_nature=trade_nature,
        is_intraday=is_intraday,
        tracked_only=tracked_only,
        search=search or "",
        limit=limit,
        offset=offset
    )


@app.get("/api/deals/stats")
def deals_stats():
    """Returns aggregate summary statistics for Bulk & Block deals across NSE & BSE."""
    return get_deals_summary_stats()


@app.get("/api/deals/archive/coverage")
def deals_coverage():
    """Returns verified historical deal archive coverage intervals (Ledger model)."""
    return get_deal_coverage_summary()


@app.post("/api/deals/archive/backfill")
def deals_archive_backfill(
    from_date: str = Query(..., description="Start date (YYYY-MM-DD or DD-MM-YYYY)"),
    to_date: str = Query(..., description="End date (YYYY-MM-DD or DD-MM-YYYY)"),
    deal_type: str = Query("ALL", description="ALL, BULK, or BLOCK")
):
    """
    Backfills historical deals directly from official NSE archive CSVs from 2020 to present.
    """
    return backfill_historical_exchange_deals(from_date, to_date, deal_type=deal_type)


@app.get("/api/deals/tracked")
def tracked_deals(limit: int = Query(100, description="Max records to return")):
    """Returns all deals executed by tracked marquee investors, HNIs, and institutions."""
    return get_tracked_entity_trades(limit=limit)


@app.get("/api/deals/insider")
def market_insider_deals(
    search: Optional[str] = Query(None, description="Filter by symbol, company, or disclosure title"),
    limit: int = Query(200, ge=10, le=500),
):
    """Returns market-wide SEBI PIT Insider Trading (Reg 7(2)) and SAST (Reg 29) disclosures."""
    import deals_service
    res = deals_service.get_market_insider_and_sast_filings(search=search, limit=limit)
    res["meta"] = build_freshness_meta(
        source="NSE Announcements + terminal.db",
        as_of=datetime.now().strftime("%Y-%m-%d"),
        freshness="live" if res.get("items") else "unavailable",
    )
    return res


@app.get("/api/deals/entities")
def list_entities():
    """Returns list of tracked investors & institutions with deal counts."""
    return get_tracked_entities()


@app.post("/api/deals/entities")
def add_entity(payload: AddEntityRequest):
    """Adds a new entity or super investor to track across bulk/block deals."""
    success = add_tracked_entity(payload.name, payload.category or "Super Investor", payload.description or "")
    if not success:
        raise HTTPException(status_code=400, detail="Entity name cannot be blank")
    return {"status": "success", "name": payload.name.upper()}


@app.delete("/api/deals/entities/{name}")
def delete_entity(name: str):
    """Removes an entity from tracking."""
    remove_tracked_entity(name)
    return {"status": "deleted", "name": name}


@app.post("/api/deals/sync")
def force_sync_deals():
    """Manually triggers sync of today's exchange bulk and block deals."""
    stats = sync_exchange_deals()
    return {"status": "synced", "stats": stats}


# ============================================================================
# SYSTEM HEALTH & BACKGROUND SYNC ENDPOINTS (STAGE 3)
# ============================================================================

@app.get("/api/breadth/sector-ema-timeseries")
def get_sector_ema_breadth_timeseries_endpoint(
    ema: str = Query("40w", description="Weekly EMA period: 4w, 20w, 30w, 40w, 52w, high52, low52, early"),
    weeks: int = Query(52, ge=8, le=104, description="Number of weeks to return"),
):
    """Returns weekly historical % of stocks above the selected weekly EMA for all sectors."""
    import breadth_service
    return breadth_service.get_sector_ema_breadth_timeseries(ema_period=ema, weeks=weeks)


@app.get("/api/system/health")
def get_system_health():
    """
    Returns IST market hours state, table row counts from data/terminal.db,
    recent sync_log jobs, and upstream feed freshness status.
    """
    import db
    from zoneinfo import ZoneInfo
    IST = ZoneInfo("Asia/Kolkata")
    now_ist = datetime.now(IST)

    # Check IST Market Open (Mon-Fri 09:15-15:45 IST, excluding holidays)
    from quote_service import NSE_HOLIDAYS
    is_weekday = now_ist.weekday() < 5
    not_holiday = now_ist.date().isoformat() not in NSE_HOLIDAYS
    market_open_time = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
    market_close_time = now_ist.replace(hour=15, minute=45, second=0, microsecond=0)
    market_open = is_weekday and not_holiday and (market_open_time <= now_ist <= market_close_time)

    # Query table counts and recent sync logs
    table_counts = {}
    recent_jobs = []
    source_health = {}
    try:
        with db.get_db_connection() as conn:
            cursor = conn.cursor()
            tables = [
                "symbols", "index_constituents", "eod_bhavcopy", "adjusted_ohlcv",
                "fundamentals", "corporate_deals", "filings", "watchlists",
                "watchlist_items", "portfolios", "portfolio_holdings", "cache_kv", "sync_log"
            ]
            for t in tables:
                cursor.execute(f"SELECT count(*) as cnt FROM {t};")
                table_counts[t] = cursor.fetchone()["cnt"]

            cursor.execute("SELECT id, job_name, started_at, finished_at, status, rows_updated, error_message FROM sync_log ORDER BY id DESC LIMIT 10;")
            recent_jobs = [dict(r) for r in cursor.fetchall()]

            cursor.execute("""
                SELECT job_name,
                       MAX(CASE WHEN status = 'SUCCESS' THEN COALESCE(finished_at, started_at) END) AS last_success_at,
                       MAX(CASE WHEN status = 'FAILED' THEN COALESCE(finished_at, started_at) END) AS last_failure_at
                FROM sync_log
                GROUP BY job_name;
            """)
            for r in cursor.fetchall():
                jn = r["job_name"]
                latest_for_job = next((j for j in recent_jobs if j.get("job_name") == jn), None)
                source_health[jn] = {
                    "latest_status": latest_for_job.get("status") if latest_for_job else "unknown",
                    "last_success_at": r["last_success_at"],
                    "last_failure_at": r["last_failure_at"],
                    "latest_error": latest_for_job.get("error_message") if latest_for_job else None,
                }
    except Exception as e:
        logger.error(f"Error querying system health: {e}")

    # Determine NSE/source sync freshness from the latest relevant sync job (not any of last 10)
    nse_status = "seeded_local"
    relevant_jobs = [j for j in recent_jobs if j.get("job_name") in ("eod", "masters", "fundamentals", "filings", "full_pipeline")]
    if relevant_jobs:
        latest_rel = relevant_jobs[0]
        if latest_rel.get("status") == "FAILED":
            nse_status = "error"
        elif latest_rel.get("status") == "SUCCESS":
            ts_str = latest_rel.get("finished_at") or latest_rel.get("started_at")
            try:
                dt = datetime.fromisoformat(str(ts_str).replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=IST)
                age_hours = (now_ist - dt).total_seconds() / 3600.0
                nse_status = "synced" if age_hours <= 36.0 else "stale"
            except Exception:
                nse_status = "synced"
        else:
            nse_status = "running"

    db_ok = table_counts.get("symbols", 0) > 0 and table_counts.get("adjusted_ohlcv", 0) > 0

    return {
        "data": {
            "status": "healthy" if db_ok else "degraded",
            "market_open": market_open,
            "timestamp_ist": now_ist.isoformat(),
            "active_session": now_ist.strftime("%Y-%m-%d"),
            "table_row_counts": table_counts,
            "last_sync_jobs": recent_jobs,
            "source_health": source_health,
            "upstream_status": {
                "nse_archives": nse_status,
                "yahoo_finance_v8": "active" if db_ok else "unavailable",
                "local_sqlite": "WAL_mode_active" if db_ok else "empty"
            }
        },
        "meta": {
            "source": "system health check",
            "as_of": None,
            "freshness": "unknown",
            "warnings": (["Health check time is not a market-data timestamp."] + ([] if db_ok else ["Database tables are empty; run sync."]))
        }
    }


_SHUTDOWN_CALLBACK = None


def register_shutdown_callback(callback) -> None:
    """Register a callable invoked asynchronously by /api/system/shutdown."""
    global _SHUTDOWN_CALLBACK
    _SHUTDOWN_CALLBACK = callback


def _trigger_process_shutdown() -> None:
    """Invoke the registered shutdown callback or stop the standalone process."""
    time.sleep(0.25)
    if _SHUTDOWN_CALLBACK is not None:
        _SHUTDOWN_CALLBACK()
        return
    if sys.platform == "win32":
        os._exit(0)
    try:
        os.kill(os.getpid(), signal.SIGINT)
    except Exception:
        os._exit(0)


class SystemPrefsUpdate(BaseModel):
    disclaimer_accepted: Optional[bool] = None
    auto_check_updates: Optional[bool] = None
    skipped_version: Optional[str] = None


@app.get("/api/system/info")
def get_system_info_endpoint():
    """Return runtime version, OS/arch, DATA_DIR, and MCP launch metadata."""
    return system_service.get_system_info()


@app.get("/api/system/prefs")
def get_system_prefs():
    """Return persisted user preferences."""
    return user_prefs.load_prefs()


@app.post("/api/system/prefs")
def update_system_prefs(payload: SystemPrefsUpdate):
    """Merge provided preference fields and persist atomically."""
    updates = payload.model_dump(exclude_unset=True, exclude_none=True)
    return user_prefs.save_prefs(updates)


@app.get("/api/system/update-check")
def check_system_updates(force: bool = Query(False, description="Bypass 24h update check cache")):
    """Check GitHub Releases API for newer versions with 24h cache and offline fallback."""
    return system_service.check_github_update(force=force)


@app.get("/api/system/diagnostics")
def get_system_diagnostics(tail_lines: int = Query(80, ge=10, le=200)):
    """Return sanitized system summary, recent log tail, crash marker, and GitHub issue URL."""
    return system_service.get_diagnostics_bundle(tail_lines=tail_lines)


@app.post("/api/system/diagnostics/ack")
def ack_system_diagnostics():
    """Clear the persisted crash marker after user acknowledgment."""
    cleared = system_service.clear_crash_marker()
    return {"cleared": cleared}


@app.post("/api/system/shutdown")
def shutdown_system():
    """Initiate a clean shutdown of the local server."""
    threading.Thread(target=_trigger_process_shutdown, daemon=True).start()
    return {"status": "shutting_down"}


@app.get("/api/system/bootstrap-status")
def get_system_bootstrap_status():
    """Returns first-run database bootstrap progress and status."""
    import sync_pipeline
    return sync_pipeline.get_bootstrap_status()


@app.post("/api/system/bootstrap")
def trigger_system_bootstrap():
    """Triggers non-blocking first-run market data bootstrap."""
    import sync_pipeline
    sync_pipeline.start_bootstrap_async(force=True)
    return sync_pipeline.get_bootstrap_status()


@app.post("/api/system/sync")
def trigger_system_sync(payload: Optional[Dict[str, Any]] = None):
    """
    Triggers asynchronous synchronization pipeline job:
    job = 'masters' | 'eod' | 'fundamentals' | 'all'
    """
    job = (payload or {}).get("job", "all")
    import sync_pipeline
    import threading
    
    t = threading.Thread(target=sync_pipeline.run_sync_pipeline, args=(job,), daemon=True)
    t.start()
    
    return {
        "data": {
            "status": "queued",
            "job": job,
            "message": f"Synchronization job '{job}' started asynchronously."
        },
        "meta": {
            "source": "sync_pipeline",
            "as_of": datetime.now().isoformat(),
            "freshness": "live",
            "warnings": []
        }
    }


# ============================================================================
# IDEA CONVERGENCE DISCOVERY ENGINE (STAGE 4)
# ============================================================================

@app.get("/api/discovery/convergence")
def get_idea_convergence(
    sector: Optional[str] = Query(None, description="Filter by canonical sector"),
    segment: Optional[str] = Query(None, description="Filter by segment: MAINBOARD or SME"),
    mcap_bucket: Optional[str] = Query(None, description="Filter by Mcap: LARGE, MID, SMALL, MICRO"),
    min_score: float = Query(0.0, description="Minimum total convergence score (0-100)")
):
    """
    Exposes Idea Convergence screener rankings backed 100% by SQLite queries on data/terminal.db.
    Transparent 4-pillar multi-factor model (25% weight each):
    1. Sector Momentum (25%)
    2. Price & Delivery Confirmation (25%)
    3. Smart Money & Catalysts (25%)
    4. Valuation Guardrail (25%)
    """
    import convergence_service
    res = convergence_service.get_idea_convergence_data(
        sector=sector,
        segment=segment,
        mcap_bucket=mcap_bucket,
        min_score=min_score
    )
    return {
        "data": {
            "sector_heatmap": res.get("sector_heatmap", []),
            "stocks": res.get("stocks", []),
            "total_count": res.get("total_count", 0)
        },
        "meta": res.get("meta", {
            "source": "NSE Bhavcopy + Corporate Deals + Fundamentals (data/terminal.db)",
            "as_of": datetime.now().isoformat(),
            "freshness": "eod",
            "warnings": []
        })
    }


@app.middleware("http")
async def add_cache_control_header(request, call_next):
    response = await call_next(request)
    if request.url.path.startswith("/api/") or request.url.path in ("/", "/static/app.js", "/static/index.html", "/static/styles.css", "/static/sw.js"):
        response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"
    return response


# Mount static directory for frontend assets
os.makedirs(STATIC_DIR, exist_ok=True)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
def serve_index():
    index_path = os.path.join(STATIC_DIR, "index.html")
    if os.path.exists(index_path):
        return FileResponse(
            index_path,
            headers={
                "Cache-Control": "no-cache, no-store, must-revalidate",
                "Pragma": "no-cache",
                "Expires": "0"
            }
        )
    return JSONResponse({"message": "Frontend static files are being initialized."})

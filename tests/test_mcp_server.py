import importlib
import sqlite3
import sys
import threading
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _reload_mcp_stack():
    import app_paths
    import db
    import market_data_engine
    import mcp_server

    importlib.reload(app_paths)
    importlib.reload(db)
    importlib.reload(market_data_engine)
    importlib.reload(mcp_server)
    return app_paths, db, market_data_engine, mcp_server


def test_mcp_tools_registered_and_bounded(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, mcp_server = _reload_mcp_stack()
    db.init_db()
    market_data_engine.init_db()

    tool_names = {t.name for t in mcp_server.mcp._tool_manager.list_tools()}
    expected_tools = {
        "get_stock_snapshot",
        "get_quarterly_results",
        "get_recent_filings",
        "screen_rs_leaders",
        "get_market_breadth",
        "get_bulk_block_deals",
        "get_watchlist",
        "get_portfolio_summary",
    }
    assert expected_tools <= tool_names

    wl = mcp_server.get_watchlist()
    assert isinstance(wl, dict)
    assert wl["count"] == 0
    assert wl["watchlists"] == []

    port = mcp_server.get_portfolio_summary()
    assert isinstance(port, dict)
    assert port["count"] == 0
    assert port["portfolios"] == []


def test_limit_clamping_enforced(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, mcp_server = _reload_mcp_stack()
    db.init_db()
    market_data_engine.init_db()

    assert mcp_server._clamp_limit(0) == 1
    assert mcp_server._clamp_limit(-5) == 1
    assert mcp_server._clamp_limit(15) == 15
    assert mcp_server._clamp_limit(999) == 30

    # Seed 40 quarterly results rows and verify limit=100 is clamped to 30
    with db.get_db_connection() as conn:
        for i in range(40):
            sym = f"SYM{i:02d}"
            conn.execute(
                """
                INSERT OR REPLACE INTO symbols (symbol, company_name, segment, sector, updated_at)
                VALUES (?, ?, 'MAINBOARD', 'IT', '2026-12-06T00:00:00')
                """,
                (sym, f"Company {i}"),
            )
            conn.execute(
                """
                INSERT INTO quarterly_results (
                    symbol, company_name, quarter_label, period_ended, filing_date,
                    result_type, revenue_cr, pat_cr, exchange, updated_at
                )
                VALUES (?, ?, 'Q2 FY27', '2026-09-30', '2026-11-01', 'Consolidated', ?, ?, 'NSE', '2026-12-06T00:00:00')
                """,
                (sym, f"Company {i}", 100.0 + i, 10.0 + i),
            )
        conn.commit()

    res = mcp_server.get_quarterly_results(limit=100)
    assert isinstance(res, dict)
    assert res["limit"] == 30
    assert len(res["results"]) == 30
    assert res["total"] == 40

    snap = mcp_server.get_stock_snapshot("SYM00")
    assert snap["symbol"] == "SYM00"
    assert snap["company_name"] == "Company 0"

    rs = mcp_server.screen_rs_leaders(limit=50)
    assert rs["limit"] == 30
    assert rs["empty"] is True

    mb = mcp_server.get_market_breadth(limit=50)
    assert mb["limit"] == 30
    assert mb["empty"] is True


def test_concurrent_sqlite_wal_read_during_write(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, mcp_server = _reload_mcp_stack()
    mcp_server._ensure_db_initialized()

    db_path = db.get_db_path()
    writer_conn = sqlite3.connect(str(db_path), timeout=30.0)
    writer_conn.execute("PRAGMA journal_mode = WAL;")
    writer_conn.execute("PRAGMA busy_timeout = 10000;")

    # Verify WAL mode is active
    mode = writer_conn.execute("PRAGMA journal_mode;").fetchone()[0]
    assert mode.lower() == "wal"

    # Hold an active uncommitted write transaction on writer_conn
    writer_conn.execute("BEGIN IMMEDIATE;")
    writer_conn.execute(
        "INSERT INTO watchlists (name, created_at) VALUES ('ConcurrentWL', '2026-12-06T00:00:00')"
    )

    read_result = {}
    read_error = []

    def _reader():
        try:
            read_result["wl"] = mcp_server.get_watchlist()
        except Exception as exc:
            read_error.append(exc)

    t = threading.Thread(target=_reader)
    t.start()
    t.join(timeout=5.0)

    writer_conn.commit()
    writer_conn.close()

    assert not t.is_alive(), "Reader thread blocked on WAL write transaction"
    assert not read_error, f"Reader thread raised: {read_error}"
    assert isinstance(read_result["wl"], dict)
    # Reader ran before commit, so it should see 0 watchlists cleanly without locking error
    assert read_result["wl"]["count"] == 0

    # After commit, reader sees the new watchlist
    after = mcp_server.get_watchlist()
    assert after["count"] == 1
    assert after["watchlists"][0]["name"] == "ConcurrentWL"


def test_populated_payload_field_mappings_all_tools(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, mcp_server = _reload_mcp_stack()
    mcp_server._ensure_db_initialized()

    # 1. get_stock_snapshot (canonical price + symbols table + market_status session_label)
    with db.get_db_connection() as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO symbols (symbol, company_name, segment, sector, updated_at)
            VALUES ('TCS', 'Tata Consultancy Services Ltd', 'MAINBOARD', 'IT', '2026-12-06T00:00:00')
            """
        )
        conn.execute(
            """
            INSERT INTO quarterly_results (
                symbol, company_name, quarter_label, period_ended, filing_date,
                result_type, revenue_cr, revenue_yoy_pct, pat_cr, pat_yoy_pct, eps, exchange, updated_at
            )
            VALUES ('TCS', 'Tata Consultancy Services Ltd', 'Q2 FY27', '2026-09-30', '2026-10-15',
                    'Consolidated', 64000.0, 8.5, 12000.0, 9.2, 33.1, 'NSE', '2026-12-06T00:00:00')
            """
        )
        conn.commit()

    monkeypatch.setattr(
        mcp_server.quote_service,
        "get_canonical_price_info",
        lambda sym, fetch_network=False: {
            "symbol": "TCS",
            "cmp": 4120.5,
            "prev_close": 4080.0,
            "change": 40.5,
            "change_pct": 0.99,
        },
    )
    monkeypatch.setattr(
        mcp_server.quote_service,
        "get_market_status",
        lambda: {"is_open": False, "session_label": "Closed (Post-Market)"},
    )
    snap = mcp_server.get_stock_snapshot("TCS")
    assert snap["symbol"] == "TCS"
    assert snap["company_name"] == "Tata Consultancy Services Ltd"
    assert snap["cmp"] == 4120.5
    assert snap["change_pct"] == 0.99
    assert snap["market_status"] == {"is_open": False, "status": "Closed (Post-Market)"}

    # 2. get_quarterly_results
    qres = mcp_server.get_quarterly_results(symbol="TCS", limit=5)
    assert qres["count"] == 1
    assert qres["results"][0]["symbol"] == "TCS"
    assert qres["results"][0]["revenue_cr"] == 64000.0
    assert qres["results"][0]["pat_cr"] == 12000.0

    # 3. get_recent_filings (camelCase keys from filings_service._format_filing)
    monkeypatch.setattr(
        mcp_server.filings_service,
        "get_all_filings",
        lambda days_back=3, exchange=None: [
            {
                "symbol": "TCS",
                "companyName": "Tata Consultancy Services Ltd",
                "exchange": "NSE",
                "dateTime": "2026-12-06 10:00:00",
                "headline": "Board Meeting Intimation",
                "attachmentUrl": "https://example.com/filing.pdf",
            }
        ],
    )
    filings = mcp_server.get_recent_filings(limit=10)
    assert filings["count"] == 1
    f0 = filings["filings"][0]
    assert f0["symbol"] == "TCS"
    assert f0["company_name"] == "Tata Consultancy Services Ltd"
    assert f0["date"] == "2026-12-06 10:00:00"
    assert f0["subject"] == "Board Meeting Intimation"
    assert f0["attachment_url"] == "https://example.com/filing.pdf"

    # 4. screen_rs_leaders (name, rsi_14, stance from rsi_service.calculate_rsi_analytics)
    monkeypatch.setattr(
        mcp_server.rsi_service,
        "get_rsi_summary",
        lambda universe="ALL_NSE_EQ": {
            "empty": False,
            "syncing": False,
            "benchmark": {"symbol": "^NSEI", "rsi": 55.0},
            "summary": {"total_tracked": 1},
            "stocks": [
                {
                    "symbol": "TCS",
                    "name": "Tata Consultancy Services Ltd",
                    "sector": "IT",
                    "cmp": 4120.5,
                    "rsi_14": 68.4,
                    "rsi_spread": 13.4,
                    "stance": "POWERING UP",
                }
            ],
        },
    )
    rs = mcp_server.screen_rs_leaders(universe="ALL_NSE_EQ", limit=10)
    assert rs["count"] == 1
    l0 = rs["leaders"][0]
    assert l0["symbol"] == "TCS"
    assert l0["company_name"] == "Tata Consultancy Services Ltd"
    assert l0["rsi"] == 68.4
    assert l0["rsi_spread"] == 13.4
    assert l0["quadrant"] == "POWERING UP"

    # 5. get_market_breadth
    monkeypatch.setattr(
        mcp_server.breadth_service,
        "get_market_breadth_data",
        lambda universe="ALL_NSE_EQ": {
            "universe": universe,
            "empty": False,
            "syncing": False,
            "updated_at": "12:50 PM, 06 Dec 2026",
            "summary": {"total_tracked": 500, "advances": 320, "declines": 180},
            "scanners": {
                "stage2_entered": {"name": "Stage 2 Breakouts", "count": 12, "items": [{"symbol": "TCS"}]},
            },
            "sector_40w_rankings": [{"sector": "IT", "pct_above_40w": 72.5}],
        },
    )
    mb = mcp_server.get_market_breadth(limit=5)
    assert mb["empty"] is False
    assert mb["summary"]["advances"] == 320
    assert mb["scanner_counts"]["stage2_entered"] == {"name": "Stage 2 Breakouts", "count": 12}
    assert mb["sector_rankings"] == [{"sector": "IT", "pct_above_40w": 72.5}]

    # 6. get_bulk_block_deals
    seen_deal_kwargs = {}

    def _fake_deals(**kwargs):
        seen_deal_kwargs.update(kwargs)
        return [
            {
                "iso_date": "2026-12-05",
                "exchange": "NSE",
                "deal_type": "BULK",
                "symbol": "TCS",
                "security_name": "Tata Consultancy Services",
                "client_name": "ALPHA FUND",
                "buy_sell": "BUY",
                "quantity": 100000,
                "price": 4100.0,
                "value_cr": 41.0,
                "is_tracked": 1,
                "tracked_entity_name": "Alpha Fund",
            }
        ]

    monkeypatch.setattr(
        mcp_server.deals_service,
        "get_market_deals_filtered",
        _fake_deals,
    )
    deals = mcp_server.get_bulk_block_deals(symbol="TCS", limit=5)
    assert seen_deal_kwargs.get("sync_live") is False
    assert deals["count"] == 1
    d0 = deals["deals"][0]
    assert d0["symbol"] == "TCS"
    assert d0["deal_type"] == "BULK"
    assert d0["value_cr"] == 41.0
    assert d0["is_tracked"] is True

    # 7. get_watchlist(include_quotes=True) with dayPct fallback
    monkeypatch.setattr(
        mcp_server.watchlist_service,
        "get_all_watchlists_meta",
        lambda: [{"id": "wl-1", "name": "Core", "symbolCount": 1, "symbols": ["TCS"]}],
    )
    monkeypatch.setattr(
        mcp_server.watchlist_service,
        "fetch_watchlist_quotes",
        lambda syms: [{"cleanSymbol": "TCS", "cmp": 4120.5, "dayPct": 1.25}],
    )
    wl = mcp_server.get_watchlist(include_quotes=True)
    assert wl["count"] == 1
    assert wl["watchlists"][0]["quotes"] == [{"symbol": "TCS", "cmp": 4120.5, "day_change_pct": 1.25}]

    # 8. get_portfolio_summary(include_quotes=False & True) with camelCase fallbacks and stripped transactions
    monkeypatch.setattr(
        mcp_server.portfolio_service,
        "get_all_portfolios_meta",
        lambda: [
            {
                "id": "port-1",
                "name": "Main",
                "symbolCount": 1,
                "symbols": ["TCS"],
                "holdings": [{"symbol": "TCS", "qty": 10, "avgPrice": 3900.0, "transactions": [{"id": 1}]}],
            }
        ],
    )
    monkeypatch.setattr(
        mcp_server.portfolio_service,
        "get_portfolio_quotes",
        lambda pid: {
            "summary": {"total_invested": 39000.0, "total_current": 41205.0},
            "quotes": [
                {
                    "cleanSymbol": "TCS",
                    "cmp": 4120.5,
                    "qty": 10,
                    "avgPrice": 3900.0,
                    "currentValue": 41205.0,
                    "pnl": 2205.0,
                    "pnlPct": 5.65,
                }
            ],
        },
    )
    port_no_q = mcp_server.get_portfolio_summary(include_quotes=False)
    assert port_no_q["portfolios"][0]["holdings"] == [{"symbol": "TCS", "qty": 10, "avg_price": 3900.0}]
    assert "transactions" not in port_no_q["portfolios"][0]["holdings"][0]

    port_q = mcp_server.get_portfolio_summary(include_quotes=True)
    assert port_q["portfolios"][0]["summary"] == {"total_invested": 39000.0, "total_current": 41205.0}
    assert port_q["portfolios"][0]["quotes"] == [
        {
            "symbol": "TCS",
            "cmp": 4120.5,
            "qty": 10,
            "avg_price": 3900.0,
            "current_value": 41205.0,
            "pnl": 2205.0,
            "pnl_pct": 5.65,
        }
    ]


def test_screen_rs_leaders_filters_by_quadrant(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, mcp_server = _reload_mcp_stack()
    mcp_server._ensure_db_initialized()

    monkeypatch.setattr(
        mcp_server.rsi_service,
        "get_rsi_summary",
        lambda universe="ALL_NSE_EQ": {
            "empty": False,
            "syncing": False,
            "stocks": [
                {
                    "symbol": "TCS",
                    "name": "TCS Ltd",
                    "sector": "IT",
                    "cmp": 4100.0,
                    "rsi_14": 74.0,
                    "rsi_spread": 18.0,
                    "quadrant_label": "POWERING UP",
                },
                {
                    "symbol": "INFY",
                    "name": "Infosys Ltd",
                    "sector": "IT",
                    "cmp": 1850.0,
                    "rsi_14": 65.0,
                    "rsi_spread": 9.0,
                    "stance": "Bullish (60 - 70)",
                },
                {
                    "symbol": "WIPRO",
                    "name": "Wipro Ltd",
                    "sector": "IT",
                    "cmp": 540.0,
                    "rsi_14": 39.0,
                    "rsi_spread": -12.0,
                    "quadrant_label": "COOLING OFF",
                },
            ],
        },
    )

    res_power = mcp_server.screen_rs_leaders(quadrant="powering up")
    assert [r["symbol"] for r in res_power["leaders"]] == ["TCS"]

    res_bullish = mcp_server.screen_rs_leaders(quadrant="BULLISH")
    assert [r["symbol"] for r in res_bullish["leaders"]] == ["INFY"]


def test_get_bulk_block_deals_reads_local_sqlite_without_live_sync(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, mcp_server = _reload_mcp_stack()
    import deals_service
    importlib.reload(deals_service)
    mcp_server._ensure_db_initialized()
    deals_service.init_db()

    with db.get_db_connection() as conn:
        conn.execute(
            """
            INSERT INTO deals (
                exchange, date, iso_date, symbol, security_name, client_name,
                deal_type, buy_sell, quantity, price, value_cr, is_tracked
            ) VALUES (
                'NSE', '05-DEC-2026', '2026-12-05', 'RELIANCE', 'Reliance Industries',
                'TEST FUND', 'BULK', 'BUY', 10000, 2800.0, 2.8, 0
            )
            """
        )
        conn.commit()

    def _forbid_sync():
        raise AssertionError("MCP get_bulk_block_deals must not call sync_exchange_deals")

    monkeypatch.setattr(deals_service, "sync_exchange_deals", _forbid_sync)

    res = mcp_server.get_bulk_block_deals(symbol="RELIANCE", limit=10)
    assert res["count"] == 1
    assert res["deals"][0]["symbol"] == "RELIANCE"
    assert res["deals"][0]["value_cr"] == 2.8

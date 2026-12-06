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

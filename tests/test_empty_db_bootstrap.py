import importlib
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _reload_core_modules():
    import app_paths
    import db
    import market_data_engine
    import sync_pipeline
    import rsi_service
    import breadth_service
    import atlas_service

    importlib.reload(app_paths)
    importlib.reload(db)
    importlib.reload(market_data_engine)
    importlib.reload(sync_pipeline)
    importlib.reload(rsi_service)
    importlib.reload(breadth_service)
    importlib.reload(atlas_service)
    return app_paths, db, market_data_engine, sync_pipeline, rsi_service, breadth_service, atlas_service


def test_db_backups_dir_uses_app_paths(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, *_ = _reload_core_modules()
    backups_dir = db.get_backups_dir()
    assert backups_dir == tmp_path / "backups"
    assert backups_dir.exists()


def test_empty_db_returns_graceful_response(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, _, rsi_service, breadth_service, atlas_service = _reload_core_modules()

    db.init_db()
    market_data_engine.init_db()

    assert (tmp_path / "terminal.db").exists()
    assert (tmp_path / "market_cache.db").exists()

    rsi_res = rsi_service.get_rsi_summary(force_refresh=True, universe="NIFTY 500")
    assert isinstance(rsi_res, dict)
    assert "stocks" in rsi_res
    assert rsi_res["stocks"] == []
    assert isinstance(rsi_res.get("syncing"), bool)

    rsi_ts = rsi_service.get_rsi_transition_series("^NSEI")
    assert isinstance(rsi_ts, dict)
    assert rsi_ts.get("dates") == []
    assert isinstance(rsi_ts.get("syncing"), bool)

    breadth_res = breadth_service.get_market_breadth_data(force_refresh=True, universe="NIFTY 500")
    assert isinstance(breadth_res, dict)
    assert "constituents" in breadth_res
    assert breadth_res["constituents"] == []
    assert isinstance(breadth_res.get("syncing"), bool)

    breadth_ts = breadth_service.get_sector_ema_breadth_timeseries()
    assert isinstance(breadth_ts, dict)
    assert breadth_ts.get("dates") == []
    assert isinstance(breadth_ts.get("syncing"), bool)

    atlas_res = atlas_service.get_atlas_analytics_data(force_refresh=True, universe="NIFTY 500")
    assert isinstance(atlas_res, dict)
    assert isinstance(atlas_res.get("all_stocks"), list)
    assert isinstance(atlas_res.get("syncing"), bool)


def test_rsi_analytics_with_constituents_but_empty_daily_bars(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    _, db, market_data_engine, _, rsi_service, _, _ = _reload_core_modules()

    db.init_db()
    market_data_engine.init_db()

    fake_constituents = [
        {"cleanSymbol": "RELIANCE", "symbol": "RELIANCE.NS", "name": "Reliance Industries", "sector": "Energy", "mcapCr": 1900000}
    ]
    with patch.object(rsi_service, "_load_universe_constituents", return_value=fake_constituents):
        res = rsi_service.calculate_rsi_analytics("NIFTY 500")

    assert isinstance(res, dict)
    assert res.get("stocks") == []
    assert res.get("sectors") == []
    assert isinstance(res.get("syncing"), bool)


def test_bootstrap_status_and_first_launch_bootstrap(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, sync_pipeline, *_ = _reload_core_modules()

    db.init_db()
    market_data_engine.init_db()

    assert sync_pipeline.is_database_empty() is True
    status = sync_pipeline.get_bootstrap_status()
    assert set(["state", "progress", "message"]).issubset(status.keys())
    assert status["state"] in ("idle", "running", "ready", "error")

    def _populate_masters():
        with db.get_db_connection() as conn:
            conn.execute(
                "INSERT INTO symbols (symbol, company_name, segment, is_active, updated_at) VALUES ('RELIANCE', 'Reliance', 'MAINBOARD', 1, '2026-01-01')"
            )
            conn.commit()
        return 1

    def _populate_eod():
        with market_data_engine.get_db_connection() as mconn:
            mconn.execute(
                "INSERT INTO daily_bars (symbol, bar_date, close) VALUES ('RELIANCE', '2026-01-01', 2500.0)"
            )
            mconn.commit()
        return 1

    with patch.object(sync_pipeline, "sync_masters", side_effect=_populate_masters), \
         patch.object(sync_pipeline, "sync_eod", side_effect=_populate_eod), \
         patch.object(sync_pipeline, "sync_fundamentals", return_value=1):
        final_status = sync_pipeline.run_first_launch_bootstrap(force=True)

    assert final_status["state"] == "ready"
    assert final_status["progress"] == 100


def test_offline_bootstrap_sets_error_when_db_remains_empty(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, sync_pipeline, *_ = _reload_core_modules()

    db.init_db()
    market_data_engine.init_db()

    with patch.object(sync_pipeline, "sync_masters", return_value=0), \
         patch.object(sync_pipeline, "sync_eod", return_value=0), \
         patch.object(sync_pipeline, "sync_fundamentals", return_value=0):
        final_status = sync_pipeline.run_first_launch_bootstrap(force=True)

    assert final_status["state"] == "error"
    assert "offline" in final_status["message"].lower() or "failed" in final_status["message"].lower()


def test_start_bootstrap_async_sets_running_immediately(tmp_path, monkeypatch):
    import threading
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, sync_pipeline, *_ = _reload_core_modules()

    db.init_db()
    market_data_engine.init_db()

    gate = threading.Event()

    def _slow_steps():
        gate.wait(timeout=2.0)
        return sync_pipeline.get_bootstrap_status()

    with patch.object(sync_pipeline, "_execute_bootstrap_steps", side_effect=_slow_steps):
        started = sync_pipeline.start_bootstrap_async(force=True)
        assert started is True
        assert sync_pipeline.get_bootstrap_status()["state"] == "running"
        assert sync_pipeline.start_bootstrap_async(force=True) is False
        gate.set()


def test_lifespan_and_system_bootstrap_endpoints(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, sync_pipeline, *_ = _reload_core_modules()
    import main
    importlib.reload(main)

    with patch.object(sync_pipeline, "start_bootstrap_async", return_value=True) as mock_start, \
         patch.object(main, "refresh_exchange_universe_snapshot", return_value=None), \
         patch.object(market_data_engine, "reconcile_market_data_if_needed", return_value=None):
        with TestClient(main.app) as client:
            assert (tmp_path / "terminal.db").exists()
            assert (tmp_path / "market_cache.db").exists()
            mock_start.assert_called_once()

            r_status = client.get("/api/system/bootstrap-status")
            assert r_status.status_code == 200
            body = r_status.json()
            assert "state" in body
            assert "progress" in body
            assert "message" in body

            r_post = client.post("/api/system/bootstrap")
            assert r_post.status_code == 200
            assert "state" in r_post.json()

            assert client.get("/api/rsi/summary").status_code == 200
            assert client.get("/api/breadth/summary").status_code == 200
            assert client.get("/api/atlas/data").status_code == 200

            r_disc = client.get("/api/results/disclosures")
            assert r_disc.status_code == 200
            disc_body = r_disc.json()
            assert disc_body["data"] == []
            assert disc_body["meta"]["total"] == 0

            r_scr = client.get("/api/results/screener")
            assert r_scr.status_code == 200
            assert r_scr.json() == []


def test_disclosures_handles_row_without_filing_date_and_empty_daily_bars(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, *_ = _reload_core_modules()
    import results_service
    importlib.reload(results_service)

    db.init_db()
    market_data_engine.init_db()

    with db.get_db_connection() as conn:
        conn.execute(
            """
            INSERT INTO symbols (symbol, company_name, segment, is_active, updated_at)
            VALUES ('TCS', 'Tata Consultancy Services', 'MAINBOARD', 1, '2026-12-06')
            """
        )
        conn.execute(
            """
            INSERT INTO quarterly_results (
                symbol, company_name, quarter_label, period_ended, filing_date,
                result_type, revenue_cr, pat_cr, exchange, updated_at
            )
            VALUES ('TCS', 'Tata Consultancy Services', 'Q2 FY27', '2026-09-30', '',
                    'Consolidated', 64000.0, 12000.0, 'NSE', '2026-12-06')
            """
        )
        conn.commit()

    res = results_service.get_all_listed_quarterly_results()
    assert res["meta"]["total"] == 1
    assert len(res["data"]) == 1
    assert res["data"][0]["symbol"] == "TCS"
    assert res["data"][0]["price_announce"] is None


def test_sync_eod_calls_get_market_breadth_data(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, db, market_data_engine, sync_pipeline, rsi_service, breadth_service, _ = _reload_core_modules()

    db.init_db()
    market_data_engine.init_db()

    called = []

    def _fake_breadth(force_refresh=False, universe="ALL_NSE_EQ"):
        called.append(force_refresh)
        return {"constituents": [{"symbol": "TCS"}], "empty": False}

    with patch.object(market_data_engine, "reconcile_market_data_if_needed", return_value=None), \
         patch.object(breadth_service, "clear_breadth_cache"), \
         patch.object(breadth_service, "get_market_breadth_data", side_effect=_fake_breadth), \
         patch.object(rsi_service, "clear_rsi_cache"), \
         patch.object(rsi_service, "get_rsi_summary", return_value={"stocks": []}):
        rows_updated = sync_pipeline.sync_eod()

    assert called == [True]
    assert rows_updated >= 1
    cached = db.get_cached_payload("market_breadth_snapshot")
    assert cached == {"constituents": [{"symbol": "TCS"}], "empty": False}


def test_index_service_reads_bars_from_market_data_engine(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    _, db, market_data_engine, *_ = _reload_core_modules()
    import index_service
    importlib.reload(index_service)

    db.init_db()
    market_data_engine.init_db()

    with market_data_engine.get_db_connection() as mconn:
        mconn.execute(
            "INSERT INTO daily_bars (symbol, bar_date, close) VALUES ('^NSEI', '2026-12-04', 24500.0)"
        )
        mconn.execute(
            "INSERT INTO daily_bars (symbol, bar_date, close) VALUES ('^NSEI', '2026-12-05', 24650.5)"
        )
        mconn.commit()

    closes = index_service._get_db_bars_for_symbol("^NSEI")
    assert closes == [24500.0, 24650.5]


def test_legacy_quarterly_results_and_deals_connection_pragmas(tmp_path, monkeypatch):
    import sqlite3

    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    legacy_db = tmp_path / "terminal.db"
    raw_conn = sqlite3.connect(str(legacy_db))
    raw_conn.execute(
        """
        CREATE TABLE quarterly_results (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL,
            isin TEXT,
            company_name TEXT,
            quarter_label TEXT NOT NULL,
            period_ended TEXT,
            filing_date TEXT NOT NULL,
            result_type TEXT,
            revenue_cr REAL,
            revenue_yoy_pct REAL,
            pat_cr REAL,
            pat_yoy_pct REAL,
            eps REAL,
            filing_url TEXT,
            exchange TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(symbol, period_ended, result_type)
        )
        """
    )
    raw_conn.execute(
        """
        CREATE TABLE technical_snapshot (
            symbol TEXT PRIMARY KEY,
            as_of_date TEXT NOT NULL,
            close REAL,
            updated_at TEXT NOT NULL
        )
        """
    )
    raw_conn.commit()
    raw_conn.close()

    _, db, market_data_engine, *_ = _reload_core_modules()
    import results_service
    import deals_service
    importlib.reload(results_service)
    importlib.reload(deals_service)

    db.init_db()
    results_service.init_results_db()

    with db.get_db_connection() as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO symbols (symbol, company_name, segment, is_active, updated_at)
            VALUES ('INFY', 'Infosys Ltd', 'MAINBOARD', 1, '2026-12-06')
            """
        )
        conn.commit()

    # Upsert via results_service (uses ON CONFLICT(symbol, quarter)) must work on upgraded legacy schema
    results_service._upsert_batch_into_db(
        [
            {
                "symbol": "INFY",
                "company": "Infosys Ltd",
                "quarter": "Q2 FY27",
                "quarter_raw": "Sep 2026",
                "filing_date": "15 Oct 2026",
                "filing_date_iso": "2026-10-15 16:00:00",
                "highlights": {
                    "revenue": {"raw_curr": 41000.0, "yoy_pct": "+5.0%"},
                    "ebitda": {"raw_curr": 9800.0, "yoy_pct": "+6.0%"},
                    "opm": {"curr": "23.9%"},
                    "pat": {"raw_curr": 6500.0, "yoy_pct": "+7.0%"},
                    "npm": {"curr": "15.8%"},
                    "eps": {"raw_curr": 15.6, "yoy_pct": "+7.0%"},
                },
                "valuation": {"post_pe": 25.0, "market_cap_cr": 750000.0},
            }
        ]
    )

    disc = results_service.get_all_listed_quarterly_results()
    assert disc["meta"]["total"] == 1
    assert disc["data"][0]["symbol"] == "INFY"
    scr = results_service.query_results_screener(limit=10)
    assert len(scr) == 1
    assert scr[0]["symbol"] == "INFY"

    # Verify deals_service resolves dynamic IST_DATA_DIR and sets WAL + busy_timeout >= 10000
    dconn = deals_service.get_db_connection()
    try:
        assert dconn.execute("PRAGMA journal_mode;").fetchone()[0].lower() == "wal"
        assert int(dconn.execute("PRAGMA busy_timeout;").fetchone()[0]) >= 10000
        db_list = dconn.execute("PRAGMA database_list;").fetchall()
        assert str(tmp_path / "terminal.db") in str(db_list[0][2])
    finally:
        dconn.close()

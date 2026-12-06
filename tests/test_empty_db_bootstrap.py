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

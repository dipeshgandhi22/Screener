import importlib
import json
import sys
from pathlib import Path


def _reload_app_paths():
    import app_paths
    return importlib.reload(app_paths)


def test_os_data_dir_resolution_win32(monkeypatch, tmp_path):
    monkeypatch.delenv("IST_DATA_DIR", raising=False)
    monkeypatch.delenv("IST_DEV_LOCAL", raising=False)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path))

    app_paths = _reload_app_paths()
    assert app_paths.get_data_dir() == tmp_path / "IndianStockTerminal" / "data"


def test_os_data_dir_resolution_win32_fallback(monkeypatch, tmp_path):
    monkeypatch.delenv("IST_DATA_DIR", raising=False)
    monkeypatch.delenv("IST_DEV_LOCAL", raising=False)
    monkeypatch.delenv("LOCALAPPDATA", raising=False)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setenv("HOME", str(tmp_path))

    app_paths = _reload_app_paths()
    assert app_paths.get_data_dir() == tmp_path / "AppData" / "Local" / "IndianStockTerminal" / "data"


def test_os_data_dir_resolution_darwin(monkeypatch, tmp_path):
    monkeypatch.delenv("IST_DATA_DIR", raising=False)
    monkeypatch.delenv("IST_DEV_LOCAL", raising=False)
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setenv("HOME", str(tmp_path))

    app_paths = _reload_app_paths()
    assert (
        app_paths.get_data_dir()
        == tmp_path / "Library" / "Application Support" / "IndianStockTerminal" / "data"
    )


def test_os_data_dir_resolution_linux(monkeypatch, tmp_path):
    monkeypatch.delenv("IST_DATA_DIR", raising=False)
    monkeypatch.delenv("IST_DEV_LOCAL", raising=False)
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setenv("HOME", str(tmp_path))

    app_paths = _reload_app_paths()
    assert app_paths.get_data_dir() == tmp_path / ".local" / "share" / "IndianStockTerminal" / "data"


def test_dev_local_uses_bundle_dir(monkeypatch):
    monkeypatch.delenv("IST_DATA_DIR", raising=False)
    monkeypatch.setenv("IST_DEV_LOCAL", "1")

    app_paths = _reload_app_paths()
    assert app_paths.get_data_dir() == app_paths.BUNDLE_DIR


def test_ist_data_dir_overrides_dev_local(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DEV_LOCAL", "1")
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))

    app_paths = _reload_app_paths()
    assert app_paths.get_data_dir() == tmp_path


def test_get_data_path_seeds_empty_user_json_and_resolves_db_in_data_dir(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    app_paths = _reload_app_paths()

    pf_path = app_paths.get_data_path("portfolios.json")
    wl_path = app_paths.get_data_path("watchlists.json")
    db_path = app_paths.get_data_path("terminal.db")

    assert pf_path == tmp_path / "portfolios.json"
    assert wl_path == tmp_path / "watchlists.json"
    assert json.loads(pf_path.read_text(encoding="utf-8")) == {}
    assert json.loads(wl_path.read_text(encoding="utf-8")) == {}
    assert db_path == tmp_path / "terminal.db"


def test_get_data_path_seeds_static_reference_files(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    app_paths = _reload_app_paths()

    csv_path = app_paths.get_data_path("ind_nifty500list.csv")
    assert csv_path == tmp_path / "ind_nifty500list.csv"
    assert csv_path.exists()
    assert csv_path.stat().st_size > 0


def test_user_prefs_defaults_and_roundtrip(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _reload_app_paths()
    import user_prefs
    importlib.reload(user_prefs)

    initial = user_prefs.load_prefs()
    assert initial == {
        "disclaimer_accepted": False,
        "auto_check_updates": True,
        "skipped_version": "",
    }

    prefs = user_prefs.save_prefs({"disclaimer_accepted": True, "skipped_version": "1.0.1"})
    assert prefs["disclaimer_accepted"] is True
    assert prefs["auto_check_updates"] is True
    assert prefs["skipped_version"] == "1.0.1"

    reloaded = user_prefs.load_prefs()
    assert reloaded == {
        "disclaimer_accepted": True,
        "auto_check_updates": True,
        "skipped_version": "1.0.1",
    }
    assert (tmp_path / "user_prefs.json").exists()


def test_user_prefs_corrupt_file_falls_back_to_defaults(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _reload_app_paths()
    import user_prefs
    importlib.reload(user_prefs)

    (tmp_path / "user_prefs.json").write_text("{not valid json", encoding="utf-8")
    assert user_prefs.load_prefs() == {
        "disclaimer_accepted": False,
        "auto_check_updates": True,
        "skipped_version": "",
    }


def test_db_uses_ist_data_dir_and_wal_mode(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _reload_app_paths()
    import db
    importlib.reload(db)

    assert db.get_db_path() == tmp_path / "terminal.db"
    with db.get_db_connection() as conn:
        mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
        assert str(mode).lower() == "wal"

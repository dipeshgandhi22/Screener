import json
import os
import threading
import webbrowser
from fastapi.testclient import TestClient


def test_stale_lockfile_is_replaced(tmp_path):
    lock = tmp_path / "server.lock"
    lock.write_text('{"pid": 99999999, "port": 8000}', encoding="utf-8")
    import run

    assert run.acquire_or_open_existing(lock, 8000, open_browser=False) is True
    data = json.loads(lock.read_text(encoding="utf-8"))
    assert data["pid"] == os.getpid()
    assert data["port"] == 8000


def test_corrupt_lockfile_is_replaced(tmp_path):
    lock = tmp_path / "server.lock"
    lock.write_text("{not-valid-json", encoding="utf-8")
    import run

    assert run.acquire_or_open_existing(lock, 8010, open_browser=False) is True
    data = json.loads(lock.read_text(encoding="utf-8"))
    assert data["pid"] == os.getpid()
    assert data["port"] == 8010


def test_live_lockfile_returns_false(tmp_path):
    lock = tmp_path / "server.lock"
    lock.write_text(json.dumps({"pid": os.getpid(), "port": 8123}), encoding="utf-8")
    import run

    assert run.acquire_or_open_existing(lock, 8000, open_browser=False) is False
    data = json.loads(lock.read_text(encoding="utf-8"))
    assert data["pid"] == os.getpid()
    assert data["port"] == 8123


def test_live_lockfile_opens_existing_browser_url(tmp_path, monkeypatch):
    lock = tmp_path / "server.lock"
    lock.write_text(json.dumps({"pid": os.getpid(), "port": 8123}), encoding="utf-8")
    opened_urls = []
    monkeypatch.setattr(webbrowser, "open", lambda url: opened_urls.append(url) or True)

    import run

    assert run.acquire_or_open_existing(lock, 8000, open_browser=True) is False
    assert opened_urls == ["http://127.0.0.1:8123"]


def test_release_lock_removes_owned_lock_only(tmp_path):
    import run

    owned = tmp_path / "owned.lock"
    assert run.acquire_or_open_existing(owned, 8000, open_browser=False) is True
    assert owned.exists()
    run.release_lock(owned)
    assert not owned.exists()

    foreign = tmp_path / "foreign.lock"
    foreign.write_text(json.dumps({"pid": os.getpid() + 1, "port": 8001}), encoding="utf-8")
    run.release_lock(foreign)
    assert foreign.exists()


def test_health_endpoint(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    import main

    client = TestClient(main.app)
    resp = client.get("/api/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


def test_shutdown_endpoint_triggers_callback(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    import main

    triggered = threading.Event()
    monkeypatch.setattr(main, "_SHUTDOWN_CALLBACK", triggered.set)

    client = TestClient(main.app)
    resp = client.post("/api/system/shutdown")

    assert resp.status_code == 200
    assert resp.json() == {"status": "shutting_down"}
    assert triggered.wait(timeout=2.0)

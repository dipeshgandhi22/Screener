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


def test_shutdown_app_keeps_lock_until_teardown_finishes(tmp_path, monkeypatch):
    import run
    import time

    lock = tmp_path / "server.lock"
    assert run.acquire_or_open_existing(lock, 8000, open_browser=False) is True

    class FakeServer:
        should_exit = False

    fake_server = FakeServer()
    monkeypatch.setattr(run, "_ACTIVE_LOCK_PATH", lock)
    monkeypatch.setattr(run, "_SERVER_INSTANCE", fake_server)

    events = []

    def fake_sleep(secs):
        events.append(("sleep", lock.exists(), fake_server.should_exit, secs))

    def fake_exit(code):
        events.append(("exit", lock.exists(), code))

    monkeypatch.setattr(time, "sleep", fake_sleep)
    monkeypatch.setattr(os, "_exit", fake_exit)

    run._shutdown_app()

    assert events == [
        ("sleep", True, True, 1.0),
        ("exit", False, 0),
    ]


def test_win32_is_pid_alive_uses_typed_windll_and_get_last_error(monkeypatch):
    import ctypes
    from ctypes import wintypes
    import sys
    import run

    class FakeFn:
        def __init__(self, impl):
            self.impl = impl
            self.argtypes = None
            self.restype = None

        def __call__(self, *args):
            return self.impl(*args)

    class FakeKernel32:
        def __init__(self):
            self.OpenProcess = FakeFn(self._open_process)
            self.GetExitCodeProcess = FakeFn(self._get_exit_code)
            self.CloseHandle = FakeFn(lambda h: 1)
            self.mode = "alive"

        def _open_process(self, access, inherit, pid):
            if self.mode in ("denied", "missing"):
                return 0
            return 0x123456789ABCDEF0

        def _get_exit_code(self, handle, exit_code_ptr):
            code = 259 if self.mode == "alive" else 0
            ctypes.cast(exit_code_ptr, ctypes.POINTER(wintypes.DWORD))[0] = code
            return 1

    fake_k32 = FakeKernel32()
    windll_calls = []

    def fake_windll(name, use_last_error=False):
        windll_calls.append((name, use_last_error))
        return fake_k32

    last_error = {"val": 0}
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr(run, "_WIN_KERNEL32", None)
    monkeypatch.setattr(ctypes, "WinDLL", fake_windll, raising=False)
    monkeypatch.setattr(ctypes, "get_last_error", lambda: last_error["val"], raising=False)

    assert run._is_pid_alive(4242) is True
    assert windll_calls == [("kernel32", True)]
    assert fake_k32.OpenProcess.restype is wintypes.HANDLE
    assert fake_k32.OpenProcess.argtypes == [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    assert fake_k32.GetExitCodeProcess.argtypes == [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    assert fake_k32.GetExitCodeProcess.restype is wintypes.BOOL
    assert fake_k32.CloseHandle.argtypes == [wintypes.HANDLE]
    assert fake_k32.CloseHandle.restype is wintypes.BOOL

    fake_k32.mode = "exited"
    assert run._is_pid_alive(4242) is False

    fake_k32.mode = "denied"
    last_error["val"] = 5
    assert run._is_pid_alive(4242) is True

    fake_k32.mode = "missing"
    last_error["val"] = 87
    assert run._is_pid_alive(4242) is False


def test_ensure_std_streams_redirects_none_streams(monkeypatch):
    import sys
    import run

    monkeypatch.setattr(sys, "stdout", None)
    monkeypatch.setattr(sys, "stderr", None)

    try:
        run._ensure_std_streams()
        assert sys.stdout is not None
        assert sys.stderr is not None
        assert sys.stdout.isatty() is False
        assert sys.stderr.isatty() is False
    finally:
        if sys.stdout is not None:
            sys.stdout.close()
        if sys.stderr is not None:
            sys.stderr.close()

"""
Indian Stock Screener - Cross-Platform Browser-First Application Launcher.
Starts the local FastAPI server, enforces single-instance locking via a PID/port
lockfile in DATA_DIR, waits for /api/health, and opens the user's default browser.
"""

import atexit
import ctypes
import json
import os
import socket
import sys
import threading
import time
import urllib.request
import webbrowser
from pathlib import Path
from typing import Optional

import uvicorn

import app_paths
import main

_SERVER_INSTANCE: Optional[uvicorn.Server] = None
_ACTIVE_LOCK_PATH: Optional[Path] = None
_WIN_KERNEL32 = None


def _get_win32_kernel32():
    """Return a typed kernel32 WinDLL instance with last-error capture."""
    global _WIN_KERNEL32
    if _WIN_KERNEL32 is None:
        from ctypes import wintypes

        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        k32.OpenProcess.restype = wintypes.HANDLE
        k32.GetExitCodeProcess.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.DWORD),
        ]
        k32.GetExitCodeProcess.restype = wintypes.BOOL
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        k32.CloseHandle.restype = wintypes.BOOL
        _WIN_KERNEL32 = k32
    return _WIN_KERNEL32


def find_available_port(start_port: int = 8000, max_attempts: int = 50) -> int:
    """Finds the first available TCP port to bind to."""
    for p in range(start_port, start_port + max_attempts):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("127.0.0.1", p))
                return p
            except OSError:
                continue
    return start_port


def _is_pid_alive(pid: int) -> bool:
    """Check whether a process with the given PID is currently running."""
    if pid <= 0:
        return False
    if sys.platform == "win32":
        from ctypes import wintypes

        process_query_limited = 0x1000
        still_active = 259
        error_access_denied = 5
        kernel32 = _get_win32_kernel32()
        handle = kernel32.OpenProcess(process_query_limited, False, pid)
        if not handle:
            return ctypes.get_last_error() == error_access_denied
        try:
            exit_code = wintypes.DWORD()
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return exit_code.value == still_active
            return False
        finally:
            kernel32.CloseHandle(handle)

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _read_lockfile(lock_path: Path) -> tuple[int, int]:
    """Read (pid, port) from a lockfile, returning (0, 0) on missing or corrupt data."""
    try:
        data = json.loads(lock_path.read_text(encoding="utf-8"))
        return int(data.get("pid", 0)), int(data.get("port", 0))
    except Exception:
        return 0, 0


def acquire_or_open_existing(
    lock_path: Path, port: int, open_browser: bool = True
) -> bool:
    """Acquire a single-instance PID/port lockfile or reopen the existing instance.

    Returns True if this process owns the lock, or False if a live instance already
    holds it (opening its browser URL when open_browser is True). Cleans up stale or
    corrupt lockfiles before acquiring.
    """
    lock_path = Path(lock_path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps({"pid": os.getpid(), "port": port}).encode("utf-8")

    for _ in range(3):
        if lock_path.exists():
            existing_pid, existing_port = _read_lockfile(lock_path)
            if existing_pid > 0 and _is_pid_alive(existing_pid):
                if open_browser:
                    target_port = existing_port if existing_port > 0 else port
                    try:
                        webbrowser.open(f"http://127.0.0.1:{target_port}")
                    except Exception:
                        pass
                return False
            try:
                lock_path.unlink(missing_ok=True)
            except OSError:
                pass

        try:
            fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
            try:
                os.write(fd, payload)
            finally:
                os.close(fd)
            return True
        except FileExistsError:
            continue

    return False


def release_lock(lock_path: Path) -> None:
    """Remove the lockfile if it belongs to the current process."""
    lock_path = Path(lock_path)
    if not lock_path.exists():
        return
    pid, _ = _read_lockfile(lock_path)
    if pid == os.getpid():
        try:
            lock_path.unlink(missing_ok=True)
        except OSError:
            pass


def _wait_for_health(port: int, timeout: float = 15.0) -> bool:
    """Poll GET /api/health until the local server responds with HTTP 200."""
    health_url = f"http://127.0.0.1:{port}/api/health"
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(health_url, timeout=1.0) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.15)
    return False


def _auto_open_browser(port: int) -> None:
    """Wait for server health and launch the user's default browser."""
    if _wait_for_health(port):
        try:
            webbrowser.open(f"http://127.0.0.1:{port}")
        except Exception:
            pass


def _shutdown_app() -> None:
    """Stop uvicorn cleanly, then remove the lockfile right before force-exiting."""
    if _SERVER_INSTANCE is not None:
        _SERVER_INSTANCE.should_exit = True
    time.sleep(1.0)
    if _ACTIVE_LOCK_PATH is not None:
        release_lock(_ACTIVE_LOCK_PATH)
    os._exit(0)


def _parse_cli_args(argv: list[str]) -> tuple[Optional[int], bool]:
    """Parse --port and --no-browser from CLI arguments."""
    port = None
    open_browser = "--no-browser" not in argv
    for i, arg in enumerate(argv):
        if arg == "--port" and i + 1 < len(argv):
            try:
                port = int(argv[i + 1])
            except ValueError:
                pass
    return port, open_browser


def _ensure_std_streams() -> None:
    """Redirect None stdio streams to os.devnull for windowed (no-console) builds."""
    if sys.stdout is None:
        sys.stdout = open(os.devnull, "w", encoding="utf-8")
    if sys.stderr is None:
        sys.stderr = open(os.devnull, "w", encoding="utf-8")


_ensure_std_streams()


def launch() -> None:
    """Entry point for browser-first server startup and single-instance locking."""
    global _SERVER_INSTANCE, _ACTIVE_LOCK_PATH
    _ensure_std_streams()

    port, open_browser = _parse_cli_args(sys.argv[1:])
    if port is None:
        port = find_available_port(8000)

    lock_path = app_paths.get_data_dir() / "server.lock"
    if not acquire_or_open_existing(lock_path, port, open_browser=open_browser):
        print("Indian Stock Terminal is already running; opened existing session.")
        return

    _ACTIVE_LOCK_PATH = lock_path
    atexit.register(release_lock, lock_path)
    main.register_shutdown_callback(_shutdown_app)

    print("=" * 65)
    print("  INDIAN STOCK TERMINAL")
    print("  Tailored for Indian Equities (NSE & BSE)")
    print(f"  Starting web server on: http://127.0.0.1:{port}")
    print("=" * 65)
    print("Press Ctrl+C to stop the server.\n")

    if open_browser:
        threading.Thread(target=_auto_open_browser, args=(port,), daemon=True).start()

    config = uvicorn.Config(main.app, host="127.0.0.1", port=port, log_level="info")
    _SERVER_INSTANCE = uvicorn.Server(config)
    try:
        _SERVER_INSTANCE.run()
    finally:
        release_lock(lock_path)


if __name__ == "__main__":
    launch()

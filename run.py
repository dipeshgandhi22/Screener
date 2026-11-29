"""
Indian Stock Screener - Application Launcher
Starts the local server and automatically opens the browser.
"""

import sys
import time
import socket
import threading
import webbrowser
import uvicorn
import main

def find_available_port(start_port: int = 8000, max_attempts: int = 50) -> int:
    """Finds the first available TCP port to bind to."""
    for p in range(start_port, start_port + max_attempts):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(('127.0.0.1', p))
                return p
            except OSError:
                continue
    return start_port

def _auto_open_browser(port: int):
    """Automatically launches the user's default browser after server binds."""
    time.sleep(1.2)
    url = f"http://127.0.0.1:{port}"
    try:
        webbrowser.open(url)
    except Exception:
        pass

if __name__ == "__main__":
    port = None
    for i, arg in enumerate(sys.argv):
        if arg == "--port" and i + 1 < len(sys.argv):
            try:
                port = int(sys.argv[i + 1])
            except ValueError:
                pass

    if port is None:
        port = find_available_port(8000)

    print("=" * 65)
    print("  🚀 INDIAN STOCK TERMINAL (Zero-Install Standalone macOS App)")
    print("  📊 Tailored specifically for Indian Equities (NSE & BSE)")
    print(f"  🌐 Starting web server on: http://127.0.0.1:{port}")
    print("=" * 65)
    print("Press Ctrl+C to stop the server.\n")

    threading.Thread(target=_auto_open_browser, args=(port,), daemon=True).start()
    uvicorn.run(main.app, host="127.0.0.1", port=port, log_level="info")

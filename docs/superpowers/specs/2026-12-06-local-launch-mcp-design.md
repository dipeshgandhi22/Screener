# Design Document: Local Launch (Mac & Windows) + MCP Server

**Date:** 2026-12-06  
**Status:** Ready for Approval

---

## 1. Intent & Why
Make the Indian Stock Terminal app easy and safe to distribute **for free** to other people for personal use on **macOS and Windows**, without hosting a central server or paying infrastructure costs. Users run the app locally in their default web browser (preserving full charts/tables UI), keep their portfolios/watchlists private on their own machine, and can connect their existing AI clients (Claude Desktop, Cursor, Antigravity, Windsurf) via a local **MCP server**—with zero local LLM RAM overhead.

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
1. **Cross-platform Browser Web UI:** Launch FastAPI locally on `127.0.0.1` and open the user's default browser (dropping `pywebview` native window complexity).
2. **Safe, Persistent User Data Storage:** Store all mutable user state (`portfolios.json`, `watchlists.json`) and local SQLite/JSON caches in OS-standard user data directories (`~/Library/Application Support/IndianStockTerminal/data` on macOS, `%LOCALAPPDATA%\IndianStockTerminal\data` on Windows) so updates never overwrite user data.
3. **Local MCP Server (`stdio`):** Expose key terminal capabilities (stock snapshots, RS/Atlas screeners, market breadth, quarterly results, corporate filings, bulk/block deals, watchlists, portfolios) as compact, token-efficient MCP tools sharing the same `DATA_DIR` and `*_service.py` modules.
4. **"Connect AI (MCP)" UI Rail:** Add a modal in the Web UI showing OS-aware, 1-click copyable MCP JSON configuration for Claude Desktop, Cursor, and Antigravity.
5. **Data Hygiene for Public Distribution:** Remove `screener.in` scraping (`fetch_screener_financials_full` in `data_service.py`) and ensure personal data (`portfolios.json`, `watchlists.json`) and pre-scraped caches (`screener_cache.json`, large `.db` dumps) are excluded from git and release bundles.
6. **GitHub Releases + Automated Builds + Update Prompt:**
   - GitHub Actions workflow (`.github/workflows/release.yml`) triggered on version tags (`v*`) to build macOS `.dmg` and Windows `Setup.exe` (PyInstaller + Inno Setup).
   - Non-blocking startup check against GitHub Releases API (`/releases/latest`, cached 24h) that surfaces an "Update Available" banner in the Web UI.

### Non-Goals (Deferred / Out of Scope)
- **In-app BYOK / Ollama AI chat UI** (explicitly deferred to a later phase).
- **Centralized multi-user SaaS hosting**, user accounts, or cloud sync.
- **Silent background auto-patching** of binaries (users are prompted with a link to download/run the new installer).
- **Automated macOS Apple Developer notarization / Windows EV code signing** (can be added later via repo secrets; initial releases will document first-run OS Gatekeeper/SmartScreen steps).

### Anti-Goals (Failure Conditions)
- Bundling personal user files (`portfolios.json`, `watchlists.json`) or scraped proprietary dumps in public releases.
- Losing or overwriting user watchlists/portfolios when installing an app update.
- Dumping raw 5,000-stock JSON payloads into MCP tool responses and blowing up AI context windows.

---

## 3. Constraints
- **Target hardware:** Standard 8GB–16GB RAM laptops (Mac & Windows).
- **Data & API restrictions:** No central server; all live market/filing requests (`yfinance`, public `nseindia.com` feeds) run client-side from each user's own IP for personal use. `screener.in` scraping must be removed before public release.
- **SQLite concurrency:** Both the FastAPI Web UI and a `stdio` MCP process may read/write `DATA_DIR` simultaneously; SQLite connections must use WAL mode and busy timeouts.
- **Zero-cost distribution:** Source, CI builds, and binary hosting run 100% on free GitHub + GitHub Actions + GitHub Releases.

---

## 4. Approaches Considered

| Approach | Summary | Trade-offs | Decision |
|---|---|---|---|
| **1. Central Hosted Server** | Host FastAPI on VPS with user auth | Server bills, shared IP banned by NSE/Yahoo/Screener, redistribution ToS issues | **Rejected** |
| **2. Lightweight Python CLI (`uv`/`pipx`)** | Distribute as Python package | Smallest download, but requires Python/`uv` comfort from end users | **Alternative** (still works from source) |
| **3. GitHub Releases Standalone Installers + Browser Web UI + Local MCP** | PyInstaller (no `pywebview`) -> Mac `.dmg` & Win `Setup.exe` via GitHub Actions, Browser UI + `stdio` MCP | Larger installer (~100–200MB), but zero prerequisites for end users and works on 8GB laptops | **Chosen** |

---

## 5. Architecture & Key Components

### A. Cross-Platform Paths (`app_paths.py`)
- Add `APP_NAME = "IndianStockTerminal"` and resolve `DATA_DIR` by OS whenever `IST_DEV_LOCAL != "1"` (not only when `sys.frozen` is True):
  - `darwin`: `~/Library/Application Support/IndianStockTerminal/data`
  - `win32`: `%LOCALAPPDATA%\IndianStockTerminal\data` (fallback `~/AppData/Local/IndianStockTerminal/data`)
  - other/Linux: `~/.local/share/IndianStockTerminal/data`
- Seed only minimal static reference files (e.g., symbol master CSV/JSON) if missing in `DATA_DIR`; create empty `portfolios.json` / `watchlists.json` if absent.

### B. Data Hygiene (`data_service.py`, `.gitignore`, PyInstaller specs)
- Remove/disable `fetch_screener_financials_full` HTML scraping of `screener.in` in `data_service.py`; return a clean `external_url` (`https://www.screener.in/company/{symbol}/`) for the UI's "Open on Screener.in" link, relying on `yfinance` + NSE filings (`results_service.py`, `filings_service.py`) for in-app data.
- Update `.gitignore` and release specs so `portfolios.json`, `watchlists.json`, `screener_cache.json`, and large local `.db` files are not committed or bundled.

### C. Browser-First Launcher & Lifecycle (`run.py`)
- Default `run.py` to browser mode (start `uvicorn` on `127.0.0.1:<port>`, wait for health, open default browser via `webbrowser.open`).
- *(Builder/Architect Call)* **Single-instance lockfile + Quit button:** Write a PID/port lockfile in `DATA_DIR` so re-launching the app reopens the existing browser URL instead of spawning a duplicate server, and add a **"Quit Terminal"** button in the Web UI header calling `POST /api/system/shutdown` (avoiding `pystray`/`Pillow` system-tray dependencies).
- Add `/api/health` and `/api/system/info` endpoints (exposing current `VERSION`, `DATA_DIR`, and MCP binary path for the UI).

### D. First-Run DB Initialization & Sync (`db.py`, `sync_pipeline.py`, services)
- On startup, initialize empty schemas (`db.init_db()` and `market_cache.db` tables) if missing—never bundle personal or pre-scraped `.db` dumps.
- Trigger/offer a **first-run Nifty 500 / NSE bhavcopy + `yfinance` 1Y OHLCV bootstrap sync** directly from the user's machine with a live progress indicator in the Web UI (`GET /api/system/bootstrap-status`).
- Ensure all services (`rsi_service.py`, `breadth_service.py`, `atlas_service.py`, `results_service.py`, etc.) return clean empty states (not 500s) while the initial sync is in progress.

### E. Local MCP Server (`mcp_server.py`)
- Use the official Python `mcp` SDK (`FastMCP`) over `stdio` transport.
- Expose focused, paginated/summarized tools (max ~20–30 rows per call by default):
  - `get_stock_snapshot(symbol)`
  - `get_quarterly_results(symbol, limit=8)`
  - `get_recent_filings(symbol="", limit=15)`
  - `screen_rs_leaders(universe="NIFTY500", quadrant="Leading", limit=20)`
  - `get_market_breadth()`
  - `get_bulk_block_deals(symbol="", limit=20)`
  - `get_watchlist()` / `get_portfolio_summary()`
- Ensure SQLite connections in `db.py` / services use `PRAGMA journal_mode=WAL;` and `timeout=10.0`.

### F. Web UI Additions (`static/`)
- **First-Launch Overview & Disclaimer Overlay:** Shown on first launch (persisted in `DATA_DIR/user_prefs.json`, and re-openable from the UI). Gives a concise overview of the terminal modules + MCP capability, and explicitly states that this is strictly a data & research tool (not investment advice or buy/sell recommendations; users should consult a qualified investment advisor before making investment decisions), with an **"I Understand & Continue"** acknowledgment.
- **"Connect AI (MCP)" modal:** Displays copyable JSON snippets for Claude Desktop (`claude_desktop_config.json`), Cursor, and Antigravity using the actual installed `IndianStockTerminal-mcp` path from `/api/system/info`.
- **Optional Update Banner:** Calls `/api/system/update-check` (backend checks GitHub `/releases/latest`, cached 24h; can be toggled off in Settings). Lets the user choose **"Download Update"**, **"Skip This Version"** (persisted in `user_prefs.json`), or **"Later"**—never forces an update.
- **Opt-In Crash & Feedback Reporting:** Unhandled startup/API exceptions are logged locally to `DATA_DIR/logs/terminal.log` (sanitized of personal portfolios/watchlists and home-directory usernames). If a prior crash is detected—or via a **"Report Issue"** button—the UI offers a **"Copy Diagnostics"** action and a pre-filled **GitHub Issues** link (`VERSION`, OS/arch, sanitized traceback) with zero silent telemetry.

### G. Packaging & GitHub Actions (`.github/workflows/release.yml`)
- `VERSION` file at repo root.
- Split/update PyInstaller spec(s) to drop `pywebview`/Cocoa/WebKit and build two executables into one folder: `IndianStockTerminal` (Web UI) and `IndianStockTerminal-mcp` (MCP `stdio`).
- `macos-latest` (`arm64` Apple Silicon only) job: builds `.app` / `.dmg` (`hdiutil`).
- `windows-latest` (`x86_64`) job: builds Windows folder + Inno Setup `IndianStockTerminal-Setup.exe`.
- Both artifacts upload automatically to the GitHub Release for that tag.

---

## 6. Open Questions / Left to the Builder
- Exact GitHub `<owner>/<repo>` slug (can default to a configurable constant/env var `GITHUB_REPO` in `version_check.py` until repo is created).
- Exact Inno Setup `.iss` script details and app icon `.ico` generation from existing `static/icon.icns` (or PNG).

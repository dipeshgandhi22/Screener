# Local Launch (Mac & Windows) + MCP Server Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Package the Indian Stock Terminal as a free, cross-platform (Apple Silicon macOS + Windows x64) local browser Web UI + `stdio` MCP server distributed via GitHub Releases, with persistent OS user-data storage, clean non-scraped data sources, first-run disclaimer/sync, optional update prompts, and opt-in crash reporting.

**Architecture:** All mutable user data (`portfolios.json`, `watchlists.json`, `user_prefs.json`, SQLite DBs, logs) lives in the OS user-data directory outside the app bundle so updates never wipe user state. `run.py` launches FastAPI in browser mode with a single-instance PID/port lockfile, while `mcp_server.py` exposes compact `FastMCP` `stdio` tools over the same `*_service.py` modules and WAL-mode SQLite DBs. GitHub Actions builds Mac `.dmg` and Windows `Setup.exe` artifacts on `v*` tags, and the app checks `/releases/latest` on GitHub for optional update prompts.

**Tech Stack:** Python 3.11+, FastAPI, Uvicorn, SQLite (WAL), `mcp` (`FastMCP`), `yfinance`, `curl_cffi`, PyInstaller, Inno Setup (Windows), `hdiutil` (macOS), GitHub Actions, pytest.

**Spec:** [docs/superpowers/specs/2026-12-06-local-launch-mcp-design.md](file:///Users/dipesh/Desktop/indian_stock_terminal_app/docs/superpowers/specs/2026-12-06-local-launch-mcp-design.md)

## Global Constraints
- Target hardware: 8GB–16GB RAM laptops (Mac Apple Silicon `arm64` only, Windows `x86_64`); zero local LLM inference.
- No central server; all market/filing requests run client-side from each user's IP.
- `screener.in` HTML scraping (`fetch_screener_financials_full`) must be removed; personal files (`portfolios.json`, `watchlists.json`) and large `.db` / `screener_cache.json` dumps must not be committed or bundled.
- Browser Web UI only (drop `pywebview` / Cocoa / WebKit dependencies).
- SQLite connections shared between FastAPI and `stdio` MCP must use `PRAGMA journal_mode = WAL;` and `timeout >= 10.0`.
- First-launch disclaimer overlay must explicitly state: data/study service only, no buy/sell recommendations, consult an investment advisor.
- Updates are strictly user-choice (Download / Skip This Version / Later); crash reporting is opt-in only via sanitized local logs + pre-filled GitHub Issues link.

## Review Focus
- **Concurrent SQLite access (`SQLITE_BUSY`):** FastAPI sync loop and `mcp_server.py` reading/writing `terminal.db` / `market_cache.db` simultaneously -> tested with concurrent read/write test in Task 5.
- **Empty DB on brand-new install:** Services (`rsi_service`, `breadth_service`, `atlas_service`, `results_service`) queried before first-run sync finishes -> tested with empty temp `DATA_DIR` test in Task 4.
- **Stale lockfile after crash:** App killed with `SIGKILL` leaving `server.lock` behind -> tested in Task 3 so next launch detects dead PID and starts cleanly.
- **Sanitized crash logs:** Traceback containing user home path (`/Users/alice/...` or `C:\Users\alice\...`) -> tested in Task 6 so usernames are redacted to `~`.
- **Update check offline / rate-limited:** GitHub API unreachable or 403 rate-limited on startup -> tested in Task 6 so app starts normally with `update_available: false`.

---

### Task 1: Cross-Platform User Data Paths & User Preferences

**Files:**
- Modify: `app_paths.py:1-71`
- Create: `user_prefs.py`
- Modify: `db.py:37-65`
- Test: `tests/test_app_paths_and_prefs.py`

**Interfaces:**
- Produces:
  - `app_paths.get_data_dir() -> Path` (OS-aware: `~/Library/Application Support/IndianStockTerminal/data` on `darwin`, `%LOCALAPPDATA%\IndianStockTerminal\data` on `win32`, `~/.local/share/IndianStockTerminal/data` on others, unless `IST_DEV_LOCAL=1`)
  - `app_paths.get_data_path(filename: str) -> Path`
  - `user_prefs.load_prefs() -> dict`, `user_prefs.save_prefs(updates: dict) -> dict`

- [ ] **Step 1: Write failing tests for OS data dir resolution, `IST_DEV_LOCAL`, and `user_prefs`**

```python
def test_os_data_dir_resolution(monkeypatch, tmp_path):
    monkeypatch.delenv("IST_DEV_LOCAL", raising=False)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path))
    import importlib, app_paths
    importlib.reload(app_paths)
    assert app_paths.get_data_dir() == tmp_path / "IndianStockTerminal" / "data"

def test_user_prefs_roundtrip(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    import importlib, app_paths, user_prefs
    importlib.reload(app_paths)
    importlib.reload(user_prefs)
    prefs = user_prefs.save_prefs({"disclaimer_accepted": True, "skipped_version": "1.0.1"})
    assert prefs["disclaimer_accepted"] is True
    assert user_prefs.load_prefs()["skipped_version"] == "1.0.1"
```

- [ ] **Step 2: Run test to verify it fails**
Run: `pytest tests/test_app_paths_and_prefs.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'user_prefs'` / wrong `DATA_DIR`).

- [ ] **Step 3: Update `app_paths.py` and create `user_prefs.py`**
In `app_paths.py`, resolve `DATA_DIR` using `IST_DATA_DIR` override -> `IST_DEV_LOCAL=1` (`BUNDLE_DIR`) -> OS-specific `IndianStockTerminal/data` path, and seed `portfolios.json` / `watchlists.json` as `{}` if missing. Create `user_prefs.py` with `load_prefs() -> dict` and `save_prefs(updates: dict) -> dict` storing `DATA_DIR / "user_prefs.json"` with defaults `{"disclaimer_accepted": False, "auto_check_updates": True, "skipped_version": ""}`.

- [ ] **Step 4: Run tests to verify pass**
Run: `pytest tests/test_app_paths_and_prefs.py -v`
Expected: PASS

- [ ] **Step 5: Commit**
```bash
git add app_paths.py user_prefs.py tests/test_app_paths_and_prefs.py
git commit -m "feat: cross-platform DATA_DIR and user_prefs persistence"
```

---

### Task 2: Data Hygiene — Remove `screener.in` Scraping & Clean Bundled Assets

**Files:**
- Modify: `data_service.py:866-1020` (and callers of `fetch_screener_financials_full`)
- Modify: `.gitignore`
- Test: `tests/test_data_hygiene.py`

**Interfaces:**
- Produces:
  - `data_service.get_screener_external_url(ticker: str) -> str` returning `https://www.screener.in/company/{clean_t}/`
  - `data_service.fetch_screener_financials_full(...)` removed or replaced with a no-op returning `None` (zero HTTP calls to `screener.in`).

- [ ] **Step 1: Write failing test ensuring zero `screener.in` HTTP requests**

```python
def test_no_screener_scraping(monkeypatch):
    import data_service
    def fail_get(*args, **kwargs):
        raise AssertionError("Must not make HTTP requests to screener.in")
    monkeypatch.setattr("market_data_engine.gateway_get", fail_get)
    assert data_service.fetch_screener_financials_full("TCS") is None
    assert data_service.get_screener_external_url("TCS.NS") == "https://www.screener.in/company/TCS/"
```

- [ ] **Step 2: Run test to verify it fails**
Run: `pytest tests/test_data_hygiene.py -v`
Expected: FAIL (`AssertionError: Must not make HTTP requests to screener.in`).

- [ ] **Step 3: Remove `screener.in` scraping in `data_service.py` and allow tracked `.spec` files in `.gitignore`**
Replace `fetch_screener_financials_full` body with `return None`, add `get_screener_external_url(ticker: str) -> str`, and update `.gitignore` so `IndianStockTerminal.*.spec` can be tracked while keeping `*.db`, `portfolios.json`, `watchlists.json`, `screener_cache.json` ignored.

- [ ] **Step 4: Run test to verify pass**
Run: `pytest tests/test_data_hygiene.py -v`
Expected: PASS

- [ ] **Step 5: Commit**
```bash
git add data_service.py .gitignore tests/test_data_hygiene.py
git commit -m "chore: remove screener.in scraping and clean gitignore for specs"
```

---

### Task 3: Browser-First Launcher, Single-Instance Lockfile & Shutdown Endpoint

**Files:**
- Modify: `run.py:1-100`
- Modify: `main.py` (add `POST /api/system/shutdown` and `GET /api/health`)
- Test: `tests/test_launcher_lock.py`

**Interfaces:**
- Consumes: `app_paths.get_data_dir()`
- Produces:
  - `run.acquire_or_open_existing(lock_path: Path, port: int) -> bool` (returns `True` if this process owns the lock, `False` if an existing live PID was found and its browser URL was opened; cleans up stale lockfiles if PID is dead)
  - `POST /api/system/shutdown` -> `{"status": "shutting_down"}`

- [ ] **Step 1: Write failing tests for stale lockfile cleanup and live-PID detection**

```python
def test_stale_lockfile_is_replaced(tmp_path):
    lock = tmp_path / "server.lock"
    lock.write_text('{"pid": 99999999, "port": 8000}')
    import run
    assert run.acquire_or_open_existing(lock, 8000, open_browser=False) is True
    data = json.loads(lock.read_text())
    assert data["pid"] == os.getpid()

def test_live_lockfile_returns_false(tmp_path):
    lock = tmp_path / "server.lock"
    lock.write_text(json.dumps({"pid": os.getpid(), "port": 8123}))
    import run
    assert run.acquire_or_open_existing(lock, 8000, open_browser=False) is False
```

- [ ] **Step 2: Run test to verify it fails**
Run: `pytest tests/test_launcher_lock.py -v`
Expected: FAIL (`AttributeError: module 'run' has no attribute 'acquire_or_open_existing'`).

- [ ] **Step 3: Refactor `run.py` to browser-only mode with lockfile, and add `/api/health` + `/api/system/shutdown` in `main.py`**
Remove `pywebview` branch from `run.py`, implement `acquire_or_open_existing(lock_path: Path, port: int, open_browser: bool = True) -> bool` (using `os.kill(pid, 0)` / Windows `OpenProcess` check), remove lockfile on clean exit, and add `/api/health` + `/api/system/shutdown` in `main.py`.

- [ ] **Step 4: Run test to verify pass**
Run: `pytest tests/test_launcher_lock.py -v`
Expected: PASS

- [ ] **Step 5: Commit**
```bash
git add run.py main.py tests/test_launcher_lock.py
git commit -m "feat: browser-first launcher with single-instance lock and shutdown API"
```

---

### Task 4: First-Run Empty DB Initialization & Bootstrap Sync

**Files:**
- Modify: `main.py:186-198` (call `db.init_db()` and trigger non-blocking bootstrap if DB is empty)
- Modify: `sync_pipeline.py` (add `get_bootstrap_status() -> dict` and `run_first_launch_bootstrap()`)
- Modify: `rsi_service.py`, `breadth_service.py`, `atlas_service.py` (ensure empty DB returns `200` with empty payload + `"syncing": true/false` instead of crashing)
- Test: `tests/test_empty_db_bootstrap.py`

**Interfaces:**
- Consumes: `db.init_db()`, `app_paths.get_data_dir()`
- Produces:
  - `sync_pipeline.get_bootstrap_status() -> dict` (`{"state": "idle|running|ready|error", "progress": int, "message": str}`)
  - `GET /api/system/bootstrap-status` -> JSON status

- [ ] **Step 1: Write failing test for empty `DATA_DIR` startup & service queries**

```python
def test_empty_db_returns_graceful_response(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    import importlib, app_paths, db, rsi_service
    importlib.reload(app_paths)
    importlib.reload(db)
    db.init_db()
    res = rsi_service.get_rs_quadrant_data("NIFTY500")
    assert isinstance(res, dict)
    assert "stocks" in res or "error" in res
```

- [ ] **Step 2: Run test to verify it fails / check current behavior**
Run: `pytest tests/test_empty_db_bootstrap.py -v`
Expected: FAIL or missing `stocks` / missing `market_cache.db` table creation.

- [ ] **Step 3: Initialize schemas in `main.py` lifespan, add `bootstrap_status` to `sync_pipeline.py`, and guard empty DB queries**
Call `db.init_db()` in `main.py` `lifespan`, ensure `market_cache.db` schema is created if missing, add `get_bootstrap_status()` + `POST /api/system/bootstrap` + `GET /api/system/bootstrap-status`, and return clean empty structures when `daily_bars` is empty.

- [ ] **Step 4: Run test to verify pass**
Run: `pytest tests/test_empty_db_bootstrap.py -v`
Expected: PASS

- [ ] **Step 5: Commit**
```bash
git add main.py sync_pipeline.py rsi_service.py breadth_service.py atlas_service.py tests/test_empty_db_bootstrap.py
git commit -m "feat: initialize empty DBs on startup and add first-run bootstrap status"
```

---

### Task 5: Local `stdio` MCP Server (`mcp_server.py`)

**Files:**
- Create: `mcp_server.py`
- Modify: `requirements.txt` (add `mcp>=1.2.0`)
- Test: `tests/test_mcp_server.py`

**Interfaces:**
- Consumes: `app_paths`, `db`, `quote_service`, `rsi_service`, `results_service`, `breadth_service`, `deals_service`, `filings_service`, `watchlist_service`, `portfolio_service`
- Produces:
  - `FastMCP("IndianStockTerminal")` tools with bounded payloads (`limit <= 30`): `get_stock_snapshot`, `get_quarterly_results`, `get_recent_filings`, `screen_rs_leaders`, `get_market_breadth`, `get_bulk_block_deals`, `get_watchlist`, `get_portfolio_summary`.

- [ ] **Step 1: Write failing tests for MCP tool registration, bounded output, and concurrent SQLite WAL read**

```python
def test_mcp_tools_registered_and_bounded(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    import mcp_server
    tool_names = {t.name for t in mcp_server.mcp._tool_manager.list_tools()}
    assert {"get_stock_snapshot", "get_market_breadth", "get_watchlist", "get_portfolio_summary"} <= tool_names
    wl = mcp_server.get_watchlist()
    assert isinstance(wl, dict)
```

- [ ] **Step 2: Run test to verify it fails**
Run: `pytest tests/test_mcp_server.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'mcp_server'`).

- [ ] **Step 3: Implement `mcp_server.py` and add `mcp>=1.2.0` to `requirements.txt`**
Install `mcp` in the local env if needed, implement the 8 read-only `FastMCP` tools wrapping existing services with `limit` clamping (`min(max(1, limit), 30)`) and compact dict summaries, and run `mcp.run(transport="stdio")` under `if __name__ == "__main__":`.

- [ ] **Step 4: Run test to verify pass**
Run: `pytest tests/test_mcp_server.py -v`
Expected: PASS

- [ ] **Step 5: Commit**
```bash
git add mcp_server.py requirements.txt tests/test_mcp_server.py
git commit -m "feat: add local stdio MCP server wrapping terminal services"
```

---

### Task 6: System Info, GitHub Update Checker & Sanitized Crash Diagnostics

**Files:**
- Create: `VERSION` (contents: `1.0.0`)
- Create: `system_service.py`
- Modify: `main.py` (mount `/api/system/info`, `/api/system/prefs`, `/api/system/update-check`, `/api/system/diagnostics`, and global exception logger)
- Test: `tests/test_system_service.py`

**Interfaces:**
- Consumes: `app_paths.get_data_dir()`, `user_prefs.load_prefs()`, `user_prefs.save_prefs()`
- Produces:
  - `system_service.get_version() -> str`
  - `system_service.check_github_update(force: bool = False) -> dict` (24h cached, handles offline/403 gracefully, respects `skipped_version` and `auto_check_updates`)
  - `system_service.sanitize_log_text(text: str) -> str` (redacts home dir usernames like `/Users/<name>` or `C:\Users\<name>`)
  - `system_service.get_diagnostics_bundle() -> dict` (version, OS, arch, sanitized tail of `DATA_DIR/logs/terminal.log`, pre-filled GitHub Issue URL)

- [ ] **Step 1: Write failing tests for update-check offline fallback, skip-version logic, and username sanitization**

```python
def test_sanitize_log_redacts_usernames():
    import system_service
    raw = 'File "/Users/dipesh/app/main.py" and C:\\Users\\dipesh\\AppData\\Local'
    cleaned = system_service.sanitize_log_text(raw)
    assert "dipesh" not in cleaned

def test_update_check_offline_graceful(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    monkeypatch.setattr("requests.get", lambda *a, **kw: (_ for _ in ()).throw(ConnectionError("offline")))
    import system_service
    res = system_service.check_github_update(force=True)
    assert res["update_available"] is False
```

- [ ] **Step 2: Run test to verify it fails**
Run: `pytest tests/test_system_service.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'system_service'`).

- [ ] **Step 3: Implement `VERSION`, `system_service.py`, and endpoints in `main.py`**
Add `VERSION` (`1.0.0`), implement `system_service.py` with `GITHUB_REPO` env/default constant, 24h update cache, `RotatingFileHandler` to `DATA_DIR/logs/terminal.log`, crash marker file, and `sanitize_log_text`. Wire endpoints in `main.py`.

- [ ] **Step 4: Run test to verify pass**
Run: `pytest tests/test_system_service.py -v`
Expected: PASS

- [ ] **Step 5: Commit**
```bash
git add VERSION system_service.py main.py tests/test_system_service.py
git commit -m "feat: add GitHub update checker, user prefs API, and sanitized crash diagnostics"
```

---

### Task 7: Web UI Modals (Disclaimer Overlay, Connect AI MCP, Update Banner, Quit & Report Issue)

**Files:**
- Modify: `static/index.html` (add header buttons: `Connect AI (MCP)`, `Report Issue`, `Quit Terminal`, plus update banner container and script tag for `js/system_ui.js`)
- Create: `static/js/system_ui.js`

**Interfaces:**
- Consumes: `/api/system/info`, `/api/system/prefs`, `/api/system/update-check`, `/api/system/bootstrap-status`, `/api/system/diagnostics`, `/api/system/shutdown`.

- [ ] **Step 1: Add header controls and modal/banner mount points in `static/index.html`**
Add compact header actions (`Connect AI`, `Report Issue`, `Quit`) and top dismissible update banner slot.

- [ ] **Step 2: Implement `static/js/system_ui.js`**
  - On load: fetch `/api/system/prefs`; if `!disclaimer_accepted`, show the blocking **Overview & Disclaimer Overlay** explaining the terminal + MCP features and stating: *"This is a personal data & research tool only—not investment advice or a buy/sell recommendation. Please consult a qualified investment advisor before making any investment decisions."* Clicking **"I Understand & Continue"** POSTs `{disclaimer_accepted: true}` to `/api/system/prefs`.
  - Poll `/api/system/bootstrap-status` while `state === "running"` to show a subtle first-run sync progress pill.
  - Fetch `/api/system/update-check` (if enabled); render banner with **"Download Update"**, **"Skip This Version"**, **"Later"**.
  - **"Connect AI (MCP)"** modal: fetches `/api/system/info`, renders copyable JSON snippets for Claude Desktop, Cursor, and Antigravity.
  - **"Report Issue"** modal: fetches `/api/system/diagnostics`, offers **"Copy Diagnostics"** and **"Open GitHub Issue"** link.
  - **"Quit"** button: calls `POST /api/system/shutdown` and shows "Terminal stopped. You can close this tab."

- [ ] **Step 3: Smoke-test the UI locally**
Run: `python3 run.py --port 8099` (or `uvicorn main:app --port 8099`), open `http://127.0.0.1:8099`, verify Disclaimer overlay appears on fresh `DATA_DIR`, Connect AI modal copies valid JSON, and Quit stops the server cleanly.

- [ ] **Step 4: Commit**
```bash
git add static/index.html static/js/system_ui.js
git commit -m "feat: add disclaimer overlay, MCP setup modal, update banner, and crash report UI"
```

---

### Task 8: Cross-Platform Packaging & GitHub Actions Release Workflow

**Files:**
- Create: `IndianStockTerminal.mac.spec`
- Create: `IndianStockTerminal.win.spec`
- Create: `installer.iss` (Inno Setup script for Windows `Setup.exe`)
- Create: `.github/workflows/release.yml`

**Interfaces:**
- Consumes: `VERSION`, `run.py`, `mcp_server.py`, `static/`, `ind_nifty500list.csv`, `nse_master.json`.

- [ ] **Step 1: Create `IndianStockTerminal.mac.spec` and `IndianStockTerminal.win.spec`**
Bundle `run.py` (`IndianStockTerminal`) and `mcp_server.py` (`IndianStockTerminal-mcp`) into a shared `COLLECT` folder, including `static/`, `VERSION`, and minimal symbol-master CSV/JSONs (excluding `*.db`, `portfolios.json`, `watchlists.json`, `screener_cache.json`, and `pywebview`/Cocoa).

- [ ] **Step 2: Create `installer.iss` for Windows Inno Setup**
Package `dist/IndianStockTerminal/` into `IndianStockTerminal-Setup.exe`, creating a Start Menu / Desktop shortcut to `IndianStockTerminal.exe` and leaving `%LOCALAPPDATA%\IndianStockTerminal\data` untouched on upgrade/uninstall.

- [ ] **Step 3: Create `.github/workflows/release.yml`**
Trigger on `push: tags: ['v*']` (plus `workflow_dispatch`):
  - `build-macos` (`macos-latest`, `arm64`): installs `requirements.txt` + `pyinstaller`, runs `pyinstaller IndianStockTerminal.mac.spec`, packages `.dmg` via `hdiutil`.
  - `build-windows` (`windows-latest`): installs `requirements.txt` + `pyinstaller`, runs `pyinstaller IndianStockTerminal.win.spec`, compiles `installer.iss` with `iscc`.
  - `release`: creates GitHub Release and uploads both artifacts.

- [ ] **Step 4: Validate specs & workflow syntax locally**
Run: `python3 -c "import yaml; yaml.safe_load(open('.github/workflows/release.yml'))"` (or `py_compile` on specs).
Expected: Valid YAML & Python syntax.

- [ ] **Step 5: Commit**
```bash
git add IndianStockTerminal.mac.spec IndianStockTerminal.win.spec installer.iss .github/workflows/release.yml
git commit -m "ci: add Mac arm64 dmg and Windows Setup.exe GitHub Actions release workflow"
```

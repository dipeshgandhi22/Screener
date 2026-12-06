import importlib
import json
import re
import sqlite3
import subprocess
import sys
from html.parser import HTMLParser
from pathlib import Path
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _reload_services():
    import app_paths
    import db
    import watchlist_service
    import portfolio_service

    importlib.reload(app_paths)
    importlib.reload(db)
    importlib.reload(watchlist_service)
    importlib.reload(portfolio_service)
    return db, watchlist_service, portfolio_service


def test_watchlist_sqlite_delete_persistence(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    db, watchlist_service, _ = _reload_services()
    db.init_db()

    wl1 = watchlist_service.create_watchlist("Alpha List", symbols=["TCS.NS"])
    wl2 = watchlist_service.create_watchlist("Beta List", symbols=["INFY.NS"])

    loaded = watchlist_service.load_watchlists()
    assert [w["id"] for w in loaded] == [wl1["id"], wl2["id"]]

    # Delete first watchlist and confirm removal persists in SQLite
    assert watchlist_service.delete_watchlist(wl1["id"]) is True
    remaining = watchlist_service.load_watchlists()
    assert len(remaining) == 1
    assert remaining[0]["id"] == wl2["id"]

    with db.get_db_connection() as conn:
        wl_rows = conn.execute("SELECT id, name FROM watchlists").fetchall()
        item_rows = conn.execute("SELECT watchlist_id, symbol FROM watchlist_items").fetchall()
        assert len(wl_rows) == 1
        assert wl_rows[0]["name"] == "Beta List"
        assert [(r["watchlist_id"], r["symbol"]) for r in item_rows] == [
            (remaining[0]["numeric_id"], "INFY.NS")
        ]

    # Delete the last remaining watchlist and confirm SQLite is completely cleared
    assert watchlist_service.delete_watchlist(wl2["id"]) is True
    assert watchlist_service.load_watchlists() == []

    with db.get_db_connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM watchlists").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM watchlist_items").fetchone()[0] == 0


def test_portfolio_sqlite_delete_persistence(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    db, _, portfolio_service = _reload_services()
    db.init_db()

    with patch.object(portfolio_service, "fetch_watchlist_quotes", return_value=[{"cmp": 1500.0}]):
        p1 = portfolio_service.create_portfolio("Core Alpha", symbols=["RELIANCE.NS"])
        p2 = portfolio_service.create_portfolio("Growth Beta", symbols=["TCS.NS"])
        portfolio_service.add_symbol_to_portfolio(p1["id"], "RELIANCE.NS", qty=10, avg_price=2500.0)
        portfolio_service.add_symbol_to_portfolio(p2["id"], "TCS.NS", qty=5, avg_price=3800.0)

    loaded = portfolio_service.load_portfolios()
    assert [p["id"] for p in loaded] == [p1["id"], p2["id"]]

    # Delete first portfolio and confirm SQLite reflects deletion
    assert portfolio_service.delete_portfolio(p1["id"]) is True
    remaining = portfolio_service.load_portfolios()
    assert len(remaining) == 1
    assert remaining[0]["id"] == p2["id"]

    with db.get_db_connection() as conn:
        port_rows = conn.execute("SELECT id, name FROM portfolios").fetchall()
        holding_rows = conn.execute("SELECT portfolio_id, symbol FROM portfolio_holdings").fetchall()
        assert len(port_rows) == 1
        assert port_rows[0]["name"] == "Growth Beta"
        assert [(r["portfolio_id"], r["symbol"]) for r in holding_rows] == [
            (remaining[0]["numeric_id"], "TCS.NS")
        ]

    # Delete the last remaining portfolio and confirm SQLite is completely cleared
    assert portfolio_service.delete_portfolio(p2["id"]) is True
    assert portfolio_service.load_portfolios() == []

    with db.get_db_connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM portfolios").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM portfolio_holdings").fetchone()[0] == 0


def test_html_modals_and_modular_mount_structure():
    html_text = (ROOT / "static" / "index.html").read_text(encoding="utf-8")

    class _DomInspector(HTMLParser):
        def __init__(self):
            super().__init__()
            self.stack = []
            self.ancestors_by_id = {}

        def handle_starttag(self, tag, attrs):
            attr_map = dict(attrs)
            el_id = attr_map.get("id")
            if el_id:
                self.ancestors_by_id[el_id] = [item[1] for item in self.stack if item[1]]
            self.stack.append((tag, el_id))

        def handle_endtag(self, tag):
            for idx in range(len(self.stack) - 1, -1, -1):
                if self.stack[idx][0] == tag:
                    del self.stack[idx:]
                    break

    inspector = _DomInspector()
    inspector.feed(html_text)
    ancestors = inspector.ancestors_by_id

    # #modularViewMount must sit directly inside mainContentScroll, NOT inside #viewOverview
    assert "modularViewMount" in ancestors
    assert "viewOverview" not in ancestors["modularViewMount"]
    assert "mainContentScroll" in ancestors["modularViewMount"]
    assert "mainContentScroll" in ancestors["viewOverview"]

    # #addStockModal and #newPortModal must be separate top-level dialogs with all required controls
    assert "addStockModal" in ancestors
    assert "newPortModal" in ancestors
    assert "addStockModal" not in ancestors["newPortModal"]
    assert "newPortModal" not in ancestors["addStockModal"]

    for ctrl_id in ("modalClearSelectedStockBtn", "cancelAddStockBtn", "confirmAddStockBtn"):
        assert "addStockModal" in ancestors[ctrl_id]
        assert "newPortModal" not in ancestors[ctrl_id]

    for ctrl_id in (
        "closeNewPortModalBtn",
        "newPortNameInput",
        "newPortCategoryInput",
        "newPortDescInput",
        "cancelNewPortBtn",
        "saveNewPortBtn",
    ):
        assert "newPortModal" in ancestors[ctrl_id]
        assert "addStockModal" not in ancestors[ctrl_id]


def test_js_syntax_and_runtime_guards():
    app_js_path = ROOT / "static" / "app.js"
    main_js_path = ROOT / "static" / "js" / "main.js"

    # Syntax check
    subprocess.run(["node", "--check", str(app_js_path)], check=True)
    subprocess.run(["node", "--check", str(main_js_path)], check=True)

    # Verify hideLegacyAppSections in main.js hides real view IDs
    main_js = main_js_path.read_text(encoding="utf-8")
    for expected_id in ("viewOverview", "viewResults", "viewWatchlist", "viewPortfolio", "viewStock"):
        assert f"'{expected_id}'" in main_js
    for stale_id in ("resultsSection", "watchlistSection", "overviewViewSection", "stockDetailView"):
        assert stale_id not in main_js

    # Execute extracted functions from static/app.js in Node with lightweight mocks
    app_js = app_js_path.read_text(encoding="utf-8")

    # 1) openAddStockPortModal with empty state.portfolios
    m_open = re.search(
        r"function openAddStockPortModal\(preSelectedSym = null, preSelectedName = null\) \{[\s\S]*?\n\}",
        app_js,
    )
    assert m_open is not None
    # 2) renderResultsGrowthChart
    m_chart = re.search(
        r"function renderResultsGrowthChart\(resultsList\) \{[\s\S]*?\n\}",
        app_js,
    )
    assert m_chart is not None

    node_script = f"""
const assert = require('assert');

// Test 1: openAddStockPortModal empty portfolio guard
let toastMsg = null;
let openedNewPort = false;
const window = {{ showToast: (msg) => {{ toastMsg = msg; }} }};
const state = {{ portfolios: [], watchlists: [], results: {{ data: [], quarter: 'all', scope: 'watchlist' }} }};
const addStockPortModal = {{ classList: {{ remove: () => {{}} }} }};
function openNewPortfolioModal() {{ openedNewPort = true; }}
{m_open.group(0)}
openAddStockPortModal();
assert.strictEqual(toastMsg, 'Create a portfolio first');
assert.strictEqual(openedNewPort, true);

// Test 2: renderResultsGrowthChart clears canvas and destroys scatterChartInstance on empty list
let destroyedInstance = false;
let destroyedExisting = false;
let clearedRect = null;
const fakeScatterCanvas = {{
  width: 400,
  height: 300,
  getContext: () => ({{ clearRect: (x, y, w, h) => {{ clearedRect = [x, y, w, h]; }} }})
}};
const Chart = {{
  getChart: (canvas) => (canvas === fakeScatterCanvas ? {{ destroy: () => {{ destroyedExisting = true; }} }} : null)
}};
const document = {{
  getElementById: (id) => {{
    if (id === 'resultsScatterChart') return fakeScatterCanvas;
    return null;
  }}
}};
state.results.scatterChartInstance = {{ destroy: () => {{ destroyedInstance = true; }} }};
state.results.scatterPoints = [{{ x: 1, y: 2 }}];
{m_chart.group(0)}
renderResultsGrowthChart([]);
assert.strictEqual(destroyedInstance, true);
assert.strictEqual(destroyedExisting, true);
assert.strictEqual(state.results.scatterChartInstance, null);
assert.deepStrictEqual(state.results.scatterPoints, []);
assert.deepStrictEqual(clearedRect, [0, 0, 400, 300]);
"""
    subprocess.run(["node", "-e", node_script], check=True)

    # Verify switchView hides #modularViewMount
    assert "document.getElementById('modularViewMount')?.classList.add('hidden');" in app_js

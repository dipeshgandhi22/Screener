import subprocess
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parent.parent


def test_no_screener_scraping(monkeypatch):
    import data_service

    def fail_get(*args, **kwargs):
        raise AssertionError("Must not make HTTP requests to screener.in")

    monkeypatch.setattr("market_data_engine.gateway_get", fail_get)
    assert data_service.fetch_screener_financials_full("TCS") is None
    assert data_service.fetch_screener_financials_fallback("TCS.NS") is None
    assert data_service.get_screener_external_url("TCS.NS") == "https://www.screener.in/company/TCS/"


def test_get_screener_external_url_normalization():
    import data_service

    assert data_service.get_screener_external_url("TCS") == "https://www.screener.in/company/TCS/"
    assert data_service.get_screener_external_url("reliance.ns") == "https://www.screener.in/company/RELIANCE/"
    assert data_service.get_screener_external_url("INFY.BO") == "https://www.screener.in/company/INFY/"
    assert data_service.get_screener_external_url(" SMECO-SM ") == "https://www.screener.in/company/SMECO/"


def test_gitignore_allows_release_specs_and_ignores_runtime_data():
    for allowed in ("IndianStockTerminal.macos.spec", "IndianStockTerminal.win.spec"):
        res = subprocess.run(
            ["git", "check-ignore", allowed],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        assert res.returncode == 1, f"{allowed} must not be gitignored"

    for ignored in ("terminal.db", "portfolios.json", "watchlists.json", "screener_cache.json", "other.spec"):
        res = subprocess.run(
            ["git", "check-ignore", ignored],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        assert res.returncode == 0, f"{ignored} must be gitignored"

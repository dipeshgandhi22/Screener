import importlib
import json
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _load_results_env(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    import app_paths
    import db
    import market_data_engine
    import results_service

    importlib.reload(app_paths)
    importlib.reload(db)
    importlib.reload(market_data_engine)
    importlib.reload(results_service)
    db.init_db()
    market_data_engine.init_db()
    results_service.init_results_db()
    return db, market_data_engine, results_service


def test_get_stock_valuation_summary_no_unbound_local_error_when_mcap_and_pe_known(tmp_path, monkeypatch):
    _, _, results_service = _load_results_env(tmp_path, monkeypatch)

    stock_detail = {
        "ratios": {
            "currentPrice": 3900.0,
            "marketCap": 14_000_000_000_000.0,  # ₹14,00,000 Cr
            "stockPE": 28.0,
            "roe": 51.2,
            "roce": 64.5,
            "debtToEquity": 0.05,
            "priceToBook": 13.5,
        },
        "overview": {},
        "cash_flows": {
            "rows": [
                {
                    "metric": "Operating Cash Flow",
                    "values": ["48,000.0"],
                    "raw": [48_000 * 1e7],
                }
            ]
        },
    }
    highlights = {
        "pat": {"raw_curr": 12000.0, "raw_yoy": 11000.0},
    }

    with patch("quote_service.get_canonical_price_info", return_value={"cmp": 3900.0, "prev_close": 3880.0, "change_pct": 0.52}):
        val_q = results_service.get_stock_valuation_summary(
            "TCS",
            stock_detail=stock_detail,
            widget_highlights=highlights,
            fetch_network=False,
            is_half_yearly=False,
        )
        val_hy = results_service.get_stock_valuation_summary(
            "TCS",
            stock_detail=stock_detail,
            widget_highlights=highlights,
            fetch_network=False,
            is_half_yearly=True,
        )

    assert val_q["market_cap_cr"] == 1400000.0
    assert val_q["post_pe"] == 28.0
    assert val_q["cfo"] == 48000.0
    assert val_q["cfo_to_pat"] == 1.0  # 48000 / (12000 * 4)
    assert val_q["roce"] == 64.5
    assert val_q["roe"] == 51.2
    assert val_q["debt_to_equity"] == 0.05
    assert val_q["price_to_book"] == 13.5

    assert val_hy["cfo_to_pat"] == 2.0  # 48000 / (12000 * 2)


def test_normalize_save_and_reload_preserve_populated_valuation_ratios(tmp_path, monkeypatch):
    db, _, results_service = _load_results_env(tmp_path, monkeypatch)

    with db.get_db_connection() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO symbols (symbol, company_name, segment, is_active, updated_at) "
            "VALUES ('TCS', 'Tata Consultancy Services Ltd', 'MAINBOARD', 1, '2026-10-15')"
        )
        conn.commit()

    populated_val = {
        "cmp": 3900.0,
        "cmp_formatted": "₹3,900.00",
        "prev_close": 3880.0,
        "day_pct": 0.52,
        "day_pct_formatted": "+0.52%",
        "market_cap": 14_000_000_000_000.0,
        "market_cap_cr": 1400000.0,
        "market_cap_formatted": "₹ 1,400,000 Cr",
        "mcap_formatted": "₹ 1,400,000 Cr",
        "pre_pe": 29.2,
        "pre_pe_formatted": "29.2x",
        "post_pe": 28.0,
        "post_pe_formatted": "28.0x",
        "pe_change": -1.2,
        "pe_change_formatted": "-1.2x",
        "pe_badge": "Contraction",
        "is_pe_contracted": True,
        "roe": 51.2,
        "roe_formatted": "51.2%",
        "roce": 64.5,
        "roce_formatted": "64.5%",
        "cfo": 48000.0,
        "cfo_formatted": "₹ 48,000 Cr",
        "cfo_to_pat": 1.0,
        "cfo_to_pat_formatted": "1.0x",
        "debt_to_equity": 0.05,
        "debt_to_equity_formatted": "0.05",
        "price_to_book": 13.5,
        "price_to_book_formatted": "13.5x",
    }

    widget = {
        "symbol": "TCS",
        "raw_symbol": "TCS.NS",
        "company": "Tata Consultancy Services Ltd",
        "quarter": "Q2 FY26",
        "quarter_raw": "Sep 2025",
        "filing_date": "10 Oct 2025",
        "filing_date_iso": "2025-10-10 17:00:00",
        "periods": {
            "curr": "Q2 FY26",
            "prior": "Q1 FY26",
            "yoy": "Q2 FY25",
            "curr_sub": "Sep 2025",
            "prior_sub": "Jun 2025",
            "yoy_sub": "Sep 2024",
        },
        "highlights": {
            "revenue": {"curr": "65,000", "prior": "63,000", "yoy": "60,000", "yoy_pct": "+8%", "qoq_pct": "+3%", "is_yoy_pos": True, "is_qoq_pos": True, "raw_curr": 65000.0, "raw_prior": 63000.0, "raw_yoy": 60000.0},
            "ebitda": {"curr": "16,500", "prior": "15,800", "yoy": "15,000", "yoy_pct": "+10%", "qoq_pct": "+4%", "is_yoy_pos": True, "is_qoq_pos": True, "raw_curr": 16500.0, "raw_prior": 15800.0, "raw_yoy": 15000.0},
            "opm": {"curr": "25.4%", "prior": "25.1%", "yoy": "25.0%", "yoy_pct": "+40 bps", "qoq_pct": "+30 bps", "is_yoy_pos": True, "is_qoq_pos": True, "raw_curr": 25.4, "raw_prior": 25.1, "raw_yoy": 25.0},
            "pat": {"curr": "12,500", "prior": "12,000", "yoy": "11,500", "yoy_pct": "+9%", "qoq_pct": "+4%", "is_yoy_pos": True, "is_qoq_pos": True, "raw_curr": 12500.0, "raw_prior": 12000.0, "raw_yoy": 11500.0},
            "npm": {"curr": "19.2%", "prior": "19.0%", "yoy": "19.2%", "yoy_pct": "-", "qoq_pct": "-", "is_yoy_pos": True, "is_qoq_pos": True},
            "eps": {"curr": "34.50", "prior": "33.10", "yoy": "31.80", "yoy_pct": "+8%", "qoq_pct": "+4%", "is_yoy_pos": True, "is_qoq_pos": True, "raw_curr": 34.5, "raw_prior": 33.1, "raw_yoy": 31.8},
        },
        "valuation": dict(populated_val),
    }

    # Empty fallback simulating stock_detail=None & fetch_network=False
    empty_fallback = {
        "cmp": None, "cmp_formatted": "-", "prev_close": None, "day_pct": None, "day_pct_formatted": "-",
        "market_cap": None, "market_cap_cr": None, "market_cap_formatted": "-", "mcap_formatted": "-",
        "pre_pe": None, "pre_pe_formatted": "-", "post_pe": None, "post_pe_formatted": "-",
        "pe_change": None, "pe_change_formatted": "-", "pe_badge": "Neutral", "is_pe_contracted": None,
        "roe": None, "roe_formatted": "-", "roce": None, "roce_formatted": "-",
        "cfo": None, "cfo_formatted": "-", "cfo_to_pat": None, "cfo_to_pat_formatted": "-",
        "debt_to_equity": None, "debt_to_equity_formatted": "-", "price_to_book": None, "price_to_book_formatted": "-",
    }

    with patch.object(results_service, "get_stock_valuation_summary", return_value=empty_fallback):
        assert results_service.save_persisted_results([widget]) is True
        loaded = results_service.load_persisted_results()

    assert len(loaded) == 1
    v = loaded[0]["valuation"]
    assert v["roce"] == 64.5
    assert v["roe"] == 51.2
    assert v["cfo"] == 48000.0
    assert v["cfo_to_pat"] == 1.0
    assert v["debt_to_equity"] == 0.05
    assert v["price_to_book"] == 13.5
    assert v["pre_pe"] == 29.2
    assert v["post_pe"] == 28.0
    assert v["pe_badge"] == "Contraction"

    # Also verify partial valuation fills missing fields without wiping existing ones (covers SQLite else branch too)
    partial_widget = json.loads(json.dumps(loaded[0]))
    partial_widget["valuation"]["roe"] = None
    partial_widget["valuation"]["roe_formatted"] = "-"
    partial_widget["valuation"]["price_to_book"] = None
    partial_widget["valuation"]["price_to_book_formatted"] = "-"
    with db.get_db_connection() as conn:
        conn.execute("UPDATE quarterly_results SET raw_json = ? WHERE symbol = 'TCS'", (json.dumps(partial_widget),))
        conn.commit()

    partial_fallback = dict(empty_fallback, roe=49.5, roe_formatted="49.5%", price_to_book=12.8, price_to_book_formatted="12.8x")
    with patch.object(results_service, "get_stock_valuation_summary", return_value=partial_fallback):
        reloaded = results_service.load_persisted_results()

    rv = reloaded[0]["valuation"]
    assert rv["roce"] == 64.5
    assert rv["cfo"] == 48000.0
    assert rv["debt_to_equity"] == 0.05
    assert rv["roe"] == 49.5
    assert rv["price_to_book"] == 12.8


def test_extract_widget_for_stock_yoy_quarter_pairing_when_quarter_skipped(tmp_path, monkeypatch):
    _, _, results_service = _load_results_env(tmp_path, monkeypatch)

    # Case 1: yfinance skipped Dec 2024 -> 5 periods where [-5] is Jun 2024 instead of Sep 2024
    mock_detail_skipped = {
        "ratios": {"currentPrice": 1500.0, "marketCap": 10000 * 1e7, "stockPE": 20.0},
        "overview": {},
        "cash_flows": {"rows": []},
        "quarterly_results": {
            "periods": ["Jun 2024", "Sep 2024", "Mar 2025", "Jun 2025", "Sep 2025"],
            "rows": [
                {"metric": "Sales", "values": ["800.0", "1,000.0", "1,050.0", "1,100.0", "1,250.0"]},
                {"metric": "Operating Profit", "values": ["160.0", "200.0", "210.0", "220.0", "275.0"]},
                {"metric": "OPM %", "values": ["20.0%", "20.0%", "20.0%", "20.0%", "22.0%"]},
                {"metric": "Net Profit", "values": ["100.0", "120.0", "130.0", "140.0", "180.0"]},
                {"metric": "EPS in Rs", "values": ["5.00", "6.00", "6.50", "7.00", "9.00"]},
            ],
        },
    }

    with patch("data_service.get_stock_details", return_value=mock_detail_skipped), \
         patch("data_service.load_nse_master", return_value=[{"symbol": "TESTCO.NS", "name": "Test Co Ltd"}]), \
         patch("quote_service.get_canonical_price_info", return_value={"cmp": 1500.0}), \
         patch.object(results_service, "fetch_nse_financial_result_date", return_value={"announcement_date_iso": "2025-10-18 16:00:00", "pdf_url": "https://example.com/a.pdf"}):
        results_service._SINGLE_RESULT_CACHE.clear()
        w = results_service.extract_widget_for_stock("TESTCO")

    assert w is not None
    assert w["periods"]["curr_sub"] == "Sep 2025"
    assert w["periods"]["prior_sub"] == "Jun 2025"
    assert w["periods"]["yoy_sub"] == "Sep 2024"
    assert w["highlights"]["revenue"]["raw_yoy"] == 1000.0
    assert w["highlights"]["revenue"]["yoy_pct"] == "+25%"
    assert w["highlights"]["pat"]["raw_yoy"] == 120.0
    assert w["highlights"]["pat"]["yoy_pct"] == "+50%"

    # Case 2: 4 consecutive quarters without a 12-month-prior period -> should not falsely pair Dec 2024 as YoY
    mock_detail_no_yoy = {
        "ratios": {"currentPrice": 1500.0, "marketCap": 10000 * 1e7, "stockPE": 20.0},
        "overview": {},
        "cash_flows": {"rows": []},
        "quarterly_results": {
            "periods": ["Dec 2024", "Mar 2025", "Jun 2025", "Sep 2025"],
            "rows": [
                {"metric": "Sales", "values": ["1,050.0", "1,080.0", "1,100.0", "1,250.0"]},
                {"metric": "Operating Profit", "values": ["210.0", "215.0", "220.0", "275.0"]},
                {"metric": "OPM %", "values": ["20.0%", "19.9%", "20.0%", "22.0%"]},
                {"metric": "Net Profit", "values": ["130.0", "135.0", "140.0", "180.0"]},
                {"metric": "EPS in Rs", "values": ["6.50", "6.75", "7.00", "9.00"]},
            ],
        },
    }
    with patch("data_service.get_stock_details", return_value=mock_detail_no_yoy), \
         patch("data_service.load_nse_master", return_value=[{"symbol": "NOYOY.NS", "name": "No YoY Co"}]), \
         patch("quote_service.get_canonical_price_info", return_value={"cmp": 1500.0}), \
         patch.object(results_service, "fetch_nse_financial_result_date", return_value={"announcement_date_iso": "2025-10-18 16:00:00", "pdf_url": "https://example.com/b.pdf"}):
        results_service._SINGLE_RESULT_CACHE.clear()
        w2 = results_service.extract_widget_for_stock("NOYOY")

    assert w2 is not None
    assert w2["periods"]["yoy_sub"] == "-"
    assert w2["highlights"]["revenue"]["raw_yoy"] is None
    assert w2["highlights"]["revenue"]["yoy_pct"] == "-"

    # Case 3: Half-yearly SME periods (5 entries; 12 months prior is at index -3, not -5)
    mock_detail_hy = {
        "ratios": {"currentPrice": 200.0, "marketCap": 500 * 1e7, "stockPE": 15.0},
        "overview": {},
        "cash_flows": {"rows": []},
        "quarterly_results": {
            "periods": ["Sep 2024 (H1 FY25)", "Mar 2025 (H2 FY25)", "Sep 2025 (H1 FY26)", "Mar 2026 (H2 FY26)", "Sep 2026 (H1 FY27)"],
            "rows": [
                {"metric": "Sales", "values": ["50.0", "60.0", "80.0", "90.0", "100.0"]},
                {"metric": "Operating Profit", "values": ["10.0", "12.0", "16.0", "18.0", "24.0"]},
                {"metric": "OPM %", "values": ["20.0%", "20.0%", "20.0%", "20.0%", "24.0%"]},
                {"metric": "Net Profit", "values": ["5.0", "6.0", "8.0", "9.0", "12.0"]},
                {"metric": "EPS in Rs", "values": ["2.50", "3.00", "4.00", "4.50", "6.00"]},
            ],
        },
    }
    with patch("data_service.get_stock_details", return_value=mock_detail_hy), \
         patch("data_service.load_nse_master", return_value=[{"symbol": "SMETEST.NS", "name": "SME Test Ltd"}]), \
         patch("quote_service.get_canonical_price_info", return_value={"cmp": 200.0}), \
         patch.object(results_service, "fetch_nse_financial_result_date", return_value={"announcement_date_iso": "2026-11-10 16:00:00", "pdf_url": "https://example.com/c.pdf"}):
        results_service._SINGLE_RESULT_CACHE.clear()
        w3 = results_service.extract_widget_for_stock("SMETEST")

    assert w3 is not None
    assert w3["periods"]["curr_sub"] == "Sep 2026 (H1 FY27)"
    assert w3["periods"]["yoy_sub"] == "Sep 2025 (H1 FY26)"
    assert w3["highlights"]["revenue"]["raw_yoy"] == 80.0
    assert w3["highlights"]["revenue"]["yoy_pct"] == "+25%"

    # Case 4: Filing date targets an earlier quarter in periods (not periods[-1]) -> highlights must match curr_idx
    mock_detail_shifted_filing = {
        "ratios": {"currentPrice": 500.0, "marketCap": 2000 * 1e7, "stockPE": 18.0},
        "overview": {},
        "cash_flows": {"rows": []},
        "quarterly_results": {
            "periods": ["Sep 2024", "Dec 2024", "Mar 2025", "Jun 2025", "Sep 2025", "Dec 2025"],
            "rows": [
                {"metric": "Sales", "values": ["100.0", "110.0", "120.0", "130.0", "150.0", "200.0"]},
                {"metric": "Operating Profit", "values": ["20.0", "22.0", "24.0", "26.0", "30.0", "40.0"]},
                {"metric": "OPM %", "values": ["20.0%", "20.0%", "20.0%", "20.0%", "20.0%", "20.0%"]},
                {"metric": "Net Profit", "values": ["10.0", "11.0", "12.0", "13.0", "15.0", "20.0"]},
                {"metric": "EPS in Rs", "values": ["1.00", "1.10", "1.20", "1.30", "1.50", "2.00"]},
            ],
        },
    }
    with patch("data_service.get_stock_details", return_value=mock_detail_shifted_filing), \
         patch("data_service.load_nse_master", return_value=[{"symbol": "SHIFTCO.NS", "name": "Shift Co"}]), \
         patch("quote_service.get_canonical_price_info", return_value={"cmp": 500.0}), \
         patch.object(results_service, "fetch_nse_financial_result_date", return_value={"announcement_date_iso": "2025-10-20 16:00:00", "pdf_url": "https://example.com/d.pdf"}):
        results_service._SINGLE_RESULT_CACHE.clear()
        w4 = results_service.extract_widget_for_stock("SHIFTCO", filing_meta={"date": "2025-10-20"})

    assert w4 is not None
    assert w4["periods"]["curr_sub"] == "Sep 2025"
    assert w4["periods"]["prior_sub"] == "Jun 2025"
    assert w4["periods"]["yoy_sub"] == "Sep 2024"
    assert w4["highlights"]["revenue"]["raw_curr"] == 150.0
    assert w4["highlights"]["revenue"]["raw_prior"] == 130.0
    assert w4["highlights"]["revenue"]["raw_yoy"] == 100.0
    assert w4["highlights"]["revenue"]["yoy_pct"] == "+50%"


def test_ratios_table_column_alignment_and_quant_cfo_label(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    import data_service
    import quant_service

    importlib.reload(data_service)
    importlib.reload(quant_service)

    # fin has [2025-03-31, 2024-03-31]; bs has an extra 2025-06-30 column and reversed order!
    fin_cols = [pd.Timestamp("2025-03-31"), pd.Timestamp("2024-03-31")]
    bs_cols = [pd.Timestamp("2025-06-30"), pd.Timestamp("2024-03-31"), pd.Timestamp("2025-03-31")]

    fin_df = pd.DataFrame(
        {
            fin_cols[0]: [2000.0, 1000.0, 400.0, 300.0],
            fin_cols[1]: [1000.0, 500.0, 100.0, 80.0],
        },
        index=["Total Revenue", "Cost Of Revenue", "EBIT", "Net Income"],
    )
    bs_df = pd.DataFrame(
        {
            bs_cols[0]: [9999.0, 9999.0, 999.0, 999.0, 999.0, 999.0],
            bs_cols[1]: [1000.0, 1200.0, 200.0, 100.0, 100.0, 200.0],
            bs_cols[2]: [1500.0, 2500.0, 500.0, 400.0, 300.0, 600.0],
        },
        index=[
            "Stockholders Equity",
            "Total Assets",
            "Current Liabilities",
            "Accounts Receivable",
            "Inventory",
            "Working Capital",
        ],
    )

    fake_ticker = MagicMock()
    fake_ticker.info = {
        "shortName": "Align Test Ltd",
        "regularMarketPrice": 100.0,
        "previousClose": 98.0,
        "marketCap": 1000 * 1e7,
        "sector": "Information Technology",
        "industry": "Software",
    }
    closes = [95.0 + i * 0.2 for i in range(30)]
    fake_ticker.history.return_value = pd.DataFrame(
        {"Open": closes, "High": closes, "Low": closes, "Close": closes, "Volume": [10000] * 30},
        index=pd.date_range("2025-01-01", periods=30, freq="D"),
    )
    fake_ticker.financials = fin_df
    fake_ticker.quarterly_financials = pd.DataFrame()
    fake_ticker.balance_sheet = bs_df
    fake_ticker.quarterly_balance_sheet = pd.DataFrame()
    fake_ticker.cashflow = pd.DataFrame()
    fake_ticker.quarterly_cashflow = pd.DataFrame()

    data_service.flush_data_cache()
    with patch("data_service.yf.Ticker", return_value=fake_ticker), \
         patch("quote_service.get_canonical_price_info", return_value={"cmp": 100.0, "prev_close": 98.0}), \
         patch("data_service.fetch_company_news", return_value=[]), \
         patch("data_service.get_stock_shareholding", return_value={}), \
         patch("data_service.get_peers_for_stock", return_value=[]), \
         patch("data_service.load_nse_master", return_value=[]):
        details = data_service.get_stock_details("ALIGNTEST.NS", force_refresh=True)

    rt = details["ratios_table"]
    assert rt["periods"] == ["Mar 2024", "Mar 2025"]
    rows_by_metric = {r["metric"]: r["values"] for r in rt["rows"]}
    # Mar 2024: EBIT=100, Assets=1200, Liab=200 -> CapEmp=1000 -> ROCE=10.0%; ROE=80/1000=8.0%
    # Mar 2025: EBIT=400, Assets=2500, Liab=500 -> CapEmp=2000 -> ROCE=20.0%; ROE=300/1500=20.0%
    assert rows_by_metric["ROCE %"] == ["10.0%", "20.0%"]
    assert rows_by_metric["ROE %"] == ["8.0%", "20.0%"]
    # Mar 2024: AR=100, Rev=1000 -> 36.5 -> 36; Mar 2025: AR=400, Rev=2000 -> 73
    assert rows_by_metric["Debtor Days"] == ["36", "73"]
    # Mar 2024: Inv=100, COGS=500 -> 73; Mar 2025: Inv=300, COGS=1000 -> 109.5 -> 110
    assert rows_by_metric["Inventory Days"] == ["73", "110"]
    # Mar 2024: WC=200, Rev=1000 -> 73; Mar 2025: WC=600, Rev=2000 -> 109.5 -> 110
    assert rows_by_metric["Working Capital Days"] == ["73", "110"]

    # quant_service.compute_quant_matrix checks both "Operating Cash Flow" (yfinance) and "Cash from Operating Activity"
    base_stock = {
        "profile": {"symbol": "ALIGNTEST.NS", "sector": "Information Technology"},
        "ratios": {"currentPrice": 100.0, "marketCap": 1000 * 1e7, "stockPE": 20.0, "roce": 20.0},
        "profit_and_loss": {
            "rows": [
                {"metric": "Sales", "values": ["1,000.0", "2,000.0"]},
                {"metric": "Operating Profit", "values": ["100.0", "400.0"]},
                {"metric": "Net Profit", "values": ["80.0", "300.0"]},
            ]
        },
        "balance_sheet": {
            "rows": [
                {"metric": "Total Assets", "values": ["1,200.0", "2,500.0"]},
                {"metric": "Borrowings", "values": ["10.0", "10.0"]},
                {"metric": "Equity Capital", "values": ["100.0", "100.0"]},
                {"metric": "Reserves", "values": ["900.0", "1,400.0"]},
            ]
        },
    }

    q_yf = quant_service.compute_quant_matrix({
        **base_stock,
        "cash_flows": {"rows": [{"metric": "Operating Cash Flow", "values": ["120.0", "450.0"]}]},
    })
    assert q_yf["key_metrics"]["cash_conversion_ratio"] == 1.5  # 450 / 300 (not 1.05 fallback)

    q_sme = quant_service.compute_quant_matrix({
        **base_stock,
        "cash_flows": {"rows": [{"metric": "Cash from Operating Activity", "values": ["90.0", "270.0"]}]},
    })
    assert q_sme["key_metrics"]["cash_conversion_ratio"] == 0.9  # 270 / 300

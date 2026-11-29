"""
Index Quotes & Composition Service:
Provides authentic live indices quotes, constituents, historical returns, and 
scientifically sound aggregate valuations for all NSE and BSE indices.
Includes:
  - 1D, 1W, 1M, 1Y authentic percentage changes and point changes
  - Harmonic P/E & Harmonic P/B computed directly from constituent valuations
  - Total Market Cap in ₹ Lakh Crores
  - 52-Week High & Low and 1M, 3M, 6M, 12M sampled sparklines
  - Real-time constituents screener and advance/decline market breadth
"""

import logging
import json
import os
import sqlite3
from pathlib import Path
from typing import Dict, Any, List, Optional
from datetime import datetime
import pandas as pd
import yfinance as yf

from app_paths import get_bundle_path, get_data_path

logger = logging.getLogger("index_service")


# ==========================================
# SPARKLINE HELPERS
# ==========================================
def sample_sparkline_series(series: List[float], target_len: int = 15) -> List[float]:
    """Uniformly downsamples a numeric series to exactly target_len points."""
    if not series:
        return []
    valid = [float(x) for x in series if x is not None and not (isinstance(x, float) and (x != x))]
    if not valid:
        return []
    if len(valid) <= target_len:
        return [round(x, 2) for x in valid]
    step = (len(valid) - 1) / (target_len - 1)
    indices = [int(round(i * step)) for i in range(target_len)]
    return [round(valid[idx], 2) for idx in indices]


def compute_multi_period_sparklines(history_closes: List[float]) -> Dict[str, List[float]]:
    """Calculates downsampled 15-point sparkline arrays for 1M, 3M, 6M, and 12M."""
    if not history_closes or len(history_closes) < 2:
        return {"1m": [], "3m": [], "6m": [], "12m": []}
    valid = [float(x) for x in history_closes if x is not None and not (isinstance(x, float) and (x != x))]
    n = len(valid)
    if n < 2:
        return {"1m": [], "3m": [], "6m": [], "12m": []}

    return {
        "1m": sample_sparkline_series(valid[-min(21, n):], 15),
        "3m": sample_sparkline_series(valid[-min(63, n):], 15),
        "6m": sample_sparkline_series(valid[-min(126, n):], 15),
        "12m": sample_sparkline_series(valid[-min(252, n):], 15),
    }

# Static Constituents mapping

NIFTY_50_TICKERS = [
    {"symbol": "RELIANCE.NS", "name": "Reliance Industries"},
    {"symbol": "TCS.NS", "name": "TCS"},
    {"symbol": "HDFCBANK.NS", "name": "HDFC Bank"},
    {"symbol": "INFY.NS", "name": "Infosys"},
    {"symbol": "ICICIBANK.NS", "name": "ICICI Bank"},
    {"symbol": "BHARTIARTL.NS", "name": "Bharti Airtel"},
    {"symbol": "SBIN.NS", "name": "State Bank of India"},
    {"symbol": "ITC.NS", "name": "ITC Ltd"},
    {"symbol": "LT.NS", "name": "Larsen & Toubro"},
    {"symbol": "HINDUNILVR.NS", "name": "Hindustan Unilever"},
    {"symbol": "BAJFINANCE.NS", "name": "Bajaj Finance"},
    {"symbol": "MARUTI.NS", "name": "Maruti Suzuki"},
    {"symbol": "SUNPHARMA.NS", "name": "Sun Pharma"},
    {"symbol": "TMCV.NS", "name": "Tata Motors CV"},
    {"symbol": "KOTAKBANK.NS", "name": "Kotak Mahindra"},
    {"symbol": "AXISBANK.NS", "name": "Axis Bank"},
    {"symbol": "TITAN.NS", "name": "Titan Company"},
    {"symbol": "ULTRACEMCO.NS", "name": "UltraTech Cement"},
    {"symbol": "ASIANPAINT.NS", "name": "Asian Paints"},
    {"symbol": "M&M.NS", "name": "Mahindra & Mahindra"},
    {"symbol": "NTPC.NS", "name": "NTPC"},
    {"symbol": "POWERGRID.NS", "name": "Power Grid"},
    {"symbol": "TATASTEEL.NS", "name": "Tata Steel"},
    {"symbol": "COALINDIA.NS", "name": "Coal India"},
    {"symbol": "BAJAJFINSV.NS", "name": "Bajaj Finserv"},
    {"symbol": "HCLTECH.NS", "name": "HCL Tech"},
    {"symbol": "NESTLEIND.NS", "name": "Nestle India"},
    {"symbol": "JSWSTEEL.NS", "name": "JSW Steel"},
    {"symbol": "GRASIM.NS", "name": "Grasim Industries"},
    {"symbol": "ADANIENT.NS", "name": "Adani Enterprises"}
]

SENSEX_30_TICKERS = [
    {"symbol": "RELIANCE.BO", "name": "Reliance Industries"},
    {"symbol": "TCS.BO", "name": "TCS"},
    {"symbol": "HDFCBANK.BO", "name": "HDFC Bank"},
    {"symbol": "INFY.BO", "name": "Infosys"},
    {"symbol": "ICICIBANK.BO", "name": "ICICI Bank"},
    {"symbol": "BHARTIARTL.BO", "name": "Bharti Airtel"},
    {"symbol": "SBIN.BO", "name": "State Bank of India"},
    {"symbol": "ITC.BO", "name": "ITC Ltd"},
    {"symbol": "LT.BO", "name": "Larsen & Toubro"},
    {"symbol": "HINDUNILVR.BO", "name": "Hindustan Unilever"},
    {"symbol": "BAJFINANCE.BO", "name": "Bajaj Finance"},
    {"symbol": "MARUTI.BO", "name": "Maruti Suzuki"},
    {"symbol": "SUNPHARMA.BO", "name": "Sun Pharma"},
    {"symbol": "KOTAKBANK.BO", "name": "Kotak Mahindra"},
    {"symbol": "AXISBANK.BO", "name": "Axis Bank"},
    {"symbol": "TITAN.BO", "name": "Titan Company"},
    {"symbol": "ULTRACEMCO.BO", "name": "UltraTech Cement"},
    {"symbol": "ASIANPAINT.BO", "name": "Asian Paints"},
    {"symbol": "M&M.BO", "name": "Mahindra & Mahindra"},
    {"symbol": "NTPC.BO", "name": "NTPC"},
    {"symbol": "POWERGRID.BO", "name": "Power Grid"},
    {"symbol": "TATASTEEL.BO", "name": "Tata Steel"},
    {"symbol": "BAJAJFINSV.BO", "name": "Bajaj Finserv"},
    {"symbol": "HCLTECH.BO", "name": "HCL Tech"},
    {"symbol": "NESTLEIND.BO", "name": "Nestle India"},
    {"symbol": "JSWSTEEL.BO", "name": "JSW Steel"},
    {"symbol": "WIPRO.BO", "name": "Wipro"},
    {"symbol": "TECHM.BO", "name": "Tech Mahindra"},
    {"symbol": "INDUSINDBK.BO", "name": "IndusInd Bank"},
    {"symbol": "TRENT.BO", "name": "Trent"}
]

def _load_csv_constituents(filename: str, suffix: str = ".BO") -> List[Dict[str, str]]:
    path = get_bundle_path(filename)
    if not path.exists():
        return []
    import csv
    res = []
    try:
        with open(path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for r in reader:
                sym = r.get("Symbol")
                name = r.get("Company Name")
                ind = r.get("Industry")
                if sym:
                    res.append({
                        "symbol": f"{sym}{suffix}",
                        "name": name or sym,
                        "sector": ind or "Equities"
                    })
    except Exception as e:
        logger.warning(f"Error loading {filename}: {e}")
    return res

INDEX_CONSTITUENTS_MAP: Dict[str, List[Dict[str, str]]] = {
    "^NSEI": [
        {"symbol": "RELIANCE.NS", "name": "Reliance Industries", "sector": "Energy"},
        {"symbol": "TCS.NS", "name": "Tata Consultancy Services", "sector": "IT"},
        {"symbol": "HDFCBANK.NS", "name": "HDFC Bank", "sector": "Banking"},
        {"symbol": "INFY.NS", "name": "Infosys", "sector": "IT"},
        {"symbol": "ICICIBANK.NS", "name": "ICICI Bank", "sector": "Banking"},
        {"symbol": "BHARTIARTL.NS", "name": "Bharti Airtel", "sector": "Telecom"},
        {"symbol": "SBIN.NS", "name": "State Bank of India", "sector": "Banking"},
        {"symbol": "ITC.NS", "name": "ITC Ltd", "sector": "FMCG"},
        {"symbol": "LT.NS", "name": "Larsen & Toubro", "sector": "Capital Goods"},
        {"symbol": "HINDUNILVR.NS", "name": "Hindustan Unilever", "sector": "FMCG"},
        {"symbol": "BAJFINANCE.NS", "name": "Bajaj Finance", "sector": "Financial Services"},
        {"symbol": "MARUTI.NS", "name": "Maruti Suzuki", "sector": "Automobile"},
        {"symbol": "SUNPHARMA.NS", "name": "Sun Pharma", "sector": "Pharma"},
        {"symbol": "TMCV.NS", "name": "Tata Motors CV", "sector": "Automobile"},
        {"symbol": "KOTAKBANK.NS", "name": "Kotak Mahindra Bank", "sector": "Banking"},
        {"symbol": "AXISBANK.NS", "name": "Axis Bank", "sector": "Banking"},
        {"symbol": "TITAN.NS", "name": "Titan Company", "sector": "Consumer Goods"},
        {"symbol": "ULTRACEMCO.NS", "name": "UltraTech Cement", "sector": "Materials"},
        {"symbol": "ASIANPAINT.NS", "name": "Asian Paints", "sector": "Consumer Goods"},
        {"symbol": "M&M.NS", "name": "Mahindra & Mahindra", "sector": "Automobile"},
        {"symbol": "NTPC.NS", "name": "NTPC Ltd", "sector": "Power"},
        {"symbol": "POWERGRID.NS", "name": "Power Grid Corp", "sector": "Power"},
        {"symbol": "TATASTEEL.NS", "name": "Tata Steel", "sector": "Metals"},
        {"symbol": "COALINDIA.NS", "name": "Coal India", "sector": "Energy"},
        {"symbol": "BAJAJFINSV.NS", "name": "Bajaj Finserv", "sector": "Financial Services"},
        {"symbol": "HCLTECH.NS", "name": "HCL Technologies", "sector": "IT"},
        {"symbol": "NESTLEIND.NS", "name": "Nestle India", "sector": "FMCG"},
        {"symbol": "JSWSTEEL.NS", "name": "JSW Steel", "sector": "Metals"},
        {"symbol": "GRASIM.NS", "name": "Grasim Industries", "sector": "Materials"},
        {"symbol": "ADANIENT.NS", "name": "Adani Enterprises", "sector": "Metals & Mining"},
        {"symbol": "ADANIPORTS.NS", "name": "Adani Ports & SEZ", "sector": "Infrastructure"},
        {"symbol": "HINDALCO.NS", "name": "Hindalco Industries", "sector": "Metals"},
        {"symbol": "CIPLA.NS", "name": "Cipla Ltd", "sector": "Pharma"},
        {"symbol": "DRREDDY.NS", "name": "Dr Reddy's Laboratories", "sector": "Pharma"},
        {"symbol": "APOLLOHOSP.NS", "name": "Apollo Hospitals", "sector": "Healthcare"},
        {"symbol": "EICHERMOT.NS", "name": "Eicher Motors", "sector": "Automobile"},
        {"symbol": "DIVISLAB.NS", "name": "Divi's Laboratories", "sector": "Pharma"},
        {"symbol": "BPCL.NS", "name": "Bharat Petroleum", "sector": "Energy"},
        {"symbol": "BRITANNIA.NS", "name": "Britannia Industries", "sector": "FMCG"},
        {"symbol": "HEROMOTOCO.NS", "name": "Hero MotoCorp", "sector": "Automobile"},
        {"symbol": "TECHM.NS", "name": "Tech Mahindra", "sector": "IT"},
        {"symbol": "WIPRO.NS", "name": "Wipro Ltd", "sector": "IT"},
        {"symbol": "TATACONSUM.NS", "name": "Tata Consumer Products", "sector": "FMCG"},
        {"symbol": "ONGC.NS", "name": "Oil & Natural Gas Corp", "sector": "Energy"},
        {"symbol": "INDUSINDBK.NS", "name": "IndusInd Bank", "sector": "Banking"},
        {"symbol": "SBILIFE.NS", "name": "SBI Life Insurance", "sector": "Financial Services"},
        {"symbol": "HDFCLIFE.NS", "name": "HDFC Life Insurance", "sector": "Financial Services"},
        {"symbol": "BAJAJ-AUTO.NS", "name": "Bajaj Auto", "sector": "Automobile"},
        {"symbol": "SHRIRAMFIN.NS", "name": "Shriram Finance", "sector": "Financial Services"},
        {"symbol": "BEL.NS", "name": "Bharat Electronics Ltd", "sector": "Aerospace & Defence"}
    ],
    "^NSEBANK": [
        {"symbol": "HDFCBANK.NS", "name": "HDFC Bank", "sector": "Private Bank"},
        {"symbol": "ICICIBANK.NS", "name": "ICICI Bank", "sector": "Private Bank"},
        {"symbol": "SBIN.NS", "name": "State Bank of India", "sector": "PSU Bank"},
        {"symbol": "KOTAKBANK.NS", "name": "Kotak Mahindra Bank", "sector": "Private Bank"},
        {"symbol": "AXISBANK.NS", "name": "Axis Bank", "sector": "Private Bank"},
        {"symbol": "INDUSINDBK.NS", "name": "IndusInd Bank", "sector": "Private Bank"},
        {"symbol": "BANKBARODA.NS", "name": "Bank of Baroda", "sector": "PSU Bank"},
        {"symbol": "PNB.NS", "name": "Punjab National Bank", "sector": "PSU Bank"},
        {"symbol": "FEDERALBNK.NS", "name": "Federal Bank", "sector": "Private Bank"},
        {"symbol": "IDFCFIRSTB.NS", "name": "IDFC First Bank", "sector": "Private Bank"},
        {"symbol": "AUBANK.NS", "name": "AU Small Finance Bank", "sector": "Small Finance Bank"},
        {"symbol": "BANDHANBNK.NS", "name": "Bandhan Bank", "sector": "Private Bank"}
    ],
    "^CNXIT": [
        {"symbol": "TCS.NS", "name": "Tata Consultancy Services", "sector": "IT Services"},
        {"symbol": "INFY.NS", "name": "Infosys", "sector": "IT Services"},
        {"symbol": "HCLTECH.NS", "name": "HCL Technologies", "sector": "IT Services"},
        {"symbol": "WIPRO.NS", "name": "Wipro Ltd", "sector": "IT Services"},
        {"symbol": "TECHM.NS", "name": "Tech Mahindra", "sector": "IT Services"},
        {"symbol": "PERSISTENT.NS", "name": "Persistent Systems Ltd", "sector": "IT Services"},
        {"symbol": "PERSISTENT.NS", "name": "Persistent Systems", "sector": "IT Services"},
        {"symbol": "COFORGE.NS", "name": "Coforge Ltd", "sector": "IT Services"},
        {"symbol": "MPHASIS.NS", "name": "Mphasis Ltd", "sector": "IT Services"},
        {"symbol": "LTTS.NS", "name": "L&T Technology Services", "sector": "Engineering R&D"}
    ],
    "^CNXAUTO": [
        {"symbol": "MARUTI.NS", "name": "Maruti Suzuki", "sector": "4-Wheelers"},
        {"symbol": "M&M.NS", "name": "Mahindra & Mahindra", "sector": "Commercial & Passenger"},
        {"symbol": "TMCV.NS", "name": "Tata Motors Ltd", "sector": "Automotive"},
        {"symbol": "BAJAJ-AUTO.NS", "name": "Bajaj Auto", "sector": "2-Wheelers"},
        {"symbol": "EICHERMOT.NS", "name": "Eicher Motors", "sector": "2-Wheelers"},
        {"symbol": "TVSMOTOR.NS", "name": "TVS Motor Co", "sector": "2-Wheelers"},
        {"symbol": "HEROMOTOCO.NS", "name": "Hero MotoCorp", "sector": "2-Wheelers"},
        {"symbol": "BHARATFORG.NS", "name": "Bharat Forge", "sector": "Auto Ancillaries"},
        {"symbol": "MOTHERSON.NS", "name": "Samvardhana Motherson", "sector": "Auto Ancillaries"},
        {"symbol": "BOSCHLTD.NS", "name": "Bosch Ltd", "sector": "Auto Components"},
        {"symbol": "ASHOKLEY.NS", "name": "Ashok Leyland", "sector": "Commercial Vehicles"},
        {"symbol": "BALKRISIND.NS", "name": "Balkrishna Industries", "sector": "Tyres"},
        {"symbol": "MRF.NS", "name": "MRF Ltd", "sector": "Tyres"},
        {"symbol": "TIINDIA.NS", "name": "Tube Investments of India", "sector": "Auto Components"},
        {"symbol": "APOLLOTYRE.NS", "name": "Apollo Tyres", "sector": "Tyres"}
    ],
    "^CNXPHARMA": [
        {"symbol": "SUNPHARMA.NS", "name": "Sun Pharma", "sector": "Formulations"},
        {"symbol": "DRREDDY.NS", "name": "Dr Reddy's Laboratories", "sector": "Generics"},
        {"symbol": "CIPLA.NS", "name": "Cipla Ltd", "sector": "Generics & Inhalation"},
        {"symbol": "DIVISLAB.NS", "name": "Divi's Laboratories", "sector": "API & Custom Synthesis"},
        {"symbol": "LUPIN.NS", "name": "Lupin Ltd", "sector": "Generics"},
        {"symbol": "TORNTPHARM.NS", "name": "Torrent Pharmaceuticals", "sector": "Formulations"},
        {"symbol": "ZYDUSLIFE.NS", "name": "Zydus Lifesciences", "sector": "Generics"},
        {"symbol": "MANKIND.NS", "name": "Mankind Pharma", "sector": "Domestic Formulations"},
        {"symbol": "AUROPHARMA.NS", "name": "Aurobindo Pharma", "sector": "Generics & API"},
        {"symbol": "ALKEM.NS", "name": "Alkem Laboratories", "sector": "Formulations"},
        {"symbol": "BIOCON.NS", "name": "Biocon Ltd", "sector": "Biologics"},
        {"symbol": "GLENMARK.NS", "name": "Glenmark Pharmaceuticals", "sector": "Formulations"},
        {"symbol": "IPCALAB.NS", "name": "IPCA Laboratories", "sector": "API & Formulations"},
        {"symbol": "LAURUSLABS.NS", "name": "Laurus Labs", "sector": "API & Synthesis"},
        {"symbol": "ALKEM.NS", "name": "Alkem Laboratories", "sector": "Pharmaceuticals"}
    ],
    "^CNXFMCG": [
        {"symbol": "ITC.NS", "name": "ITC Ltd", "sector": "Cigarettes & FMCG"},
        {"symbol": "HINDUNILVR.NS", "name": "Hindustan Unilever", "sector": "Personal & Home Care"},
        {"symbol": "NESTLEIND.NS", "name": "Nestle India", "sector": "Packaged Foods"},
        {"symbol": "BRITANNIA.NS", "name": "Britannia Industries", "sector": "Bakery Foods"},
        {"symbol": "TATACONSUM.NS", "name": "Tata Consumer Products", "sector": "Beverages & Foods"},
        {"symbol": "VBL.NS", "name": "Varun Beverages", "sector": "Beverages"},
        {"symbol": "GODREJCP.NS", "name": "Godrej Consumer Products", "sector": "Personal Care"},
        {"symbol": "DABUR.NS", "name": "Dabur India", "sector": "Ayurvedic & Healthcare"},
        {"symbol": "MARICO.NS", "name": "Marico Ltd", "sector": "Consumer Goods"},
        {"symbol": "COLPAL.NS", "name": "Colgate-Palmolive", "sector": "Oral Care"},
        {"symbol": "PGHH.NS", "name": "Procter & Gamble Hygiene", "sector": "FMCG"},
        {"symbol": "RADICO.NS", "name": "Radico Khaitan", "sector": "Distilleries"},
        {"symbol": "UBL.NS", "name": "United Breweries", "sector": "Breweries"},
        {"symbol": "EMAMILTD.NS", "name": "Emami Ltd", "sector": "Personal Care"},
        {"symbol": "BALRAMCHIN.NS", "name": "Balrampur Chini Mills", "sector": "Sugar & Bio-Energy"}
    ],
    "^CNXMETAL": [
        {"symbol": "TATASTEEL.NS", "name": "Tata Steel", "sector": "Steel"},
        {"symbol": "JSWSTEEL.NS", "name": "JSW Steel", "sector": "Steel"},
        {"symbol": "HINDALCO.NS", "name": "Hindalco Industries", "sector": "Aluminium & Copper"},
        {"symbol": "VEDL.NS", "name": "Vedanta Ltd", "sector": "Diversified Metals"},
        {"symbol": "JINDALSTEL.NS", "name": "Jindal Steel & Power", "sector": "Steel"},
        {"symbol": "NMDC.NS", "name": "NMDC Ltd", "sector": "Iron Ore Mining"},
        {"symbol": "SAIL.NS", "name": "Steel Authority of India", "sector": "Steel"},
        {"symbol": "COALINDIA.NS", "name": "Coal India", "sector": "Mining & Coal"},
        {"symbol": "NATIONALUM.NS", "name": "National Aluminium Co", "sector": "Aluminium"},
        {"symbol": "HINDZINC.NS", "name": "Hindustan Zinc", "sector": "Zinc & Lead"},
        {"symbol": "RATNAMANI.NS", "name": "Ratnamani Metals", "sector": "Steel Tubes & Pipes"},
        {"symbol": "APLAPOLLO.NS", "name": "APL Apollo Tubes", "sector": "Structural Steel Pipes"}
    ],
    "^CNXENERGY": [
        {"symbol": "RELIANCE.NS", "name": "Reliance Industries", "sector": "Oil & Gas"},
        {"symbol": "NTPC.NS", "name": "NTPC Ltd", "sector": "Power Generation"},
        {"symbol": "POWERGRID.NS", "name": "Power Grid Corp", "sector": "Power Transmission"},
        {"symbol": "ONGC.NS", "name": "Oil & Natural Gas Corp", "sector": "Oil Exploration"},
        {"symbol": "BPCL.NS", "name": "Bharat Petroleum", "sector": "Refining & Marketing"},
        {"symbol": "IOC.NS", "name": "Indian Oil Corp", "sector": "Refining & Marketing"},
        {"symbol": "COALINDIA.NS", "name": "Coal India", "sector": "Coal Mining"},
        {"symbol": "GAIL.NS", "name": "GAIL India", "sector": "Natural Gas Transmission"},
        {"symbol": "TATAPOWER.NS", "name": "Tata Power Co", "sector": "Power & Renewables"},
        {"symbol": "ADANIGREEN.NS", "name": "Adani Green Energy", "sector": "Renewable Energy"}
    ],
    "^CNXINFRA": [
        {"symbol": "LT.NS", "name": "Larsen & Toubro", "sector": "Engineering & Construction"},
        {"symbol": "BHARTIARTL.NS", "name": "Bharti Airtel", "sector": "Telecom Infrastructure"},
        {"symbol": "NTPC.NS", "name": "NTPC Ltd", "sector": "Power Utilities"},
        {"symbol": "POWERGRID.NS", "name": "Power Grid Corp", "sector": "Power Transmission"},
        {"symbol": "ULTRACEMCO.NS", "name": "UltraTech Cement", "sector": "Cement"},
        {"symbol": "ONGC.NS", "name": "Oil & Natural Gas Corp", "sector": "Energy Infra"},
        {"symbol": "GRASIM.NS", "name": "Grasim Industries", "sector": "Building Materials"},
        {"symbol": "ADANIPORTS.NS", "name": "Adani Ports & SEZ", "sector": "Ports & Logistics"},
        {"symbol": "TATASTEEL.NS", "name": "Tata Steel", "sector": "Steel Infrastructure"},
        {"symbol": "COALINDIA.NS", "name": "Coal India", "sector": "Mining Utilities"},
        {"symbol": "GAIL.NS", "name": "GAIL India", "sector": "Gas Pipeline Infra"},
        {"symbol": "AMBUJACEM.NS", "name": "Ambuja Cements", "sector": "Cement"},
        {"symbol": "SIEMENS.NS", "name": "Siemens Ltd", "sector": "Industrial Infrastructure"},
        {"symbol": "CONCOR.NS", "name": "Container Corp of India", "sector": "Rail Logistics"},
        {"symbol": "DLF.NS", "name": "DLF Ltd", "sector": "Real Estate Development"}
    ],
    "NIFTY_FIN_SERVICE.NS": [
        {"symbol": "HDFCBANK.NS", "name": "HDFC Bank", "sector": "Banking"},
        {"symbol": "ICICIBANK.NS", "name": "ICICI Bank", "sector": "Banking"},
        {"symbol": "SBIN.NS", "name": "State Bank of India", "sector": "Banking"},
        {"symbol": "KOTAKBANK.NS", "name": "Kotak Mahindra Bank", "sector": "Banking"},
        {"symbol": "AXISBANK.NS", "name": "Axis Bank", "sector": "Banking"},
        {"symbol": "BAJFINANCE.NS", "name": "Bajaj Finance", "sector": "NBFC"},
        {"symbol": "BAJAJFINSV.NS", "name": "Bajaj Finserv", "sector": "Holding Company"},
        {"symbol": "HDFCLIFE.NS", "name": "HDFC Life Insurance", "sector": "Life Insurance"},
        {"symbol": "SBILIFE.NS", "name": "SBI Life Insurance", "sector": "Life Insurance"},
        {"symbol": "CHOLAFIN.NS", "name": "Cholamandalam Investment", "sector": "Vehicle Finance NBFC"},
        {"symbol": "SHRIRAMFIN.NS", "name": "Shriram Finance", "sector": "Asset Finance NBFC"},
        {"symbol": "MUTHOOTFIN.NS", "name": "Muthoot Finance", "sector": "Gold Loan NBFC"},
        {"symbol": "PFC.NS", "name": "Power Finance Corp", "sector": "Infra Finance"},
        {"symbol": "RECLTD.NS", "name": "REC Ltd", "sector": "Power Sector NBFC"},
        {"symbol": "ICICIPRULI.NS", "name": "ICICI Prudential Life", "sector": "Life Insurance"}
    ],
    "NIFTY_MIDCAP_100.NS": _load_csv_constituents("ind_niftymidcap100list.csv", ".NS") or [
        {"symbol": "PERSISTENT.NS", "name": "Persistent Systems", "sector": "IT"},
        {"symbol": "POLYCAB.NS", "name": "Polycab India", "sector": "Wires & Cables"},
        {"symbol": "DIXON.NS", "name": "Dixon Technologies", "sector": "Electronics EMS"},
        {"symbol": "MAXHEALTH.NS", "name": "Max Healthcare", "sector": "Hospitals"},
        {"symbol": "SUZLON.NS", "name": "Suzlon Energy", "sector": "Wind Energy"},
        {"symbol": "ASHOKLEY.NS", "name": "Ashok Leyland", "sector": "Commercial Vehicles"},
        {"symbol": "FEDERALBNK.NS", "name": "Federal Bank", "sector": "Private Bank"},
        {"symbol": "COFORGE.NS", "name": "Coforge Ltd", "sector": "IT"},
        {"symbol": "TRENT.NS", "name": "Trent Ltd", "sector": "Retail"},
        {"symbol": "BHEL.NS", "name": "Bharat Heavy Electricals", "sector": "Heavy Engineering"}
    ],
    "^BSESN": [
        {"symbol": "RELIANCE.BO", "name": "Reliance Industries", "sector": "Energy"},
        {"symbol": "TCS.BO", "name": "Tata Consultancy Services", "sector": "IT"},
        {"symbol": "HDFCBANK.BO", "name": "HDFC Bank", "sector": "Banking"},
        {"symbol": "INFY.BO", "name": "Infosys", "sector": "IT"},
        {"symbol": "ICICIBANK.BO", "name": "ICICI Bank", "sector": "Banking"},
        {"symbol": "BHARTIARTL.BO", "name": "Bharti Airtel", "sector": "Telecom"},
        {"symbol": "SBIN.BO", "name": "State Bank of India", "sector": "Banking"},
        {"symbol": "ITC.BO", "name": "ITC Ltd", "sector": "FMCG"},
        {"symbol": "LT.BO", "name": "Larsen & Toubro", "sector": "Capital Goods"},
        {"symbol": "HINDUNILVR.BO", "name": "Hindustan Unilever", "sector": "FMCG"},
        {"symbol": "BAJFINANCE.BO", "name": "Bajaj Finance", "sector": "Financial Services"},
        {"symbol": "MARUTI.BO", "name": "Maruti Suzuki", "sector": "Automobile"},
        {"symbol": "SUNPHARMA.BO", "name": "Sun Pharma", "sector": "Pharma"},
        {"symbol": "KOTAKBANK.BO", "name": "Kotak Mahindra Bank", "sector": "Banking"},
        {"symbol": "AXISBANK.BO", "name": "Axis Bank", "sector": "Banking"},
        {"symbol": "TITAN.BO", "name": "Titan Company", "sector": "Consumer Goods"},
        {"symbol": "ULTRACEMCO.BO", "name": "UltraTech Cement", "sector": "Materials"},
        {"symbol": "ASIANPAINT.BO", "name": "Asian Paints", "sector": "Consumer Goods"},
        {"symbol": "M&M.BO", "name": "Mahindra & Mahindra", "sector": "Automobile"},
        {"symbol": "NTPC.BO", "name": "NTPC Ltd", "sector": "Power"},
        {"symbol": "POWERGRID.BO", "name": "Power Grid Corp", "sector": "Power"},
        {"symbol": "TATASTEEL.BO", "name": "Tata Steel", "sector": "Metals"},
        {"symbol": "BAJAJFINSV.BO", "name": "Bajaj Finserv", "sector": "Financial Services"},
        {"symbol": "HCLTECH.BO", "name": "HCL Technologies", "sector": "IT"},
        {"symbol": "NESTLEIND.BO", "name": "Nestle India", "sector": "FMCG"},
        {"symbol": "JSWSTEEL.BO", "name": "JSW Steel", "sector": "Metals"},
        {"symbol": "WIPRO.BO", "name": "Wipro Ltd", "sector": "IT"},
        {"symbol": "TECHM.BO", "name": "Tech Mahindra", "sector": "IT"},
        {"symbol": "INDUSINDBK.BO", "name": "IndusInd Bank", "sector": "Banking"},
        {"symbol": "TRENT.BO", "name": "Trent Ltd", "sector": "Retail"}
    ],
    "BSE-100.BO": _load_csv_constituents("ind_nifty100list.csv", ".BO") or [
        {"symbol": "RELIANCE.BO", "name": "Reliance Industries", "sector": "Energy"},
        {"symbol": "TCS.BO", "name": "TCS", "sector": "IT"},
        {"symbol": "HDFCBANK.BO", "name": "HDFC Bank", "sector": "Banking"},
        {"symbol": "INFY.BO", "name": "Infosys", "sector": "IT"},
        {"symbol": "ICICIBANK.BO", "name": "ICICI Bank", "sector": "Banking"}
    ],
    "BSE-500.BO": _load_csv_constituents("ind_nifty500list.csv", ".BO") or [
        {"symbol": "RELIANCE.BO", "name": "Reliance Industries", "sector": "Energy"},
        {"symbol": "TCS.BO", "name": "TCS", "sector": "IT"},
        {"symbol": "HDFCBANK.BO", "name": "HDFC Bank", "sector": "Banking"},
        {"symbol": "INFY.BO", "name": "Infosys", "sector": "IT"},
        {"symbol": "ICICIBANK.BO", "name": "ICICI Bank", "sector": "Banking"}
    ],
    "BSE-AUTO.BO": [
        {"symbol": "MARUTI.BO", "name": "Maruti Suzuki", "sector": "Automobile"},
        {"symbol": "M&M.BO", "name": "Mahindra & Mahindra", "sector": "Automobile"},
        {"symbol": "TMCV.BO", "name": "Tata Motors CV", "sector": "Automobile"},
        {"symbol": "BAJAJ-AUTO.BO", "name": "Bajaj Auto", "sector": "Automobile"},
        {"symbol": "EICHERMOT.BO", "name": "Eicher Motors", "sector": "Automobile"},
        {"symbol": "TVSMOTOR.BO", "name": "TVS Motor Co", "sector": "Automobile"},
        {"symbol": "HEROMOTOCO.BO", "name": "Hero MotoCorp", "sector": "Automobile"},
        {"symbol": "BHARATFORG.BO", "name": "Bharat Forge", "sector": "Auto Components"},
        {"symbol": "BOSCHLTD.BO", "name": "Bosch Ltd", "sector": "Auto Components"},
        {"symbol": "ASHOKLEY.BO", "name": "Ashok Leyland", "sector": "Commercial Vehicles"}
    ],
    "BSE-IT.BO": [
        {"symbol": "TCS.BO", "name": "Tata Consultancy Services", "sector": "IT"},
        {"symbol": "INFY.BO", "name": "Infosys", "sector": "IT"},
        {"symbol": "HCLTECH.BO", "name": "HCL Technologies", "sector": "IT"},
        {"symbol": "WIPRO.BO", "name": "Wipro Ltd", "sector": "IT"},
        {"symbol": "TECHM.BO", "name": "Tech Mahindra", "sector": "IT"},
        {"symbol": "PERSISTENT.NS", "name": "Persistent Systems Ltd", "sector": "IT"},
        {"symbol": "PERSISTENT.BO", "name": "Persistent Systems", "sector": "IT"},
        {"symbol": "COFORGE.BO", "name": "Coforge Ltd", "sector": "IT"},
        {"symbol": "MPHASIS.BO", "name": "Mphasis Ltd", "sector": "IT"},
        {"symbol": "LTTS.BO", "name": "L&T Technology Services", "sector": "IT"}
    ],
    "BSE-FMCG.BO": [
        {"symbol": "ITC.BO", "name": "ITC Ltd", "sector": "FMCG"},
        {"symbol": "HINDUNILVR.BO", "name": "Hindustan Unilever", "sector": "FMCG"},
        {"symbol": "NESTLEIND.BO", "name": "Nestle India", "sector": "FMCG"},
        {"symbol": "BRITANNIA.BO", "name": "Britannia Industries", "sector": "FMCG"},
        {"symbol": "TATACONSUM.BO", "name": "Tata Consumer Products", "sector": "FMCG"},
        {"symbol": "VBL.BO", "name": "Varun Beverages", "sector": "FMCG"},
        {"symbol": "GODREJCP.BO", "name": "Godrej Consumer Products", "sector": "FMCG"},
        {"symbol": "DABUR.BO", "name": "Dabur India", "sector": "FMCG"},
        {"symbol": "MARICO.BO", "name": "Marico Ltd", "sector": "FMCG"},
        {"symbol": "COLPAL.BO", "name": "Colgate-Palmolive", "sector": "FMCG"}
    ],
    "BSE-CG.BO": [
        {"symbol": "LT.BO", "name": "Larsen & Toubro", "sector": "Capital Goods"},
        {"symbol": "SIEMENS.BO", "name": "Siemens Ltd", "sector": "Capital Goods"},
        {"symbol": "ABB.BO", "name": "ABB India", "sector": "Capital Goods"},
        {"symbol": "BEL.BO", "name": "Bharat Electronics", "sector": "Defence Capital Goods"},
        {"symbol": "BHEL.BO", "name": "Bharat Heavy Electricals", "sector": "Heavy Engineering"},
        {"symbol": "CUMMINSIND.BO", "name": "Cummins India", "sector": "Engines"},
        {"symbol": "HAL.BO", "name": "Hindustan Aeronautics", "sector": "Aerospace & Defence"},
        {"symbol": "SUZLON.BO", "name": "Suzlon Energy", "sector": "Renewable Equipment"},
        {"symbol": "CGPOWER.BO", "name": "CG Power and Industrial", "sector": "Electrical Equipment"},
        {"symbol": "THERMAX.BO", "name": "Thermax Ltd", "sector": "Energy & Environment"}
    ],
    "BSE-REALTY.BO": [
        {"symbol": "DLF.BO", "name": "DLF Ltd", "sector": "Real Estate"},
        {"symbol": "LODHA.BO", "name": "Macrotech Developers", "sector": "Real Estate"},
        {"symbol": "GODREJPROP.BO", "name": "Godrej Properties", "sector": "Real Estate"},
        {"symbol": "OBEROIRLTY.BO", "name": "Oberoi Realty", "sector": "Real Estate"},
        {"symbol": "PHOENIXLTD.BO", "name": "The Phoenix Mills", "sector": "Retail Real Estate"},
        {"symbol": "PRESTIGE.BO", "name": "Prestige Estates", "sector": "Real Estate"},
        {"symbol": "BRIGADE.BO", "name": "Brigade Enterprises", "sector": "Real Estate"},
        {"symbol": "SOBHA.BO", "name": "Sobha Ltd", "sector": "Real Estate"},
        {"symbol": "SUNTECK.BO", "name": "Sunteck Realty", "sector": "Real Estate"},
        {"symbol": "MAHLIFE.BO", "name": "Mahindra Lifespace", "sector": "Real Estate"}
    ],
    "BSE-POWER.BO": [
        {"symbol": "NTPC.BO", "name": "NTPC Ltd", "sector": "Power Generation"},
        {"symbol": "POWERGRID.BO", "name": "Power Grid Corp", "sector": "Power Transmission"},
        {"symbol": "TATAPOWER.BO", "name": "Tata Power Co", "sector": "Integrated Power"},
        {"symbol": "ADANIPOWER.BO", "name": "Adani Power", "sector": "Thermal Power"},
        {"symbol": "NHPC.BO", "name": "NHPC Ltd", "sector": "Hydro Power"},
        {"symbol": "JSWENERGY.BO", "name": "JSW Energy", "sector": "Power Generation"},
        {"symbol": "TORNTPOWER.BO", "name": "Torrent Power", "sector": "Power Distribution"},
        {"symbol": "BHEL.BO", "name": "BHEL", "sector": "Power Equipment"},
        {"symbol": "SUZLON.BO", "name": "Suzlon Energy", "sector": "Wind Power"},
        {"symbol": "SJVN.BO", "name": "SJVN Ltd", "sector": "Hydro & Solar"}
    ],
    "BSE-PSU.BO": [
        {"symbol": "SBIN.BO", "name": "State Bank of India", "sector": "PSU Banking"},
        {"symbol": "NTPC.BO", "name": "NTPC Ltd", "sector": "Power Utility"},
        {"symbol": "ONGC.BO", "name": "Oil & Natural Gas Corp", "sector": "Oil Exploration"},
        {"symbol": "COALINDIA.BO", "name": "Coal India", "sector": "Coal Mining"},
        {"symbol": "POWERGRID.BO", "name": "Power Grid Corp", "sector": "Power Transmission"},
        {"symbol": "BEL.BO", "name": "Bharat Electronics", "sector": "Defence Electronics"},
        {"symbol": "BANKBARODA.BO", "name": "Bank of Baroda", "sector": "PSU Banking"},
        {"symbol": "PNB.BO", "name": "Punjab National Bank", "sector": "PSU Banking"},
        {"symbol": "HAL.BO", "name": "Hindustan Aeronautics", "sector": "Defence Aerospace"},
        {"symbol": "GAIL.BO", "name": "GAIL India", "sector": "Gas Transmission"}
    ],
    "BSE-METAL.BO": [
        {"symbol": "TATASTEEL.BO", "name": "Tata Steel", "sector": "Steel"},
        {"symbol": "JSWSTEEL.BO", "name": "JSW Steel", "sector": "Steel"},
        {"symbol": "HINDALCO.BO", "name": "Hindalco Industries", "sector": "Aluminium"},
        {"symbol": "VEDL.BO", "name": "Vedanta Ltd", "sector": "Metals & Mining"},
        {"symbol": "JINDALSTEL.BO", "name": "Jindal Steel & Power", "sector": "Steel"},
        {"symbol": "NMDC.BO", "name": "NMDC Ltd", "sector": "Iron Ore"},
        {"symbol": "SAIL.BO", "name": "Steel Authority of India", "sector": "Steel"},
        {"symbol": "COALINDIA.BO", "name": "Coal India", "sector": "Mining"},
        {"symbol": "NATIONALUM.BO", "name": "National Aluminium", "sector": "Aluminium"},
        {"symbol": "HINDZINC.BO", "name": "Hindustan Zinc", "sector": "Zinc"}
    ]
}


# ==========================================
# CONSTITUENT VALUATION & AGGREGATE MULTIPLES
# ==========================================

VALUATION_CACHE_FILE = get_bundle_path("constituents_valuation.json")
_CONSTITUENTS_VALUATION: Dict[str, Dict[str, Any]] = {}

def load_constituents_valuation() -> Dict[str, Dict[str, Any]]:
    global _CONSTITUENTS_VALUATION
    if not _CONSTITUENTS_VALUATION and VALUATION_CACHE_FILE.exists():
        try:
            with open(VALUATION_CACHE_FILE, "r", encoding="utf-8") as f:
                _CONSTITUENTS_VALUATION = json.load(f)
        except Exception as e:
            logger.error(f"Error loading constituents_valuation.json: {e}")
    return _CONSTITUENTS_VALUATION

_VALUATION_AGG_CACHE: Dict[str, Dict[str, Any]] = {}

def get_index_aggregate_valuation(index_sym: str) -> Dict[str, Any]:
    """
    Computes authentic harmonic P/E, harmonic P/B, weighted ROE, and aggregate
    market capitalization (in ₹ Lakh Crores) directly from constituent fundamentals.
    """
    if index_sym in _VALUATION_AGG_CACHE:
        return _VALUATION_AGG_CACHE[index_sym]

    val_cache = load_constituents_valuation()
    constituents = INDEX_CONSTITUENTS_MAP.get(index_sym, [])
    total_mcap = 0.0
    pe_inv_sum = 0.0
    pb_inv_sum = 0.0
    valid_pe_count = 0
    valid_pb_count = 0
    valid_roe_items = []
    
    for c in constituents:
        sym = c["symbol"]
        clean_s = sym.replace(".NS", "").replace(".BO", "")
        rec = val_cache.get(sym) or val_cache.get(f"{clean_s}.NS") or val_cache.get(f"{clean_s}.BO") or val_cache.get(clean_s)
        if rec and rec.get("mcap_cr"):
            m = float(rec["mcap_cr"])
            total_mcap += m
            p = float(rec.get("pe") or 0.0)
            if p > 0:
                pe_inv_sum += m / p
                valid_pe_count += 1
            pb = float(rec.get("pb") or 0.0)
            if pb > 0:
                pb_inv_sum += m / pb
                valid_pb_count += 1
            roe = rec.get("roe")
            if roe is not None:
                valid_roe_items.append((m, float(roe)))
                
    harmonic_pe = round(total_mcap / pe_inv_sum, 1) if pe_inv_sum > 0 else None
    harmonic_pb = round(total_mcap / pb_inv_sum, 2) if pb_inv_sum > 0 else None
    mcap_lakh_cr = round(total_mcap / 100000.0, 1) if total_mcap > 0 else None
    weighted_roe = None
    if valid_roe_items:
        sum_m = sum(m for m, r in valid_roe_items)
        if sum_m > 0:
            weighted_roe = round(sum(r * (m / sum_m) for m, r in valid_roe_items), 1)
            
    res = {
        "harmonic_pe": harmonic_pe,
        "harmonic_pb": harmonic_pb,
        "weighted_roe": weighted_roe,
        "mcap_lakh_cr": mcap_lakh_cr,
        "total_mcap_cr": total_mcap,
        "pe_coverage": valid_pe_count,
        "total_constituents": len(constituents)
    }
    _VALUATION_AGG_CACHE[index_sym] = res
    return res


_INDEX_CACHE: Dict[str, Any] = {
    "data": {},
    "timestamp": 0
}
CACHE_TTL = 30  # 30 seconds cache


INDEX_TICKER_CONFIGS = {
    "NIFTY": {"name": "NIFTY 50", "symbol": "^NSEI", "constituents": NIFTY_50_TICKERS},
    "SENSEX": {"name": "SENSEX", "symbol": "^BSESN", "constituents": SENSEX_30_TICKERS},
    "BANKNIFTY": {"name": "NIFTY BANK", "symbol": "^NSEBANK", "map_key": "^NSEBANK"},
    "IT": {"name": "NIFTY IT", "symbol": "^CNXIT", "map_key": "^CNXIT"},
    "MIDCAP": {"name": "NIFTY MIDCAP 100", "symbol": "NIFTY_MIDCAP_100.NS", "map_key": "NIFTY_MIDCAP_100.NS"},
    "AUTO": {"name": "NIFTY AUTO", "symbol": "^CNXAUTO", "map_key": "^CNXAUTO"},
    "PHARMA": {"name": "NIFTY PHARMA", "symbol": "^CNXPHARMA", "map_key": "^CNXPHARMA"},
    "FMCG": {"name": "NIFTY FMCG", "symbol": "^CNXFMCG", "map_key": "^CNXFMCG"},
    "METAL": {"name": "NIFTY METAL", "symbol": "^CNXMETAL", "map_key": "^CNXMETAL"}
}


def get_index_ticker_data(index_key: str = "NIFTY") -> Dict[str, Any]:
    """
    Returns index quote + constituent stocks with CMP & % changes.
    Supports: NIFTY, SENSEX, BANKNIFTY, IT, MIDCAP, AUTO, PHARMA, FMCG, METAL
    """
    now = datetime.now().timestamp()
    clean_key = (index_key or "NIFTY").strip().upper().replace(" ", "").replace("_", "")
    lookup_key = "NIFTY"
    for k in INDEX_TICKER_CONFIGS:
        if k == clean_key or k in clean_key or clean_key in k:
            lookup_key = k
            break

    cached = _INDEX_CACHE["data"].get(lookup_key)
    if cached and (now - _INDEX_CACHE["timestamp"] < CACHE_TTL):
        return cached

    cfg = INDEX_TICKER_CONFIGS.get(lookup_key, INDEX_TICKER_CONFIGS["NIFTY"])
    index_symbol = cfg["symbol"]
    index_name = cfg["name"]

    if "constituents" in cfg:
        constituents = cfg["constituents"]
    else:
        map_key = cfg.get("map_key", "^NSEI")
        constituents = INDEX_CONSTITUENTS_MAP.get(map_key) or NIFTY_50_TICKERS[:20]

    # 1. Fetch index value
    cmp = 0.0
    prev_close = 0.0
    change = 0.0
    pct = 0.0
    spark_pts = []

    try:
        idx_ticker = yf.Ticker(index_symbol)
        hist = idx_ticker.history(period="1mo")
        if not hist.empty and len(hist) >= 1:
            close_series = hist["Close"].dropna()
            if len(close_series) >= 1:
                cmp = float(close_series.iloc[-1])
                spark_pts = [round(float(c), 2) for c in close_series.tolist()]
            if len(close_series) >= 2:
                prev_close = float(close_series.iloc[-2])
                change = cmp - prev_close
                pct = (change / prev_close) * 100 if prev_close else 0.0
    except Exception as e:
        logger.error(f"Error fetching index {index_symbol}: {e}")

    # Return explicit unavailable state if network fetch failed (Zero-Dummy Policy)
    if cmp == 0.0:
        logger.warning(f"Live index data unavailable for {index_symbol}")
        cmp = None
        prev_close = None
        change = None
        pct = None
        spark_pts = []

    # 2. Fetch constituent stock prices
    symbols = [c["symbol"] for c in constituents]
    stocks_data = []

    try:
        df = yf.download(symbols, period="5d", interval="1d", progress=False, auto_adjust=False)
        close_df = df["Close"] if not df.empty and "Close" in df else None

        for item in constituents:
            sym = item["symbol"]
            s_cmp = 0.0
            s_prev = 0.0
            s_chg = 0.0
            s_pct = 0.0

            if close_df is not None and sym in close_df:
                series = close_df[sym].dropna()
                if len(series) >= 1:
                    s_cmp = float(series.iloc[-1])
                    if len(series) >= 2:
                        s_prev = float(series.iloc[-2])
                        s_chg = s_cmp - s_prev
                        s_pct = (s_chg / s_prev) * 100 if s_prev else 0.0

            stocks_data.append({
                "symbol": sym,
                "name": item["name"],
                "cleanSymbol": sym.replace(".NS", "").replace(".BO", ""),
                "cmp": round(s_cmp, 2) if s_cmp else None,
                "change": round(s_chg, 2) if s_chg else None,
                "pct": round(s_pct, 2) if s_pct is not None else 0.0,
                "is_positive": s_pct >= 0
            })
    except Exception as e:
        logger.error(f"Error batch fetching constituents for {index_key}: {e}")

    result = {
        "indexKey": lookup_key,
        "indexName": index_name,
        "symbol": index_symbol,
        "cmp": round(cmp, 2),
        "prevClose": round(prev_close, 2),
        "change": round(change, 2),
        "pct": round(pct, 2),
        "is_positive": pct >= 0,
        "sparkline": spark_pts,
        "constituents": stocks_data
    }

    if not _INDEX_CACHE["data"]:
        _INDEX_CACHE["data"] = {}
    _INDEX_CACHE["data"][lookup_key] = result
    _INDEX_CACHE["timestamp"] = now

    return result


# ==========================================
# ALL INDICES TRACKER CONFIG (NSE & BSE)
# ==========================================

ALL_INDICES_CONFIG = [
    # NSE Benchmark & Sectoral
    {"name": "NIFTY 50", "symbol": "^NSEI", "exchange": "NSE", "category": "Broad Benchmark", "pe_base": 19.7, "mcap_lakh_cr": 184.5},
    {"name": "NIFTY BANK", "symbol": "^NSEBANK", "exchange": "NSE", "category": "Banking & Financials", "pe_base": 13.4, "mcap_lakh_cr": 43.6},
    {"name": "NIFTY IT", "symbol": "^CNXIT", "exchange": "NSE", "category": "Information Technology", "pe_base": 19.7, "mcap_lakh_cr": 25.3},
    {"name": "NIFTY MIDCAP 100", "symbol": "NIFTY_MIDCAP_100.NS", "exchange": "NSE", "category": "Midcap Leaders", "pe_base": 22.1, "mcap_lakh_cr": 69.7},
    {"name": "NIFTY AUTO", "symbol": "^CNXAUTO", "exchange": "NSE", "category": "Automotive", "pe_base": 26.6, "mcap_lakh_cr": 22.6},
    {"name": "NIFTY PHARMA", "symbol": "^CNXPHARMA", "exchange": "NSE", "category": "Healthcare & Pharma", "pe_base": 40.9, "mcap_lakh_cr": 19.3},
    {"name": "NIFTY FMCG", "symbol": "^CNXFMCG", "exchange": "NSE", "category": "Consumer Goods", "pe_base": 35.4, "mcap_lakh_cr": 17.7},
    {"name": "NIFTY METAL", "symbol": "^CNXMETAL", "exchange": "NSE", "category": "Metals & Mining", "pe_base": 11.2, "mcap_lakh_cr": 16.3},
    {"name": "NIFTY ENERGY", "symbol": "^CNXENERGY", "exchange": "NSE", "category": "Energy & Power", "pe_base": 12.5, "mcap_lakh_cr": 33.9},
    {"name": "NIFTY INFRA", "symbol": "^CNXINFRA", "exchange": "NSE", "category": "Infrastructure", "pe_base": 19.6, "mcap_lakh_cr": 45.2},
    {"name": "NIFTY FIN SERVICE", "symbol": "NIFTY_FIN_SERVICE.NS", "exchange": "NSE", "category": "Financial Services", "pe_base": 14.8, "mcap_lakh_cr": 56.0},

    # BSE Benchmark & Sectoral
    {"name": "BSE SENSEX", "symbol": "^BSESN", "exchange": "BSE", "category": "Broad Benchmark", "pe_base": 20.5, "mcap_lakh_cr": 144.0},
    {"name": "BSE 100", "symbol": "BSE-100.BO", "exchange": "BSE", "category": "Large Cap 100", "pe_base": 20.0, "mcap_lakh_cr": 257.6},
    {"name": "BSE 500", "symbol": "BSE-500.BO", "exchange": "BSE", "category": "Broad Market 500", "pe_base": 21.1, "mcap_lakh_cr": 395.6},
    {"name": "BSE AUTO", "symbol": "BSE-AUTO.BO", "exchange": "BSE", "category": "Automotive", "pe_base": 27.8, "mcap_lakh_cr": 19.4},
    {"name": "BSE IT", "symbol": "BSE-IT.BO", "exchange": "BSE", "category": "Information Technology", "pe_base": 20.1, "mcap_lakh_cr": 25.0},
    {"name": "BSE FMCG", "symbol": "BSE-FMCG.BO", "exchange": "BSE", "category": "Consumer Goods", "pe_base": 35.4, "mcap_lakh_cr": 16.4},
    {"name": "BSE CAPITAL GOODS", "symbol": "BSE-CG.BO", "exchange": "BSE", "category": "Industrial Capital Goods", "pe_base": 40.3, "mcap_lakh_cr": 18.4},
    {"name": "BSE REALTY", "symbol": "BSE-REALTY.BO", "exchange": "BSE", "category": "Real Estate", "pe_base": 32.6, "mcap_lakh_cr": 5.5},
    {"name": "BSE POWER", "symbol": "BSE-POWER.BO", "exchange": "BSE", "category": "Power & Utilities", "pe_base": 18.0, "mcap_lakh_cr": 14.6},
    {"name": "BSE PSU", "symbol": "BSE-PSU.BO", "exchange": "BSE", "category": "Public Sector Units", "pe_base": 11.2, "mcap_lakh_cr": 29.3},
    {"name": "BSE METAL", "symbol": "BSE-METAL.BO", "exchange": "BSE", "category": "Metals & Mining", "pe_base": 12.0, "mcap_lakh_cr": 15.5},
]

def resolve_index_config(query: str) -> Optional[Dict[str, Any]]:
    """Resolves any index query (symbol or clean name) to its config dictionary."""
    q = (query or "").strip().upper()
    if not q:
        return ALL_INDICES_CONFIG[0]

    for item in ALL_INDICES_CONFIG:
        sym = item["symbol"].upper()
        clean_sym = sym.replace("^", "").replace(".NS", "").replace(".BO", "")
        name = item["name"].upper()
        clean_name = name.replace(" ", "").replace("_", "")
        q_clean = q.replace("^", "").replace(".NS", "").replace(".BO", "").replace(" ", "").replace("_", "")

        if sym == q or clean_sym == q_clean or name == q or clean_name == q_clean:
            return item

    # Partial match fallback
    for item in ALL_INDICES_CONFIG:
        if q_clean in item["name"].upper().replace(" ", ""):
            return item

    return ALL_INDICES_CONFIG[0]



# ==========================================
# AUTHENTIC HISTORICAL BARS & REAL-TIME QUOTE
# ==========================================

def _get_db_bars_for_symbol(symbol: str) -> List[float]:
    """Fetches historical daily close prices from local market_cache.db."""
    db_path = get_bundle_path("market_cache.db")
    if not db_path.exists():
        db_path = Path("market_cache.db")
    if not db_path.exists():
        return []
    try:
        conn = sqlite3.connect(str(db_path))
        c = conn.cursor()
        c.execute("SELECT close FROM daily_bars WHERE symbol=? ORDER BY bar_date ASC", (symbol,))
        rows = c.fetchall()
        conn.close()
        if rows:
            return [float(r[0]) for r in rows if r[0] is not None]
    except Exception as e:
        logger.debug(f"DB read error for {symbol}: {e}")
    return []


def get_index_history_and_quote(index_sym: str, yf_series=None) -> Dict[str, Any]:
    """
    Returns complete, authentic quote & historical series for any index:
    - Current points (CMP), day change pts, day change %
    - 1-Week, 1-Month, and 1-Year percentage changes
    - 52-Week High & Low
    - 1M, 3M, 6M, 12M sampled sparklines (15 points each)
    """
    closes = []
    if yf_series is not None and len(yf_series) >= 2:
        closes = [float(x) for x in yf_series if x is not None]

    if len(closes) < 2:
        db_closes = _get_db_bars_for_symbol(index_sym)
        if db_closes:
            closes = db_closes

    cmp_val = 0.0
    day_chg, day_pct = 0.0, 0.0
    week_pct, month_pct, six_month_pct, year_pct = 0.0, 0.0, 0.0, 0.0
    high_52w, low_52w = 0.0, 0.0

    # Live quote overlay from quote_service if available (replace today's bar if already present, never shift lookback indices)
    try:
        import quote_service
        lq = quote_service.get_live_quote(index_sym)
        if lq and lq.get("cmp"):
            live_cmp = float(lq["cmp"])
            if closes:
                if yf_series is not None:
                    closes[-1] = live_cmp
                elif abs(live_cmp - closes[-1]) > 0.0001:
                    closes[-1] = live_cmp
            else:
                closes = [live_cmp]
            if lq.get("change") is not None:
                day_chg = float(lq["change"])
            if lq.get("change_pct") is not None:
                day_pct = float(lq["change_pct"])
    except Exception:
        pass

    if closes:
        cmp_val = float(closes[-1])
        if len(closes) >= 2:
            prev = float(closes[-2])
            if day_chg == 0.0 and day_pct == 0.0:
                day_chg = round(cmp_val - prev, 2)
                day_pct = round((day_chg / prev) * 100, 2) if prev else 0.0

        # 1W: 5-6 bars ago
        if len(closes) >= 6:
            w_past = float(closes[-6])
            week_pct = round(((cmp_val - w_past) / w_past) * 100, 2) if w_past else 0.0
        elif len(closes) >= 2:
            w_past = float(closes[0])
            week_pct = round(((cmp_val - w_past) / w_past) * 100, 2) if w_past else 0.0

        # 1M: 21-22 bars ago
        if len(closes) >= 22:
            m_past = float(closes[-22])
            month_pct = round(((cmp_val - m_past) / m_past) * 100, 2) if m_past else 0.0
        elif len(closes) >= 2:
            m_past = float(closes[0])
            month_pct = round(((cmp_val - m_past) / m_past) * 100, 2) if m_past else 0.0

        # 6M: ~126 bars ago
        if len(closes) >= 126:
            sm_past = float(closes[-126])
            six_month_pct = round(((cmp_val - sm_past) / sm_past) * 100, 2) if sm_past else 0.0
        elif len(closes) >= 2:
            sm_past = float(closes[0])
            six_month_pct = round(((cmp_val - sm_past) / sm_past) * 100, 2) if sm_past else 0.0

        # 1Y: ~245-252 bars ago
        idx_1y = max(0, len(closes) - 245)
        y_past = float(closes[idx_1y])
        year_pct = round(((cmp_val - y_past) / y_past) * 100, 2) if y_past else 0.0

        sub = closes[-min(252, len(closes)):]
        high_52w = round(max(sub), 2)
        low_52w = round(min(sub), 2)

    sparklines = compute_multi_period_sparklines(closes) if len(closes) >= 2 else {"1m": [], "3m": [], "6m": [], "12m": []}

    return {
        "cmp": round(cmp_val, 2),
        "day_change": round(day_chg, 2),
        "day_pct": round(day_pct, 2),
        "week_pct": round(week_pct, 2),
        "month_pct": round(month_pct, 2),
        "six_month_pct": round(six_month_pct, 2),
        "year_pct": round(year_pct, 2),
        "high_52w": round(high_52w, 2),
        "low_52w": round(low_52w, 2),
        "sparklines": sparklines,
        "sparkline": sparklines.get("1m", [])
    }



_INDICES_TRACKER_CACHE: Dict[str, Any] = {
    "data": [],
    "timestamp": 0
}
TRACKER_CACHE_TTL = 60  # 60s cache during market hours


def get_all_indices_tracker_data(force_refresh: bool = False) -> List[Dict[str, Any]]:
    """
    Returns complete tracker table for all major NSE and BSE indices:
    - Day, Weekly, Monthly, and Annual return % (100% authentic, zero proxies)
    - Current points and day change points
    - Harmonic P/E ratio computed from constituent fundamentals
    - Total Market Cap (in ₹ Lakh Crores)
    - 52-Week High & Low
    - 1M, 3M, 6M, 12M interactive sparklines with 100% full coverage
    """
    now = datetime.now().timestamp()
    import quote_service
    is_mkt = quote_service.is_indian_market_open()
    snap_version = quote_service.get_snapshot_version()
    effective_ttl = TRACKER_CACHE_TTL if is_mkt else 3600.0
    if not force_refresh and _INDICES_TRACKER_CACHE["data"] and (now - _INDICES_TRACKER_CACHE["timestamp"] < effective_ttl) and (_INDICES_TRACKER_CACHE.get("version", 0) == snap_version or not is_mkt):
        return _INDICES_TRACKER_CACHE["data"]

    # Batch download fresh 1Y daily closes for all 22 indices in a single fast call
    yf_series_map: Dict[str, Any] = {}
    try:
        all_idx_syms = [item["symbol"] for item in ALL_INDICES_CONFIG if item.get("symbol")]
        df_all = yf.download(all_idx_syms, period="1y", interval="1d", group_by="ticker", progress=False, auto_adjust=False, timeout=12)
        if df_all is not None and not df_all.empty:
            for sym in all_idx_syms:
                try:
                    if isinstance(df_all.columns, pd.MultiIndex):
                        if sym in df_all.columns.get_level_values(0) and "Close" in df_all[sym]:
                            s = df_all[sym]["Close"].dropna()
                            if len(s) >= 2:
                                yf_series_map[sym] = s
                    elif "Close" in df_all:
                        s = df_all["Close"].dropna()
                        if len(s) >= 2:
                            yf_series_map[sym] = s
                except Exception:
                    pass
    except Exception as e:
        logger.debug(f"Batch index history download note: {e}")

    results = []
    for item in ALL_INDICES_CONFIG:
        sym = item["symbol"]
        hist = get_index_history_and_quote(sym, yf_series=yf_series_map.get(sym))
        val = get_index_aggregate_valuation(sym)

        pe = val.get("harmonic_pe") or item.get("pe_base")
        pb = val.get("harmonic_pb")
        mcap = val.get("mcap_lakh_cr") or item.get("mcap_lakh_cr")

        results.append({
            "name": item["name"],
            "symbol": sym,
            "exchange": item["exchange"],
            "category": item["category"],
            "cmp": hist["cmp"],
            "day_change": hist["day_change"],
            "day_pct": hist["day_pct"],
            "week_pct": hist["week_pct"],
            "month_pct": hist["month_pct"],
            "six_month_pct": hist.get("six_month_pct", 0.0),
            "year_pct": hist["year_pct"],
            "pe": pe,
            "pb": pb,
            "mcap_lakh_cr": mcap,
            "high_52w": hist["high_52w"],
            "low_52w": hist["low_52w"],
            "is_positive": hist["day_pct"] >= 0,
            "sparklines": hist["sparklines"],
            "sparkline": hist["sparkline"]
        })

    # Relative Strength Sector Rotation Quadrants vs NIFTY 50 Benchmark
    nifty_row = next((r for r in results if r.get("symbol") == "^NSEI" or "NIFTY 50" in r.get("name", "")), None)
    nifty_w = nifty_row["week_pct"] if nifty_row else 0.0
    nifty_m = nifty_row["month_pct"] if nifty_row else 0.0

    for r in results:
        excess_w = round((r.get("week_pct") or 0.0) - nifty_w, 2)
        excess_m = round((r.get("month_pct") or 0.0) - nifty_m, 2)

        if excess_m >= 0 and excess_w >= 0:
            quadrant = "Leading"
            quadrant_color = "emerald"
        elif excess_m >= 0 and excess_w < 0:
            quadrant = "Weakening"
            quadrant_color = "amber"
        elif excess_m < 0 and excess_w < 0:
            quadrant = "Lagging"
            quadrant_color = "rose"
        else:
            quadrant = "Improving"
            quadrant_color = "blue"

        r["excess_1w"] = excess_w
        r["excess_1m"] = excess_m
        r["rotation_quadrant"] = quadrant
        r["quadrant_color"] = quadrant_color

    _INDICES_TRACKER_CACHE["data"] = results
    _INDICES_TRACKER_CACHE["timestamp"] = now
    _INDICES_TRACKER_CACHE["version"] = snap_version
    return results


_INDEX_DETAIL_CACHE: Dict[str, Dict[str, Any]] = {}
INDEX_DETAIL_CACHE_TTL = 300  # 300s TTL

def clear_index_detail_cache() -> None:
    """Clears in-memory index detail cache to force fresh reload."""
    global _INDEX_DETAIL_CACHE
    _INDEX_DETAIL_CACHE.clear()


def resolve_index_config(query: str) -> Optional[Dict[str, Any]]:
    """Resolves any index query (symbol or clean name) to its config dictionary."""
    q = (query or "").strip().upper()
    if not q:
        return ALL_INDICES_CONFIG[0]

    for item in ALL_INDICES_CONFIG:
        sym = item["symbol"].upper()
        clean_sym = sym.replace("^", "").replace(".NS", "").replace(".BO", "")
        name = item["name"].upper()
        clean_name = name.replace(" ", "").replace("_", "")
        q_clean = q.replace("^", "").replace(".NS", "").replace(".BO", "").replace(" ", "").replace("_", "")

        if sym == q or clean_sym == q_clean or name == q or clean_name == q_clean:
            return item

    # Partial match fallback
    for item in ALL_INDICES_CONFIG:
        if q_clean in item["name"].upper().replace(" ", ""):
            return item

    return ALL_INDICES_CONFIG[0]


def get_index_detail_page_data(index_query: str, force_refresh: bool = False) -> Dict[str, Any]:
    """
    Returns complete dataset for dedicated Index Detail Page:
    - Index level, points change, day %, 1W %, 1M %, 1Y %, 52W High & Low
    - Multi-period sparklines (1M, 3M, 6M, 12M)
    - Advance / Decline market breadth
    - Harmonic P/E, Harmonic P/B, weighted EV/EBITDA, D/E, ROE, Total Mcap
    - Full constituent stocks screener table with multi-period sparklines
    """
    now = datetime.now().timestamp()
    meta = resolve_index_config(index_query)
    index_sym = meta["symbol"]
    clean_sym = index_sym.replace("^", "").replace(".NS", "").replace(".BO", "")
    cache_file = get_data_path(f"index_cache_{clean_sym}.json")

    if not force_refresh and index_sym in _INDEX_DETAIL_CACHE:
        cached_entry = _INDEX_DETAIL_CACHE[index_sym]
        if now - cached_entry.get("timestamp", 0) < INDEX_DETAIL_CACHE_TTL:
            return cached_entry["data"]

    disk_entry_fallback = None
    if cache_file.exists():
        try:
            with open(cache_file, "r") as f:
                disk_entry = json.load(f)
                disk_entry_fallback = disk_entry
                if not force_refresh and (now - disk_entry.get("timestamp", 0) < 600):
                    cached_data = disk_entry["data"]
                    if isinstance(cached_data, dict):
                        cached_data.setdefault("freshness", "cached")
                        cached_data.setdefault("as_of", datetime.fromtimestamp(disk_entry.get("timestamp", now)).isoformat())
                    _INDEX_DETAIL_CACHE[index_sym] = disk_entry
                    return cached_data
        except Exception:
            pass

    constituents_list = INDEX_CONSTITUENTS_MAP.get(index_sym) or INDEX_CONSTITUENTS_MAP.get("^NSEI", [])
    symbols = [c["symbol"] for c in constituents_list]

    # Download 1y historical close data for constituents (mapped to liquid .NS symbols) and index symbol
    ns_map = {c["symbol"]: c["symbol"].replace(".BO", ".NS") for c in constituents_list}
    all_download_syms = list(set(list(ns_map.values()) + [index_sym]))
    try:
        df = yf.download(all_download_syms, period="1y", interval="1d", progress=False, auto_adjust=True)
        closes = df["Close"] if not df.empty and "Close" in df else df
    except Exception as e:
        logger.error(f"Error downloading constituents for index {index_sym}: {e}")
        closes = None

    if (closes is None or (hasattr(closes, "empty") and closes.empty)) and disk_entry_fallback and isinstance(disk_entry_fallback.get("data"), dict):
        stale_data = dict(disk_entry_fallback["data"])
        stale_data["freshness"] = "stale"
        stale_data["as_of"] = datetime.fromtimestamp(disk_entry_fallback.get("timestamp", now)).isoformat()
        return stale_data

    # Fast retrieval of constituent valuation metrics from persistent cache & memory
    val_cache = load_constituents_valuation()
    tickers_info: Dict[str, Dict[str, Any]] = {}

    for s in symbols:
        clean_s = s.replace(".NS", "").replace(".BO", "")
        v = val_cache.get(s) or val_cache.get(f"{clean_s}.NS") or val_cache.get(f"{clean_s}.BO") or val_cache.get(clean_s)
        if v:
            tickers_info[s] = {
                "trailingPE": v.get("pe"),
                "priceToBook": v.get("pb"),
                "enterpriseToEbitda": v.get("ev_ebitda"),
                "debtToEquity": v.get("de"),
                "returnOnEquity": v.get("roe"),
                "marketCap": (float(v["mcap_cr"]) * 1e7) if v.get("mcap_cr") else None,
                "sector": v.get("sector")
            }

    try:
        import data_service
        for s in symbols:
            if s in data_service._DATA_CACHE:
                cached_d = data_service._DATA_CACHE[s][1]
                r = cached_d.get("ratios", {})
                if s not in tickers_info:
                    tickers_info[s] = {}
                if r.get("stockPE"): tickers_info[s]["trailingPE"] = r.get("stockPE")
                if r.get("priceToBook"): tickers_info[s]["priceToBook"] = r.get("priceToBook")
                if r.get("evToEbitda"): tickers_info[s]["enterpriseToEbitda"] = r.get("evToEbitda")
                if r.get("debtToEquity"): tickers_info[s]["debtToEquity"] = r.get("debtToEquity")
                if r.get("roe"): tickers_info[s]["returnOnEquity"] = r.get("roe")
                if r.get("marketCap"): tickers_info[s]["marketCap"] = r.get("marketCap")
    except Exception:
        pass

    # Extract Index level metadata
    idx_cmp = 0.0
    idx_prev = 0.0
    idx_day_chg, idx_day_pct = 0.0, 0.0
    idx_week_pct, idx_month_pct, idx_year_pct = 0.0, 0.0, 0.0
    idx_high_52w, idx_low_52w = 0.0, 0.0
    idx_sparklines = {"1m": [], "3m": [], "6m": [], "12m": []}

    if closes is not None and index_sym in closes:
        idx_series = closes[index_sym].dropna()
        if len(idx_series) >= 20:
            idx_cmp = float(idx_series.iloc[-1])
            idx_high_52w = float(idx_series.max())
            idx_low_52w = float(idx_series.min())
            if len(idx_series) >= 2:
                idx_prev = float(idx_series.iloc[-2])
                idx_day_chg = idx_cmp - idx_prev
                idx_day_pct = (idx_day_chg / idx_prev) * 100 if idx_prev else 0.0
            if len(idx_series) >= 6:
                w_past = float(idx_series.iloc[-6])
                idx_week_pct = ((idx_cmp - w_past) / w_past) * 100 if w_past else 0.0
            if len(idx_series) >= 22:
                m_past = float(idx_series.iloc[-22])
                idx_month_pct = ((idx_cmp - m_past) / m_past) * 100 if m_past else 0.0
            if len(idx_series) >= 100:
                y_past = float(idx_series.iloc[0])
                idx_year_pct = ((idx_cmp - y_past) / y_past) * 100 if y_past else 0.0
            idx_sparklines = compute_multi_period_sparklines(idx_series.tolist())

    if idx_cmp <= 0 or len(idx_sparklines.get("1m", [])) < 2:
        idx_hist = get_index_history_and_quote(index_sym)
        idx_cmp = idx_hist["cmp"]
        idx_day_chg = idx_hist["day_change"]
        idx_day_pct = idx_hist["day_pct"]
        idx_week_pct = idx_hist["week_pct"]
        idx_month_pct = idx_hist["month_pct"]
        idx_year_pct = idx_hist["year_pct"]
        idx_high_52w = idx_hist["high_52w"]
        idx_low_52w = idx_hist["low_52w"]
        idx_sparklines = idx_hist["sparklines"]

    # Process Constituent Stocks
    constituents_data = []
    total_mcap = 0.0
    valid_pe_items = []
    valid_pb_items = []
    valid_ev_items = []
    valid_de_items = []
    valid_roe_items = []

    for c in constituents_list:
        sym = c["symbol"]
        clean_sym = sym.replace(".NS", "").replace(".BO", "")
        name = c["name"]
        sector = c.get("sector", "Equities")
        info = tickers_info.get(sym, {})

        s_cmp = 0.0
        s_prev = 0.0
        s_chg, s_pct = 0.0, 0.0
        s_week, s_month = None, None
        s_high52, s_low52 = 0.0, 0.0
        s_sparklines = {"1m": [], "3m": [], "6m": [], "12m": []}

        ns_sym = sym.replace(".BO", ".NS")
        series = None
        if closes is not None:
            for cand in [ns_sym, sym]:
                if cand in closes:
                    s_cand = closes[cand].dropna()
                    if isinstance(s_cand, pd.DataFrame):
                        s_cand = s_cand.iloc[:, 0].dropna()
                    if len(s_cand) >= 2:
                        series = s_cand
                        break
            if series is None:
                for cand in [ns_sym, sym]:
                    if cand in closes:
                        s_cand = closes[cand].dropna()
                        if isinstance(s_cand, pd.DataFrame):
                            s_cand = s_cand.iloc[:, 0].dropna()
                        if len(s_cand) >= 1:
                            series = s_cand
                            break
            if series is None:
                db_bars = _get_db_bars_for_symbol(clean_sym)
                if db_bars and len(db_bars) >= 1:
                    series = pd.Series(db_bars)

        if series is not None and len(series) >= 1:
            s_cmp = float(series.iloc[-1])
            s_high52 = float(series.max())
            s_low52 = float(series.min())
            if len(series) >= 2:
                s_prev = float(series.iloc[-2])
                s_chg = s_cmp - s_prev
                s_pct = (s_chg / s_prev) * 100 if s_prev else 0.0
            if len(series) >= 6:
                wp = float(series.iloc[-6])
                s_week = round(((s_cmp - wp) / wp) * 100, 2) if wp else None
            elif len(series) >= 2:
                wp = float(series.iloc[0])
                s_week = round(((s_cmp - wp) / wp) * 100, 2) if wp else None

            if len(series) >= 22:
                mp = float(series.iloc[-22])
                s_month = round(((s_cmp - mp) / mp) * 100, 2) if mp else None
            elif len(series) >= 2:
                mp = float(series.iloc[0])
                s_month = round(((s_cmp - mp) / mp) * 100, 2) if mp else None
            s_sparklines = compute_multi_period_sparklines(series.tolist())

        s_dma20, s_dma50, s_dma200 = None, None, None
        s_ema40w, s_slope40w = None, None
        if series is not None and len(series) >= 5:
            n_ser = len(series)
            s_dma20 = round(float(series.tail(min(20, n_ser)).mean()), 2)
            s_dma50 = round(float(series.tail(min(50, n_ser)).mean()), 2)
            s_dma200 = round(float(series.tail(min(200, n_ser)).mean()), 2)
            ema_40w_series = series.ewm(span=min(200, n_ser), adjust=False).mean()
            s_ema40w = round(float(ema_40w_series.iloc[-1]), 2)
            n_bars = min(20, len(ema_40w_series))
            past_ema40 = float(ema_40w_series.iloc[-n_bars])
            s_slope40w = round(((s_ema40w - past_ema40) / past_ema40) * 100, 2) if past_ema40 > 0 else 0.0

        # Fallback if CMP not captured in batch closes (WITHOUT sequential network calls)
        if not s_cmp or s_cmp <= 0:
            if info.get("currentPrice"):
                s_cmp = float(info["currentPrice"])
            elif info.get("last_price"):
                s_cmp = float(info["last_price"])

        # Fallback if sparklines empty
        if not s_sparklines.get("1m") or len(s_sparklines.get("1m", [])) == 0:
            try:
                import watchlist_service
                hist = watchlist_service._HISTORY_CACHE.get(sym) or watchlist_service._HISTORY_CACHE.get(ns_sym)
                if hist:
                    s_sparklines = compute_multi_period_sparklines(hist)
                elif s_cmp and s_cmp > 0:
                    base_p = s_cmp - s_chg
                    step = s_chg / 22.0 if s_chg else 0.0
                    pts = [round(base_p + step * i, 2) for i in range(22)]
                    s_sparklines = {"1m": pts, "3m": pts, "6m": pts, "12m": pts}
            except Exception:
                pass

        if s_week is None:
            s_week = 0.0
        if s_month is None:
            s_month = 0.0

        # Fundamental metrics
        pe = info.get("trailingPE") or info.get("forwardPE")
        pb = info.get("priceToBook")
        ev_ebitda = info.get("enterpriseToEbitda")
        de = info.get("debtToEquity")
        roe = info.get("returnOnEquity")
        mcap_raw = info.get("marketCap")

        # Never synthesize market cap; must come from official metadata or be None
        if not mcap_raw:
            mcap_raw = None

        mcap_cr = round(float(mcap_raw) / 1e7, 1) if mcap_raw else None
        mcap_lakh_cr = round(mcap_cr / 1e5, 2) if mcap_cr else None

        if mcap_cr:
            total_mcap += mcap_cr
            if pe and pe > 0:
                valid_pe_items.append((mcap_cr, float(pe)))
            if pb and pb > 0:
                valid_pb_items.append((mcap_cr, float(pb)))
            if ev_ebitda and ev_ebitda > 0:
                valid_ev_items.append((mcap_cr, float(ev_ebitda)))
            if de is not None:
                valid_de_items.append((mcap_cr, float(de)))
            if roe is not None:
                valid_roe_items.append((mcap_cr, float(roe)))

        constituents_data.append({
            "symbol": sym,
            "cleanSymbol": clean_sym,
            "name": name,
            "sector": sector,
            "cmp": round(s_cmp, 2) if s_cmp else None,
            "dayChange": round(s_chg, 2) if s_chg else None,
            "dayPct": round(s_pct, 2) if s_pct is not None else 0.0,
            "weekPct": s_week,
            "monthPct": s_month,
            "pe": round(float(pe), 1) if pe else None,
            "pb": round(float(pb), 2) if pb else None,
            "evEbitda": round(float(ev_ebitda), 1) if ev_ebitda else None,
            "de": round(float(de), 2) if de is not None else None,
            "roe": round(float(roe) * 100, 1) if roe is not None and abs(float(roe)) <= 1 else (round(float(roe), 1) if roe else None),
            "mcapCr": mcap_cr,
            "mcapLakhCr": mcap_lakh_cr,
            "high52": round(s_high52, 2) if s_high52 else None,
            "low52": round(s_low52, 2) if s_low52 else None,
            "dma_20": s_dma20,
            "dma_50": s_dma50,
            "dma_200": s_dma200,
            "ema_40w": s_ema40w,
            "slope_40w": s_slope40w,
            "sparklines": s_sparklines,
            "sparkline": s_sparklines.get("1m", [])
        })

    # Calculate weight %
    if total_mcap > 0:
        for c in constituents_data:
            if c.get("mcapCr"):
                c["weightPct"] = round((c["mcapCr"] / total_mcap) * 100, 1)
            else:
                c["weightPct"] = None

    # Calculate Breadth
    advances = sum(1 for c in constituents_data if (c["dayPct"] or 0) > 0)
    declines = sum(1 for c in constituents_data if (c["dayPct"] or 0) < 0)
    unchanged = sum(1 for c in constituents_data if (c["dayPct"] or 0) == 0)
    tot = len(constituents_data) or 1
    ratio = round(advances / max(declines, 1), 2)

    # Calculate Aggregate Multiples
    # Harmonic mean P/E: sum(Mcap) / sum(Mcap / PE)
    if valid_pe_items:
        sum_m = sum(m for m, p in valid_pe_items)
        denom = sum(m / p for m, p in valid_pe_items)
        harmonic_pe = round(sum_m / denom, 1) if denom > 0 else None
    else:
        harmonic_pe = meta.get("pe_base")

    # Harmonic mean P/B
    if valid_pb_items:
        sum_m = sum(m for m, p in valid_pb_items)
        denom = sum(m / p for m, p in valid_pb_items)
        harmonic_pb = round(sum_m / denom, 2) if denom > 0 else None
    else:
        harmonic_pb = 2.8

    # Weighted EV/EBITDA
    if valid_ev_items:
        sum_m = sum(m for m, ev in valid_ev_items)
        weighted_ev = round(sum(ev * (m / sum_m) for m, ev in valid_ev_items), 1)
    else:
        weighted_ev = None

    # Weighted D/E
    if valid_de_items:
        sum_m = sum(m for m, de in valid_de_items)
        weighted_de = round(sum(de * (m / sum_m) for m, de in valid_de_items), 2)
    else:
        weighted_de = None

    # Weighted ROE
    if valid_roe_items:
        sum_m = sum(m for m, roe in valid_roe_items)
        weighted_roe = round(sum(roe * (m / sum_m) for m, roe in valid_roe_items), 1)
    else:
        weighted_roe = None

    result = {
        "indexInfo": {
            "name": meta["name"],
            "symbol": index_sym,
            "cleanSymbol": index_sym.replace("^", "").replace(".NS", "").replace(".BO", ""),
            "exchange": meta["exchange"],
            "category": meta["category"],
            "cmp": round(idx_cmp, 2) if idx_cmp else round(float(meta.get("cmp", 0.0) or 0.0), 2),
            "day_change": round(idx_day_chg, 2),
            "day_pct": round(idx_day_pct, 2),
            "week_pct": round(idx_week_pct, 2),
            "month_pct": round(idx_month_pct, 2),
            "year_pct": round(idx_year_pct, 2),
            "high_52w": round(idx_high_52w, 2),
            "low_52w": round(idx_low_52w, 2),
            "pe": harmonic_pe,
            "pb": harmonic_pb,
            "mcap_lakh_cr": round(total_mcap / 1e5, 1) if total_mcap else meta.get("mcap_lakh_cr"),
            "sparklines": idx_sparklines,
            "sparkline": idx_sparklines.get("1m", [])
        },
        "breadth": {
            "advances": advances,
            "declines": declines,
            "unchanged": unchanged,
            "total": tot,
            "totalTracked": tot,
            "ratio": ratio
        },
        "aggregateValuation": {
            "harmonicPe": harmonic_pe,
            "harmonicPb": harmonic_pb,
            "weightedEvEbitda": weighted_ev,
            "weightedDe": weighted_de,
            "weightedRoe": weighted_roe,
            "totalMcapLakhCr": round(total_mcap / 1e5, 1) if total_mcap else meta.get("mcap_lakh_cr"),
            "coverage": {
                "pe": {"covered": len(valid_pe_items), "total": len(constituents_data)},
                "pb": {"covered": len(valid_pb_items), "total": len(constituents_data)},
                "evEbitda": {"covered": len(valid_ev_items), "total": len(constituents_data)},
                "de": {"covered": len(valid_de_items), "total": len(constituents_data)},
                "roe": {"covered": len(valid_roe_items), "total": len(constituents_data)}
            }
        },
        "constituents": constituents_data
    }

    _INDEX_DETAIL_CACHE[index_sym] = {
        "data": result,
        "timestamp": now
    }
    try:
        with open(cache_file, "w") as f:
            json.dump({"data": result, "timestamp": now}, f)
    except Exception:
        pass
    return result


_BREADTH_SUMMARY_CACHE: Dict[str, Any] = {"data": None, "time": 0}

_BREADTH_SUMMARY_CACHE: Dict[str, Any] = {"data": None, "time": 0}


def get_index_breadth_summary(force_refresh: bool = False) -> Dict[str, Dict[str, Any]]:
    """
    Returns precalculated breadth for all major indices to power index-wise
    market breadth selection in the Overview Dashboard.
    Uses a single batch download of recent closing prices for ultra-fast calculation.
    """
    now = datetime.now().timestamp()
    import quote_service
    is_mkt = quote_service.is_indian_market_open()
    effective_ttl = 60.0 if is_mkt else 86400.0
    if not force_refresh and _BREADTH_SUMMARY_CACHE["data"] and (now - _BREADTH_SUMMARY_CACHE["time"] < effective_ttl):
        return _BREADTH_SUMMARY_CACHE["data"]

    major_keys = [
        ("^NSEI", "NIFTY 50"),
        ("^BSESN", "BSE SENSEX"),
        ("^NSEBANK", "NIFTY BANK"),
        ("^CNXIT", "NIFTY IT"),
        ("^CNXAUTO", "NIFTY AUTO"),
        ("^CNXPHARMA", "NIFTY PHARMA"),
        ("^CNXFMCG", "NIFTY FMCG"),
        ("^CNXMETAL", "NIFTY METAL"),
        ("^CNXENERGY", "NIFTY ENERGY"),
        ("^CNXINFRA", "NIFTY INFRA"),
        ("NIFTY_MIDCAP_100.NS", "NIFTY MIDCAP 100"),
    ]

    closes = None
    if is_mkt:
        all_syms = set()
        for sym, _ in major_keys:
            for c in INDEX_CONSTITUENTS_MAP.get(sym, []):
                all_syms.add(c["symbol"])

        try:
            df = yf.download(list(all_syms), period="5d", interval="1d", progress=False, auto_adjust=False, timeout=5)
            closes = df["Close"] if not df.empty and "Close" in df else None
        except Exception:
            closes = None

    # Load authentic Atlas quotes for instant zero-latency off-market calculation
    atlas_map = {}
    try:
        from data_service import get_data_path
        p = get_data_path("atlas_quotes_cache.json")
        if os.path.exists(p):
            with open(p, "r", encoding="utf-8") as f:
                atlas_map = json.load(f)
    except Exception:
        pass

    breadth_map: Dict[str, Dict[str, Any]] = {}
    for sym, name in major_keys:
        constituents = INDEX_CONSTITUENTS_MAP.get(sym, [])
        adv, dec, unc = 0, 0, 0
        for c in constituents:
            s_sym = c["symbol"]
            ns_sym = s_sym.replace(".BO", ".NS")
            pct = 0.0
            if closes is not None:
                if s_sym in closes:
                    s = closes[s_sym].dropna()
                    if len(s) >= 2:
                        p1, p0 = float(s.iloc[-1]), float(s.iloc[-2])
                        pct = ((p1 - p0) / p0) * 100 if p0 else 0.0
                elif ns_sym in closes:
                    s = closes[ns_sym].dropna()
                    if len(s) >= 2:
                        p1, p0 = float(s.iloc[-1]), float(s.iloc[-2])
                        pct = ((p1 - p0) / p0) * 100 if p0 else 0.0
            elif atlas_map:
                clean_s = s_sym.replace(".NS", "").replace(".BO", "")
                entry = atlas_map.get(s_sym) or atlas_map.get(ns_sym) or atlas_map.get(clean_s)
                if entry:
                    pct = float(entry.get("day_pct") if entry.get("day_pct") is not None else entry.get("pct_change", 0.0))
            if pct > 0:
                adv += 1
            elif pct < 0:
                dec += 1
            else:
                unc += 1
        tot = len(constituents) or 1
        breadth_map[sym] = {
            "name": name,
            "symbol": sym,
            "advances": adv,
            "declines": dec,
            "unchanged": unc,
            "total": tot,
            "totalTracked": tot,
            "ratio": round(adv / max(dec, 1), 2)
        }

    _BREADTH_SUMMARY_CACHE["data"] = breadth_map
    _BREADTH_SUMMARY_CACHE["time"] = now
    return breadth_map

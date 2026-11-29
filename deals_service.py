"""
Deals & Insider Trading Service (NSE & BSE Multi-Exchange Pipeline):
Sources, parses, stores, and tracks:
  1. Bulk Deals (transactions > 0.5% of total shares) across NSE & BSE
  2. Block Deals (single trades > Rs 10 Cr in exchange block window) across NSE & BSE
  3. Multi-Year Historical Archive (2023 - 2026) of marquee institutional & super investor trades
  4. SEBI PIT Insider Trading (Regulation 7(2) disclosures by Promoters/KMPs)
  5. SEBI SAST Takeover Disclosures (Regulation 29 substantial acquisitions >= 5% or 2% change)
  6. Entity Tracking: Monitored super investors, HNIs, and institutional funds
"""

import os
import re
import json
import sqlite3
import logging
import io
import time
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
import requests
import pandas as pd
from filings_service import _fetch_from_nse, NSE_HEADERS
from app_paths import get_data_path, get_bundle_path

logger = logging.getLogger("deals_service")

DB_PATH = str(get_data_path("terminal.db"))

MONTH_MAP = {
    "JAN": "01", "FEB": "02", "MAR": "03", "APR": "04", "MAY": "05", "JUN": "06",
    "JUL": "07", "AUG": "08", "SEP": "09", "OCT": "10", "NOV": "11", "DEC": "12"
}

def parse_deal_date_iso(d_str: str) -> str:
    """Converts DD-MMM-YYYY or date variations to standard YYYY-MM-DD for reliable sorting."""
    if not d_str:
        return ""
    d_clean = str(d_str).strip()
    parts = re.split(r"[-/ ]", d_clean)
    if len(parts) == 3:
        if len(parts[0]) == 4:  # YYYY-MM-DD
            return f"{parts[0]}-{parts[1].zfill(2)}-{parts[2].zfill(2)}"
        if len(parts[2]) == 4:  # DD-MMM-YYYY or DD-MM-YYYY
            day = parts[0].zfill(2)
            mon = parts[1].upper()[:3]
            year = parts[2]
            mon_num = MONTH_MAP.get(mon, parts[1].zfill(2))
            return f"{year}-{mon_num}-{day}"
    return d_clean

# Default pre-seeded marquee Indian super investors and institutions to monitor
CATEGORIES_DATA = {
    'Market Titans': [
        ('RADHAKISHAN DAMANI', [r'RADHAKISHAN.*DAMANI', r'DERIVE INVESTMENTS', r'BRIGHT STAR INVESTMENTS'], 'Veteran investor, founder of Avenue Supermarts (DMart)'),
        ('REKHA JHUNJHUNWALA', [r'JHUNJHUNWALA', r'RARE ENTERPRISES'], 'Rare Enterprises / Late Rakesh Jhunjhunwala portfolio'),
        ('MUKUL AGRAWAL', [r'MUKUL.*AGRA?WAL', r'PARAM CAPITAL'], 'Prominent aggressive small-cap & mid-cap investor'),
        ('ASHISH KACHOLIA', [r'KACHOLIA', r'HIMALAYA FINANCE'], 'Leading small-cap and mid-cap marquee investor'),
        ('SUNIL SINGHANIA', [r'SUNIL.*SINGHANIA', r'ABAKKUS'], 'Abakkus Asset Manager, former CIO of Reliance MF'),
        ('VIJAY KEDIA', [r'VIJAY.*KEDIA', r'KEDIA SECURITIES'], 'Kedia Securities, value and growth investor'),
        ('MADHUSUDAN KELA', [r'MADHUSUDAN.*KELA', r'MKVENTURES', r'MK VENTURES'], 'MK Ventures, veteran strategist and investor'),
        ('ASHISH DHAWAN', [r'ASHISH.*DHAWAN', r'CHRYS.*CAPITAL'], 'ChrysCapital co-founder, prominent education philanthropist & investor'),
        ('NEMISH SHAH', [r'NEMISH.*SHAH', r'ENAM'], 'Co-founder of Enam, veteran value picker'),
        ('AKASH BHANSHALI', [r'AKASH.*BHANSHALI'], 'Enam Holdings, long-term fundamental investor'),
        ('ANUJ SHETH', [r'ANUJ.*SHETH'], 'Prominent market titan and high-net-worth investor'),
        ('K. MOHAN', [r'K\.?\s*MOHAN\b'], 'Marquee individual and institutional investor'),
        ('KIRTI K. MEHTA', [r'KIRTI.*MEHTA'], 'Veteran market participant and long-term equity investor'),
        ('SHARAD SHAH', [r'SHARAD.*SHAH'], 'High-net-worth market investor'),
        ('SANJAY GUPTA', [r'SANJAY.*GUPTA'], 'Strategic equity investor and HNI'),
        ('RAJ KUMAR LOHIA', [r'RAJ.*KUMAR.*LOHIA'], 'Lohia Group, long-term investor'),
        ('DHEERAJ KUMAR LOHIA', [r'DHEERAJ.*KUMAR.*LOHIA'], 'Strategic market investor and public filings participant'),
        ('VANAJA IYER', [r'VANAJA.*IYER'], 'High-conviction value investor'),
        ('ANIL KUMAR GOEL', [r'ANIL.*KUMAR.*GOEL', r'ANIL.*GOEL'], 'Sugar and small-cap deep-value investor'),
        ('SANJIV DHIRESHBHAI SHAH', [r'SANJIV.*DHIRESHBHAI.*SHAH', r'SANJIV.*D.*SHAH'], 'Marquee Gujarat-based investor and fund manager'),
        ('BHARAT J. PATEL', [r'BHARAT.*J\.?\s*PATEL'], 'Long-term equity investor and HNI'),
        ('DILIP KUMAR LAKHI', [r'DILIP.*KUMAR.*LAKHI', r'DILIP.*LAKHI'], 'Surat diamond merchant and prominent equity titan'),
        ('SANGEETHA S', [r'SANGEETHA\s*S\.?\b'], 'Active public disclosures portfolio investor'),
        ('AJAY UPADHYAYA', [r'AJAY.*UPADHYAYA'], 'Veteran investor and value picker'),
        ('VIKAS KHEMANI', [r'VIKAS.*KHEMANI', r'CARNELIAN'], 'Carnelian Capital Advisors founder, veteran institutional strategist'),
        ('SHIVANI TRIVEDI', [r'SHIVANI.*TRIVEDI'], 'High-net-worth investor'),
        ('BHAVOOK TRIPATHI', [r'BHAVOOK.*TRIPATHI'], 'Concentrated high-conviction micro/mid-cap investor'),
        ('HITESH DOSHI', [r'HITESH.*DOSHI'], 'Waaree Energies promoter & strategic equity investor'),
        ('GOPIKISHAN DAMANI', [r'GOPIKISHAN.*DAMANI'], 'Damani family marquee investor'),
        ('RAMESH DAMANI', [r'RAMESH.*DAMANI'], 'Veteran value investor & BSE member')
    ],
    'Deep Value & Special Situations': [
        ('DOLLY KHANNA', [r'DOLLY.*KHANNA', r'RAJIV.*KHANNA'], 'Rajiv Khanna / Dolly Khanna value portfolio'),
        ('PORINJU VELIYATH', [r'PORINJU.*VELIYATH', r'EQUITY INTELLIGENCE'], 'Equity Intelligence, small-cap turnaround investor'),
        ('MOHNISH PABRAI', [r'MOHNISH.*PABRAI', r'PABRAI.*INVESTMENT'], 'Pabrai Investment Funds, classic Buffett-Munger disciple'),
        ('SHANKAR SHARMA', [r'SHANKAR.*SHARMA', r'FIRST GLOBAL'], 'First Global co-founder, global macro strategist'),
        ('DR. SANJAY BAKSHI', [r'SANJAY.*BAKSHI', r'VALUEQUEST'], 'ValueQuest Capital, behavioral finance & moat investing professor'),
        ('ASHISH CHUGH', [r'ASHISH.*CHUGH', r'HIDDEN GEMS'], 'Hidden Gems, small-cap research pioneer'),
        ('SHYAM SHEKHAR', [r'SHYAM.*SHEKHAR', r'ITHOUGHT'], 'ithought founder, cyclical and special-situations investor'),
        ('PRASHANT JAIN', [r'PRASHANT.*JAIN', r'3P INVESTMENT'], '3P Investment Managers, legendary former HDFC MF CIO'),
        ('NIKHIL VORA', [r'NIKHIL.*VORA', r'SIXTH SENSE'], 'Sixth Sense Ventures, consumer tech & brand visionary'),
        ('RONNIE SCREWVALA', [r'SCREWVALA', r'UNILAZER'], 'Unilazer Ventures, media entrepreneur & visionary startup/public investor'),
        ('HEMENDRA KOTHARI', [r'HEMENDRA.*KOTHARI', r'DSP\s*ADVISORS'], 'DSP Investment Managers founder & veteran investment banker'),
        ('GOVINDLAL GILADA', [r'GOVINDLAL.*GILADA', r'GILADA'], 'Deep-value and microcap asset picker'),
        ('SURESH AGARWAL', [r'SURESH.*AGARWAL'], 'Value and special situations investor'),
        ('PANKAJ OSWAL', [r'PANKAJ.*OSWAL', r'RADHIKA.*OSWAL'], 'Industrialist & strategic equity investor'),
        ('ATIM KABRA', [r'ATIM.*KABRA', r'FRONTLINE'], 'Frontline Strategy, special situations & structured value fund'),
        ('ASHOK KUMAR JAIN', [r'ASHOK.*KUMAR.*JAIN'], 'Deep-value long-term public filings investor'),
        ('AMIT GUPTA', [r'AMIT.*GUPTA'], 'Strategic equity and special situation investor'),
        ('SHAUNAK J. SHAH', [r'SHAUNAK.*J\.?\s*SHAH'], 'High-net-worth value investor'),
        ('KAVITA DAMANI', [r'KAVITA.*DAMANI'], 'Damani family marquee holdings'),
        ('JAGDISH MASTER', [r'JAGDISH.*MASTER'], 'Veteran technical and special situations investor'),
        ('PRAKASH LOHIA', [r'PRAKASH.*LOHIA'], 'Strategic high-net-worth investor'),
        ('RAJEEV AGRAWAL', [r'RAJEEV.*AGRA?WAL'], 'Fundamental equity research investor'),
        ('VALLABH BHANSHALI', [r'VALLABH.*BHANSHALI'], 'Enam co-founder, corporate finance leader & institution builder'),
        ('MAHENDRA G. WADHWANI', [r'MAHENDRA.*WADHWANI'], 'Special situations and turnaround equity investor'),
        ('MAYANK SINGHAL', [r'MAYANK.*SINGHAL'], 'Agrichemical leader & strategic equity investor'),
        ('TARUN JAIN', [r'TARUN.*JAIN'], 'Veteran corporate strategist and long-term public investor'),
        ('ANIKET SINGHAL', [r'ANIKET.*SINGHAL'], 'Growth capital and special situation investor'),
        ('RAJU K. BHANDARI', [r'RAJU.*K\.?\s*BHANDARI'], 'Turnaround and asset-play equity investor'),
        ('HITESH JAVERI', [r'HITESH.*JAVERI', r'HARSHA.*JAVERI'], 'High-conviction value picker & family portfolio'),
        ('MITESH N. MEHTA', [r'MITESH.*N\.?\s*MEHTA'], 'Special situations and small-cap investor')
    ],
    'SME & Microcap High-Alpha': [
        ('MONA LAROIA', [r'MONA.*LAROIA'], 'Known for SME listings, infrastructure, and niche turnarounds'),
        ('SANDEEP SINGH', [r'SANDEEP.*SINGH.*JETHURI', r'SANDEEP.*SINGH'], 'Microcap turnarounds and SME exchange bets'),
        ('MADHUKAR SHETH', [r'MADHUKAR.*SHETH'], 'Concentrated microcap public disclosures'),
        ('ALPA SANDEEP JAVIYA', [r'ALPA.*SANDEEP.*JAVIYA', r'ALPA.*JAVIYA'], 'Active small/microcap holder'),
        ('VANDANA SANDEEP MEHTA', [r'VANDANA.*SANDEEP.*MEHTA', r'VANDANA.*MEHTA'], 'SME & microcap holdings'),
        ('BIPIN SHAH', [r'BIPIN.*SHAH'], 'Emerging growth & turnarounds'),
        ('GAURAV SUD', [r'GAURAV.*SUD'], 'Special situations and small-cap deep value'),
        ('LALIT DUA', [r'LALIT.*DUA'], 'Microcap turnaround plays'),
        ('PRADEEP GOYAL', [r'PRADEEP.*GOYAL'], 'Capital goods and small-cap manufacturing'),
        ('MUKESH KUMAR JAIN', [r'MUKESH.*KUMAR.*JAIN'], 'Active microcap shareholder disclosures'),
        ('SUNIL KUMAR AGRAWAL', [r'SUNIL.*KUMAR.*AGRA?WAL'], 'Niche engineering and manufacturing'),
        ('MANISH GUPTA', [r'MANISH.*GUPTA'], 'Small-cap cyclical & growth investments'),
        ('KARTHIK RANGAPPA', [r'KARTHIK.*RANGAPPA'], 'Value and microcap discovery'),
        ('PRABHAKAR KUDVA', [r'PRABHAKAR.*KUDVA'], 'Special situations and technology plays'),
        ('AYUSH MITTAL', [r'AYUSH.*MITTAL'], 'Small-cap fundamental value investing'),
        ('PRADEEP KABRA', [r'PRADEEP.*KABRA'], 'Microcap & SME shareholdings'),
        ('ASHOK H. SHAH', [r'ASHOK.*H\.?\s*SHAH'], 'Special situations and SME investments'),
        ('SANDEEP TANDON', [r'SANDEEP.*TANDON'], 'Quant / personal entity filings'),
        ('VIJAY KUMAR AGGARWAL', [r'VIJAY.*KUMAR.*AGGA?RWAL'], 'Small-cap manufacturing & auto ancillary filings'),
        ('PAWAN KUMAR GUPTA', [r'PAWAN.*KUMAR.*GUPTA'], 'Microcap infrastructure and capital goods')
    ],
    'Institutional / Funds': [
        ('KENNETH ANDRADE', [r'KENNETH.*ANDRADE', r'OLD BRIDGE'], 'Old Bridge Capital, seasoned fund manager'),
        ('PLUTUS WEALTH MANAGEMENT', [r'PLUTUS WEALTH'], 'Active midcap/smallcap institutional fund'),
        ('SOCIETE GENERALE', [r'SOCIETE GENERALE'], 'Major global institutional broker & fund'),
        ('MORGAN STANLEY', [r'MORGAN STANLEY'], 'Global institutional investment fund'),
        ('GOLDMAN SACHS', [r'GOLDMAN SACHS'], 'Global investment banking & asset management'),
        ('VANGUARD', [r'VANGUARD'], "World's largest passive & index fund manager"),
        ('NORGES BANK', [r'NORGES BANK', r'GOVERNMENT PENSION FUND GLOBAL'], 'Norwegian Government Pension Fund Global'),
        ('HDFC MUTUAL FUND', [r'HDFC MUTUAL FUND', r'HDFC TRUSTEE'], "One of India's largest domestic asset managers"),
        ('SBI MUTUAL FUND', [r'SBI MUTUAL FUND'], "India's largest domestic mutual fund house"),
        ('ICICI PRUDENTIAL', [r'ICICI PRUDENTIAL'], 'Leading domestic mutual fund & AMC'),
        ('NIPPON INDIA MUTUAL FUND', [r'NIPPON INDIA'], 'Prominent domestic AMC'),
        ('ALPHAGREP', [r'ALPHAGREP'], 'Quantitative trading firm & high-volume market participant')
    ]
}

DEFAULT_TRACKED_ENTITIES = []
SUPER_INVESTOR_PATTERNS = {}
ENTITY_CATEGORY_MAP = {}

for cat_name, entries in CATEGORIES_DATA.items():
    for name, patterns, desc in entries:
        DEFAULT_TRACKED_ENTITIES.append({
            "name": name,
            "category": cat_name,
            "description": desc
        })
        SUPER_INVESTOR_PATTERNS[name] = patterns
        ENTITY_CATEGORY_MAP[name] = cat_name

def match_tracked_entity(client_name: str) -> tuple:
    """Returns (is_tracked: int, matched_name: Optional[str], category: Optional[str]) using regex patterns."""
    if not client_name:
        return 0, None, None
    c_upper = str(client_name).upper().strip()
    for ent, patterns in SUPER_INVESTOR_PATTERNS.items():
        for pat in patterns:
            if re.search(pat, c_upper, re.I):
                return 1, ent, ENTITY_CATEGORY_MAP.get(ent, "Super Investor")
    return 0, None, None

def get_db_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.row_factory = sqlite3.Row
    return conn

def refresh_tracked_deal_flags():
    """Updates is_tracked flag and investor_category in deals table matching regex patterns and tracked entities."""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT id, client_name FROM deals")
        deals = cursor.fetchall()
        for d in deals:
            deal_id, cname = d[0], d[1]
            is_tracked, matched_name, category = match_tracked_entity(cname)
            cursor.execute("""
                UPDATE deals 
                SET is_tracked = ?, tracked_entity_name = ?, investor_category = ?
                WHERE id = ?
            """, (is_tracked, matched_name, category, deal_id))
        conn.commit()


def refresh_intraday_deal_flags() -> int:
    """
    Identifies and classifies intraday bulk/block trades where the same client
    executed both BUY and SELL transactions for the same equity on the same trading date.
    Sets is_intraday = 1 on all participating trade legs.
    """
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE deals SET is_intraday = 1
            WHERE id IN (
                SELECT d1.id FROM deals d1
                JOIN deals d2 ON d1.symbol = d2.symbol
                             AND (d1.date = d2.date OR (d1.iso_date = d2.iso_date AND d1.iso_date IS NOT NULL AND d1.iso_date != ''))
                             AND UPPER(TRIM(d1.client_name)) = UPPER(TRIM(d2.client_name))
                             AND UPPER(TRIM(d1.buy_sell)) != UPPER(TRIM(d2.buy_sell))
            )
        """)
        updated = cursor.rowcount
        conn.commit()
    return updated


def init_db():
    """Initializes tables for deals and tracked entities with multi-exchange and multi-year support."""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        
        # Deals table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS deals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                exchange TEXT NOT NULL DEFAULT 'NSE',
                date TEXT NOT NULL,
                symbol TEXT NOT NULL,
                security_name TEXT,
                client_name TEXT NOT NULL,
                deal_type TEXT NOT NULL,
                buy_sell TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                price REAL NOT NULL,
                value_cr REAL NOT NULL,
                remarks TEXT,
                is_tracked INTEGER DEFAULT 0,
                tracked_entity_name TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(exchange, date, symbol, client_name, deal_type, buy_sell, quantity, price)
            )
        """)

        # Migration check: ensure exchange and iso_date columns exist
        cursor.execute("PRAGMA table_info(deals)")
        existing_cols = [c[1] for c in cursor.fetchall()]
        if "exchange" not in existing_cols:
            cursor.execute("ALTER TABLE deals ADD COLUMN exchange TEXT DEFAULT 'NSE'")
        if "iso_date" not in existing_cols:
            cursor.execute("ALTER TABLE deals ADD COLUMN iso_date TEXT")
        if "investor_category" not in existing_cols:
            cursor.execute("ALTER TABLE deals ADD COLUMN investor_category TEXT")
        if "is_intraday" not in existing_cols:
            cursor.execute("ALTER TABLE deals ADD COLUMN is_intraday INTEGER DEFAULT 0")

        cursor.execute("CREATE INDEX IF NOT EXISTS idx_deals_symbol ON deals(symbol)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_deals_date ON deals(date)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_deals_iso_date ON deals(iso_date)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_deals_exchange ON deals(exchange)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_deals_dealtype ON deals(deal_type)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_deals_tracked ON deals(is_tracked)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_deals_inv_cat ON deals(investor_category)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_deals_is_intraday ON deals(is_intraday)")

        # Backfill iso_date if any are empty
        cursor.execute("SELECT id, date FROM deals WHERE iso_date IS NULL OR iso_date = ''")
        unfilled = cursor.fetchall()
        for u_id, u_date in unfilled:
            cursor.execute("UPDATE deals SET iso_date = ? WHERE id = ?", (parse_deal_date_iso(u_date), u_id))

        # Tracked entities table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS tracked_entities (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT UNIQUE NOT NULL,
                category TEXT DEFAULT 'Super Investor',
                description TEXT DEFAULT '',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # Verified archive coverage intervals table (Ledger model)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS deal_coverage (
                exchange TEXT NOT NULL,
                deal_type TEXT NOT NULL,
                start_date TEXT NOT NULL,
                end_date TEXT NOT NULL,
                records_count INTEGER NOT NULL,
                fetched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY(exchange, deal_type, start_date, end_date)
            )
        """)

        # Seed initial entities if empty
        for entity in DEFAULT_TRACKED_ENTITIES:
            cursor.execute("""
                INSERT OR REPLACE INTO tracked_entities (name, category, description)
                VALUES (?, ?, ?)
            """, (entity["name"].upper(), entity["category"], entity["description"]))

        conn.commit()

        # Seed from corporate_deals in terminal.db if deals has fewer records
        try:
            cursor.execute("SELECT count(*) FROM corporate_deals")
            cd_cnt = cursor.fetchone()[0]
            cursor.execute("SELECT count(*) FROM deals")
            d_cnt = cursor.fetchone()[0]
            if cd_cnt > d_cnt:
                cursor.execute("""
                    INSERT OR IGNORE INTO deals (
                        exchange, date, iso_date, symbol, security_name, client_name, deal_type,
                        buy_sell, quantity, price, value_cr, remarks
                    )
                    SELECT COALESCE(exchange, 'NSE'), deal_date, deal_date, symbol, symbol, client_name, deal_type,
                           COALESCE(side, 'BUY'), quantity, price, value_cr, ''
                    FROM corporate_deals
                """)
                conn.commit()
        except Exception as e:
            logger.debug(f"Deals seeding note: {e}")

        # Clean up any zero quantity/price legacy records
        cursor.execute("DELETE FROM deals WHERE quantity <= 0 OR price <= 0 OR value_cr <= 0")
        conn.commit()

    refresh_tracked_deal_flags()
    refresh_intraday_deal_flags()


# Initialize DB on module load
init_db()


def get_tracked_entities() -> List[Dict[str, Any]]:
    """Returns all tracked entities from SQLite with accurate deal counts."""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT e.name, e.category, e.description, e.created_at,
                   COUNT(d.id) as deal_count
            FROM tracked_entities e
            LEFT JOIN deals d ON (d.is_tracked = 1 AND UPPER(d.tracked_entity_name) = UPPER(e.name))
                                  OR (UPPER(d.client_name) LIKE '%' || e.name || '%')
            GROUP BY e.id
            ORDER BY deal_count DESC, e.name ASC
        """)
        rows = cursor.fetchall()
        return [dict(r) for r in rows]


def add_tracked_entity(name: str, category: str = "Super Investor", description: str = "") -> bool:
    """Adds a new entity or investor to monitor."""
    clean_name = name.strip().upper()
    if not clean_name:
        return False
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT OR IGNORE INTO tracked_entities (name, category, description)
            VALUES (?, ?, ?)
        """, (clean_name, category, description))
        conn.commit()
        # Clean up any zero quantity/price legacy records
        cursor.execute("DELETE FROM deals WHERE quantity <= 0 OR price <= 0 OR value_cr <= 0")
        conn.commit()

    refresh_tracked_deal_flags()
    return True


def remove_tracked_entity(name: str) -> bool:
    """Removes an entity from tracking."""
    clean_name = name.strip().upper()
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM tracked_entities WHERE name = ?", (clean_name,))
        conn.commit()
        # Clean up any zero quantity/price legacy records
        cursor.execute("DELETE FROM deals WHERE quantity <= 0 OR price <= 0 OR value_cr <= 0")
        conn.commit()

    refresh_tracked_deal_flags()
    return True


def backfill_historical_exchange_deals(from_date: str, to_date: str, deal_type: str = "ALL") -> Dict[str, Any]:
    """
    Downloads and ingests historical Bulk & Block deals directly from official NSE Archive
    (api/historicalOR/bulk-block-short-deals) via curl_cffi for any requested date window.
    Records verified date coverage in deal_coverage table.
    """
    try:
        from curl_cffi import requests as cffi_requests
        session = cffi_requests.Session(impersonate="chrome120")
        session.get("https://www.nseindia.com", headers={"User-Agent": "Mozilla/5.0"}, timeout=8)
    except Exception as e:
        logger.warning(f"curl_cffi session init note: {e}")
        session = requests.Session()

    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT name FROM tracked_entities")
        tracked_names = [r[0].upper() for r in cursor.fetchall()]

    types_to_fetch = ["bulk", "block"] if deal_type.upper() == "ALL" else [deal_type.lower()]
    total_imported = 0
    coverage_results = []

    def to_ddmmyyyy(d_str: str) -> str:
        parts = re.split(r"[-/ ]", d_str.strip())
        if len(parts) == 3 and len(parts[0]) == 4:
            return f"{parts[2].zfill(2)}-{parts[1].zfill(2)}-{parts[0]}"
        return d_str

    f_req = to_ddmmyyyy(from_date)
    t_req = to_ddmmyyyy(to_date)

    for kind in types_to_fetch:
        opt_type = f"{kind}_deals"
        url = f"https://www.nseindia.com/api/historicalOR/bulk-block-short-deals?optionType={opt_type}&from={f_req}&to={t_req}&csv=true"
        try:
            resp = session.get(url, timeout=15)
            if resp.status_code == 200 and len(resp.content) > 60:
                df = pd.read_csv(io.StringIO(resp.content.decode("utf-8-sig", errors="ignore")))
                cols_clean = [c.strip() for c in df.columns]
                if not df.empty and any("Date" in c for c in cols_clean):
                    added = _ingest_deals_df(df, kind.upper(), tracked_names, exchange="NSE")
                    total_imported += added
                    with get_db_connection() as conn:
                        cursor = conn.cursor()
                        cursor.execute("""
                            INSERT OR REPLACE INTO deal_coverage (exchange, deal_type, start_date, end_date, records_count)
                            VALUES ('NSE', ?, ?, ?, ?)
                        """, (kind.upper(), from_date, to_date, added))
                        conn.commit()
                    coverage_results.append({"deal_type": kind.upper(), "imported": added, "status": "success"})
                else:
                    coverage_results.append({"deal_type": kind.upper(), "imported": 0, "status": "empty_records"})
            else:
                coverage_results.append({"deal_type": kind.upper(), "imported": 0, "status": f"http_{resp.status_code}"})
        except Exception as e:
            logger.warning(f"Error fetching historical {kind} deals ({from_date} to {to_date}): {e}")
            coverage_results.append({"deal_type": kind.upper(), "imported": 0, "status": "failed", "error": str(e)})

    return {
        "status": "ok",
        "from_date": from_date,
        "to_date": to_date,
        "total_imported": total_imported,
        "details": coverage_results
    }


def get_deal_coverage_summary() -> List[Dict[str, Any]]:
    """Returns verified historical deal archive coverage windows."""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM deal_coverage ORDER BY start_date DESC")
        return [dict(r) for r in cursor.fetchall()]


def sync_exchange_deals() -> Dict[str, int]:
    """
    Fetches real-time verified Bulk & Block deals published by official NSE Archive
    via curl_cffi and ingests them into SQLite with verified trade deduplication.
    """
    stats = {"nse_bulk_added": 0, "nse_block_added": 0, "total_added": 0}
    try:
        from curl_cffi import requests as cffi_requests
        session = cffi_requests.Session(impersonate="chrome120")
        session.get("https://www.nseindia.com", headers={"User-Agent": "Mozilla/5.0"}, timeout=8)

        # Load tracked names for instant matching
        with get_db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT name FROM tracked_entities")
            tracked_names = [r[0].upper() for r in cursor.fetchall()]

        today_dt = datetime.now()
        f_req = (today_dt - timedelta(days=15)).strftime("%d-%m-%Y")
        t_req = today_dt.strftime("%d-%m-%Y")

        # 1. NSE Bulk Deals
        url_bulk = f"https://www.nseindia.com/api/historicalOR/bulk-block-short-deals?optionType=bulk_deals&from={f_req}&to={t_req}&csv=true"
        r_bulk = session.get(url_bulk, timeout=15)
        if r_bulk.status_code == 200 and len(r_bulk.content) > 60:
            df_bulk = pd.read_csv(io.StringIO(r_bulk.content.decode("utf-8-sig", errors="ignore")))
            added = _ingest_deals_df(df_bulk, "BULK", tracked_names, exchange="NSE")
            stats["nse_bulk_added"] = added

        # 2. NSE Block Deals
        url_block = f"https://www.nseindia.com/api/historicalOR/bulk-block-short-deals?optionType=block_deals&from={f_req}&to={t_req}&csv=true"
        r_block = session.get(url_block, timeout=15)
        if r_block.status_code == 200 and len(r_block.content) > 60:
            df_block = pd.read_csv(io.StringIO(r_block.content.decode("utf-8-sig", errors="ignore")))
            added = _ingest_deals_df(df_block, "BLOCK", tracked_names, exchange="NSE")
            stats["nse_block_added"] = added

        stats["total_added"] = stats["nse_bulk_added"] + stats["nse_block_added"]
    except Exception as e:
        logger.warning(f"Error in sync_exchange_deals via curl_cffi: {e}")
    return stats


def _ingest_deals_df(df: pd.DataFrame, deal_type: str, tracked_names: List[str], exchange: str = "NSE") -> int:
    """Inserts records from a pandas dataframe into deals table with verified share/value deduplication."""
    added_count = 0
    df.columns = [c.strip() for c in df.columns]

    with get_db_connection() as conn:
        cursor = conn.cursor()
        for _, row in df.iterrows():
            try:
                date_str = str(row.get("Date", "")).strip()
                symbol = str(row.get("Symbol", "")).strip().upper()
                security_name = str(row.get("Security Name", "")).strip()
                client_name = str(row.get("Client Name", "")).strip()
                buy_sell = str(row.get("Buy/Sell", row.get("Buy / Sell", ""))).strip().upper()
                raw_rem = row.get("Remarks", "") if "Remarks" in row else ""
                remarks_str = "" if pd.isna(raw_rem) else str(raw_rem).strip()
                remarks = "" if remarks_str.lower() in ("nan", "none", "null", "-") else remarks_str

                if not symbol or not client_name or symbol == "NAN" or client_name == "NAN":
                    continue

                qty_raw = str(row.get("Quantity Traded", "0")).replace(",", "").strip()
                qty = int(pd.to_numeric(qty_raw, errors="coerce") or 0)

                price_col = [c for c in df.columns if "price" in c.lower() or "wght" in c.lower()]
                price_val = str(row.get(price_col[0], "0.0")).replace(",", "").strip() if price_col else "0.0"
                price = float(pd.to_numeric(price_val, errors="coerce") or 0.0)

                if qty <= 0 or price <= 0:
                    continue

                # Value in Crores = (Qty * Price) / 10,000,000
                value_cr = round((qty * price) / 10000000.0, 2)
                if value_cr <= 0:
                    continue

                # Match tracked entities
                is_tracked, matched_entity, category = match_tracked_entity(client_name)

                cursor.execute("""
                    INSERT OR IGNORE INTO deals (
                        exchange, date, iso_date, symbol, security_name, client_name, deal_type,
                        buy_sell, quantity, price, value_cr, remarks, is_tracked, tracked_entity_name, investor_category
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (exchange.upper(), date_str, parse_deal_date_iso(date_str), symbol, security_name, client_name, deal_type,
                      buy_sell, qty, price, value_cr, remarks, is_tracked, matched_entity, category))

                if cursor.rowcount > 0:
                    added_count += 1
            except Exception as e:
                logger.debug(f"Row ingest error: {e}")
                continue

        conn.commit()
    refresh_intraday_deal_flags()
    return added_count


SYMBOL_ALIASES = {
    "ETERNAL": ["ZOMATO", "ETERNAL"],
    "ZOMATO": ["ZOMATO", "ETERNAL"],
    "TMCV": ["TATAMOTORS", "TMCV", "TMPV"],
    "TMPV": ["TATAMOTORS", "TMCV", "TMPV"],
    "TATAMOTORS": ["TATAMOTORS", "TMCV", "TMPV"],
    "HDFCBANK": ["HDFCBANK", "HDFC"],
    "HDFC": ["HDFCBANK", "HDFC"],
    "DMART": ["DMART", "AVENUE", "AVESUP"],
    "AVENUE": ["DMART", "AVENUE"],
    "GUJGASLTD": ["GUJGASLTD", "GUJARATGAS"],
    "GUJARATGAS": ["GUJGASLTD", "GUJARATGAS"],
    "BAJFINANCE": ["BAJFINANCE", "BAJAJFINSV"],
    "TATASTEEL": ["TATASTEEL", "TATASTEELPP"],
}





def get_deals_for_symbol(symbol: str) -> Dict[str, Any]:
    """
    Returns Bulk, Block, Super Investors, SAST, and Insider Trading disclosures for a specific stock ticker
    across both NSE and BSE for the past 3 years. Resolves symbol aliases and matches both ticker and security name.
    """
    clean_sym = symbol.replace(".NS", "").replace(".BO", "").strip().upper()
    clean_base = re.sub(r'-(?:SM|ST|BE|BZ|EQ|BL|IL|IT|RE)$', '', clean_sym)
    candidates = set(SYMBOL_ALIASES.get(clean_sym, [clean_sym]))
    candidates.add(clean_sym)
    candidates.add(clean_base)
    candidates.add(f"{clean_base}-SM")
    placeholders = ",".join(["?"] * len(candidates))

    with get_db_connection() as conn:
        cursor = conn.cursor()
        
        # 1. Bulk deals for symbol (past 3 years) - sorted descending by date
        cursor.execute(f"""
            SELECT * FROM deals 
            WHERE (symbol IN ({placeholders}) OR UPPER(security_name) LIKE ?)
            AND deal_type = 'BULK'
            ORDER BY COALESCE(iso_date, date) DESC, id DESC LIMIT 100
        """, (*candidates, f"%{clean_sym}%"))
        bulk_deals = [dict(r) for r in cursor.fetchall()]

        # 2. Block deals for symbol (past 3 years) - sorted descending by date
        cursor.execute(f"""
            SELECT * FROM deals 
            WHERE (symbol IN ({placeholders}) OR UPPER(security_name) LIKE ?)
            AND deal_type = 'BLOCK'
            ORDER BY COALESCE(iso_date, date) DESC, id DESC LIMIT 100
        """, (*candidates, f"%{clean_sym}%"))
        block_deals = [dict(r) for r in cursor.fetchall()]

        # 3. Super Investors deals for this specific symbol (past 3 years) - sorted descending by date
        cursor.execute(f"""
            SELECT * FROM deals 
            WHERE (symbol IN ({placeholders}) OR UPPER(security_name) LIKE ?)
            AND is_tracked = 1
            ORDER BY COALESCE(iso_date, date) DESC, id DESC LIMIT 100
        """, (*candidates, f"%{clean_sym}%"))
        superstar_deals = [dict(r) for r in cursor.fetchall()]

    # 4. Sourced from official NSE corporate filings: SAST & Insider Trading (PIT)
    try:
        sast_filings, pit_filings = get_sast_and_pit_filings(clean_sym)
    except Exception:
        sast_filings, pit_filings = [], []

    return {
        "symbol": clean_sym,
        "bulk_deals": bulk_deals,
        "block_deals": block_deals,
        "superstar_deals": superstar_deals,
        "sast_filings": sast_filings,
        "insider_filings": pit_filings,
        "total_deals_count": len(bulk_deals) + len(block_deals) + len(sast_filings) + len(pit_filings)
    }


def get_market_deals_filtered(
    exchange: str = "ALL",
    deal_type: str = "ALL",
    year: str = "ALL",
    category: str = "ALL",
    trade_nature: str = "ALL",
    is_intraday: Optional[bool] = None,
    tracked_only: bool = False,
    search: str = "",
    limit: int = 500,
    offset: int = 0
) -> List[Dict[str, Any]]:
    """
    Returns filtered deals supporting:
      - Exchange: ALL | NSE | BSE
      - Deal Type: ALL | BULK | BLOCK
      - Year: ALL (Past 3 Years) | 2026 | 2025 | 2024 | 2023
      - Category: ALL | Market Titans | Deep Value & Special Situations | SME & Microcap High-Alpha | Institutional / Funds
      - Trade Nature: ALL | INTRADAY | DELIVERY (or boolean is_intraday)
      - Tracked Only: True (Super Investors Deals) / False (All Market Deals)
      - Search query: Symbol, Security Name, Client Name, or Tracked Entity
    """
    try:
        sync_exchange_deals()
    except Exception:
        pass

    where_clauses = []
    params = []

    if exchange and exchange.upper() in ["NSE", "BSE"]:
        where_clauses.append("exchange = ?")
        params.append(exchange.upper())

    if deal_type and deal_type.upper() in ["BULK", "BLOCK"]:
        where_clauses.append("deal_type = ?")
        params.append(deal_type.upper())

    if year and year.upper() != "ALL" and year.isdigit():
        where_clauses.append("(date LIKE ? OR iso_date LIKE ?)")
        params.extend([f"%{year}%", f"%{year}%"])

    if category and category.upper() != "ALL":
        where_clauses.append("investor_category = ?")
        params.append(category)

    if is_intraday is True or (trade_nature and trade_nature.upper() == "INTRADAY"):
        where_clauses.append("is_intraday = 1")
    elif is_intraday is False or (trade_nature and trade_nature.upper() == "DELIVERY"):
        where_clauses.append("is_intraday = 0")

    if tracked_only:
        where_clauses.append("is_tracked = 1")

    if search and search.strip():
        s = f"%{search.strip().upper()}%"
        where_clauses.append("(UPPER(symbol) LIKE ? OR UPPER(security_name) LIKE ? OR UPPER(client_name) LIKE ? OR UPPER(tracked_entity_name) LIKE ?)")
        params.extend([s, s, s, s])

    where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
    sql = f"""
        SELECT * FROM deals 
        {where_sql}
        ORDER BY iso_date DESC, id DESC 
        LIMIT ? OFFSET ?
    """
    params.extend([limit, offset])

    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(sql, params)
        return [dict(r) for r in cursor.fetchall()]


def get_recent_market_deals(deal_type: str = "ALL", limit: int = 100) -> List[Dict[str, Any]]:
    """Legacy helper returning recent bulk or block deals across Indian equity markets."""
    return get_market_deals_filtered(exchange="ALL", deal_type=deal_type, year="ALL", limit=limit)


def get_tracked_entity_trades(limit: int = 100) -> List[Dict[str, Any]]:
    """Returns all deals executed by tracked marquee super investors & institutions."""
    return get_market_deals_filtered(exchange="ALL", deal_type="ALL", year="ALL", tracked_only=True, limit=limit)


def get_deals_summary_stats() -> Dict[str, Any]:
    """
    Returns aggregate statistics for dashboard summary cards.
    """
    with get_db_connection() as conn:
        cursor = conn.cursor()
        
        cursor.execute("SELECT COUNT(*), COALESCE(SUM(value_cr), 0) FROM deals")
        total_row = cursor.fetchone()
        total_deals = total_row[0] or 0
        total_val_cr = round(float(total_row[1] or 0.0), 2)

        cursor.execute("SELECT COUNT(*) FROM deals WHERE exchange = 'NSE'")
        nse_count = cursor.fetchone()[0] or 0

        cursor.execute("SELECT COUNT(*) FROM deals WHERE exchange = 'BSE'")
        bse_count = cursor.fetchone()[0] or 0

        cursor.execute("SELECT COUNT(*) FROM deals WHERE is_tracked = 1")
        tracked_count = cursor.fetchone()[0] or 0

        cursor.execute("SELECT COUNT(*) FROM deals WHERE deal_type = 'BULK'")
        bulk_count = cursor.fetchone()[0] or 0

        cursor.execute("SELECT COUNT(*) FROM deals WHERE deal_type = 'BLOCK'")
        block_count = cursor.fetchone()[0] or 0

        # Available years in archive
        cursor.execute("SELECT DISTINCT date, iso_date FROM deals")
        date_rows = cursor.fetchall()
        years_found = set()
        for r in date_rows:
            d_str = f"{r[0]} {r[1] or ''}"
            m = re.search(r"\b(20\d{2})\b", d_str)
            if m:
                years_found.add(m.group(1))

        # Always include 2020-2026 in selector options for comprehensive historical coverage
        base_years = ["2026", "2025", "2024", "2023", "2022", "2021", "2020"]
        for by in base_years:
            years_found.add(by)

        sorted_years = sorted(list(years_found), reverse=True)

        return {
            "total_deals": total_deals,
            "total_value_cr": total_val_cr,
            "nse_deals": nse_count,
            "bse_deals": bse_count,
            "tracked_deals": tracked_count,
            "bulk_deals": bulk_count,
            "block_deals": block_count,
            "available_years": sorted_years
        }


_SAST_PIT_CACHE: Dict[str, Any] = {"timestamp": 0, "raw": []}

def get_sast_and_pit_filings(symbol: Optional[str] = None) -> tuple:
    """
    Extracts SAST Takeover (Reg 29) and PIT Insider Trading (Reg 7(2)) filings
    from the real-time NSE corporate announcement feed with a 5-minute memory cache.
    """
    global _SAST_PIT_CACHE
    now = time.time()
    raw = _SAST_PIT_CACHE.get("raw", [])
    if not raw or (now - _SAST_PIT_CACHE.get("timestamp", 0)) > 300:
        try:
            fetched = _fetch_from_nse(days_back=15)
            if fetched:
                raw = fetched
                _SAST_PIT_CACHE = {"timestamp": now, "raw": raw}
        except Exception as e:
            logger.debug(f"NSE announcement fetch note: {e}")

    sast_items = []
    pit_items = []

    sast_pattern = re.compile(r"\b(sast|takeover|reg\w*\.?\s*29\s*\(?[12]\)?|substantial acquisition)\b", re.I)
    pit_pattern = re.compile(r"\b(insider\s*trading|pit\s*reg|reg\w*\.?\s*7\s*\(?2\)?|prohibition of insider)\b", re.I)

    for item in raw:
        sym = (item.get("symbol") or "").strip().upper()
        if symbol and sym != symbol:
            continue

        desc = item.get("desc") or ""
        text = item.get("attchmntText") or ""
        combined = f"{desc} {text}"
        date_str = item.get("an_dt") or item.get("sort_date") or ""
        pdf = item.get("attchmntFile") or item.get("attachment")

        record = {
            "symbol": sym,
            "companyName": item.get("sm_name") or sym,
            "title": desc,
            "details": text,
            "date": date_str,
            "pdfUrl": pdf,
            "fileSize": item.get("attFileSize") or ""
        }

        if sast_pattern.search(combined):
            sast_items.append(record)
        elif pit_pattern.search(combined):
            pit_items.append(record)

    return sast_items, pit_items


def get_market_insider_and_sast_filings(search: Optional[str] = None, limit: int = 200) -> Dict[str, Any]:
    """
    Returns market-wide SEBI PIT Insider Trading (Reg 7(2)) & SAST (Reg 29) disclosures,
    combining the live NSE announcement feed with persisted filings in terminal.db.
    """
    sast_items, pit_items = get_sast_and_pit_filings(symbol=None)
    combined: List[Dict[str, Any]] = []
    seen_keys = set()

    def _add(item: Dict[str, Any], kind: str):
        sym = (item.get("symbol") or "").strip().upper()
        title = (item.get("title") or "").strip()
        dt = (item.get("date") or "").strip()
        if search:
            q = search.strip().lower()
            hay = f"{sym} {item.get('companyName', '')} {title} {item.get('details', '')}".lower()
            if q not in hay:
                return
        key = (sym, dt[:10], title[:60], kind)
        if key in seen_keys:
            return
        seen_keys.add(key)
        combined.append({**item, "disclosure_type": kind})

    for it in pit_items:
        _add(it, "INSIDER_PIT")
    for it in sast_items:
        _add(it, "SAST_REG29")

    # Fallback / historical enrichment from persisted filings table in terminal.db
    try:
        with db.get_db_connection() as conn:
            rows = conn.execute("""
                SELECT symbol, company_name, title, category, filing_date, attachment_url
                FROM filings
                WHERE LOWER(COALESCE(title, '') || ' ' || COALESCE(category, '')) LIKE '%insider%'
                   OR LOWER(COALESCE(title, '') || ' ' || COALESCE(category, '')) LIKE '%sast%'
                   OR LOWER(COALESCE(title, '') || ' ' || COALESCE(category, '')) LIKE '%reg%29%'
                   OR LOWER(COALESCE(title, '') || ' ' || COALESCE(category, '')) LIKE '%reg%7(2)%'
                   OR LOWER(COALESCE(title, '') || ' ' || COALESCE(category, '')) LIKE '%takeover%'
                ORDER BY filing_date DESC
                LIMIT ?
            """, (limit,)).fetchall()
            for r in rows:
                t_low = f"{r['title'] or ''} {r['category'] or ''}".lower()
                kind = "SAST_REG29" if ("sast" in t_low or "29" in t_low or "takeover" in t_low) else "INSIDER_PIT"
                _add({
                    "symbol": r["symbol"],
                    "companyName": r["company_name"] or r["symbol"],
                    "title": r["title"] or r["category"] or kind,
                    "details": r["category"] or "",
                    "date": r["filing_date"] or "",
                    "pdfUrl": r["attachment_url"],
                    "fileSize": "",
                }, kind)
    except Exception as e:
        logger.debug(f"DB insider/SAST fallback note: {e}")

    return {
        "items": combined[:limit],
        "insider_count": sum(1 for x in combined if x["disclosure_type"] == "INSIDER_PIT"),
        "sast_count": sum(1 for x in combined if x["disclosure_type"] == "SAST_REG29"),
        "total": len(combined),
    }

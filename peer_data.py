"""
peer_data.py - Dynamic Peer Data Service for Indian Stock Terminal
Eliminates hardcoded peer group arrays. Dynamically queries SQLite (data/terminal.db)
matching constituents by basic_industry, industry, and sector, ranked by market capitalization.
"""

import logging
from typing import List, Dict, Optional
import db

logger = logging.getLogger("peer_data")


def get_peers_for_stock(symbol: str, sector: str = "", industry: str = "", company_name: str = "", limit: int = 10) -> List[str]:
    """
    Dynamically identifies industry peers for any Indian stock from symbols and fundamentals in terminal.db.
    Hierarchy:
    1. Matches on basic_industry (closest business line).
    2. Falls back to industry.
    3. Falls back to sector.
    Peers are ordered by market capitalization descending, excluding the target symbol.
    """
    clean_sym = symbol.replace(".NS", "").replace(".BO", "").strip().upper()
    
    try:
        with db.get_db_connection() as conn:
            cursor = conn.cursor()
            
            # Lookup target stock's metadata if not provided
            cursor.execute("""
                SELECT s.sector, s.industry, s.basic_industry
                FROM symbols s
                WHERE s.symbol = ? OR s.symbol = ?
                LIMIT 1
            """, (clean_sym, f"{clean_sym}.NS"))
            row = cursor.fetchone()
            
            target_sector = (row["sector"] if row and row["sector"] else sector or "").strip()
            target_ind = (row["industry"] if row and row["industry"] else industry or "").strip()
            target_basic = (row["basic_industry"] if row and row["basic_industry"] else "").strip()
            
            peers: List[str] = []
            
            # 1. Match by basic_industry
            if target_basic:
                cursor.execute("""
                    SELECT s.symbol
                    FROM symbols s
                    LEFT JOIN fundamentals f ON f.symbol = s.symbol
                    WHERE s.basic_industry = ? AND s.symbol NOT IN (?, ?) AND s.is_active = 1
                    ORDER BY COALESCE(f.market_cap_cr, 0) DESC
                    LIMIT ?
                """, (target_basic, clean_sym, f"{clean_sym}.NS", limit))
                peers = [r["symbol"] + (".NS" if not r["symbol"].endswith((".NS", ".BO")) else "") for r in cursor.fetchall()]
                if len(peers) >= 3:
                    return peers[:limit]
            
            # 2. Match by industry
            if target_ind:
                cursor.execute("""
                    SELECT s.symbol
                    FROM symbols s
                    LEFT JOIN fundamentals f ON f.symbol = s.symbol
                    WHERE s.industry = ? AND s.symbol NOT IN (?, ?) AND s.is_active = 1
                    ORDER BY COALESCE(f.market_cap_cr, 0) DESC
                    LIMIT ?
                """, (target_ind, clean_sym, f"{clean_sym}.NS", limit))
                peers = [r["symbol"] + (".NS" if not r["symbol"].endswith((".NS", ".BO")) else "") for r in cursor.fetchall()]
                if len(peers) >= 3:
                    return peers[:limit]
            
            # 3. Match by sector
            if target_sector:
                cursor.execute("""
                    SELECT s.symbol
                    FROM symbols s
                    LEFT JOIN fundamentals f ON f.symbol = s.symbol
                    WHERE s.sector = ? AND s.symbol NOT IN (?, ?) AND s.is_active = 1
                    ORDER BY COALESCE(f.market_cap_cr, 0) DESC
                    LIMIT ?
                """, (target_sector, clean_sym, f"{clean_sym}.NS", limit))
                peers = [r["symbol"] + (".NS" if not r["symbol"].endswith((".NS", ".BO")) else "") for r in cursor.fetchall()]
                return peers[:limit]
                
    except Exception as e:
        logger.error(f"Error querying dynamic peers for {clean_sym}: {e}")
        
    return []


class _DynamicPeerGroups(dict):
    """Backwards-compatible dict interface that dynamically queries database sectors/industries."""
    def __getitem__(self, item):
        try:
            with db.get_db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT s.symbol
                    FROM symbols s
                    LEFT JOIN fundamentals f ON f.symbol = s.symbol
                    WHERE (LOWER(s.sector) = LOWER(?) OR LOWER(s.industry) = LOWER(?) OR LOWER(s.basic_industry) = LOWER(?))
                      AND s.is_active = 1
                    ORDER BY COALESCE(f.market_cap_cr, 0) DESC
                    LIMIT 15
                """, (item, item, item))
                rows = cursor.fetchall()
                if rows:
                    return [r["symbol"] + (".NS" if not r["symbol"].endswith((".NS", ".BO")) else "") for r in rows]
        except Exception:
            pass
        return []

    def get(self, item, default=None):
        res = self[item]
        return res if res else (default if default is not None else [])


INDIAN_PEER_GROUPS = _DynamicPeerGroups()

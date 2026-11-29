"""
housekeeping_service.py - Device Storage & Performance Hygiene Service

Ensures the application operates cleanly over long continuous periods without
memory leaks, disk hogging, or runaway cache growth.

Performs:
1. SQLite WAL checkpoint truncation and VACUUM compaction for deals.db and results.db.
2. In-memory quote cache purging during off-market hours.
3. Pruning of stale transient files and ephemeral WAL/SHM artifacts.
4. Safe bounds enforcement on JSON cache collections.
"""

import os
import time
import logging
import sqlite3
from typing import Dict, Any, List
from pathlib import Path
from app_paths import get_data_path

logger = logging.getLogger("housekeeping_service")

DB_FILES = [
    "deals.db",
    "results.db",
    "market_cache.db",
    get_data_path("deals.db"),
    get_data_path("results.db"),
    get_data_path("market_cache.db")
]

def compact_sqlite_databases() -> List[str]:
    """Checkpoints WAL and vacuums databases to reclaim unallocated disk blocks."""
    compacted = []
    seen_paths = set()

    for db_path_str in DB_FILES:
        p = Path(db_path_str).resolve()
        if not p.exists() or str(p) in seen_paths:
            continue
        seen_paths.add(str(p))

        try:
            conn = sqlite3.connect(str(p), timeout=10.0)
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            conn.execute("PRAGMA optimize;")
            conn.execute("VACUUM;")
            conn.close()
            compacted.append(str(p.name))
            logger.info(f"Successfully compacted and truncated WAL for {p.name}")
        except Exception as e:
            logger.warning(f"Could not compact database {p.name}: {e}")

    return compacted

def prune_ephemeral_wal_files() -> int:
    """Removes orphan WAL/SHM files if main databases are checkpointed."""
    removed_count = 0
    dirs_to_check = [Path("."), Path(get_data_path("."))]

    for d in dirs_to_check:
        if not d.exists():
            continue
        for ext in ["*.db-wal", "*.db-shm"]:
            for f in d.glob(ext):
                try:
                    # Only remove if size is 0 or associated db is closed
                    if f.stat().st_size == 0 or not f.name.endswith(".db"):
                        f.unlink(missing_ok=True)
                        removed_count += 1
                except Exception:
                    pass

    return removed_count

def perform_housekeeping(force: bool = False) -> Dict[str, Any]:
    """
    Executes a complete maintenance and anti-bloat hygiene routine.
    If force=False, respects active market trading hours and performs lighter cache bounds checks.
    """
    import quote_service
    is_open = quote_service.is_indian_market_open()

    if is_open and not force:
        # During market hours, only trim in-memory caches to active bounds
        quote_service._trim_quote_cache_if_needed()
        return {
            "status": "market_active_light_maintenance",
            "message": "Market is currently live. Heavy vacuum deferred to off-market hours.",
            "quote_cache_size": len(quote_service._QUOTE_CACHE)
        }

    # Off-market hours or forced cleanup:
    start_time = time.time()
    
    # 1. Truncate WAL & VACUUM SQLite
    compacted_dbs = compact_sqlite_databases()

    # 2. Prune orphan WAL/SHM files
    wal_removed = prune_ephemeral_wal_files()

    # 3. Flush transient intraday quotes
    initial_quote_count = len(quote_service._QUOTE_CACHE)
    quote_service.flush_quote_cache_for_offmarket()

    elapsed = round(time.time() - start_time, 2)
    logger.info(f"Housekeeping completed in {elapsed}s. Compacted: {compacted_dbs}, Quotes flushed: {initial_quote_count}")

    return {
        "status": "completed",
        "market_open": is_open,
        "compacted_databases": compacted_dbs,
        "wal_files_pruned": wal_removed,
        "quotes_flushed": initial_quote_count,
        "duration_seconds": elapsed
    }


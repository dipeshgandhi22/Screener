import os
import sys
import shutil
from pathlib import Path

# Bundle directory (where code & packaged assets reside)
if getattr(sys, 'frozen', False):
    # PyInstaller extracts/locates bundled resources here
    BUNDLE_DIR = Path(getattr(sys, '_MEIPASS', os.path.dirname(sys.executable)))
else:
    BUNDLE_DIR = Path(__file__).resolve().parent

# User data directory (dedicated data folder for user databases, watchlists, caches)
if getattr(sys, 'frozen', False):
    DATA_DIR = Path(os.path.expanduser("~/Library/Application Support/StockScreener/data"))
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
    except Exception:
        DATA_DIR = BUNDLE_DIR / "data"
else:
    # In development mode, use BUNDLE_DIR (workspace root) directly to prevent dual-cache split-brain divergence.
    DATA_DIR = BUNDLE_DIR

try:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
except Exception:
    pass

def get_data_dir() -> Path:
    """Returns the dedicated application data directory path."""
    return DATA_DIR

def get_bundle_path(filename: str) -> Path:
    """Returns path to a read-only bundled resource."""
    p = BUNDLE_DIR / filename
    if p.exists():
        return p
    p_data = BUNDLE_DIR / "data" / filename
    if p_data.exists():
        return p_data
    return p

def get_data_path(filename: str) -> Path:
    """Returns path to a writable file in the dedicated DATA_DIR.
    In dev mode, always uses the canonical workspace root file.
    In frozen app mode, uses ~/Library/Application Support/StockScreener/data seeded from bundle."""
    if not getattr(sys, 'frozen', False):
        p = BUNDLE_DIR / filename
        if p.exists():
            return p
        p_data = BUNDLE_DIR / "data" / filename
        if p_data.exists():
            return p_data
        return p

    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
    except Exception:
        pass
    target = DATA_DIR / filename
    if not target.exists():
        source = get_bundle_path(filename)
        if source.exists() and source.resolve() != target.resolve():
            try:
                shutil.copy2(source, target)
            except Exception:
                pass
    if target.exists():
        return target
    return get_bundle_path(filename)


import os
import sys
import shutil
from pathlib import Path

APP_NAME = "IndianStockTerminal"

# Static reference files bundled with the app that may be seeded into DATA_DIR on demand.
_SEEDABLE_STATIC_FILES = frozenset({
    "ind_nifty100list.csv",
    "ind_nifty500list.csv",
    "ind_niftymidcap100list.csv",
    "nse_master.json",
    "sme_fundamentals.json",
})

# Personal user files that must be initialized empty rather than copied from bundle/workspace.
_EMPTY_JSON_FILES = frozenset({
    "portfolios.json",
    "watchlists.json",
})

# Bundle directory (where code & packaged assets reside)
if getattr(sys, "frozen", False):
    # PyInstaller extracts/locates bundled resources here
    BUNDLE_DIR = Path(getattr(sys, "_MEIPASS", os.path.dirname(sys.executable)))
else:
    BUNDLE_DIR = Path(__file__).resolve().parent


def _resolve_data_dir() -> Path:
    """Resolve user data directory: IST_DATA_DIR -> IST_DEV_LOCAL=1 -> OS user-data path."""
    override = os.environ.get("IST_DATA_DIR", "").strip()
    if override:
        return Path(os.path.expanduser(override))

    if not getattr(sys, "frozen", False) and os.environ.get("IST_DEV_LOCAL") == "1":
        return BUNDLE_DIR

    if sys.platform == "darwin":
        return Path(os.path.expanduser("~/Library/Application Support")) / APP_NAME / "data"
    if sys.platform == "win32":
        local_app_data = os.environ.get("LOCALAPPDATA", "").strip()
        base = Path(local_app_data) if local_app_data else Path(os.path.expanduser("~/AppData/Local"))
        return base / APP_NAME / "data"
    return Path(os.path.expanduser("~/.local/share")) / APP_NAME / "data"


# User data directory (dedicated data folder for user databases, watchlists, caches)
DATA_DIR = _resolve_data_dir()
try:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
except Exception:
    if getattr(sys, "frozen", False):
        DATA_DIR = BUNDLE_DIR / "data"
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


def _ensure_seeded_empty_json(target: Path) -> None:
    """Seed an empty JSON object if a personal user file does not exist yet."""
    if not target.exists():
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("{}", encoding="utf-8")
        except Exception:
            pass


def get_data_path(filename: str) -> Path:
    """Returns path to a writable file in the dedicated DATA_DIR.

    In dev-local mode (`IST_DEV_LOCAL=1` without `IST_DATA_DIR`), uses the workspace root.
    Otherwise stores mutable files in the OS user-data directory, seeding empty `{}`
    for `portfolios.json` / `watchlists.json` and copying bundled static reference files
    only when missing.
    """
    is_dev_local = (
        not getattr(sys, "frozen", False)
        and not os.environ.get("IST_DATA_DIR", "").strip()
        and os.environ.get("IST_DEV_LOCAL") == "1"
    )
    if is_dev_local:
        p = BUNDLE_DIR / filename
        if p.exists():
            return p
        p_data = BUNDLE_DIR / "data" / filename
        if p_data.exists():
            return p_data
        if filename in _EMPTY_JSON_FILES:
            _ensure_seeded_empty_json(p)
        return p

    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
    except Exception:
        pass

    target = DATA_DIR / filename
    if filename in _EMPTY_JSON_FILES:
        _ensure_seeded_empty_json(target)
        return target

    if not target.exists() and filename in _SEEDABLE_STATIC_FILES:
        source = get_bundle_path(filename)
        if source.exists() and source.resolve() != target.resolve():
            try:
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, target)
            except Exception:
                pass

    return target

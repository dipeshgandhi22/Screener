"""
user_prefs.py - Persistent user preferences stored in DATA_DIR/user_prefs.json.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import threading
from pathlib import Path
from typing import Any, Dict

import app_paths

logger = logging.getLogger("user_prefs")

DEFAULT_PREFS: Dict[str, Any] = {
    "disclaimer_accepted": False,
    "auto_check_updates": True,
    "skipped_version": "",
}

_PREFS_LOCK = threading.RLock()


def _prefs_path() -> Path:
    return app_paths.get_data_dir() / "user_prefs.json"


def load_prefs() -> Dict[str, Any]:
    """Load user preferences from DATA_DIR/user_prefs.json with defaults."""
    prefs = dict(DEFAULT_PREFS)
    path = _prefs_path()
    with _PREFS_LOCK:
        if not path.exists():
            return prefs
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                prefs.update(data)
        except Exception as exc:
            logger.warning("Failed to load %s, using defaults: %s", path, exc)
    return prefs


def save_prefs(updates: Dict[str, Any]) -> Dict[str, Any]:
    """Merge updates into user preferences and persist atomically to user_prefs.json."""
    with _PREFS_LOCK:
        prefs = load_prefs()
        if isinstance(updates, dict):
            prefs.update(updates)
        path = _prefs_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".user_prefs_", suffix=".tmp", dir=str(path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(prefs, fh, indent=2)
                fh.write("\n")
            os.replace(tmp_name, path)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
    return prefs

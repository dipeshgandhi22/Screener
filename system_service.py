"""
system_service.py - App versioning, GitHub Releases update checker,
rotating file logging, username-sanitized crash diagnostics, and MCP launch metadata.
"""

from __future__ import annotations

import getpass
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import platform
import re
import sys
import tempfile
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

import requests

import app_paths
import user_prefs

logger = logging.getLogger("system_service")

DEFAULT_GITHUB_REPO = "dipeshgandhi22/Free--Opensource-StockMarket--Screener"
GITHUB_REPO = os.environ.get("GITHUB_REPO", "").strip() or DEFAULT_GITHUB_REPO

UPDATE_CACHE_TTL_SECONDS = 24 * 3600
UPDATE_CACHE_FILENAME = "update_check_cache.json"
CRASH_MARKER_FILENAME = "crash_marker.json"
LOG_FILENAME = "terminal.log"
LOG_MAX_BYTES = 2 * 1024 * 1024
LOG_BACKUP_COUNT = 3
DEFAULT_VERSION = "1.0.0"

_LOG_LOCK = threading.Lock()
_EXCEPTHOOK_INSTALLED = False

# Patterns matching user home directory paths across macOS, Linux, and Windows (single or double backslashes)
_MAC_LINUX_USER_RE = re.compile(r"(/(?:Users|home)/)([^/\s\"':;,\)\]]+)")
_WIN_BACKSLASH_USER_RE = re.compile(r"([A-Za-z]:\\{1,2}Users\\{1,2})([^\\/\s\"':;,\)\]]+)")
_WIN_SLASH_USER_RE = re.compile(r"([A-Za-z]:/Users/)([^/\s\"':;,\)\]]+)")
_BEARER_RE = re.compile(r"(Bearer\s+)[A-Za-z0-9._\-]+", re.IGNORECASE)


def get_github_repo() -> str:
    """Return configured GitHub owner/repo slug."""
    return os.environ.get("GITHUB_REPO", "").strip() or GITHUB_REPO


def get_version() -> str:
    """Read application semantic version from bundled VERSION file."""
    candidates = [
        app_paths.get_bundle_path("VERSION"),
        Path(__file__).resolve().parent / "VERSION",
    ]
    for path in candidates:
        try:
            if path.exists():
                text = path.read_text(encoding="utf-8").strip()
                if text:
                    return text
        except OSError:
            continue
    return DEFAULT_VERSION


def get_logs_dir() -> Path:
    """Return directory for application log files inside DATA_DIR."""
    return app_paths.get_data_dir() / "logs"


def get_log_file_path() -> Path:
    """Return path to the rotating terminal log file."""
    return get_logs_dir() / LOG_FILENAME


def get_crash_marker_path() -> Path:
    """Return path to the persisted crash marker JSON file."""
    return app_paths.get_data_dir() / CRASH_MARKER_FILENAME


def sanitize_log_text(text: str) -> str:
    """Redact OS home directory usernames and bearer tokens from diagnostic text."""
    if not text:
        return ""
    cleaned = str(text)

    # Redact explicit current OS home path (including whitespace usernames and slash variants)
    # before regex passes so partial first-token matches cannot leave trailing username parts behind.
    home_str = str(Path.home())
    if home_str and len(home_str) > 3:
        home_backslash = home_str.replace("/", "\\")
        home_variants = {
            home_str,
            home_str.replace("\\", "/"),
            home_backslash,
            home_backslash.replace("\\", "\\\\"),
        }
        for variant in sorted((v for v in home_variants if len(v) > 3), key=len, reverse=True):
            cleaned = cleaned.replace(variant, "<HOME>")

    cleaned = _MAC_LINUX_USER_RE.sub(r"\1<USER>", cleaned)
    cleaned = _WIN_BACKSLASH_USER_RE.sub(r"\1<USER>", cleaned)
    cleaned = _WIN_SLASH_USER_RE.sub(r"\1<USER>", cleaned)
    cleaned = _BEARER_RE.sub(r"\1<REDACTED>", cleaned)

    try:
        current_user = getpass.getuser()
    except Exception:
        current_user = os.environ.get("USER") or os.environ.get("USERNAME") or ""
    if current_user and len(current_user) >= 3:
        cleaned = re.sub(
            rf"((?:USER|USERNAME|HOME)=){re.escape(current_user)}(?=$|[\s\"':;,\)\]])",
            r"\1<USER>",
            cleaned,
        )
    return cleaned


class _SanitizingRotatingFileHandler(RotatingFileHandler):
    """RotatingFileHandler that sanitizes log lines before writing to disk."""

    _ist_log_handler = True

    def format(self, record: logging.LogRecord) -> str:
        return sanitize_log_text(super().format(record))


def configure_file_logging(level: int = logging.INFO) -> logging.Handler:
    """Attach a rotating, username-sanitizing file handler writing to DATA_DIR/logs/terminal.log."""
    log_path = get_log_file_path()
    log_path.parent.mkdir(parents=True, exist_ok=True)
    target_resolved = str(log_path.resolve())

    with _LOG_LOCK:
        root_logger = logging.getLogger()
        if root_logger.level == logging.NOTSET or root_logger.level > level:
            root_logger.setLevel(level)

        for existing in list(root_logger.handlers):
            if getattr(existing, "_ist_log_handler", False):
                if getattr(existing, "baseFilename", None) == target_resolved:
                    return existing
                root_logger.removeHandler(existing)
                try:
                    existing.close()
                except Exception:
                    pass

        handler = _SanitizingRotatingFileHandler(
            filename=target_resolved,
            maxBytes=LOG_MAX_BYTES,
            backupCount=LOG_BACKUP_COUNT,
            encoding="utf-8",
        )
        handler.setLevel(level)
        handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )
        root_logger.addHandler(handler)
        return handler


def _atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    """Persist JSON data atomically via temporary file and os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.stem}_", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
            fh.write("\n")
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def record_crash(exc: BaseException | str, context: str = "unhandled") -> Dict[str, Any]:
    """Log an unhandled exception safely and write a sanitized crash marker file."""
    configure_file_logging()
    if isinstance(exc, BaseException):
        error_type = type(exc).__name__
        raw_message = str(exc) or error_type
        raw_tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    else:
        error_type = "Error"
        raw_message = str(exc)
        raw_tb = traceback.format_exc()

    sanitized_message = sanitize_log_text(raw_message)
    sanitized_tb = sanitize_log_text(raw_tb)
    sanitized_context = sanitize_log_text(context)

    logger.error(
        "Unhandled error [%s] (%s): %s\n%s",
        sanitized_context,
        error_type,
        sanitized_message,
        sanitized_tb,
    )

    marker = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "context": sanitized_context,
        "error_type": error_type,
        "message": sanitized_message[:500],
        "traceback": sanitized_tb[-4000:],
    }
    try:
        _atomic_write_json(get_crash_marker_path(), marker)
    except Exception as write_exc:
        logger.warning("Failed to write crash marker: %s", write_exc)
    return marker


def get_crash_marker() -> Optional[Dict[str, Any]]:
    """Return the latest sanitized crash marker if present, else None."""
    path = get_crash_marker_path()
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return None
        return {
            "timestamp": data.get("timestamp"),
            "context": sanitize_log_text(str(data.get("context") or "")),
            "error_type": str(data.get("error_type") or "Error"),
            "message": sanitize_log_text(str(data.get("message") or "")),
            "traceback": sanitize_log_text(str(data.get("traceback") or "")),
        }
    except Exception:
        return None


def clear_crash_marker() -> bool:
    """Remove the persisted crash marker file if it exists."""
    path = get_crash_marker_path()
    if not path.exists():
        return False
    try:
        path.unlink(missing_ok=True)
        return True
    except OSError:
        return False


def install_excepthook() -> None:
    """Wrap sys.excepthook once to record uncaught top-level exceptions."""
    global _EXCEPTHOOK_INSTALLED
    if _EXCEPTHOOK_INSTALLED or getattr(sys.excepthook, "_ist_excepthook", False):
        _EXCEPTHOOK_INSTALLED = True
        return

    orig_hook = sys.excepthook

    def _hook(exc_type, exc_value, exc_tb):
        if not issubclass(exc_type, KeyboardInterrupt):
            try:
                if exc_value is not None:
                    exc_value.__traceback__ = exc_tb
                    record_crash(exc_value, context="sys.excepthook")
                else:
                    record_crash(str(exc_type), context="sys.excepthook")
            except Exception:
                pass
        if orig_hook is not None and not getattr(orig_hook, "_ist_excepthook", False):
            orig_hook(exc_type, exc_value, exc_tb)

    _hook._ist_excepthook = True  # type: ignore[attr-defined]
    sys.excepthook = _hook
    _EXCEPTHOOK_INSTALLED = True


def _parse_version(version_str: str) -> tuple[int, ...]:
    """Parse a semantic version string into an integer tuple for comparisons."""
    clean = (version_str or "").strip().lstrip("vV")
    base = re.split(r"[-+]", clean, maxsplit=1)[0]
    parts: List[int] = []
    for part in base.split("."):
        match = re.match(r"(\d+)", part.strip())
        parts.append(int(match.group(1)) if match else 0)
    return tuple(parts) if parts else (0,)


def _is_newer_version(latest: str, current: str) -> bool:
    """Return True when latest semantic version is strictly greater than current."""
    if not latest:
        return False
    latest_tuple = _parse_version(latest)
    current_tuple = _parse_version(current)
    max_len = max(len(latest_tuple), len(current_tuple))
    latest_padded = latest_tuple + (0,) * (max_len - len(latest_tuple))
    current_padded = current_tuple + (0,) * (max_len - len(current_tuple))
    return latest_padded > current_padded


def _build_update_response(
    *,
    current_version: str,
    latest_version: Optional[str],
    auto_enabled: bool,
    skipped_version: str,
    release_url: Optional[str] = None,
    release_notes: str = "",
    published_at: Optional[str] = None,
    checked_at: Optional[str] = None,
    cached: bool = False,
    error: Optional[str] = None,
) -> Dict[str, Any]:
    normalized_latest = (latest_version or "").strip().lstrip("vV") or None
    is_newer = bool(normalized_latest) and _is_newer_version(
        normalized_latest, current_version
    )
    is_skipped = bool(
        is_newer and skipped_version and normalized_latest == skipped_version
    )
    return {
        "current_version": current_version,
        "latest_version": normalized_latest,
        "update_available": bool(is_newer and not is_skipped),
        "skipped": is_skipped,
        "auto_check_enabled": auto_enabled,
        "release_url": release_url,
        "release_notes": release_notes,
        "published_at": published_at,
        "checked_at": checked_at,
        "cached": cached,
        "error": error,
    }


def _read_update_cache(cache_path: Path, repo: str) -> Optional[Dict[str, Any]]:
    """Load cached GitHub release metadata if present, valid, and within 24h TTL."""
    if not cache_path.exists():
        return None
    try:
        data = json.loads(cache_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return None
        if data.get("github_repo") != repo:
            return None
        checked_ts = float(data.get("checked_ts", 0))
        if (time.time() - checked_ts) >= UPDATE_CACHE_TTL_SECONDS:
            return None
        return data
    except Exception:
        return None


def _validate_release_url(url: Any, repo: str) -> str:
    """Ensure release_url uses an https:// scheme, falling back to GitHub releases."""
    if isinstance(url, str) and url.startswith("https://"):
        return url
    return f"https://github.com/{repo}/releases/latest"


def check_github_update(force: bool = False) -> Dict[str, Any]:
    """Check GitHub Releases API for a newer version with 24h caching and offline fallback."""
    current_version = get_version()
    prefs = user_prefs.load_prefs()
    auto_enabled = bool(prefs.get("auto_check_updates", True))
    skipped_version = str(prefs.get("skipped_version", "") or "").strip().lstrip("vV")
    repo = get_github_repo()

    if not force and not auto_enabled:
        return _build_update_response(
            current_version=current_version,
            latest_version=None,
            auto_enabled=False,
            skipped_version=skipped_version,
        )

    cache_path = app_paths.get_data_dir() / UPDATE_CACHE_FILENAME
    if not force:
        cached = _read_update_cache(cache_path, repo)
        if cached is not None:
            return _build_update_response(
                current_version=current_version,
                latest_version=cached.get("latest_version"),
                auto_enabled=auto_enabled,
                skipped_version=skipped_version,
                release_url=_validate_release_url(cached.get("release_url"), repo),
                release_notes=str(cached.get("release_notes") or ""),
                published_at=cached.get("published_at"),
                checked_at=cached.get("checked_at"),
                cached=True,
                error=None,
            )

    api_url = f"https://api.github.com/repos/{repo}/releases/latest"
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": f"IndianStockTerminal/{current_version}",
    }
    try:
        resp = requests.get(api_url, headers=headers, timeout=5)
    except Exception as exc:
        logger.debug("GitHub update check failed: %s", exc)
        return _build_update_response(
            current_version=current_version,
            latest_version=None,
            auto_enabled=auto_enabled,
            skipped_version=skipped_version,
            error=f"Update check unavailable: {sanitize_log_text(str(exc))}",
        )

    if getattr(resp, "status_code", 0) != 200:
        status = getattr(resp, "status_code", "unknown")
        return _build_update_response(
            current_version=current_version,
            latest_version=None,
            auto_enabled=auto_enabled,
            skipped_version=skipped_version,
            error=f"GitHub Releases returned HTTP {status}",
        )

    try:
        payload = resp.json()
        if not isinstance(payload, dict):
            raise ValueError("expected JSON object")
    except Exception as exc:
        return _build_update_response(
            current_version=current_version,
            latest_version=None,
            auto_enabled=auto_enabled,
            skipped_version=skipped_version,
            error=f"Invalid GitHub release payload: {exc}",
        )

    latest_version = str(payload.get("tag_name") or "").strip().lstrip("vV")
    release_url = _validate_release_url(payload.get("html_url"), repo)
    release_notes = str(payload.get("body") or "")[:1000]
    published_at = payload.get("published_at")
    checked_at = datetime.now(timezone.utc).isoformat()

    cache_record = {
        "github_repo": repo,
        "latest_version": latest_version,
        "release_url": release_url,
        "release_notes": release_notes,
        "published_at": published_at,
        "checked_at": checked_at,
        "checked_ts": time.time(),
    }
    try:
        _atomic_write_json(cache_path, cache_record)
    except Exception as exc:
        logger.debug("Unable to persist update check cache: %s", exc)

    return _build_update_response(
        current_version=current_version,
        latest_version=latest_version,
        auto_enabled=auto_enabled,
        skipped_version=skipped_version,
        release_url=release_url,
        release_notes=release_notes,
        published_at=published_at,
        checked_at=checked_at,
        cached=False,
        error=None,
    )


def get_mcp_launch_spec() -> Dict[str, Any]:
    """Return command and args for running the local stdio MCP server on this platform."""
    if getattr(sys, "frozen", False):
        exe_dir = Path(sys.executable).resolve().parent
        mcp_bin = (
            "IndianStockTerminal-mcp.exe"
            if sys.platform == "win32"
            else "IndianStockTerminal-mcp"
        )
        candidate = exe_dir / mcp_bin
        if not candidate.exists():
            candidate = app_paths.get_bundle_path(mcp_bin)
        return {
            "mcp_command": str(candidate),
            "mcp_args": [],
        }

    mcp_script = app_paths.get_bundle_path("mcp_server.py")
    if not mcp_script.exists():
        mcp_script = Path(__file__).resolve().parent / "mcp_server.py"
    return {
        "mcp_command": sys.executable,
        "mcp_args": [str(mcp_script)],
    }


def get_system_info() -> Dict[str, Any]:
    """Return runtime metadata, DATA_DIR, and MCP configuration paths for the UI."""
    mcp_spec = get_mcp_launch_spec()
    return {
        "version": get_version(),
        "os": platform.system(),
        "os_release": platform.release(),
        "platform": sys.platform,
        "arch": platform.machine(),
        "python_version": platform.python_version(),
        "frozen": bool(getattr(sys, "frozen", False)),
        "data_dir": str(app_paths.get_data_dir()),
        "log_path": str(get_log_file_path()),
        "github_repo": get_github_repo(),
        "mcp_command": mcp_spec["mcp_command"],
        "mcp_args": mcp_spec["mcp_args"],
    }


def _read_log_tail(log_path: Path, tail_lines: int = 80) -> str:
    """Read and sanitize the tail of terminal.log without loading unbounded files."""
    if not log_path.exists():
        return ""
    try:
        with log_path.open("r", encoding="utf-8", errors="replace") as fh:
            lines = fh.readlines()
        tail = "".join(lines[-max(1, min(tail_lines, 200)):])
        if len(tail) > 8000:
            tail = tail[-8000:]
        return sanitize_log_text(tail)
    except OSError as exc:
        return f"Unable to read log file: {sanitize_log_text(str(exc))}"


def get_diagnostics_bundle(tail_lines: int = 80) -> Dict[str, Any]:
    """Build a username-sanitized crash diagnostics bundle and pre-filled GitHub Issue URL."""
    version = get_version()
    os_name = platform.system()
    os_release = platform.release()
    arch = platform.machine()
    python_ver = platform.python_version()
    frozen = bool(getattr(sys, "frozen", False))
    repo = get_github_repo()

    log_path = get_log_file_path()
    sanitized_tail = _read_log_tail(log_path, tail_lines=tail_lines)
    crash_marker = get_crash_marker()

    summary_lines = [
        f"App Version: {version}",
        f"OS: {os_name} {os_release} ({arch})",
        f"Python: {python_ver} (frozen={frozen})",
    ]
    if crash_marker:
        summary_lines.extend(
            [
                "",
                "Recent Crash Marker:",
                f"Time: {crash_marker.get('timestamp')}",
                f"Context: {crash_marker.get('context')}",
                f"Error: {crash_marker.get('error_type')}: {crash_marker.get('message')}",
                "Traceback:",
                crash_marker.get("traceback") or "(none)",
            ]
        )

    header_text = sanitize_log_text("\n".join(summary_lines))
    if sanitized_tail:
        diagnostics_text = sanitize_log_text(f"{header_text}\n\nRecent Log Tail:\n{sanitized_tail}")
    else:
        diagnostics_text = header_text

    issue_title = (
        f"[Bug] {crash_marker.get('error_type')}: {crash_marker.get('message', '')[:60]}"
        if crash_marker
        else f"[Issue] Indian Stock Terminal v{version} ({os_name} {arch})"
    )
    issue_body_prefix = (
        "### Describe the issue\n"
        "<!-- Please describe what you were doing when the issue occurred -->\n\n"
        "### Diagnostics (auto-sanitized)\n"
        "```\n"
    )
    max_body_diag = 4500
    tail_header = "\n\nRecent Log Tail:\n"
    remaining = max_body_diag - len(header_text) - len(tail_header)
    if sanitized_tail and remaining > 0:
        if len(sanitized_tail) > remaining:
            marker = "...(truncated)...\n"
            if remaining > len(marker) + 20:
                tail_for_url = marker + sanitized_tail[-(remaining - len(marker)):]
            else:
                tail_for_url = sanitized_tail[-remaining:]
        else:
            tail_for_url = sanitized_tail
        body_diag = f"{header_text}{tail_header}{tail_for_url}"
    else:
        body_diag = header_text[:max_body_diag]
    issue_body = f"{issue_body_prefix}{body_diag}\n```\n"
    issue_query = urlencode({"title": issue_title, "body": issue_body})
    github_issue_url = f"https://github.com/{repo}/issues/new?{issue_query}"

    return {
        "version": version,
        "os": os_name,
        "os_release": os_release,
        "arch": arch,
        "python_version": python_ver,
        "frozen": frozen,
        "data_dir": sanitize_log_text(str(app_paths.get_data_dir())),
        "log_path": sanitize_log_text(str(log_path)),
        "has_recent_crash": crash_marker is not None,
        "crash_marker": crash_marker,
        "log_tail": sanitized_tail,
        "diagnostics_text": diagnostics_text,
        "github_issue_url": github_issue_url,
    }

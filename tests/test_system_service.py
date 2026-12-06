import importlib
import json
import logging
import sys
import time
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _reload_system_modules():
    import app_paths
    import user_prefs
    import system_service

    importlib.reload(app_paths)
    importlib.reload(user_prefs)
    importlib.reload(system_service)
    return app_paths, user_prefs, system_service


def test_get_version_reads_version_file(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, _, system_service = _reload_system_modules()
    assert system_service.get_version() == "1.0.0"


def test_sanitize_log_redacts_usernames(tmp_path, monkeypatch):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, _, system_service = _reload_system_modules()

    raw = (
        'File "/Users/dipesh/app/main.py" and '
        'C:\\Users\\dipesh\\AppData\\Local and '
        'C:\\\\Users\\\\dipesh\\\\db.sqlite and '
        '/home/alice/.local/share/IndianStockTerminal/data and '
        'D:/Users/bob/Desktop/file.py'
    )
    cleaned = system_service.sanitize_log_text(raw)
    assert "dipesh" not in cleaned
    assert "alice" not in cleaned
    assert "bob" not in cleaned
    assert "<USER>" in cleaned
    assert "main.py" in cleaned


def test_update_check_offline_graceful(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, _, system_service = _reload_system_modules()
    monkeypatch.setattr(
        "requests.get",
        lambda *a, **kw: (_ for _ in ()).throw(ConnectionError("offline")),
    )

    res = system_service.check_github_update(force=True)
    assert res["update_available"] is False
    assert res["current_version"] == "1.0.0"
    assert res["error"]


def test_update_check_403_rate_limit_graceful(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, _, system_service = _reload_system_modules()

    class Fake403Response:
        status_code = 403
        text = "API rate limit exceeded"

        def json(self):
            return {"message": "API rate limit exceeded"}

    monkeypatch.setattr("requests.get", lambda *a, **kw: Fake403Response())

    res = system_service.check_github_update(force=True)
    assert res["update_available"] is False
    assert "403" in str(res["error"])


def test_update_check_24h_cache_and_force_refresh(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, _, system_service = _reload_system_modules()

    calls = []

    class Fake200Response:
        status_code = 200

        def json(self):
            return {
                "tag_name": "v1.2.0",
                "html_url": "https://github.com/example/repo/releases/tag/v1.2.0",
                "body": "Bug fixes and MCP improvements",
                "published_at": "2026-12-06T00:00:00Z",
            }

    def fake_get(url, **kwargs):
        calls.append(url)
        return Fake200Response()

    monkeypatch.setattr("requests.get", fake_get)

    first = system_service.check_github_update(force=False)
    assert first["update_available"] is True
    assert first["latest_version"] == "1.2.0"
    assert first["cached"] is False
    assert len(calls) == 1

    second = system_service.check_github_update(force=False)
    assert second["update_available"] is True
    assert second["latest_version"] == "1.2.0"
    assert second["cached"] is True
    assert len(calls) == 1

    forced = system_service.check_github_update(force=True)
    assert forced["update_available"] is True
    assert forced["cached"] is False
    assert len(calls) == 2

    # Simulate stale (>24h) cache timestamp
    cache_file = tmp_path / "update_check_cache.json"
    cache_data = json.loads(cache_file.read_text(encoding="utf-8"))
    cache_data["checked_ts"] = time.time() - (25 * 3600)
    cache_file.write_text(json.dumps(cache_data), encoding="utf-8")

    expired = system_service.check_github_update(force=False)
    assert expired["cached"] is False
    assert len(calls) == 3


def test_update_check_respects_skipped_version_and_auto_check_prefs(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, user_prefs, system_service = _reload_system_modules()

    calls = []

    class Fake200Response:
        status_code = 200

        def json(self):
            return {
                "tag_name": "v1.2.0",
                "html_url": "https://github.com/example/repo/releases/tag/v1.2.0",
                "body": "Release notes",
            }

    monkeypatch.setattr("requests.get", lambda url, **kw: (calls.append(url), Fake200Response())[1])

    user_prefs.save_prefs({"skipped_version": "1.2.0"})
    res_skipped = system_service.check_github_update(force=False)
    assert res_skipped["latest_version"] == "1.2.0"
    assert res_skipped["skipped"] is True
    assert res_skipped["update_available"] is False
    assert len(calls) == 1

    user_prefs.save_prefs({"auto_check_updates": False, "skipped_version": ""})
    res_disabled = system_service.check_github_update(force=False)
    assert res_disabled["update_available"] is False
    assert res_disabled["auto_check_enabled"] is False
    assert len(calls) == 1  # No network call when auto_check_updates is False

    res_manual = system_service.check_github_update(force=True)
    assert res_manual["update_available"] is True
    assert len(calls) == 2


def test_logging_and_diagnostics_bundle_sanitized(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, _, system_service = _reload_system_modules()

    handler = system_service.configure_file_logging()
    try:
        test_logger = logging.getLogger("test_diagnostics")
        test_logger.error('Failed opening "/Users/secretperson/project/main.py"')

        try:
            raise RuntimeError("Crash in C:\\Users\\secretperson\\AppData\\Local\\app.db")
        except RuntimeError as exc:
            system_service.record_crash(exc, context="GET /api/crash-test")

        bundle = system_service.get_diagnostics_bundle()
        assert bundle["version"] == "1.0.0"
        assert bundle["os"]
        assert bundle["arch"]
        assert bundle["has_recent_crash"] is True
        assert bundle["crash_marker"] is not None
        assert "secretperson" not in bundle["log_tail"]
        assert "secretperson" not in bundle["diagnostics_text"]
        assert "secretperson" not in bundle["github_issue_url"]
        assert "secretperson" not in bundle["crash_marker"]["message"]
        assert "secretperson" not in bundle["crash_marker"]["traceback"]
        assert bundle["github_issue_url"].startswith("https://github.com/")
        assert "/issues/new" in bundle["github_issue_url"]
        assert (tmp_path / "logs" / "terminal.log").exists()

        assert system_service.clear_crash_marker() is True
        bundle_after = system_service.get_diagnostics_bundle()
        assert bundle_after["has_recent_crash"] is False
        assert bundle_after["crash_marker"] is None
    finally:
        logging.getLogger().removeHandler(handler)
        handler.close()


def test_system_api_endpoints_and_global_exception_logger(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, user_prefs, system_service = _reload_system_modules()
    import db
    import market_data_engine
    import sync_pipeline
    import main

    importlib.reload(db)
    importlib.reload(market_data_engine)
    importlib.reload(sync_pipeline)
    importlib.reload(main)

    class Fake200Response:
        status_code = 200

        def json(self):
            return {
                "tag_name": "v1.3.0",
                "html_url": "https://github.com/example/repo/releases/tag/v1.3.0",
                "body": "New release",
            }

    monkeypatch.setattr("requests.get", lambda *a, **kw: Fake200Response())

    @main.app.get("/api/_test_unhandled_crash")
    def _boom():
        raise RuntimeError("Unhandled boom at /Users/crashuser/secret.py")

    with patch.object(sync_pipeline, "start_bootstrap_async", return_value=True), \
         patch.object(main, "refresh_exchange_universe_snapshot", return_value=None), \
         patch.object(market_data_engine, "reconcile_market_data_if_needed", return_value=None):
        with TestClient(main.app, raise_server_exceptions=False) as client:
            info_resp = client.get("/api/system/info")
            assert info_resp.status_code == 200
            info = info_resp.json()
            assert info["version"] == "1.0.0"
            assert info["os"]
            assert info["arch"]
            assert info["data_dir"] == str(tmp_path)
            assert info["mcp_command"]
            assert isinstance(info["mcp_args"], list)

            prefs_get = client.get("/api/system/prefs")
            assert prefs_get.status_code == 200
            assert prefs_get.json()["disclaimer_accepted"] is False

            prefs_post = client.post(
                "/api/system/prefs",
                json={"disclaimer_accepted": True, "skipped_version": "1.3.0"},
            )
            assert prefs_post.status_code == 200
            assert prefs_post.json()["disclaimer_accepted"] is True
            assert prefs_post.json()["skipped_version"] == "1.3.0"

            upd_resp = client.get("/api/system/update-check")
            assert upd_resp.status_code == 200
            upd = upd_resp.json()
            assert upd["latest_version"] == "1.3.0"
            assert upd["skipped"] is True
            assert upd["update_available"] is False

            crash_resp = client.get("/api/_test_unhandled_crash")
            assert crash_resp.status_code == 500
            assert crash_resp.json()["diagnostics_available"] is True

            diag_resp = client.get("/api/system/diagnostics")
            assert diag_resp.status_code == 200
            diag = diag_resp.json()
            assert diag["has_recent_crash"] is True
            assert "crashuser" not in diag["diagnostics_text"]
            assert "crashuser" not in diag["log_tail"]
            assert "crashuser" not in diag["crash_marker"]["message"]

            ack_resp = client.post("/api/system/diagnostics/ack")
            assert ack_resp.status_code == 200
            assert ack_resp.json()["cleared"] is True

            diag_after = client.get("/api/system/diagnostics").json()
            assert diag_after["has_recent_crash"] is False


def test_update_check_non_dict_200_json_graceful(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, _, system_service = _reload_system_modules()

    for bad_payload in ([], None, "unexpected string"):
        class FakeNonDict200Response:
            status_code = 200

            def json(self, _p=bad_payload):
                return _p

        monkeypatch.setattr("requests.get", lambda *a, **kw: FakeNonDict200Response())
        res = system_service.check_github_update(force=True)
        assert res["update_available"] is False
        assert res["error"]


def test_diagnostics_url_preserves_header_and_crash_when_log_is_large(monkeypatch, tmp_path):
    from urllib.parse import parse_qs, urlparse

    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, _, system_service = _reload_system_modules()

    log_path = tmp_path / "logs" / "terminal.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    # Write >6,500 chars of log lines so URL body must truncate the log tail
    large_lines = [f"2026-12-06 12:00:{i % 60:02d} [INFO] worker: line {i:04d} " + ("x" * 100) + "\n" for i in range(60)]
    log_path.write_text("".join(large_lines), encoding="utf-8")

    try:
        raise ValueError("Critical startup failure")
    except ValueError as exc:
        system_service.record_crash(exc, context="startup")

    bundle = system_service.get_diagnostics_bundle()
    parsed = urlparse(bundle["github_issue_url"])
    body = parse_qs(parsed.query)["body"][0]

    assert "App Version: 1.0.0" in body
    assert "OS:" in body
    assert "Python:" in body
    assert "Recent Crash Marker:" in body
    assert "Critical startup failure" in body
    assert "Recent Log Tail:" in body
    assert len(body) < 4800


def test_sanitize_log_redacts_whitespace_username_home(monkeypatch, tmp_path):
    from pathlib import PureWindowsPath

    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, _, system_service = _reload_system_modules()

    monkeypatch.setattr(Path, "home", classmethod(lambda cls: Path("/Users/alice smith")))
    monkeypatch.setattr(system_service.getpass, "getuser", lambda: "alice smith")

    unix_raw = 'File "/Users/alice smith/app/main.py" USER=alice smith'
    unix_cleaned = system_service.sanitize_log_text(unix_raw)
    assert "alice" not in unix_cleaned.lower()
    assert "smith" not in unix_cleaned.lower()
    assert "<HOME>/app/main.py" in unix_cleaned

    monkeypatch.setattr(
        Path,
        "home",
        classmethod(lambda cls: PureWindowsPath(r"C:\Users\alice smith")),
    )
    win_raw = (
        r'Open C:\Users\alice smith\AppData\Local\terminal.db '
        r'and C:\\Users\\alice smith\\db.sqlite '
        'and C:/Users/alice smith/file.py'
    )
    win_cleaned = system_service.sanitize_log_text(win_raw)
    assert "alice" not in win_cleaned.lower()
    assert "smith" not in win_cleaned.lower()
    assert win_cleaned.count("<HOME>") == 3


def test_update_check_rejects_non_https_release_url(monkeypatch, tmp_path):
    monkeypatch.setenv("IST_DATA_DIR", str(tmp_path))
    _, _, system_service = _reload_system_modules()

    expected_fallback = f"https://github.com/{system_service.get_github_repo()}/releases/latest"

    for bad_url in ("javascript:alert(1)", "http://evil.example/release", "", None, 12345):
        class FakeBadUrlResponse:
            status_code = 200

            def json(self, _u=bad_url):
                return {
                    "tag_name": "v2.0.0",
                    "html_url": _u,
                    "body": "Release notes",
                }

        monkeypatch.setattr("requests.get", lambda *a, **kw: FakeBadUrlResponse())
        res = system_service.check_github_update(force=True)
        assert res["update_available"] is True
        assert res["release_url"] == expected_fallback
        assert res["release_url"].startswith("https://")

    # Also verify cached tampered release_url is sanitized
    cache_path = tmp_path / system_service.UPDATE_CACHE_FILENAME
    cache_data = json.loads(cache_path.read_text(encoding="utf-8"))
    cache_data["release_url"] = "javascript:alert(1)"
    cache_path.write_text(json.dumps(cache_data), encoding="utf-8")

    cached_res = system_service.check_github_update(force=False)
    assert cached_res["cached"] is True
    assert cached_res["release_url"] == expected_fallback
    assert cached_res["release_url"].startswith("https://")


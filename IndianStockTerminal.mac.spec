# -*- mode: python ; coding: utf-8 -*-
import os
import subprocess
from pathlib import Path
from PyInstaller.utils.hooks import collect_all

_VERSION_FILE = Path('VERSION')
APP_VERSION = (
    _VERSION_FILE.read_text(encoding='utf-8').strip()
    if _VERSION_FILE.exists()
    else '1.0.0'
) or '1.0.0'

_EXCLUDED_DATA_NAMES = {
    'portfolios.json',
    'watchlists.json',
    'screener_cache.json',
}


def _is_excluded_data(dest_name: str, src_name: str) -> bool:
    for candidate in (dest_name, src_name):
        name = os.path.basename(str(candidate)).lower()
        if name.endswith('.db') or name.endswith('.db-shm') or name.endswith('.db-wal'):
            return True
        if name in _EXCLUDED_DATA_NAMES:
            return True
    return False


def _filter_datas(toc):
    return [entry for entry in toc if not _is_excluded_data(entry[0], entry[1])]


datas = [
    ('static', 'static'),
    ('VERSION', '.'),
]

for ref_file in (
    'ind_nifty500list.csv',
    'ind_nifty100list.csv',
    'ind_niftymidcap100list.csv',
    'nse_master.json',
    'sme_fundamentals.json',
):
    if os.path.exists(ref_file):
        datas.append((ref_file, '.'))

hiddenimports = [
    'uvicorn',
    'uvicorn.logging',
    'uvicorn.loops',
    'uvicorn.loops.auto',
    'uvicorn.protocols',
    'uvicorn.protocols.http',
    'uvicorn.protocols.http.auto',
    'uvicorn.protocols.websockets',
    'uvicorn.protocols.websockets.auto',
    'uvicorn.lifespan',
    'uvicorn.lifespan.on',
    'curl_cffi',
    'curl_cffi.requests',
    'sqlite3',
    'zoneinfo',
    'mcp',
    'mcp.server',
    'mcp.server.fastmcp',
    'mcp.server.stdio',
    'mcp.types',
    'main',
    'run',
    'mcp_server',
    'db',
    'app_paths',
    'system_service',
    'user_prefs',
    'results_service',
    'rsi_service',
    'atlas_service',
    'deals_service',
    'breadth_service',
    'quant_service',
    'quote_service',
    'search_service',
    'filings_service',
    'watchlist_service',
    'portfolio_service',
    'convergence_service',
    'data_service',
    'market_data_engine',
    'overview_visuals_service',
    'index_service',
    'housekeeping_service',
    'shareholding_service',
    'sync_pipeline',
    'formatter',
    'peer_data',
    'aliases',
]

binaries = []

for pkg in ('curl_cffi', 'yfinance', 'fastapi', 'uvicorn', 'pydantic', 'mcp'):
    try:
        pkg_datas, pkg_binaries, pkg_hidden = collect_all(pkg)
        datas += pkg_datas
        binaries += pkg_binaries
        hiddenimports += pkg_hidden
    except Exception:
        pass

_EXCLUDES = [
    'tkinter',
    'matplotlib',
    'notebook',
    'PIL',
    'Pillow',
    'pdfplumber',
    'pypdfium2',
    'lxml',
    'jiter',
    'pymupdf',
    'fitz',
    'webview',
    'pywebview',
    'objc',
    'PyObjCTools',
    'WebKit',
    'Cocoa',
    'AppKit',
    'Foundation',
]

a_ui = Analysis(
    ['run.py'],
    pathex=['.'],
    binaries=binaries,
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=_EXCLUDES,
    noarchive=False,
    optimize=0,
)

a_mcp = Analysis(
    ['mcp_server.py'],
    pathex=['.'],
    binaries=binaries,
    datas=[],
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=_EXCLUDES,
    noarchive=False,
    optimize=0,
)


def _is_arm64(fpath: str) -> bool:
    try:
        if not os.path.exists(fpath):
            return True
        out = subprocess.check_output(['lipo', '-archs', fpath], text=True).strip().split()
        return 'arm64' in out
    except Exception:
        return True


# Enforce Apple Silicon arm64-only binaries and exclude runtime DB/personal files
a_ui.binaries = [b for b in a_ui.binaries if _is_arm64(b[1])]
a_mcp.binaries = [b for b in a_mcp.binaries if _is_arm64(b[1])]
a_ui.datas = _filter_datas(a_ui.datas)
a_mcp.datas = _filter_datas(a_mcp.datas)

_APP_ICON = 'static/icon.icns' if os.path.exists('static/icon.icns') else None

pyz_ui = PYZ(a_ui.pure)
exe_ui = EXE(
    pyz_ui,
    a_ui.scripts,
    [],
    exclude_binaries=True,
    name='IndianStockTerminal',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch='arm64',
    codesign_identity=None,
    entitlements_file=None,
    icon=_APP_ICON,
)

pyz_mcp = PYZ(a_mcp.pure)
exe_mcp = EXE(
    pyz_mcp,
    a_mcp.scripts,
    [],
    exclude_binaries=True,
    name='IndianStockTerminal-mcp',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=True,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch='arm64',
    codesign_identity=None,
    entitlements_file=None,
)

coll = COLLECT(
    exe_ui,
    a_ui.binaries,
    a_ui.datas,
    exe_mcp,
    a_mcp.binaries,
    a_mcp.datas,
    strip=False,
    upx=False,
    upx_exclude=[],
    name='IndianStockTerminal',
)

app = BUNDLE(
    coll,
    name='Indian Stock Terminal.app',
    icon=_APP_ICON,
    bundle_identifier='com.indianstock.terminal',
    version=APP_VERSION,
    info_plist={
        'CFBundleShortVersionString': APP_VERSION,
        'CFBundleVersion': APP_VERSION,
        'NSHighResolutionCapable': 'True',
        'LSBackgroundOnly': 'False',
        'LSUIElement': 'False',
    },
)

# Indian Stock Terminal — macOS Setup & Run Guide

An institutional-grade, zero-cloud, 100% free open-source Indian Stock Terminal app running locally on your Mac.

---

## ⚡ Quick Start (1-Click Run)

1. Open your Mac Terminal (`Terminal.app` or `iTerm`).
2. Navigate into the unzipped folder:
   ```bash
   cd /path/to/indian_stock_terminal_app
   ```
3. Run the launch script:
   ```bash
   ./start_mac.sh
   ```
   *This automatically sets up a clean Python virtual environment, installs dependencies from `requirements.txt`, boots the server on port 8000, and opens your default browser at `http://localhost:8000`.*

---

## 🛠️ Manual Step-by-Step Setup (Alternative)

If you prefer to run it manually without the script:

### Step 1: Prerequisites
Ensure Python 3.10, 3.11, or 3.12 is installed on your Mac:
```bash
python3 --version
```
*(If Python is not installed, install it via Homebrew: `brew install python` or download from [python.org](https://www.python.org/downloads/mac-osx/))*

### Step 2: Create and Activate Virtual Environment
```bash
python3 -m venv venv
source venv/bin/activate
```

### Step 3: Install Required Dependencies
```bash
pip install --upgrade pip
pip install -r requirements.txt
```

### Step 4: Start the Terminal Server
```bash
python3 run.py
```

### Step 5: Open in Browser
Open your browser (Safari, Chrome, Arc, Brave) and go to:
```
http://localhost:8000
```

---

## 📂 Architecture & Data Files Included

- **SQLite WAL Database (`data/terminal.db`):** Pre-seeded with over 5,000+ listed NSE symbols, index constituents (NIFTY 500, NIFTY 100, Midcap), historical EOD bhavcopies, corporate deals (Bulk & Block deals), quarterly results, and fundamental valuation metrics.
- **`results_feed.json`:** Consolidated 847 listed earnings disclosures for the current quarter with Quarter vs Half-Yearly (H1) alignment and PEAD scoring.
- **Frontend (`static/`):** Native ES modules with Tailwind CSS and Lucide icons. Zero Node.js, Webpack, or npm build steps required.
- **Deterministic Services (`*_service.py`):**
  - `atlas_service.py`: Market heatmaps, 40W EMA sector distribution, and technical snapshots.
  - `rsi_service.py`: Relative Strength (RS) Quadrant Radar, 14D RSI Hierarchy, and momentum ribbons.
  - `results_service.py`: Full quarterly results extraction, institutional PEAD scoring, and half-yearly alignment.
  - `breadth_service.py`: Advance/decline market breadth, new highs/lows, and sector breadth spreads.
  - `deals_service.py`: Real-time and historical Bulk/Block deals and insider trading filings.

---

## 🛑 Stopping the Server
Press `Ctrl + C` in the Terminal window to cleanly stop the server.

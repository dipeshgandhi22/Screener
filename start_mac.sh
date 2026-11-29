#!/bin/bash
# Indian Stock Terminal - 1-Click Launch Script for macOS

set -e

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
cd "$DIR"

echo "================================================================="
echo "  🚀 INDIAN STOCK TERMINAL (macOS Universal Launcher)"
echo "================================================================="

# Check Python 3
if ! command -v python3 &> /dev/null; then
    echo "❌ Error: Python 3 is not installed or not in PATH."
    echo "Please install Python 3.10+ via https://www.python.org or 'brew install python'"
    exit 1
fi

PY_VER=$(python3 -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')")
echo "✓ Found Python $PY_VER"

# Create / activate virtual environment
if [ ! -d "venv" ]; then
    echo "📦 Creating virtual environment (venv)..."
    python3 -m venv venv
fi

echo "✓ Activating virtual environment..."
source venv/bin/activate

echo "📦 Verifying and installing dependencies..."
pip install --upgrade pip --quiet
pip install -r requirements.txt --quiet

echo "================================================================="
echo "  🌐 Starting terminal web server on: http://localhost:8000"
echo "  Press Ctrl+C to stop."
echo "================================================================="

# Automatically open browser on Mac after server boots
if command -v open &> /dev/null; then
    (sleep 2 && open "http://localhost:8000") &
fi

python3 run.py

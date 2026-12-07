"""Single-command entry point for WB FBS Stocks Sync service."""

from __future__ import annotations

import sys
from pathlib import Path

# Allow running `python run.py` directly without installing the package
SRC_DIR = Path(__file__).resolve().parent / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from wb_stocks_service.cli import main

if __name__ == "__main__":
    raise SystemExit(main())

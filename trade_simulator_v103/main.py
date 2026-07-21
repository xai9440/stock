"""v1.03 modular backtest entry point.

Purpose:
- Supports package mode: `python -m trade_simulator_v103.main`
- Supports script mode: `python main.py` (with current directory set to trade_simulator_v103)

Entry behavior:
- Handles import paths automatically.
- Switches the working directory to Stock_simulator so relative data/ paths match historical scripts.
"""

import os
import sys
from pathlib import Path

if __package__ in (None, ""):
    # Script mode: when main.py is run directly, __package__ is empty and the package search path must be added manually.
    pkg_parent = Path(__file__).resolve().parent.parent
    if str(pkg_parent) not in sys.path:
        sys.path.insert(0, str(pkg_parent))

    # Use Stock_simulator as the working directory so relative paths in sweep/config remain valid.
    os.chdir(pkg_parent)

    # Use package-qualified import so relative imports inside sweep.py work correctly.
    from trade_simulator_v103.sweep import run_grid
else:
    # Package mode: use standard relative import.
    from .sweep import run_grid


if __name__ == "__main__":
    # Run the parameter grid backtest by default; switch to run_symbol for a single-symbol run.
    run_grid(None)
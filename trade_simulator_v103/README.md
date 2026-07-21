# trade_simulator_v103 Usage Guide

## 1. Project Overview

`trade_simulator_v103` is a modular trading backtest version split out from the v1.02 single-file script. Its goals are:

- Preserve the original trading logic and output behavior.
- Improve code maintainability by separating configuration, engine, utilities, and sweep layers.
- Support parameter-grid backtests (sweeps) and single-symbol runs.

The current default entry point is `main.py`, which runs `run_grid(None)` by default.

## 2. Directory Structure

```text
trade_simulator_v103/
├─ main.py         # Entry script (supports script mode and package mode)
├─ config.py       # Default config plus symbol/strategy resolution
├─ engine.py       # Core backtest engine (state machine, fills, annotated output)
├─ sweep.py        # Grid parameter combinations and batch runs
├─ utils.py        # Shared utility functions (time, JSON, random, math)
├─ data/           # Input market CSV files (optional local copy)
└─ sweep_outputs/  # Backtest output directory
```

## 3. Runtime Environment

- Python 3.10+ (recommended to match the current project environment)
- Dependency:
  - `pandas`

Installation example:

```powershell
pip install pandas
```

## 4. Quick Start

### 4.1 Recommended Method (Run Directly From the Current Directory)

```powershell
cd C:\acjsnb\pfin\Stock_simulator\trade_simulator_v102
python main.py
```

`main.py` automatically:

- Fixes import paths to avoid relative-import errors.
- Switches the working directory to `Stock_simulator`.
- Runs the sweep and writes results to `sweep_outputs/`.

### 4.2 Package Mode

```powershell
cd C:\acjsnb\pfin\Stock_simulator
python -m trade_simulator_v102.main
```

## 5. Input Data Requirements

In the default configuration, `symbols.qqq.csv_folder = "data"`, so the simulator reads `Stock_simulator/data/*.csv`.

CSV files must contain at least the following columns. Column names are automatically normalized to lowercase:

- `america/new_york`
- `open`
- `high`
- `low`
- `close`
- `volume`

If any required column is missing, the simulator raises a `Missing required columns` error.

## 6. Output Files

Output is written to `sweep_outputs/` by default. Common files are:

- `YYYY-MM-DD_<SYMBOL>_resolved_params_<combo_id>.json`
  - Parameter snapshot for this combo, including the random seed.
- `YYYY-MM-DD_<SYMBOL>_<combo_id>_annotated_trades.csv`
  - Row-level annotated trading result, with one row per market data point.
  - The final row has `event=summary`.
- `YYYY-MM-DD_sweep_results.csv`
  - Aggregated results across all parameter combinations.

## 7. Configuration Guide (`config.py`)

### 7.1 `global`

- Trading hours and cutoff:
  - `market_close_time`
  - `buy_cutoff_minutes`
- History and indicators:
  - `max_history`
  - `slope_short_window`
  - `slope_long_window`
  - `rolling_window_n`
- Fills and penalties:
  - `limit_buy_fill_penalty`
  - `limit_sell_fill_penalty`
  - `sell_timeout_market_slippage`
  - `buy_limit_update_interval_seconds`
- Output controls:
  - `export_annotated_csv`
  - `min_fill_age_seconds`

### 7.2 `strategy_a` / `strategy_b`

Each strategy includes:

- `priority`
- `list_len`
- `hl_diff_threshold`
- `buy_timeout_seconds`
- `sell_timeout_seconds`
- `sell_take_profit`
- `sell_timeout_cooldown_seconds`
- `buy_price_buffer`

### 7.3 `sweep_config`

- `symbol_keys`: list of symbol keys participating in the sweep
- `grid`: dotted-path parameter overrides

Example:

```python
"grid": {
    "strategy_b.buy_timeout_seconds": [20, 30],
    "strategy_b.sell_timeout_seconds": [8, 12],
    "strategy_b.buy_price_buffer": [-0.20, -0.15],
}
```

## 8. Trading Logic Overview

The engine lives in `engine.py`. Core mechanics:

- Single-position model: only one position can be open at a time.
- When flat, multiple strategies calculate signals in parallel and choose the winner by `priority`.
- Pending buy and sell orders both support staged timeout repricing.
- After a sell timeout, the engine force-exits at `market price - slippage` and enters cooldown.
- Each output row includes market data, state, signals, capital, position, and pending-order snapshots.

## 9. FAQ

### 9.1 Relative Import Error

Example error: `ImportError: attempted relative import with no known parent package`

Fix:

- Run with this README's direct method: `python main.py`.
- Or use package mode: `python -m trade_simulator_v102.main`.

### 9.2 Data Directory Not Found

Example error: `FileNotFoundError: No CSV files found in data`

Fix:

- Confirm there are CSV files under `Stock_simulator/data`.
- Or update `config.py -> symbols.<key>.csv_folder`.

## 10. Development Tips

- Prefer changing strategy logic in `engine.py` while keeping output fields compatible.
- Prefer adding new sweep parameters through `sweep_config.grid` dotted paths.
- After each change, run `python main.py` and check:
  - Whether an annotated CSV was generated
  - Whether the `summary` row fields are complete
  - Whether `sweep_results.csv` is readable

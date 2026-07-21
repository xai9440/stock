import copy
import json
from datetime import datetime
from itertools import product
from pathlib import Path

import pandas as pd

from .config import build_default_config, resolve_symbol_config
from .engine import stock_trade_from_csv_extensible_priority_annotated
from .utils import resolve_run_seed, write_resolved_params_snapshot


def safe_name(s):
    """Convert a string into a filename-safe form."""
    illegal_chars = '<>:"/\\|?*'
    for c in illegal_chars:
        s = s.replace(c, "_")
    s = s.replace(" ", "_")
    s = s.replace("=", "")
    return s


def ensure_output_dir(config):
    """Create the sweep output directory if it does not already exist.

    Rules:
    - If output_dir is relative, resolve it under the current module directory
      (trade_simulator_v103/output_dir)
    - If output_dir is absolute, use it as-is
    """
    sweep_cfg = (config or {}).get("sweep_config") or {}
    out_dir = sweep_cfg.get("output_dir") or "sweep_outputs"
    p = Path(str(out_dir))
    if not p.is_absolute():
        module_dir = Path(__file__).resolve().parent
        p = module_dir / p
    p.mkdir(parents=True, exist_ok=True)
    return p


def iter_grid_combos(sweep_cfg):
    """Enumerate all parameter combinations using a Cartesian product."""
    grid = (sweep_cfg or {}).get("grid") or {}
    keys = list(grid.keys())
    value_lists = [grid[k] for k in keys]

    if not keys:
        yield {}
        return

    for values in product(*value_lists):
        yield dict(zip(keys, values))


def set_by_path(root, path, value):
    """Write a value into a nested dictionary by dotted path.

    Example: path='strategy_b.buy_timeout_seconds'
    """
    parts = [p.strip() for p in str(path).split(".") if str(p).strip() != ""]
    if not parts:
        raise ValueError(f"Empty override path: {path!r}")

    cur = root
    for p in parts[:-1]:
        if p not in cur or not isinstance(cur[p], dict):
            cur[p] = {}
        cur = cur[p]
    cur[parts[-1]] = value


def apply_grid_overrides(config, combo):
    """Apply one parameter combination as overrides to the config."""
    for path, value in (combo or {}).items():
        # Normalize second-based parameters in case CSV/JSON input converted them to strings.
        if str(path).endswith("_seconds"):
            value = int(value)
        set_by_path(config, path, value)


def combo_to_id(prefix, combo):
    """Encode combination parameters as a stable, readable combo ID for output filenames."""
    if not combo:
        return safe_name(f"{prefix}__default")

    parts = []
    for k in sorted(combo.keys()):
        v = combo[k]
        short_k = (
            str(k)
            .replace("strategy_a.", "a.")
            .replace("strategy_b.", "b.")
            .replace("global.", "g.")
            .replace("symbols.", "sym.")
        )
        parts.append(f"{short_k}={v}")
    return safe_name(prefix + "__" + "__".join(parts))


def read_summary_from_annotated_csv(csv_path):
    """Read the summary JSON stats from the last row of an annotated CSV."""
    df = pd.read_csv(csv_path)
    if df.empty:
        raise ValueError(f"Annotated CSV empty: {csv_path}")
    last = df.iloc[-1]
    if str(last.get("event", "")).strip().lower() != "summary":
        raise ValueError(f"Last row is not summary in: {csv_path}")
    return json.loads(last.get("event_details", "{}"))


def run_symbol(config=None, symbol_key="qqq"):
    """Run one symbol outside grid mode."""
    if config is None:
        config = build_default_config()

    sc = resolve_symbol_config(config, symbol_key)
    write_resolved_params_snapshot(config, symbol_key, combo_id="single")

    return stock_trade_from_csv_extensible_priority_annotated(
        csv_folder=sc["csv_folder"],
        symbol=sc["symbol"],
        capital=sc["initial_capital"],
        export_annotated_csv=bool(config["global"].get("export_annotated_csv", True)),
        annotated_out_path=sc.get("annotated_out_path"),
        config=config,
        symbol_key=symbol_key,
    )


def run_grid(config=None):
    """Run the main grid backtest workflow.

    Core steps:
    1) Read sweep_config
    2) Enumerate symbols and parameter combinations
    3) Generate snapshots, run the engine, and read summaries
    4) Aggregate output into sweep_results.csv
    """
    if config is None:
        config = build_default_config()

    sweep_cfg = config.get("sweep_config") or {}
    out_dir = ensure_output_dir(config)

    symbol_keys = sweep_cfg.get("symbol_keys")
    if not symbol_keys:
        symbol_keys = list((config.get("symbols") or {}).keys())

    prefix = str(sweep_cfg.get("combo_id_prefix") or "combo").strip()
    today = datetime.today().strftime("%Y-%m-%d")

    results = []
    for symbol_key in symbol_keys:
        # base_sc is only used to get the symbol name for output filenames.
        base_sc = resolve_symbol_config(config, symbol_key)
        symbol = base_sc["symbol"]

        for combo in iter_grid_combos(sweep_cfg):
            combo_id = combo_to_id(prefix, combo)

            cfg = copy.deepcopy(config)
            apply_grid_overrides(cfg, combo)

            annotated_path = out_dir / f"{today}_{symbol}_{combo_id}_annotated_trades.csv"
            snapshot_path = out_dir / f"{today}_{symbol}_resolved_params_{combo_id}.json"

            # Fix and record the random seed for each combo to support replay and comparison.
            resolve_run_seed(cfg["random_config"])
            write_resolved_params_snapshot(cfg, symbol_key, combo_id=combo_id, out_path=str(snapshot_path))

            sc = resolve_symbol_config(cfg, symbol_key)
            stock_trade_from_csv_extensible_priority_annotated(
                csv_folder=sc["csv_folder"],
                symbol=sc["symbol"],
                capital=sc["initial_capital"],
                export_annotated_csv=bool(cfg["global"].get("export_annotated_csv", True)),
                annotated_out_path=str(annotated_path),
                config=cfg,
                symbol_key=symbol_key,
            )

            summary = read_summary_from_annotated_csv(str(annotated_path))
            results.append(
                {
                    "date": today,
                    "symbol_key": symbol_key,
                    "symbol": symbol,
                    "combo_id": combo_id,
                    **combo,
                    **summary,
                }
            )

    results_df = pd.DataFrame(results)
    results_path = out_dir / f"{today}_sweep_results.csv"
    results_df.to_csv(results_path, index=False, encoding="utf-8")
    print(f"Sweep results saved to: {results_path}")
    return results_df

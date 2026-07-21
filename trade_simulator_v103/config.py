from datetime import time as dtime


def build_default_config():
    """Build the default v1.02 configuration.

    Configuration structure:
    - global: global runtime parameters (time windows, fill details, output behavior)
    - strategy_a / strategy_b: strategy parameter templates
    - sweep_config: grid parameter search configuration
    - random_config: random perturbation configuration (currently mainly used for timeout market-sell slippage)
    - symbols: runtime configuration for each symbol
    """
    return {
        "global": {
            # Trading session and order cutoff controls.
            "market_close_time": dtime(16, 0),
            "buy_cutoff_minutes": 5,

            # History windows and derived metrics.
            "max_history": 400,
            "slope_short_window": 30,
            "slope_long_window": 60,
            "rolling_window_n": 12,

            # Fill detection and execution penalties.
            "limit_buy_fill_penalty": 0.005,
            "limit_sell_fill_penalty": 0.005,
            "sell_timeout_market_slippage": 0.01,
            "buy_limit_update_interval_seconds": 1,

            # Output and diagnostics controls.
            "export_annotated_csv": True,
            "min_fill_age_seconds": 0,
        },
        "strategy_a": {
            # Strategy A is usually the high-priority strategy template.
            "name": "A",
            "priority": 100,
            "list_len": 28,
            "hl_diff_threshold": 0.01,
            "price_ceiling": None,
            "buy_timeout_seconds": 20,
            "sell_timeout_seconds": 30,
            "sell_take_profit": 0.20,
            "sell_timeout_cooldown_seconds": 60,
            "buy_price_buffer": 0.0,
        },
        "strategy_b": {
            # Strategy B is usually the low-priority strategy template.
            "name": "B",
            "priority": 50,
            "list_len": 12,
            "hl_diff_threshold": 0.01,
            "price_ceiling": None,
            "buy_timeout_seconds": 30,
            "sell_timeout_seconds": 12,
            "sell_take_profit": 0.18,
            "sell_timeout_cooldown_seconds": 5,
            "buy_price_buffer": -0.15,
        },
        "sweep_config": {
            # grid: keys are dotted paths and values are candidate lists.
            "mode": "grid",
            "output_dir": "sweep_outputs",
            "combo_id_prefix": "tmo",
            "symbol_keys": ["qqq"],
            "grid": {
                "strategy_b.buy_timeout_seconds": [30],
                "strategy_b.sell_timeout_seconds": [12],
                "strategy_b.buy_price_buffer": [-0.15],
            },
        },
        "random_config": {
            # When enabled=False, random perturbation logic falls back to fixed parameters.
            "enabled": False,
            "seed": "auto",
            "resolved_seed": None,
            "variables": {
                "slippage_market_sell": {
                    "distribution": "uniform",
                    "low": 0.002,
                    "high": 0.016,
                    "bind_event": "sell_timeout_market",
                    "emit_name": "slippage_market_sell_used",
                }
            },
        },
        "symbols": {
            # Add more symbol configurations here.
            "qqq": {
                "csv_folder": "trade_simulator_v103/data",
                "symbol": "QQQ",
                "initial_capital": 10000,
                "annotated_out_path": "QQQ_annotated_trades.csv",
                "enabled_strategies": ["b"],
            }
        },
    }


def resolve_symbol_config(config, symbol_key):
    """Resolve and validate the runtime configuration for one symbol."""
    symbols = config.get("symbols") or {}
    if symbol_key not in symbols:
        raise KeyError(
            f"symbol_key not found in config['symbols']: {symbol_key}. "
            f"available={list(symbols.keys())}"
        )

    sc = dict(symbols[symbol_key])
    enabled = sc.get("enabled_strategies", ["a", "b"])
    # Normalize strategy names so later comparison logic stays stable.
    enabled = [str(x).strip().lower() for x in enabled]
    sc["enabled_strategies"] = enabled

    for k in ["csv_folder", "symbol", "initial_capital", "annotated_out_path"]:
        if k not in sc:
            raise KeyError(f"Missing key in config['symbols'][{symbol_key!r}]: {k}")

    return sc


def get_strategies(config, enabled_strategies=None):
    """Return strategy configuration copies by enabled list to avoid mutating the original config."""
    enabled = set([str(x).strip().lower() for x in (enabled_strategies or ["a", "b"])])
    out = []
    if "a" in enabled:
        out.append(dict(config["strategy_a"]))
    if "b" in enabled:
        out.append(dict(config["strategy_b"]))
    return out

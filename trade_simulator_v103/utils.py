import json
import random
import time
from datetime import datetime, timedelta, time as dtime

import pandas as pd


def parse_dt(ts_text):
    """Parse a timestamp string with a ' UTC...' suffix; return None on failure."""
    try:
        return datetime.strptime(str(ts_text).split(" UTC")[0], "%d.%m.%Y %H:%M:%S.%f")
    except Exception:
        return None


def require_columns(df, required_cols, *, csv_file=None):
    """Validate that a DataFrame contains the required columns."""
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        src = f" ({csv_file})" if csv_file is not None else ""
        raise ValueError(f"Missing required columns{src}: {missing}. Got columns={list(df.columns)}")


def keep_last_n(items, n):
    """Keep only the last n list items in place."""
    if len(items) > n:
        del items[0 : len(items) - n]


def last_n(items, n):
    """Return the last n list items; return None when the list is too short."""
    if len(items) < n:
        return None
    return items[-n:]


def mid4(price_list):
    """Extract the middle 4 sequence elements for Strategy A pattern checks."""
    n = len(price_list)
    if n < 8:
        return None
    start = (n - 4) // 2
    return price_list[start : start + 4]


def r3(x):
    """Round numeric values to 3 decimals; return None for non-numeric or invalid input."""
    if x is None:
        return None
    try:
        return round(float(x), 3)
    except Exception:
        return None


def json_dumps_lower_keys_round3(d):
    """Convert a dict to a JSON string with lowercase keys and numeric values rounded to 3 decimals."""
    out = {}
    for k, v in (d or {}).items():
        kk = str(k).strip().lower()
        if isinstance(v, (int, float)):
            out[kk] = r3(v)
        else:
            out[kk] = v
    return json.dumps(out, ensure_ascii=False, separators=(",", ":"))


def normalize_snapshot_obj(obj):
    """Recursively normalize a snapshot object for stable persistence and diffs."""
    if isinstance(obj, datetime):
        return obj.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(obj, dtime):
        return obj.strftime("%H:%M:%S")
    if isinstance(obj, timedelta):
        return r3(obj.total_seconds())
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            kk = str(k).strip().lower()
            out[kk] = normalize_snapshot_obj(v)
        return out
    if isinstance(obj, list):
        return [normalize_snapshot_obj(x) for x in obj]
    if isinstance(obj, (int, float)):
        return r3(obj)
    return obj


def write_resolved_params_snapshot(config, symbol_key, combo_id="single", out_path=None):
    """Write the current combo's resolved-parameter snapshot JSON."""
    # Local import avoids circular import with config/sweep modules.
    from .config import resolve_symbol_config

    sc = resolve_symbol_config(config, symbol_key)
    snapshot = {
        "combo_id": combo_id,
        "symbol_key": symbol_key,
        "symbol": sc.get("symbol"),
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "global": dict(config.get("global") or {}),
        "random_config": dict(config.get("random_config") or {}),
        "strategies": {},
        "symbol_config": dict(sc),
    }

    for k, v in (config or {}).items():
        # Automatically collect strategy_* configs so new strategies are included in snapshots.
        if str(k).lower().startswith("strategy_"):
            suffix = str(k).split("strategy_", 1)[1].strip().lower()
            snapshot["strategies"][suffix] = dict(v)

    snapshot = normalize_snapshot_obj(snapshot)

    if out_path is None:
        today = datetime.today().strftime("%Y-%m-%d")
        symbol_for_name = str(sc.get("symbol") or symbol_key).strip()
        out_path = f"{today}_{symbol_for_name}_resolved_params_{combo_id}.json"

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(snapshot, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)

    print(f"Resolved params snapshot saved to: {out_path}")
    return out_path


def to_event_details_json(text):
    """Normalize event_details into JSON string format."""
    if text is None:
        return "{}"
    s = str(text).strip()
    if s == "" or s.lower() == "nan":
        return "{}"
    if s.startswith("{") and s.endswith("}"):
        try:
            json.loads(s)
            return s
        except Exception:
            pass
    return json.dumps({"msg": s}, ensure_ascii=False, separators=(",", ":"))


def df_round_numeric_3(df):
    """Round all numeric columns to 3 decimals only before output."""
    df2 = df.copy()
    num_cols = df2.select_dtypes(include="number").columns
    if len(num_cols) > 0:
        df2[num_cols] = df2[num_cols].round(3)
    return df2


def resolve_run_seed(random_cfg):
    """Resolve this run's random seed and write it back to random_cfg['resolved_seed']."""
    seed = (random_cfg or {}).get("seed", None)
    seed_str = str(seed).strip().lower() if seed is not None else ""
    if seed is None or seed_str == "" or seed_str == "auto":
        run_seed = int(time.time_ns() % (2**31 - 1))
    else:
        try:
            run_seed = int(seed)
        except Exception:
            run_seed = int(time.time_ns() % (2**31 - 1))
    random_cfg["resolved_seed"] = run_seed
    return run_seed


def make_rng_for_run(random_cfg):
    """Construct a random number generator from resolved_seed."""
    rs = (random_cfg or {}).get("resolved_seed", None)
    if rs is not None:
        return random.Random(int(rs))
    return random.Random(resolve_run_seed(random_cfg))


def sample_slippage_market_sell(random_cfg, rng):
    """Sample timeout market-sell slippage from random_config."""
    if not (random_cfg or {}).get("enabled", False):
        return None
    var = ((random_cfg or {}).get("variables") or {}).get("slippage_market_sell") or {}
    if str(var.get("distribution", "")).strip().lower() != "uniform":
        return None
    try:
        low = float(var.get("low"))
        high = float(var.get("high"))
    except Exception:
        return None
    if low < 0 or high <= low:
        return None
    return float(rng.uniform(low, high))


def linear_regression_slope(y_values):
    """Calculate linear regression slope b (y = a + b*x) without numpy."""
    n = len(y_values)
    if n < 2:
        return None
    x_mean = (n - 1) / 2.0
    y_mean = sum(y_values) / n
    num = 0.0
    den = 0.0
    for i, y in enumerate(y_values):
        dx = i - x_mean
        dy = y - y_mean
        num += dx * dy
        den += dx * dx
    if den == 0.0:
        return None
    return num / den


def calc_slope(history_prices, window):
    """Calculate slope from the most recent window closing prices."""
    if len(history_prices) < window:
        return None
    segment = history_prices[-window:]
    return linear_regression_slope(segment)


def calc_stage(elapsed_seconds, timeout_seconds):
    """Split timeout progress into dynamic repricing stages 0, 1, and 2."""
    if timeout_seconds <= 0:
        return 0
    one_third = timeout_seconds / 3.0
    two_third = 2.0 * timeout_seconds / 3.0
    if elapsed_seconds > two_third:
        return 2
    if elapsed_seconds > one_third:
        return 1
    return 0


def adjust_buy_buffer(base_buffer, stage):
    """Loosen the buy buffer by stage; later timeout stages are more aggressive."""
    if stage == 2:
        return base_buffer + 0.10
    if stage == 1:
        return base_buffer + 0.05
    return base_buffer


def adjust_sell_tp(base_tp, stage):
    """Lower the sell take-profit target by stage; later timeout stages are more conservative."""
    if stage == 2:
        return base_tp / 10.0
    if stage == 1:
        return base_tp * (2.0 / 10.0)
    return base_tp


def new_buy_state():
    """Create the buy-order state container for one strategy."""
    return {
        "pending_buy": None,
        "params_used": None,
        "stage": 0,
        "last_limit_update_time": None,
    }

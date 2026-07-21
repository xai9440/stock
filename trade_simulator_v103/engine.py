import math
from datetime import datetime, timedelta, time as dtime
from pathlib import Path
from statistics import mean

import pandas as pd

from .config import build_default_config, get_strategies, resolve_symbol_config
from .utils import (
    adjust_buy_buffer,
    adjust_sell_tp,
    calc_slope,
    calc_stage,
    df_round_numeric_3,
    json_dumps_lower_keys_round3,
    keep_last_n,
    last_n,
    make_rng_for_run,
    mid4,
    new_buy_state,
    parse_dt,
    r3,
    require_columns,
    sample_slippage_market_sell,
    to_event_details_json,
)


def buy_signal_for_strategy(params, price, history_all):
    """Calculate the buy signal for one strategy.

    Current implementation:
    - Strategy A: uses the mean relationship of first4/mid4/last4 to detect the pattern
    - Strategy B: uses amplitude plus current position (whether it is the minimum)
    """
    ph = last_n(history_all, params["list_len"])
    if ph is None:
        return False

    min_p = min(ph)
    max_p = max(ph)

    if params["name"] == "A":
        first4 = ph[:4]
        mid4_list = mid4(ph)
        last4_list = ph[-4:]
        if mid4_list is None:
            return False
        return (
            0.00 < (max_p - min_p) <= 100.1
            and mean(last4_list) < mean(mid4_list) < mean(first4)
            and price < 0
        )

    if params["name"] == "B":
        return (0.00 < (max_p - min_p) <= 0.30) and (price == min_p)

    return False


def stock_trade_from_csv_extensible_priority_annotated(
    csv_folder,
    symbol,
    capital,
    MARKET_CLOSE_TIME=dtime(16, 0),
    BUY_CUTOFF_MINUTES=5,
    MAX_HISTORY=400,
    export_annotated_csv=True,
    annotated_out_path=None,
    config=None,
    symbol_key=None,
):
    """Core backtest engine.

    Design characteristics:
    - Single-position model: only one position is allowed at any time.
    - Parallel multi-strategy signals: when flat, strategies compete by priority to create a BUY.
    - Dynamic timeout repricing: BUY and SELL orders both use staged repricing.
    - Row-level annotated output: each market data point emits a state snapshot, with summary appended at the end.
    """
    if config is None:
        config = build_default_config()
    g = config["global"]

    # Random configuration is used for specific events, such as SELL_TIMEOUT_MARKET slippage sampling.
    random_cfg = config.get("random_config") or {}
    rng = make_rng_for_run(random_cfg)

    # Bind global parameters to local variables to improve readability below.
    MARKET_CLOSE_TIME = g["market_close_time"]
    BUY_CUTOFF_MINUTES = g["buy_cutoff_minutes"]
    MAX_HISTORY = g["max_history"]
    slope_short_window = g["slope_short_window"]
    slope_long_window = g["slope_long_window"]
    rolling_window_n = int(g.get("rolling_window_n", 12))
    limit_buy_fill_penalty = g["limit_buy_fill_penalty"]
    limit_sell_fill_penalty = g["limit_sell_fill_penalty"]
    sell_timeout_market_slippage = g["sell_timeout_market_slippage"]
    min_fill_age_seconds = float(g.get("min_fill_age_seconds", 0))
    buy_limit_update_interval_seconds = float(g.get("buy_limit_update_interval_seconds", 1))

    enabled_strategies = ["a", "b"]
    if symbol_key is not None:
        sc = resolve_symbol_config(config, symbol_key)
        enabled_strategies = sc.get("enabled_strategies", ["a", "b"])

    # Sort strategies by descending priority for winner selection and low-priority cancellation.
    strategies = sorted(
        get_strategies(config, enabled_strategies),
        key=lambda x: x["priority"],
        reverse=True,
    )

    # Each strategy maintains an independent buy-order state machine.
    buy_states = {p["name"]: new_buy_state() for p in strategies}
    history_all = []
    rolling_closes = []

    # Single-position fields used by the SELL side.
    position_owner = None
    position_params = None
    held_shares = 0
    entry_price = None
    entry_time = None

    pending_sell = None
    sell_stage = 0
    cooldown_until = None

    mfe = 0.0
    mae = 0.0
    best_price_since_entry = None
    worst_price_since_entry = None

    # Output row buffer, eventually written to the annotated CSV.
    annotated_rows = []

    csv_files = sorted(Path(csv_folder).glob("*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {csv_folder}")

    for csv_file in csv_files:
        # Read each file and normalize column names to lowercase to avoid source-specific CSV differences.
        df = pd.read_csv(csv_file)
        df.columns = [str(c).strip().lower() for c in df.columns]

        required_cols = ["america/new_york", "open", "high", "low", "close", "volume"]
        require_columns(df, required_cols, csv_file=csv_file)

        for _, row in df.iterrows():
            dt = parse_dt(row["america/new_york"])
            if dt is None:
                continue

            try:
                open_price = float(row["open"])
                high_price = float(row["high"])
                low_price = float(row["low"])
                close_price = float(row["close"])
                volume = float(row["volume"])
            except Exception:
                continue

            price = close_price
            hl_diff = high_price - low_price

            # Update global price history and the rolling window.
            history_all.append(price)
            rolling_closes.append(float(close_price))
            if len(rolling_closes) > rolling_window_n:
                rolling_closes.pop(0)

            close_range = None
            rank_position = None
            if len(rolling_closes) >= 1:
                close_range = max(rolling_closes) - min(rolling_closes)
                cur = rolling_closes[-1]
                sorted_vals = sorted(rolling_closes)
                k = sum(1 for x in rolling_closes if x == cur)
                seen = 0
                for i, v in enumerate(sorted_vals, start=1):
                    if v == cur:
                        seen += 1
                        if seen == k:
                            rank_position = i
                            break

            keep_last_n(history_all, MAX_HISTORY)
            slope_short = calc_slope(history_all, slope_short_window)
            slope_long = calc_slope(history_all, slope_long_window)

            # Pre-close order cutoff: no new BUY orders after the cutoff.
            market_close_dt = datetime.combine(dt.date(), MARKET_CLOSE_TIME)
            buy_cutoff_dt = market_close_dt - timedelta(minutes=BUY_CUTOFF_MINUTES)
            too_close_to_close = dt >= buy_cutoff_dt

            cooldown_active = cooldown_until is not None and dt < cooldown_until
            cooldown_remaining_s = (cooldown_until - dt).total_seconds() if cooldown_active else 0.0
            if cooldown_until is not None and dt >= cooldown_until:
                cooldown_until = None
                cooldown_active = False
                cooldown_remaining_s = 0.0

            # Record at most one primary event per row; keep an empty string when there is no event.
            event = ""
            event_details = ""
            slippage_market_sell_used = None

            # Continuously update MFE/MAE diagnostics while a position is open.
            if position_owner is not None and entry_price is not None:
                best_price_since_entry = high_price if best_price_since_entry is None else max(best_price_since_entry, high_price)
                worst_price_since_entry = low_price if worst_price_since_entry is None else min(worst_price_since_entry, low_price)
                mfe = best_price_since_entry - entry_price
                mae = entry_price - worst_price_since_entry

            if position_owner is not None and position_params is not None:
                # ============================
                # Branch 1: currently holding a position -> handle SELL only.
                # ============================
                if pending_sell is None:
                    sell_tp = position_params["sell_take_profit"]
                    sell_price = entry_price + sell_tp
                    pending_sell = (sell_price, held_shares, dt)
                    sell_stage = 0
                    event = "SELL_CREATED"
                    event_details = f"owner={position_owner} qty={held_shares} limit={sell_price:.3f} tp={sell_tp:.3f}"

                # Dynamically adjust the sell target based on timeout progress.
                sell_price, sell_shares, order_time = pending_sell
                elapsed = (dt - order_time).total_seconds()
                new_stage = calc_stage(elapsed, position_params["sell_timeout_seconds"])
                if new_stage != sell_stage:
                    sell_stage = new_stage
                    new_tp = adjust_sell_tp(position_params["sell_take_profit"], sell_stage)
                    new_sell_price = entry_price + new_tp
                    pending_sell = (new_sell_price, sell_shares, order_time)
                    event = "SELL_REPRICE"
                    event_details = f"stage={sell_stage} elapsed={elapsed:.1f}s new_tp={new_tp:.3f} new_limit={new_sell_price:.3f}"

                sell_price, sell_shares, order_time = pending_sell
                # After timeout, force exit at market price plus slippage and enter cooldown.
                if dt - order_time > timedelta(seconds=position_params["sell_timeout_seconds"]):
                    slip_used = sample_slippage_market_sell(random_cfg, rng)
                    if slip_used is None:
                        slip_used = float(sell_timeout_market_slippage)

                    slippage_market_sell_used = slip_used
                    fill_price = float(price) - float(slip_used)
                    proceeds = sell_shares * fill_price
                    capital += proceeds

                    event = "SELL_TIMEOUT_MARKET"
                    event_details = json_dumps_lower_keys_round3(
                        {
                            "owner": position_owner,
                            "qty": sell_shares,
                            "close_price": price,
                            "slippage_market_sell_used": slip_used,
                            "fill_price": fill_price,
                            "mfe": mfe,
                            "mae": mae,
                            "resolved_seed": (random_cfg or {}).get("resolved_seed"),
                        }
                    )

                    cooldown_until = dt + timedelta(seconds=position_params["sell_timeout_cooldown_seconds"])

                    position_owner = None
                    position_params = None
                    held_shares = 0
                    entry_price = None
                    entry_time = None
                    pending_sell = None
                    sell_stage = 0

                    mfe = mae = 0.0
                    best_price_since_entry = None
                    worst_price_since_entry = None

                if pending_sell is not None:
                    # Treat the limit sell as filled when price penetrates and order age meets the threshold.
                    sell_price, sell_shares, order_time = pending_sell
                    sell_age_s = (dt - order_time).total_seconds()
                    if high_price > sell_price + limit_sell_fill_penalty and sell_age_s > min_fill_age_seconds:
                        proceeds = sell_shares * sell_price
                        capital += proceeds

                        event = "SELL_FILLED"
                        event_details = f"owner={position_owner} qty={sell_shares} fill={sell_price:.3f} MFE={mfe:.3f} MAE={mae:.3f}"

                        position_owner = None
                        position_params = None
                        held_shares = 0
                        entry_price = None
                        entry_time = None
                        pending_sell = None
                        sell_stage = 0

                        mfe = mae = 0.0
                        best_price_since_entry = None
                        worst_price_since_entry = None

                winner_name = ""
                signal_map = {}
            else:
                # ============================
                # Branch 2: flat -> maintain pending BUY orders first, then evaluate new signals.
                # ============================
                for p in strategies:
                    name = p["name"]
                    st = buy_states[name]
                    if st["pending_buy"] is None or st["params_used"] is None:
                        continue

                    buy_price, buy_shares, order_time = st["pending_buy"]
                    elapsed = (dt - order_time).total_seconds()
                    timeout_s = st["params_used"]["buy_timeout_seconds"]
                    new_stage = calc_stage(elapsed, timeout_s)

                    if new_stage != st["stage"] and event == "":
                        st["stage"] = new_stage
                        new_buf = adjust_buy_buffer(st["params_used"]["buy_price_buffer"], st["stage"])
                        new_limit = price + new_buf
                        st["pending_buy"] = (new_limit, buy_shares, order_time)
                        event = "BUY_REPRICE"
                        event_details = f"strat={name} stage={st['stage']} elapsed={elapsed:.1f}s new_limit={new_limit:.3f}"

                    interval_s = float(buy_limit_update_interval_seconds)
                    now = dt

                    allow_update = True
                    if interval_s > 0:
                        lut = st.get("last_limit_update_time")
                        if lut is not None:
                            age_since_update = (now - lut).total_seconds()
                            allow_update = age_since_update >= interval_s

                    if allow_update:
                        # When updates are allowed, let the buy limit drift with the current close.
                        new_buf = adjust_buy_buffer(st["params_used"]["buy_price_buffer"], st["stage"])
                        st["pending_buy"] = (price + new_buf, buy_shares, order_time)
                        st["last_limit_update_time"] = now

                    if dt - order_time > timedelta(seconds=timeout_s):
                        st["pending_buy"] = None
                        st["params_used"] = None
                        st["stage"] = 0
                        st["last_limit_update_time"] = None
                        if event == "":
                            event = "BUY_TIMEOUT"
                            event_details = f"strat={name} timeout={timeout_s}s"

                    if st["pending_buy"] is not None:
                        # Treat BUY as filled when price penetrates downward and order age meets the threshold.
                        buy_price, buy_shares, order_time = st["pending_buy"]
                        buy_age_s = (dt - order_time).total_seconds()
                        if low_price < buy_price - limit_buy_fill_penalty and buy_age_s > min_fill_age_seconds:
                            cost = buy_price * buy_shares
                            if cost <= capital:
                                capital -= cost

                                position_owner = name
                                held_shares = buy_shares
                                entry_price = buy_price
                                entry_time = dt
                                position_params = dict(st["params_used"])

                                st["pending_buy"] = None
                                st["params_used"] = None
                                st["stage"] = 0
                                st["last_limit_update_time"] = None

                                best_price_since_entry = high_price
                                worst_price_since_entry = low_price
                                mfe = best_price_since_entry - entry_price
                                mae = entry_price - worst_price_since_entry

                                event = "BUY_FILLED"
                                event_details = f"owner={name} qty={buy_shares} fill={buy_price:.3f} capital={capital:.2f}"
                                break

                # Calculate each strategy's signal and select the winner by priority.
                signal_map = {p["name"]: buy_signal_for_strategy(p, price, history_all) for p in strategies}

                candidates = [p for p in strategies if signal_map[p["name"]]]
                winner = max(candidates, key=lambda x: x["priority"]) if candidates else None
                winner_name = winner["name"] if winner else ""

                if position_owner is None and (not cooldown_active) and (not too_close_to_close) and winner is not None:
                    # If a winner appears, cancel lower-priority pending buy orders first.
                    for p in strategies:
                        if p["name"] == winner_name:
                            continue
                        if p["priority"] < winner["priority"]:
                            st = buy_states[p["name"]]
                            if st["pending_buy"] is not None:
                                st["pending_buy"] = None
                                st["params_used"] = None
                                st["stage"] = 0
                                st["last_limit_update_time"] = None
                                if event == "":
                                    event = "BUY_CANCELLED_BY_HIGHER_PRIORITY"
                                    event_details = f"winner={winner_name} cancelled={p['name']}"

                    stw = buy_states[winner_name]
                    if stw["pending_buy"] is None:
                        # If the winner has no pending order, create a new BUY when thresholds are met.
                        if hl_diff >= winner["hl_diff_threshold"]:
                            ceiling = winner["price_ceiling"]
                            ceiling_ok = True if ceiling is None else price <= ceiling
                            if ceiling_ok and capital > 0:
                                buy_price = price + winner["buy_price_buffer"]
                                buy_shares = max(1, math.floor(capital / buy_price))
                                stw["pending_buy"] = (buy_price, buy_shares, dt)
                                stw["params_used"] = dict(winner)
                                stw["stage"] = 0
                                stw["last_limit_update_time"] = dt
                                if event == "":
                                    event = "BUY_CREATED"
                                    event_details = f"winner={winner_name} qty={buy_shares} limit={buy_price:.3f}"

            # Summarize the current BUY/SELL state snapshot into an annotated row.
            buy_snapshot = {}
            for p in strategies:
                st = buy_states[p["name"]]
                if st["pending_buy"] is None:
                    buy_snapshot[p["name"]] = {"limit": None, "qty": 0, "age_s": None, "stage": 0}
                else:
                    limit, qty, ot = st["pending_buy"]
                    buy_snapshot[p["name"]] = {
                        "limit": float(limit),
                        "qty": int(qty),
                        "age_s": (dt - ot).total_seconds(),
                        "stage": int(st["stage"]),
                    }

            sell_limit = None
            sell_age_s = None
            sell_qty = 0
            if pending_sell is not None:
                sell_limit, sell_qty, ot = pending_sell
                sell_age_s = (dt - ot).total_seconds()

            annotated_rows.append(
                {
                    # Raw market data plus derived metrics.
                    "dt": dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                    "Open": open_price,
                    "High": high_price,
                    "Low": low_price,
                    "Close": close_price,
                    "Volume": volume,
                    "HL_Diff": hl_diff,
                    "close_range": close_range,
                    "rank_position": rank_position,
                    "slope_short": slope_short,
                    "slope_long": slope_long,
                    "winner": winner_name,
                    "signal_A": bool(signal_map.get("A", False)) if isinstance(signal_map, dict) else None,
                    "signal_B": bool(signal_map.get("B", False)) if isinstance(signal_map, dict) else None,
                    "event": event,
                    "event_details": event_details,
                    "slippage_market_sell_used": slippage_market_sell_used,

                    # Capital and position state.
                    "capital": capital,
                    "position_owner": position_owner,
                    "held_shares": held_shares,
                    "entry_price": entry_price,
                    "seconds_in_trade": (dt - entry_time).total_seconds() if entry_time else None,
                    "MFE": mfe if entry_price is not None else None,
                    "MAE": mae if entry_price is not None else None,
                    "pending_sell_limit": sell_limit,
                    "pending_sell_qty": sell_qty,
                    "pending_sell_age_s": sell_age_s,
                    "sell_stage": sell_stage,
                    "cooldown_active": cooldown_active,
                    "cooldown_remaining_s": cooldown_remaining_s,

                    # Per-strategy BUY pending-order snapshots (currently A/B only).
                    "A_buy_limit": buy_snapshot.get("A", {}).get("limit"),
                    "A_buy_qty": buy_snapshot.get("A", {}).get("qty"),
                    "A_buy_age_s": buy_snapshot.get("A", {}).get("age_s"),
                    "A_buy_stage": buy_snapshot.get("A", {}).get("stage"),
                    "B_buy_limit": buy_snapshot.get("B", {}).get("limit"),
                    "B_buy_qty": buy_snapshot.get("B", {}).get("qty"),
                    "B_buy_age_s": buy_snapshot.get("B", {}).get("age_s"),
                    "B_buy_stage": buy_snapshot.get("B", {}).get("stage"),
                }
            )

    if export_annotated_csv:
        # Normalize column names and numeric precision before output to reduce analysis complexity.
        out_df = pd.DataFrame(annotated_rows)
        out_df.columns = [str(c).strip().lower() for c in out_df.columns]
        out_df = df_round_numeric_3(out_df)

        if "event" in out_df.columns:
            out_df["event"] = out_df["event"].astype(str).str.strip().str.lower()
        if "event_details" in out_df.columns:
            out_df["event_details"] = out_df["event_details"].apply(to_event_details_json)

        if annotated_out_path is None:
            today = datetime.today().strftime("%Y-%m-%d")
            annotated_out_path = f"{today}_{symbol}_annotated_trades.csv"

        # Calculate summary stats and append them as the final row.
        data_row_count = int(len(out_df))
        final_capital = None
        if data_row_count > 0 and "capital" in out_df.columns:
            try:
                final_capital = float(out_df.iloc[-1]["capital"])
            except Exception:
                final_capital = None

        buy_filled_count = 0
        sell_filled_count = 0
        sell_timeout_market_count = 0
        if data_row_count > 0 and "event" in out_df.columns:
            ev_series = out_df["event"].astype(str).str.strip()
            buy_filled_count = int((ev_series == "buy_filled").sum())
            sell_filled_count = int((ev_series == "sell_filled").sum())
            sell_timeout_market_count = int((ev_series == "sell_timeout_market").sum())

        summary_event_details = json_dumps_lower_keys_round3(
            {
                "buy_filled_count": buy_filled_count,
                "sell_filled_count": sell_filled_count,
                "sell_timeout_market_count": sell_timeout_market_count,
                "final_capital": final_capital,
                "data_row_count": data_row_count,
            }
        )

        summary_row = {c: None for c in out_df.columns}
        if "event" in summary_row:
            summary_row["event"] = "summary"
        if "event_details" in summary_row:
            summary_row["event_details"] = summary_event_details
        if "capital" in summary_row:
            summary_row["capital"] = r3(final_capital)

        # Write main data first, then append one summary row to avoid DataFrame row-expansion FutureWarning.
        out_df.to_csv(annotated_out_path, index=False, encoding="utf-8")
        pd.DataFrame([summary_row], columns=out_df.columns).to_csv(
            annotated_out_path,
            mode="a",
            header=False,
            index=False,
            encoding="utf-8",
        )
        print(f"Annotated CSV saved to: {annotated_out_path}")

    return annotated_rows

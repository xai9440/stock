#!/usr/bin/env python3
"""live_trade_standalone - standalone single-file Schwab live-trading version.

Combines all live-trading modules (data models, configuration, signals, stages,
utility functions, engine, Schwab data source, Schwab gateway, and CLI) into one directly runnable file.

Usage:
    # Live trading - send real orders through the Schwab API
    python live_trade_standalone.py trade --symbol QQQ

    # Live trading - dry-run mode (real connection, log only, no submitted orders)
    python live_trade_standalone.py trade --symbol QQQ --dry-run

    # Real-time market data stream only (no trading; prints tick data)
    python live_trade_standalone.py stream --symbol QQQ
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import os
import queue as _queue       # Thread-safe queue for stream/main thread communication.
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, time as dtime, timedelta, timezone
from pathlib import Path
from statistics import mean
from typing import Any, Callable, Iterator
from zoneinfo import ZoneInfo  # Python 3.9+ timezone support.

# Global logging configuration.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("trade_simulator")

# Eastern time zone, used as the Schwab market data timestamp baseline.
NY_TZ = ZoneInfo("America/New_York")


def _now() -> datetime:
    """Return the current timezone-aware Eastern time for all system time sources."""
    return datetime.now(NY_TZ)


# ======================================================================
# Data models.
# ======================================================================

@dataclass(frozen=True, slots=True)
class Tick:
    """One LEVELONE_EQUITIES market data update from the Schwab WebSocket stream.

    Field mapping to schwabdev field numbers:
        0=symbol, 1=bid, 2=ask, 3=last trade price, 4=bid size, 5=ask size,
        8=total volume, 10=high price, 11=low price
    """
    symbol: str              # Stock symbol, such as "QQQ".
    timestamp_ms: int        # Schwab timestamp in milliseconds, UTC.
    dt: datetime             # Datetime converted to Eastern time.
    bid: float | None = None           # Best bid price.
    ask: float | None = None           # Best ask price.
    last: float | None = None          # Latest trade price.
    bid_size: int | None = None        # Best bid size.
    ask_size: int | None = None        # Best ask size.
    total_volume: int | None = None    # Cumulative volume for the day.
    high: float | None = None          # Day high.
    low: float | None = None           # Day low.
    close_prev: float | None = None    # Previous close.
    open_price: float | None = None    # Opening price.


@dataclass(frozen=True, slots=True)
class Bar:
    """One-second OHLCV bar, the basic unit consumed by Engine.

    Both backtest CSV data and real-time stream aggregation are normalized into Bar objects before Engine processing.
    """
    dt: datetime         # Bar timestamp, truncated to seconds in Eastern time.
    open: float          # Open price.
    high: float          # High price.
    low: float           # Low price.
    close: float         # Close price.
    volume: float        # Incremental volume for this second.


@dataclass
class OrderIntent:
    """Order intent produced by Engine and passed to the execution gateway.

    Describes an order request to create, cancel, or replace.
    """
    intent_type: str               # CREATE_BUY, CREATE_SELL, CANCEL, REPLACE_LIMIT
    symbol: str                    # Stock symbol.
    side: str                      # BUY or SELL.
    order_type: str                # LIMIT or MARKET.
    quantity: int                  # Quantity in shares.
    limit_price: float | None = None   # Limit price, required for LIMIT orders.
    strategy_name: str = ""        # Strategy name, such as A or B.
    reason: str = ""               # Reason description.


@dataclass
class OrderEvent:
    """Order status-change event produced by the execution gateway and returned to Engine."""
    event_type: str                    # CREATED, FILLED, CANCELLED, REJECTED, REPLACED
    order_id: str | None = None        # Internal order ID.
    fill_price: float | None = None    # Fill price, set when FILLED.
    fill_quantity: int | None = None   # Fill quantity, set when FILLED.
    timestamp: datetime | None = None  # Event timestamp.
    raw: dict | None = None            # Raw response data.


@dataclass
class TrackedOrder:
    """Full lifecycle tracking record for one order.

    Used by SchwabGateway to associate Engine order intents with Schwab-side order status.
    Status flow: PENDING -> WORKING -> FILLED/CANCELLED/REPLACED/REJECTED
    """
    internal_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])  # Internal unique ID.
    schwab_order_id: str | None = None   # Order ID returned by Schwab.
    intent: OrderIntent | None = None    # Original order intent.
    status: str = "PENDING"              # Current status.
    created_at: datetime | None = None   # Creation time.
    updated_at: datetime | None = None   # Last update time.
    fill_price: float | None = None      # Fill price.
    fill_quantity: int | None = None     # Fill quantity.

    def mark_filled(self, price: float, quantity: int, ts: datetime) -> None:
        """Mark as filled. Skip if already FILLED to avoid double counting."""
        if self.status == "FILLED":
            return
        self.status = "FILLED"
        self.fill_price = price
        self.fill_quantity = quantity
        self.updated_at = ts

    def mark_cancelled(self, ts: datetime) -> None:
        """Mark as cancelled."""
        self.status = "CANCELLED"
        self.updated_at = ts

    def mark_replaced(self, ts: datetime) -> None:
        """Mark as replaced, meaning the old order was replaced by a new one."""
        self.status = "REPLACED"
        self.updated_at = ts

    def mark_rejected(self, ts: datetime) -> None:
        """Mark as rejected."""
        self.status = "REJECTED"
        self.updated_at = ts


@dataclass
class OrderCommand:
    """Non-blocking order command sent from Engine to OrderWorker."""
    cmd_type: str          # SUBMIT_BUY, SUBMIT_SELL, REPLACE_BUY, REPLACE_SELL,
                           # CANCEL_BUY, CANCEL_SELL, MARKET_SELL
    strategy_name: str = ""
    symbol: str = ""
    quantity: int = 0
    limit_price: float | None = None
    order_id: str | None = None    # Target order ID for replace/cancel.
    reason: str = ""


@dataclass
class OrderResult:
    """Execution result returned from OrderWorker to Engine."""
    result_type: str       # BUY_SUBMITTED, BUY_REPLACED, BUY_CANCELLED, BUY_FILLED,
                           # BUY_ABORTED, BUY_REJECTED, SELL_SUBMITTED, SELL_REPLACED,
                           # SELL_CANCELLED, SELL_FILLED, SELL_ABORTED, SELL_REJECTED,
                           # MARKET_SELL_SUBMITTED, MARKET_SELL_NO_POSITION, FILL_DETECTED
    strategy_name: str = ""
    order_id: str | None = None
    fill_price: float | None = None
    fill_quantity: int | None = None
    limit_price: float | None = None
    raw: dict | None = None


# ======================================================================
# Configuration management: single source of truth for tunable parameters.
# ======================================================================

def build_default_config() -> dict:
    """Return the default config dictionary, the single source of truth for parameters.

    Includes:
    - global: global parameters such as market time and history windows
    - strategy_a/b: Strategy A/B parameters such as priority, timeouts, and take profit
    - symbols: per-symbol configuration such as capital and enabled strategies
    """
    return {
        "global": {
            "market_close_time": dtime(16, 0),          # Market close time, 16:00 ET.
            "buy_cutoff_minutes": 5,                    # Stop buying 5 minutes before close.
            "max_history": 400,                         # Maximum retained price history length.
            "slope_short_window": 30,                   # Short-term slope window, 30 seconds.
            "slope_long_window": 60,                    # Long-term slope window, 60 seconds.
            "rolling_window_n": 12,                     # Rolling window size for signal evaluation.
            "buy_limit_update_interval_seconds": 1,     # Buy limit update interval in seconds.
        },
        "strategy_a": {
            "name": "A",
            "priority": 100,                    # Priority; larger means higher.
            "list_len": 28,                     # History length required for signal evaluation.
            "hl_diff_threshold": 0.00,          # Minimum High-Low difference threshold.
            "price_ceiling": None,              # Price ceiling; None means unlimited.
            "buy_timeout_seconds": 20,          # Buy timeout, 20 seconds.
            "sell_timeout_seconds": 30,         # Sell timeout, 30 seconds.
            "sell_take_profit": 0.20,           # Take-profit target, $0.20.
            "sell_timeout_cooldown_seconds": 60, # Cooldown after sell timeout, 60 seconds.
            "buy_price_buffer": 0.0,            # Buy price buffer relative to current price.
        },
        "strategy_b": {
            "name": "B",
            "priority": 50,                     # Lower priority than A.
            "list_len": 12,                     # Signal evaluation window, 12 bars.
            "hl_diff_threshold": 0.00,          # High-Low difference threshold.
            "price_ceiling": None,
            "buy_timeout_seconds": 30,          # Buy timeout, 30 seconds.
            "sell_timeout_seconds": 21,         # Sell timeout, 21 seconds.
            "sell_take_profit": 0.09,           # Take profit, $0.09.
            "sell_timeout_cooldown_seconds": 20,  # Cooldown, 20 seconds.
            "buy_price_buffer": -0.09,          # Buy price buffer, -$0.09 below current price.
        },
        "symbols": {              # Runtime configuration per symbol.
            "qqq": {
                "symbol": "QQQ",                              # Stock symbol.
                "initial_capital": 10000,                     # Initial capital.
                "enabled_strategies": ["b"],                  # Enabled strategies, B only.
            }
        },
    }


def resolve_symbol_config(config: dict, symbol_key: str) -> dict:
    """Resolve the runtime config for the specified symbol and validate required fields."""
    symbols = config.get("symbols") or {}
    if symbol_key not in symbols:
        raise KeyError(f"symbol_key not found: {symbol_key}. available={list(symbols.keys())}")
    sc = dict(symbols[symbol_key])
    enabled = sc.get("enabled_strategies", ["a", "b"])
    sc["enabled_strategies"] = [str(x).strip().lower() for x in enabled]
    for k in ["symbol", "initial_capital"]:
        if k not in sc:
            raise KeyError(f"Missing key in config['symbols'][{symbol_key!r}]: {k}")
    return sc


def get_strategies(config: dict, enabled_strategies: list[str] | None = None) -> list[dict]:
    """Return enabled strategy configs sorted from highest to lowest priority."""
    enabled = set(str(x).strip().lower() for x in (enabled_strategies or ["a", "b"]))
    out = []
    if "a" in enabled:
        out.append(dict(config["strategy_a"]))
    if "b" in enabled:
        out.append(dict(config["strategy_b"]))
    return sorted(out, key=lambda x: x["priority"], reverse=True)


# ======================================================================
# Utility functions.
# ======================================================================


def keep_last_n(items: list, n: int) -> None:
    """Truncate a list in place, keeping only the last n items."""
    if len(items) > n:
        del items[0 : len(items) - n]


def last_n(items: list, n: int) -> list | None:
    """Return the last n list items, or None if there are not enough items."""
    if len(items) < n:
        return None
    return items[-n:]


def mid4(price_list: list) -> list | None:
    """Return the middle 4 list elements, or None if length is below 8."""
    n = len(price_list)
    if n < 8:
        return None
    start = (n - 4) // 2
    return price_list[start : start + 4]


def linear_regression_slope(y_values: list[float]) -> float | None:
    """Calculate slope with ordinary least squares without a numpy dependency.

    x is implicitly 0..n-1. Return None for fewer than 2 points or zero denominator.
    """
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


def calc_slope(history_prices: list[float], window: int) -> float | None:
    """Calculate slope for the most recent window prices, per second/sample."""
    if len(history_prices) < window:
        return None
    segment = history_prices[-window:]
    return linear_regression_slope(segment)


def r3(x) -> float | None:
    """Round to 3 decimal places; return None unchanged."""
    if x is None:
        return None
    try:
        return round(float(x), 3)
    except Exception:
        return None


# ======================================================================
# Trading signals: buy-signal evaluation.
# ======================================================================

def buy_signal_for_strategy(params: dict, price: float, history_all: list[float]) -> bool:
    """Evaluate whether the specified strategy triggers a buy signal.

    Strategy A: includes price < 0, so it is always False for normal stock prices (placeholder).
    Strategy B: requires the recent 12-bar (max-min) to be between 0 and 0.30, and current price to be the minimum.
    """
    ph = last_n(history_all, params["list_len"])  # Take the most recent list_len prices.
    if ph is None:
        return False
    min_p = min(ph)
    max_p = max(ph)
    if params["name"] == "A":
        # Strategy A: decreasing means across first4/middle4/last4, plus price < 0, so it never triggers.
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
    elif params["name"] == "B":
        # Strategy B: recent list_len bars vary within 0~0.15 and current price is below the second-lowest price.
        if not (0.15 < (max_p - min_p) <= 0.30):
            return False
        sorted_prices = sorted(set(ph))
        if len(sorted_prices) < 2:
            return price <= min_p
        second_smallest = sorted_prices[1]
        return price < second_smallest
    return False


# ======================================================================
# Stage calculation: dynamic price adjustment inside buy/sell timeout windows.
# ======================================================================

def calc_stage(elapsed_seconds: float, timeout_seconds: float) -> int:
    """Calculate the current stage (0, 1, or 2) from elapsed time.

    The timeout window is divided into 3 equal stages:
    - Stage 0: 0 ~ 1/3 timeout
    - Stage 1: 1/3 ~ 2/3 timeout
    - Stage 2: 2/3 ~ timeout
    """
    if timeout_seconds <= 0:
        return 0
    one_third = timeout_seconds / 3.0 + 3  # Add a 3-second buffer to avoid entering the next stage too early.
    two_third = 2.0 * timeout_seconds / 3.0
    if elapsed_seconds > two_third:
        return 2
    if elapsed_seconds > one_third:
        return 1
    return 0


def adjust_buy_buffer(base_buffer: float, stage: int) -> float:
    """Gradually loosen the buy price buffer as the order ages.

    Stage 0: base_buffer + 0.00, Stage 1: +0.05, Stage 2: +0.10.
    Effect: the longer the order remains unfilled, the higher the buy price and the easier it is to fill.
    """
    if stage == 2:
        return base_buffer + 0.10
    if stage == 1:
        return base_buffer + 0.05
    return base_buffer


def adjust_sell_tp(base_tp: float, stage: int) -> float:
    """Gradually lower the take-profit target as the sell order ages.

    Stage 0: base_tp, Stage 1: base_tp*0.4, Stage 2: base_tp*0.1.
    Effect: the longer the sell order remains unfilled, the lower the take profit and the easier it is to fill.
    """
    if stage == 2:
        return base_tp / 10.0
    if stage == 1:
        return base_tp * (4.0 / 10.0)
    return base_tp


# ======================================================================
# Order builder: convert OrderIntent into a Schwab API order dictionary.
# ======================================================================

def build_equity_order(intent: OrderIntent) -> dict:
    """Convert an OrderIntent into a Schwab-compatible order dictionary.

    Supports LIMIT BUY/SELL and MARKET BUY/SELL.
    Returns a dictionary that can be passed directly to client.place_order().
    """
    side = intent.side.upper()
    order_type = intent.order_type.upper()
    if side not in ("BUY", "SELL"):
        raise ValueError(f"Unsupported side: {intent.side!r}")
    if order_type not in ("LIMIT", "MARKET"):
        raise ValueError(f"Unsupported order_type: {intent.order_type!r}")
    if order_type == "LIMIT" and intent.limit_price is None:
        raise ValueError("LIMIT order requires limit_price")
    if intent.quantity < 1:
        raise ValueError(f"Quantity must be >= 1, got {intent.quantity}")
    order: dict = {
        "orderType": order_type,
        "session": "NORMAL",
        "duration": "DAY",
        "orderStrategyType": "SINGLE",
        "orderLegCollection": [
            {
                "instruction": side,
                "quantity": intent.quantity,
                "instrument": {
                    "symbol": intent.symbol.upper(),
                    "assetType": "EQUITY",
                },
            }
        ],
    }
    if order_type == "LIMIT":
        order["price"] = f"{intent.limit_price:.2f}"
    return order


def parse_order_id_from_response(response) -> str | None:
    """Extract the order ID from the Location header of a Schwab place_order response.

    Schwab returns the order ID in the Location header when order creation succeeds.
    If the order fills immediately, Location may be absent.
    """
    try:
        location = response.headers.get("location", "/")
        order_id = location.split("/")[-1]
        if order_id and order_id.isdigit():
            return order_id
    except Exception:
        pass
    return None


# ======================================================================
# Schwab client adapter: manages schwabdev.Client and Stream instances.
# ======================================================================

class SchwabClientAdapter:
    """Manage one schwabdev.Client instance and its Stream connection.

    Responsibilities:
    - Load Schwab API credentials from a .env file or arguments
    - Initialize schwabdev.Client (REST API) and schwabdev.Stream (WebSocket)
    - Cache account_hash to avoid repeated queries
    """

    def __init__(
        self,
        app_key: str | None = None,       # Schwab app key.
        app_secret: str | None = None,    # Schwab app secret.
        callback_url: str = "https://127.0.0.1:8009",  # OAuth callback URL.
        tokens_db: str | None = None,     # Token storage file path.
        env_path: str | None = None,      # .env file path.
    ) -> None:
        from dotenv import load_dotenv
        load_dotenv(dotenv_path=env_path)  # Load environment variables from .env.

        import schwabdev

        # Prefer argument values; otherwise read from environment variables.
        self._app_key = app_key or os.getenv("SCHWAB_APP_KEY", "")
        self._app_secret = app_secret or os.getenv("SCHWAB_APP_SECRET", "")
        self._callback_url = callback_url or os.getenv("SCHWAB_CALLBACK_URL", "https://127.0.0.1:8009")
        self._tokens_db = tokens_db or os.getenv("SCHWAB_TOKEN_STORE", None)

        if not self._app_key or not self._app_secret:
            raise ValueError(
                "Schwab credentials missing. Set SCHWAB_APP_KEY and "
                "SCHWAB_APP_SECRET in .env or pass them explicitly."
            )

        logger.info("Initializing schwabdev.Client (app_key=%s***)", self._app_key[:4])

        kwargs: dict = {
            "app_key": self._app_key,
            "app_secret": self._app_secret,
            "callback_url": self._callback_url,
        }
        if self._tokens_db:
            kwargs["tokens_db"] = self._tokens_db

        self._client = schwabdev.Client(**kwargs)   # REST API client.
        self._stream = schwabdev.Stream(self._client)  # WebSocket data stream.
        self._account_hash: str | None = None          # Cached account hash.

    @property
    def client(self):
        """Return the schwabdev.Client instance for REST API calls."""
        return self._client

    @property
    def stream(self):
        """Return the schwabdev.Stream instance for WebSocket data."""
        return self._stream

    def reset_stream(self) -> None:
        """Create a new Stream instance for reconnects; the old Stream event loop cannot be reused."""
        import schwabdev
        self._stream = schwabdev.Stream(self._client)

    @property
    def account_hash(self) -> str:
        """Get and cache the account hash, querying the API on first use."""
        if self._account_hash is None:
            resp = self._client.linked_accounts()
            accounts = resp.json()
            if not accounts:
                raise RuntimeError("No linked accounts found.")
            self._account_hash = accounts[0]["hashValue"]
            logger.info("Using account hash: %s***", self._account_hash[:6])
        return self._account_hash


# ======================================================================
# Schwab live gateway: execute real orders through the Schwab API.
# ======================================================================

class SchwabGateway:
    """Schwab live order execution gateway.

    Two-layer fill detection:
    1. Layer 1: ACCT_ACTIVITY WebSocket stream pushes order status in real time (fill, cancel, reject)
    2. Layer 2: REST API polling queries WORKING orders every 2 seconds as a fallback

    Supported operations: submit_order, cancel_order, replace_order.
    Supports dry_run mode: log only without submitting real orders.
    """

    def __init__(self, adapter: Any, dry_run: bool = False) -> None:
        self._adapter = adapter                                    # SchwabClientAdapter instance.
        self._dry_run = dry_run                                    # Dry-run mode; do not submit real orders.
        self._orders: dict[str, TrackedOrder] = {}                 # Internal ID -> tracked order mapping.
        self._schwab_to_internal: dict[str, str] = {}              # Schwab order ID -> internal ID mapping.
        self._lock = threading.Lock()                              # Protect _orders/_schwab_to_internal iteration.
        self._stream_event_queue: _queue.Queue[dict] = _queue.Queue()  # ACCT_ACTIVITY stream event queue.
        self._rest_poll_interval_s: float = 2.0                    # REST polling interval in seconds.
        self._last_rest_poll: datetime | None = None               # Last REST poll time.
        # ---- API rate-limit protection ----
        self._min_call_interval: float = 0.5                       # Minimum interval between consecutive REST calls in seconds.
        self._last_rest_call_ts: float = 0.0                       # Last REST call timestamp (time.monotonic).
        self._rate_lock = threading.Lock()                         # Protect rate-limit state.
        self._backoff_until: float = 0.0                           # 429 backoff end time (time.monotonic).
        # ---- verify_account cache ----
        self._verify_cache: dict | None = None                     # Last verify_account result.
        self._verify_cache_ts: float = 0.0                         # Cache timestamp (time.monotonic).
        self._verify_cache_ttl: float = 5.0                        # Cache TTL in seconds.

    def invalidate_verify_cache(self) -> None:
        """Force-clear the verify_account cache after position changes."""
        self._verify_cache = None
        self._verify_cache_ts = 0.0

    def _throttle(self) -> None:
        """Enforce the minimum interval between REST calls and wait during 429 backoff."""
        with self._rate_lock:
            now = time.monotonic()
            # Wait for 429 backoff.
            if now < self._backoff_until:
                wait = self._backoff_until - now
                logger.warning("API rate-limit backoff: sleeping %.1fs", wait)
                time.sleep(wait)
            # Minimum-interval throttling.
            elapsed = time.monotonic() - self._last_rest_call_ts
            if elapsed < self._min_call_interval:
                time.sleep(self._min_call_interval - elapsed)
            self._last_rest_call_ts = time.monotonic()

    def _handle_response(self, resp: Any) -> None:
        """Check HTTP 429 and set exponential backoff."""
        status = getattr(resp, 'status_code', None)
        if status == 429:
            with self._rate_lock:
                now = time.monotonic()
                current_wait = max(self._backoff_until - now, 0)
                backoff = max(current_wait * 2, 2.0)  # Exponential backoff: 2s -> 4s -> 8s ...
                backoff = min(backoff, 30.0)           # 30s ceiling.
                self._backoff_until = now + backoff
            logger.warning("API 429 received — backoff %.1fs", backoff)

    def submit_order(self, intent: OrderIntent) -> OrderEvent:
        """Submit a new order to Schwab, or simulate submission in dry_run mode."""
        now = _now()
        order_dict = build_equity_order(intent)
        tracked = TrackedOrder(intent=intent, status="PENDING", created_at=now, updated_at=now)

        if self._dry_run:
            synthetic_id = f"DRY_{tracked.internal_id}"
            tracked.schwab_order_id = synthetic_id
            tracked.status = "WORKING"
            self._orders[tracked.internal_id] = tracked
            self._schwab_to_internal[synthetic_id] = tracked.internal_id
            logger.info("SCHWAB DRY_RUN submit_order: id=%s order=%s", tracked.internal_id, order_dict)
            return OrderEvent(event_type="CREATED", order_id=tracked.internal_id, timestamp=now,
                              raw={"dry_run": True, "order_dict": order_dict})

        try:
            self._throttle()
            client = self._adapter.client
            account_hash = self._adapter.account_hash
            resp = client.place_order(account_hash, order_dict)
            self._handle_response(resp)
            schwab_order_id = parse_order_id_from_response(resp)
            tracked.schwab_order_id = schwab_order_id
            tracked.status = "WORKING"
            tracked.updated_at = _now()
            self._orders[tracked.internal_id] = tracked
            if schwab_order_id:
                self._schwab_to_internal[schwab_order_id] = tracked.internal_id
            logger.info("SCHWAB submit_order: id=%s schwab_id=%s status=%s",
                        tracked.internal_id, schwab_order_id, resp.status_code)
            if schwab_order_id is None and resp.ok:
                logger.warning("SCHWAB submit_order: no order_id (possible instant fill)")
            return OrderEvent(event_type="CREATED", order_id=tracked.internal_id,
                              timestamp=_now(),
                              raw={"schwab_order_id": schwab_order_id, "status_code": resp.status_code})
        except Exception as e:
            tracked.status = "REJECTED"
            tracked.updated_at = _now()
            self._orders[tracked.internal_id] = tracked
            logger.error("SCHWAB submit_order FAILED: %s", e, exc_info=True)
            return OrderEvent(event_type="REJECTED", order_id=tracked.internal_id,
                              timestamp=_now(), raw={"error": str(e)})

    def cancel_order(self, order_id: str) -> OrderEvent:
        """Cancel the specified order."""
        now = _now()
        tracked = self._orders.get(order_id)
        if tracked is None:
            return OrderEvent(event_type="REJECTED", order_id=order_id, timestamp=now,
                              raw={"reason": "order_not_tracked"})
        if tracked.schwab_order_id is None:
            tracked.mark_cancelled(now)
            return OrderEvent(event_type="CANCELLED", order_id=order_id, timestamp=now)
        if self._dry_run:
            tracked.mark_cancelled(now)
            return OrderEvent(event_type="CANCELLED", order_id=order_id, timestamp=now,
                              raw={"dry_run": True})
        try:
            self._throttle()
            client = self._adapter.client
            account_hash = self._adapter.account_hash
            resp = client.cancel_order(account_hash, int(tracked.schwab_order_id))
            self._handle_response(resp)
            tracked.mark_cancelled(_now())
            return OrderEvent(event_type="CANCELLED", order_id=order_id, timestamp=_now(),
                              raw={"status_code": resp.status_code})
        except Exception as e:
            logger.error("SCHWAB cancel_order FAILED: %s", e, exc_info=True)
            return OrderEvent(event_type="REJECTED", order_id=order_id, timestamp=_now(),
                              raw={"error": str(e)})

    def replace_order(self, order_id: str, new_intent: OrderIntent) -> OrderEvent:
        """Replace an order by changing price/quantity while preserving the original creation time."""
        now = _now()
        old_tracked = self._orders.get(order_id)
        if old_tracked is None:
            return OrderEvent(event_type="REJECTED", order_id=order_id, timestamp=now,
                              raw={"reason": "order_not_tracked"})
        if old_tracked.schwab_order_id is None:
            return OrderEvent(event_type="REJECTED", order_id=order_id, timestamp=now,
                              raw={"reason": "no_schwab_id"})
        new_order_dict = build_equity_order(new_intent)

        if self._dry_run:
            old_tracked.mark_replaced(now)
            new_tracked = TrackedOrder(intent=new_intent, status="WORKING",
                                       created_at=old_tracked.created_at, updated_at=now)
            synthetic_id = f"DRY_{new_tracked.internal_id}"
            new_tracked.schwab_order_id = synthetic_id
            self._orders[new_tracked.internal_id] = new_tracked
            self._schwab_to_internal[synthetic_id] = new_tracked.internal_id
            return OrderEvent(event_type="REPLACED", order_id=new_tracked.internal_id, timestamp=now,
                              raw={"dry_run": True, "replaced_order_id": order_id})

        try:
            self._throttle()
            client = self._adapter.client
            account_hash = self._adapter.account_hash
            resp = client.replace_order(account_hash, int(old_tracked.schwab_order_id), new_order_dict)
            self._handle_response(resp)
            new_schwab_id = parse_order_id_from_response(resp)

            if not resp.ok or new_schwab_id is None:
                fill_event = self._check_order_filled(old_tracked)
                if fill_event is not None:
                    return fill_event
                return OrderEvent(event_type="REJECTED", order_id=order_id, timestamp=_now(),
                                  raw={"reason": "schwab_rejected", "status_code": resp.status_code})

            old_tracked.mark_replaced(_now())
            new_tracked = TrackedOrder(schwab_order_id=new_schwab_id, intent=new_intent,
                                       status="WORKING", created_at=old_tracked.created_at,
                                       updated_at=_now())
            self._orders[new_tracked.internal_id] = new_tracked
            self._schwab_to_internal[new_schwab_id] = new_tracked.internal_id
            return OrderEvent(event_type="REPLACED", order_id=new_tracked.internal_id,
                              timestamp=_now(),
                              raw={"replaced_order_id": order_id, "new_schwab_order_id": new_schwab_id,
                                   "status_code": resp.status_code})
        except Exception as e:
            logger.error("SCHWAB replace_order FAILED: %s", e, exc_info=True)
            fill_event = self._check_order_filled(old_tracked)
            if fill_event is not None:
                return fill_event
            return OrderEvent(event_type="REJECTED", order_id=order_id, timestamp=_now(),
                              raw={"error": str(e)})

    def enqueue_acct_activity(self, message: dict) -> None:
        """Put an ACCT_ACTIVITY stream event into the queue; called by the SchwabStreamFeed callback."""
        self._stream_event_queue.put(message)

    def drain_stream_events(self) -> list[OrderEvent]:
        """Drain all pending stream events from the queue and convert them to OrderEvent objects."""
        events: list[OrderEvent] = []
        while True:
            try:
                msg = self._stream_event_queue.get_nowait()
            except _queue.Empty:
                break
            order_events = self.on_acct_activity(msg)
            events.extend(order_events)
        return events

    def verify_account(self, symbol: str | None = None) -> dict:
        """REST precheck: query account balances and positions to confirm whether the symbol is already held."""
        if self._dry_run:
            return {"buying_power": 999999, "cash": 999999, "positions": [],
                    "has_position": False, "dry_run": True}
        # Cache check to avoid repeated calls within a short window.
        now_mono = time.monotonic()
        if self._verify_cache is not None and (now_mono - self._verify_cache_ts) < self._verify_cache_ttl:
            cached = dict(self._verify_cache)  # shallow copy
            if symbol:
                cached["has_position"] = any(
                    p["symbol"].upper() == symbol.upper() for p in cached.get("positions", []))
            logger.debug("verify_account CACHE HIT (age=%.1fs)", now_mono - self._verify_cache_ts)
            return cached
        try:
            self._throttle()
            client = self._adapter.client
            account_hash = self._adapter.account_hash
            resp = client.account_details(account_hash, fields="positions")
            self._handle_response(resp)
            if resp.ok:
                data = resp.json()
                acct = data.get("securitiesAccount", {})
                bal = acct.get("currentBalances", {})
                raw_positions = acct.get("positions", [])
                positions = []
                for pos in raw_positions:
                    inst = pos.get("instrument", {})
                    qty = float(pos.get("longQuantity", 0)) - float(pos.get("shortQuantity", 0))
                    if qty != 0:
                        positions.append({"symbol": inst.get("symbol", ""), "quantity": qty,
                                          "market_value": pos.get("marketValue", 0)})
                has_position = False
                if symbol:
                    has_position = any(p["symbol"].upper() == symbol.upper() for p in positions)
                result = {"buying_power": bal.get("buyingPower", 0), "cash": bal.get("cashBalance", 0),
                          "available_funds": bal.get("availableFunds", 0), "positions": positions,
                          "has_position": has_position}
                logger.info("SCHWAB account_verify: buying_power=%.2f positions=%d has_position(%s)=%s",
                            result["buying_power"], len(positions), symbol or "", has_position)
                self._verify_cache = result
                self._verify_cache_ts = time.monotonic()
                return result
            return {"error": resp.status_code}
        except Exception as e:
            return {"error": str(e)}

    def check_fills(self) -> list[OrderEvent]:
        """Check order fill status, consuming stream events first and using REST polling as fallback."""
        events = self.drain_stream_events()
        if self._dry_run:
            return events
        now = _now()
        if self._last_rest_poll is not None:
            elapsed = (now - self._last_rest_poll).total_seconds()
            if elapsed < self._rest_poll_interval_s:
                return events
        self._last_rest_poll = now
        with self._lock:
            orders_snapshot = list(self._orders.items())
        for order_id, tracked in orders_snapshot:
            if tracked.status != "WORKING" or tracked.schwab_order_id is None:
                continue
            try:
                self._throttle()
                client = self._adapter.client
                account_hash = self._adapter.account_hash
                resp = client.order_details(account_hash, int(tracked.schwab_order_id))
                self._handle_response(resp)
                if not resp.ok:
                    continue
                data = resp.json()
                schwab_status = data.get("status", "")
                if schwab_status == "FILLED":
                    fill_price, fill_qty = self._extract_fill_from_schwab(data)
                    now2 = _now()
                    tracked.mark_filled(fill_price, fill_qty, now2)
                    events.append(OrderEvent(event_type="FILLED", order_id=tracked.internal_id,
                                             fill_price=fill_price, fill_quantity=fill_qty,
                                             timestamp=now2, raw=data))
                elif schwab_status == "PARTIALLY_FILLED":
                    fill_price, fill_qty = self._extract_fill_from_schwab(data)
                    if fill_qty > 0:
                        logger.warning("PARTIAL FILL detected (REST): filled=%d, canceling remainder",
                                       fill_qty)
                        try:
                            client.cancel_order(account_hash, int(tracked.schwab_order_id))
                        except Exception as cancel_err:
                            logger.warning("Cancel after partial fill failed: %s", cancel_err)
                        now2 = _now()
                        tracked.mark_filled(fill_price, fill_qty, now2)
                        events.append(OrderEvent(event_type="FILLED", order_id=tracked.internal_id,
                                                 fill_price=fill_price, fill_quantity=fill_qty,
                                                 timestamp=now2, raw=data))
                elif schwab_status == "CANCELED":
                    tracked.mark_cancelled(_now())
            except Exception as e:
                logger.warning("SCHWAB check_fills error for %s: %s", order_id, e)
        return events

    def on_acct_activity(self, message: dict) -> list[OrderEvent]:
        """Handle one ACCT_ACTIVITY stream message and convert it to OrderEvent objects.

        Supported event types: FILL/URO (fill), CANCEL, REJECT.
        """
        events: list[OrderEvent] = []
        try:
            msg_type = str(message.get("messageType") or message.get("2", "")).upper()
            if not msg_type:
                return events
            msg_data = message.get("messageData") or message.get("3", {})
            if isinstance(msg_data, str):
                try:
                    msg_data = json.loads(msg_data)
                except Exception:
                    msg_data = {}
            schwab_order_id = str(msg_data.get("orderId", ""))
            internal_id = self._schwab_to_internal.get(schwab_order_id)
            now = _now()
            logger.info("SCHWAB acct_activity: type=%s schwab_id=%s internal=%s",
                        msg_type, schwab_order_id, internal_id)

            if "FILL" in msg_type or "URO" in msg_type:
                if internal_id is None:
                    return events
                tracked = self._orders.get(internal_id)
                if tracked is None or tracked.status != "WORKING":
                    return events
                fill_price = float(msg_data.get("executionPrice", 0))
                fill_qty = int(msg_data.get("quantity", tracked.intent.quantity if tracked.intent else 0))
                requested_qty = tracked.intent.quantity if tracked.intent else fill_qty
                if fill_qty < requested_qty and tracked.schwab_order_id and not self._dry_run:
                    logger.warning("PARTIAL FILL detected (stream): filled=%d requested=%d, canceling remainder",
                                   fill_qty, requested_qty)
                    try:
                        self._adapter.client.cancel_order(
                            self._adapter.account_hash, int(tracked.schwab_order_id))
                    except Exception as cancel_err:
                        logger.warning("Cancel after partial fill failed: %s", cancel_err)
                tracked.mark_filled(fill_price, fill_qty, now)
                events.append(OrderEvent(event_type="FILLED", order_id=internal_id,
                                         fill_price=fill_price, fill_quantity=fill_qty,
                                         timestamp=now, raw=message))
            elif "CANCEL" in msg_type:
                if internal_id and internal_id in self._orders:
                    tracked = self._orders[internal_id]
                    if tracked.status == "WORKING":
                        tracked.mark_cancelled(now)
                        events.append(OrderEvent(event_type="CANCELLED", order_id=internal_id,
                                                 timestamp=now, raw=message))
            elif "REJECT" in msg_type:
                if internal_id and internal_id in self._orders:
                    tracked = self._orders[internal_id]
                    if tracked.status == "WORKING":
                        tracked.mark_rejected(now)
                        events.append(OrderEvent(event_type="REJECTED", order_id=internal_id,
                                                 timestamp=now, raw=message))
            else:
                event_type = "STREAM_" + msg_type.replace(" ", "_")
                events.append(OrderEvent(event_type=event_type, order_id=internal_id,
                                         timestamp=now, raw=message))
        except Exception as e:
            logger.warning("SCHWAB on_acct_activity error: %s", e)
        return events

    @property
    def active_orders(self) -> dict[str, TrackedOrder]:
        """Return all orders whose status is WORKING."""
        with self._lock:
            return {k: v for k, v in self._orders.items() if v.status == "WORKING"}

    def cleanup_old_orders(self, max_age_seconds: float = 3600) -> int:
        """Remove non-WORKING orders older than max_age_seconds to free memory."""
        now = _now()
        to_remove = []
        with self._lock:
            for oid, tracked in list(self._orders.items()):
                if tracked.status == "WORKING":
                    continue
                if tracked.updated_at and (now - tracked.updated_at).total_seconds() > max_age_seconds:
                    to_remove.append(oid)
            for oid in to_remove:
                tracked = self._orders.pop(oid, None)
                if tracked and tracked.schwab_order_id:
                    self._schwab_to_internal.pop(tracked.schwab_order_id, None)
        if to_remove:
            logger.info("SCHWAB cleaned up %d old orders", len(to_remove))
        return len(to_remove)

    def _check_order_filled(self, tracked: TrackedOrder) -> OrderEvent | None:
        """Use REST to check whether one order filled, as a fallback when replace_order fails."""
        if tracked.schwab_order_id is None:
            return None
        try:
            self._throttle()
            client = self._adapter.client
            account_hash = self._adapter.account_hash
            resp = client.order_details(account_hash, int(tracked.schwab_order_id))
            self._handle_response(resp)
            if not resp.ok:
                logger.warning("_check_order_filled: HTTP %s for schwab_id=%s",
                               getattr(resp, 'status_code', '?'), tracked.schwab_order_id)
                return None
            data = resp.json()
            schwab_status = data.get("status", "")
            logger.info("_check_order_filled: schwab_id=%s status=%s",
                        tracked.schwab_order_id, schwab_status)
            if schwab_status in ("FILLED", "PARTIALLY_FILLED"):
                fill_price, fill_qty = self._extract_fill_from_schwab(data)
                if data.get("status") == "PARTIALLY_FILLED":
                    logger.warning("PARTIAL FILL detected (_check): filled=%d, canceling remainder",
                                   fill_qty)
                    try:
                        self._adapter.client.cancel_order(
                            self._adapter.account_hash, int(tracked.schwab_order_id))
                    except Exception as cancel_err:
                        logger.warning("Cancel after partial fill failed: %s", cancel_err)
                now = _now()
                tracked.mark_filled(fill_price, fill_qty, now)
                return OrderEvent(event_type="FILLED", order_id=tracked.internal_id,
                                  fill_price=fill_price, fill_quantity=fill_qty,
                                  timestamp=now, raw=data)
        except Exception as e:
            logger.warning("SCHWAB _check_order_filled error: %s", e)
        return None

    @staticmethod
    def _extract_fill_from_schwab(data: dict) -> tuple[float, int]:
        """Extract fill price and fill quantity from Schwab order details."""
        fill_price = 0.0
        fill_qty = 0
        activities = data.get("orderActivityCollection", [])
        if activities:
            for act in activities:
                for leg in act.get("executionLegs", []):
                    fill_price = float(leg.get("price", 0))
                    fill_qty += int(leg.get("quantity", 0))
        if fill_qty == 0:
            fill_qty = int(data.get("filledQuantity", 0))
        if fill_price == 0:
            fill_price = float(data.get("price", "0"))
        return fill_price, fill_qty


# ======================================================================
# Order execution thread: runs REST API calls in a dedicated thread.
# ======================================================================

class OrderWorker(threading.Thread):
    """Background thread that reads OrderCommand objects, calls SchwabGateway REST APIs, and emits results.

    Responsibilities:
    - Move all blocking REST calls (verify_account, submit, replace, cancel, check_fills)
      out of the main thread and into this background thread
    - Poll check_fills() every 2 seconds while idle to detect asynchronous fills promptly
    - Execute commands serially, one command at a time, to avoid account-operation races
    """

    def __init__(
        self,
        gateway: SchwabGateway,
        symbol: str,
        cmd_queue: _queue.Queue,
        event_queue: _queue.Queue,
    ) -> None:
        super().__init__(daemon=True, name="OrderWorker")
        self._gw = gateway
        self._symbol = symbol
        self._cmd_queue = cmd_queue
        self._event_queue = event_queue
        self._running = True
        self._fill_check_interval = 2.0
        self._last_fill_check = 0.0

    def stop(self) -> None:
        self._running = False

    def run(self) -> None:
        logger.info("OrderWorker started for %s", self._symbol)
        while self._running:
            try:
                cmd = self._cmd_queue.get(timeout=0.5)
                if cmd is None:
                    break
                self._execute(cmd)
            except _queue.Empty:
                pass

            # Check fills periodically while idle.
            now_mono = time.monotonic()
            if now_mono - self._last_fill_check >= self._fill_check_interval:
                self._last_fill_check = now_mono
                self._check_fills_periodic()

        logger.info("OrderWorker stopped")

    def _check_fills_periodic(self) -> None:
        """Periodically poll check_fills and push detected fills into the event queue."""
        try:
            events = self._gw.check_fills()
            for ev in events:
                if ev.event_type == "FILLED":
                    self._event_queue.put(OrderResult(
                        result_type="FILL_DETECTED",
                        order_id=ev.order_id,
                        fill_price=ev.fill_price,
                        fill_quantity=ev.fill_quantity,
                    ))
        except Exception as e:
            logger.warning("OrderWorker periodic check_fills error: %s", e)

    def _execute(self, cmd: OrderCommand) -> None:
        try:
            if cmd.cmd_type == "SUBMIT_BUY":
                self._do_submit_buy(cmd)
            elif cmd.cmd_type == "SUBMIT_SELL":
                self._do_submit_sell(cmd)
            elif cmd.cmd_type == "REPLACE_BUY":
                self._do_replace_buy(cmd)
            elif cmd.cmd_type == "REPLACE_SELL":
                self._do_replace_sell(cmd)
            elif cmd.cmd_type == "CANCEL_BUY":
                self._do_cancel_buy(cmd)
            elif cmd.cmd_type == "CANCEL_SELL":
                self._do_cancel_sell(cmd)
            elif cmd.cmd_type == "MARKET_SELL":
                self._do_market_sell(cmd)
            else:
                logger.warning("OrderWorker: unknown cmd_type=%s", cmd.cmd_type)
        except Exception as e:
            logger.error("OrderWorker _execute error cmd=%s: %s", cmd.cmd_type, e, exc_info=True)

    # ---- Concrete command execution ----

    def _do_submit_buy(self, cmd: OrderCommand) -> None:
        self._gw.invalidate_verify_cache()
        acct = self._gw.verify_account(symbol=self._symbol)
        logger.info("OrderWorker PRE-BUY account_check: %s", acct)
        if acct.get("has_position"):
            logger.warning("OrderWorker PRE-BUY ABORT: already holding %s", self._symbol)
            self._event_queue.put(OrderResult(
                result_type="BUY_ABORTED", strategy_name=cmd.strategy_name,
                raw=acct))
            return
        intent = OrderIntent(
            intent_type="CREATE_BUY", symbol=self._symbol, side="BUY",
            order_type="LIMIT", quantity=cmd.quantity, limit_price=cmd.limit_price,
            strategy_name=cmd.strategy_name)
        ev = self._gw.submit_order(intent)
        if ev.event_type == "CREATED":
            self._event_queue.put(OrderResult(
                result_type="BUY_SUBMITTED", strategy_name=cmd.strategy_name,
                order_id=ev.order_id, limit_price=cmd.limit_price))
        else:
            self._event_queue.put(OrderResult(
                result_type="BUY_REJECTED", strategy_name=cmd.strategy_name))

    def _do_submit_sell(self, cmd: OrderCommand) -> None:
        self._gw.invalidate_verify_cache()
        acct = self._gw.verify_account(symbol=self._symbol)
        logger.info("OrderWorker PRE-SELL account_check: %s", acct)
        if not acct.get("has_position"):
            logger.warning("OrderWorker PRE-SELL ABORT: no %s position", self._symbol)
            self._event_queue.put(OrderResult(result_type="SELL_ABORTED"))
            return
        intent = OrderIntent(
            intent_type="CREATE_SELL", symbol=self._symbol, side="SELL",
            order_type="LIMIT", quantity=cmd.quantity, limit_price=cmd.limit_price,
            strategy_name=cmd.strategy_name)
        ev = self._gw.submit_order(intent)
        if ev.event_type == "CREATED":
            self._event_queue.put(OrderResult(
                result_type="SELL_SUBMITTED", order_id=ev.order_id,
                limit_price=cmd.limit_price))
        else:
            self._event_queue.put(OrderResult(result_type="SELL_REJECTED"))

    def _do_replace_buy(self, cmd: OrderCommand) -> None:
        intent = OrderIntent(
            intent_type="REPLACE_LIMIT", symbol=self._symbol, side="BUY",
            order_type="LIMIT", quantity=cmd.quantity, limit_price=cmd.limit_price)
        ev = self._gw.replace_order(cmd.order_id, intent)
        if ev.event_type == "REPLACED":
            self._event_queue.put(OrderResult(
                result_type="BUY_REPLACED", strategy_name=cmd.strategy_name,
                order_id=ev.order_id, limit_price=cmd.limit_price))
        elif ev.event_type == "FILLED":
            self._event_queue.put(OrderResult(
                result_type="BUY_FILLED", strategy_name=cmd.strategy_name,
                order_id=cmd.order_id,
                fill_price=ev.fill_price, fill_quantity=ev.fill_quantity))
        else:
            # Replace rejected — order may have filled during the replace attempt
            logger.warning("BUY replace rejected, checking if order filled: strat=%s", cmd.strategy_name)
            fill_events = self._gw.check_fills()
            for fill_ev in fill_events:
                if fill_ev.event_type == "FILLED" and fill_ev.order_id == cmd.order_id:
                    self._event_queue.put(OrderResult(
                        result_type="BUY_FILLED", strategy_name=cmd.strategy_name,
                        order_id=cmd.order_id,
                        fill_price=fill_ev.fill_price,
                        fill_quantity=fill_ev.fill_quantity))
                    return
            # Last resort: verify account — if position exists, order must have filled
            self._gw.invalidate_verify_cache()
            acct = self._gw.verify_account(symbol=self._symbol)
            if acct.get("has_position"):
                positions = acct.get("positions", [])
                pos = next((p for p in positions
                            if p["symbol"].upper() == self._symbol.upper()), None)
                fill_qty = int(pos["quantity"]) if pos else cmd.quantity
                fill_price = cmd.limit_price
                logger.warning(
                    "BUY_REPLACE_REJECTED but account has position! "
                    "Treating as fill: strat=%s qty=%d approx_price=%.3f",
                    cmd.strategy_name, fill_qty, fill_price)
                self._event_queue.put(OrderResult(
                    result_type="BUY_FILLED", strategy_name=cmd.strategy_name,
                    order_id=cmd.order_id,
                    fill_price=fill_price, fill_quantity=fill_qty))
                return
            self._event_queue.put(OrderResult(
                result_type="BUY_REPLACE_REJECTED", strategy_name=cmd.strategy_name))

    def _do_replace_sell(self, cmd: OrderCommand) -> None:
        intent = OrderIntent(
            intent_type="REPLACE_LIMIT", symbol=self._symbol, side="SELL",
            order_type="LIMIT", quantity=cmd.quantity, limit_price=cmd.limit_price)
        ev = self._gw.replace_order(cmd.order_id, intent)
        if ev.event_type == "REPLACED":
            self._event_queue.put(OrderResult(
                result_type="SELL_REPLACED", order_id=ev.order_id,
                limit_price=cmd.limit_price))
        elif ev.event_type == "FILLED":
            self._event_queue.put(OrderResult(
                result_type="SELL_FILLED", order_id=cmd.order_id,
                fill_price=ev.fill_price, fill_quantity=ev.fill_quantity))
        else:
            # Replace rejected — order may have filled during the replace attempt
            logger.warning("SELL replace rejected, checking if order filled")
            fill_events = self._gw.check_fills()
            for fill_ev in fill_events:
                if fill_ev.event_type == "FILLED" and fill_ev.order_id == cmd.order_id:
                    self._event_queue.put(OrderResult(
                        result_type="SELL_FILLED", order_id=cmd.order_id,
                        fill_price=fill_ev.fill_price,
                        fill_quantity=fill_ev.fill_quantity))
                    return
            # Last resort: verify account — if position is gone, sell must have filled
            self._gw.invalidate_verify_cache()
            acct = self._gw.verify_account(symbol=self._symbol)
            if not acct.get("has_position") and not acct.get("error"):
                fill_price = cmd.limit_price
                fill_qty = cmd.quantity
                logger.warning(
                    "SELL_REPLACE_REJECTED but no position in account! "
                    "Treating as fill: qty=%d approx_price=%.3f",
                    fill_qty, fill_price)
                self._event_queue.put(OrderResult(
                    result_type="SELL_FILLED", order_id=cmd.order_id,
                    fill_price=fill_price, fill_quantity=fill_qty))
                return
            self._event_queue.put(OrderResult(result_type="SELL_REPLACE_REJECTED"))

    def _do_cancel_buy(self, cmd: OrderCommand) -> None:
        ev = self._gw.cancel_order(cmd.order_id)
        if ev.event_type == "CANCELLED":
            self._event_queue.put(OrderResult(
                result_type="BUY_CANCELLED", strategy_name=cmd.strategy_name,
                order_id=cmd.order_id))
        else:
            # Cancel was rejected; check whether the order already filled.
            fill_events = self._gw.check_fills()
            for fill_ev in fill_events:
                if fill_ev.event_type == "FILLED" and fill_ev.order_id == cmd.order_id:
                    self._event_queue.put(OrderResult(
                        result_type="BUY_FILLED", strategy_name=cmd.strategy_name,
                        order_id=cmd.order_id,
                        fill_price=fill_ev.fill_price,
                        fill_quantity=fill_ev.fill_quantity))
                    return
            # Could not confirm; treat as cancelled.
            logger.warning("OrderWorker cancel_buy ambiguous: strat=%s", cmd.strategy_name)
            self._event_queue.put(OrderResult(
                result_type="BUY_CANCELLED", strategy_name=cmd.strategy_name,
                order_id=cmd.order_id))

    def _do_cancel_sell(self, cmd: OrderCommand) -> None:
        ev = self._gw.cancel_order(cmd.order_id)
        if ev.event_type == "CANCELLED":
            self._event_queue.put(OrderResult(
                result_type="SELL_CANCELLED", order_id=cmd.order_id))
        else:
            fill_events = self._gw.check_fills()
            for fill_ev in fill_events:
                if fill_ev.event_type == "FILLED" and fill_ev.order_id == cmd.order_id:
                    self._event_queue.put(OrderResult(
                        result_type="SELL_FILLED", order_id=cmd.order_id,
                        fill_price=fill_ev.fill_price,
                        fill_quantity=fill_ev.fill_quantity))
                    return
            logger.warning("OrderWorker cancel_sell ambiguous")
            self._event_queue.put(OrderResult(
                result_type="SELL_CANCELLED", order_id=cmd.order_id))

    def _do_market_sell(self, cmd: OrderCommand) -> None:
        self._gw.invalidate_verify_cache()
        acct = self._gw.verify_account(symbol=self._symbol)
        logger.info("OrderWorker PRE-MARKET-SELL account_check: %s", acct)
        if not acct.get("has_position"):
            logger.warning("OrderWorker PRE-MARKET-SELL ABORT: no %s position", self._symbol)
            self._event_queue.put(OrderResult(result_type="MARKET_SELL_NO_POSITION"))
            return
        intent = OrderIntent(
            intent_type="CREATE_SELL", symbol=self._symbol, side="SELL",
            order_type="MARKET", quantity=cmd.quantity, reason=cmd.reason)
        ev = self._gw.submit_order(intent)
        self._event_queue.put(OrderResult(
            result_type="MARKET_SELL_SUBMITTED", order_id=ev.order_id))


# ======================================================================
# Data feeds: Schwab real-time stream.
# ======================================================================

def _safe_float(val) -> float | None:
    """Safely convert to float; return None on failure."""
    if val is None:
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


def _safe_int(val) -> int | None:
    """Safely convert to int; return None on failure."""
    if val is None:
        return None
    try:
        return int(float(val) if isinstance(val, str) and "." in str(val) else int(val))
    except (ValueError, TypeError):
        return None


EQUITY_FIELDS = "0,1,2,3,4,5,8,10,11"  # Schwab equity data fields: symbol,bid,ask,last,bid_size,ask_size,volume,high,low


class SchwabStreamFeed:
    """Real-time data source receiving LEVELONE_EQUITIES + ACCT_ACTIVITY streams through schwabdev WebSocket.

    Features:
    - Subscribe to LEVELONE_EQUITIES for real-time market ticks
    - Optionally subscribe to ACCT_ACTIVITY for account activity notifications (fills, cancels, etc.)
    - Optionally write Tick data to CSV for replay
    - Support start_auto for automatic market open/close session management
    """

    def __init__(
        self,
        adapter: SchwabClientAdapter,
        symbol: str = "QQQ",                    # Subscribed stock symbol.
        market_start: dtime = dtime(9, 30),      # Market open time, New York time.
        market_end: dtime = dtime(16, 0),        # Market close time, New York time.
        csv_log_dir: str | Path | None = None,   # Tick log output directory.
        use_start_auto: bool = True,             # Whether to use start_auto mode.
        acct_activity_handler: Callable[[dict], None] | None = None,  # ACCT_ACTIVITY callback.
        on_disconnect: Callable[[], None] | None = None,  # Callback after disconnect/reconnect handling.
    ) -> None:
        self._adapter = adapter
        self._symbol = symbol
        self._market_start = market_start
        self._market_end = market_end
        self._use_start_auto = use_start_auto
        self._acct_activity_handler = acct_activity_handler
        self._on_disconnect = on_disconnect
        self._tick_queue: _queue.Queue[Tick | None] = _queue.Queue()
        self._csv_writer: csv.DictWriter | None = None
        self._csv_file = None
        if csv_log_dir is not None:
            csv_dir = Path(csv_log_dir)
            csv_dir.mkdir(parents=True, exist_ok=True)
            today_str = datetime.now().strftime("%m-%d-%Y")
            csv_path = csv_dir / f"{symbol}-{today_str}-stream.csv"
            self._csv_file = open(csv_path, "w", newline="", encoding="utf-8")
            logger.info("Tick CSV logging to %s", csv_path)
        self._running = False

    def ticks(self) -> Iterator[Tick]:
        """Generator that starts the stream and yields ticks until stopped or Ctrl+C.

        Built-in disconnect detection: if no ticks arrive for 10 consecutive seconds,
        reconnect automatically and trigger the on_disconnect callback.
        Reconnect up to 3 times; stop the generator if all attempts fail.
        """
        self.start()
        no_tick_seconds = 0
        NO_TICK_WARN_THRESHOLD = 10  # Seconds.
        MAX_RECONNECT_ATTEMPTS = 3
        reconnect_attempts = 0
        try:
            while self._running:
                try:
                    tick = self._tick_queue.get(timeout=1.0)
                    if tick is None:
                        break
                    no_tick_seconds = 0
                    reconnect_attempts = 0  # Reset reconnect count after receiving a tick.
                    yield tick
                except _queue.Empty:
                    no_tick_seconds += 1
                    if no_tick_seconds >= NO_TICK_WARN_THRESHOLD:
                        reconnect_attempts += 1
                        if reconnect_attempts > MAX_RECONNECT_ATTEMPTS:
                            logger.error("STREAM FATAL: %d reconnect attempts failed, giving up",
                                         MAX_RECONNECT_ATTEMPTS)
                            break
                        logger.warning(
                            "STREAM RECONNECT: no ticks for %d seconds — "
                            "attempting reconnect (%d/%d)",
                            no_tick_seconds, reconnect_attempts, MAX_RECONNECT_ATTEMPTS)
                        # Trigger disconnect callback to check positions and market-sell if needed.
                        if self._on_disconnect is not None:
                            try:
                                self._on_disconnect()
                            except Exception as dc_err:
                                logger.error("on_disconnect callback error: %s", dc_err,
                                             exc_info=True)
                        # Reconnect: stop -> drain queue -> reset stream -> start.
                        try:
                            self.stop(_for_reconnect=True)
                            # Drain any stale ticks that may remain in the queue.
                            while not self._tick_queue.empty():
                                try:
                                    self._tick_queue.get_nowait()
                                except _queue.Empty:
                                    break
                            time.sleep(2)
                            # Create a new Stream instance; the old instance's event loop cannot be reused.
                            self._adapter.reset_stream()
                            self._running = True  # stop() sets this to False.
                            self.start()
                            logger.info("STREAM RECONNECT succeeded")
                        except Exception as rc_err:
                            logger.error("STREAM RECONNECT failed: %s", rc_err, exc_info=True)
                        no_tick_seconds = 0
                    continue
        except KeyboardInterrupt:
            logger.info("KeyboardInterrupt received, stopping stream.")
        finally:
            self.stop()

    def start(self) -> None:
        """Start the WebSocket connection and subscribe to data streams."""
        if self._running:
            return
        streamer = self._adapter.stream
        self._running = True
        if self._use_start_auto:
            streamer.start_auto(
                receiver=self._response_handler,
                start_time=self._market_start,
                stop_time=self._market_end,
                now_timezone=NY_TZ,
                daemon=True,
            )
        else:
            streamer.start(receiver=self._response_handler, daemon=True)
        time.sleep(1)
        streamer.send(streamer.level_one_equities(self._symbol, EQUITY_FIELDS, command="ADD"))
        logger.info("Subscribed to LEVELONE_EQUITIES for %s", self._symbol)
        if self._acct_activity_handler is not None:
            streamer.send(streamer.account_activity("Account Activity", "0,1,2,3"))
            logger.info("Subscribed to ACCT_ACTIVITY stream")

    def stop(self, *, _for_reconnect: bool = False) -> None:
        """Stop the stream connection and clean up resources.

        When _for_reconnect=True, do not put the None sentinel and do not close the CSV;
        this is used internally during reconnect.
        """
        if not self._running:
            return
        self._running = False
        if not _for_reconnect:
            self._tick_queue.put(None)
        if self._acct_activity_handler is not None:
            try:
                streamer = self._adapter.stream
                streamer.send(streamer.account_activity("Account Activity", "0,1,2,3", command="UNSUBS"))
            except Exception:
                pass
        if not _for_reconnect and self._csv_file is not None:
            self._csv_file.close()
            self._csv_file = None
        try:
            self._adapter.stream.stop()
        except Exception:
            pass
        logger.info("SchwabStreamFeed stopped.")

    def _response_handler(self, message: str) -> None:
        """Handle raw WebSocket messages, parsing ticks into the queue or calling ACCT_ACTIVITY callbacks."""
        try:
            msg = json.loads(message)
        except json.JSONDecodeError:
            return
        if "notify" in msg or "data" not in msg:
            return
        for block in msg["data"]:
            service = block.get("service", "")
            if service == "ACCT_ACTIVITY" and self._acct_activity_handler:
                for item in block.get("content", []):
                    try:
                        self._acct_activity_handler(item)
                    except Exception:
                        logger.warning("ACCT_ACTIVITY handler error", exc_info=True)
                continue
            timestamp_ms = block.get("timestamp")
            if timestamp_ms is None:
                continue
            dt_utc = datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)
            dt_ny = dt_utc.astimezone(NY_TZ)
            for quote in block.get("content", []):
                symbol = quote.get("key", self._symbol)
                tick = Tick(
                    symbol=symbol, timestamp_ms=timestamp_ms, dt=dt_ny,
                    bid=_safe_float(quote.get("1")), ask=_safe_float(quote.get("2")),
                    last=_safe_float(quote.get("3")), bid_size=_safe_int(quote.get("4")),
                    ask_size=_safe_int(quote.get("5")), total_volume=_safe_int(quote.get("8")),
                    high=_safe_float(quote.get("10")), low=_safe_float(quote.get("11")),
                )
                self._tick_queue.put(tick)
                self._log_tick_csv(tick, dt_ny)

    def _log_tick_csv(self, tick: Tick, dt_ny: datetime) -> None:
        """Write Tick data to the CSV file when csv_log_dir is enabled."""
        if self._csv_file is None:
            return
        row = {"symbol": tick.symbol, "bid": tick.bid, "ask": tick.ask, "last": tick.last,
               "bidSize": tick.bid_size, "askSize": tick.ask_size, "volume": tick.total_volume,
               "high": tick.high, "low": tick.low, "timestamp": tick.timestamp_ms,
               "datetime": dt_ny.strftime("%Y-%m-%d %H:%M:%S")}
        if self._csv_writer is None:
            self._csv_writer = csv.DictWriter(self._csv_file, fieldnames=row.keys())
            self._csv_writer.writeheader()
        self._csv_writer.writerow(row)
        self._csv_file.flush()


# ======================================================================
# Bar aggregator: aggregate the Tick stream into 1-second OHLCV bars.
# ======================================================================

class BarAggregator:
    """Aggregate a real-time Tick stream into 1-second OHLCV bars.

    Principle:
    - For each received Tick, use timestamp_ms to decide whether it belongs to the current second
    - When a new second arrives, emit the previous second's Bar
    - Volume = current total_volume - previous second total_volume
    """

    def __init__(self, on_bar: Callable[[Bar], None] | None = None) -> None:
        self._on_bar = on_bar                          # Callback when each bar completes.
        self._current_second: int | None = None        # Current aggregating second, Unix seconds.
        self._bar_dt: datetime | None = None           # Current bar timestamp.
        self._open: float | None = None                # Bar open price.
        self._high: float | None = None                # Bar high price.
        self._low: float | None = None                 # Bar low price.
        self._close: float | None = None               # Bar close price.
        self._tick_count: int = 0                      # Number of ticks in the current bar.
        self._last_total_volume: int | None = None     # Previous second's total volume.
        self._current_total_volume: int | None = None  # Current second's total volume.
        self._completed_bars: list[Bar] = []           # Completed bar cache.
        self._first_bar: bool = True                   # Marks the first bar for special volume handling.
        self._last_known_last: float | None = None     # Previous known last price for forward fill.

    def on_tick(self, tick: Tick) -> Bar | None:
        """Process one Tick and return the completed Bar if the current second ended."""
        tick_second = tick.timestamp_ms // 1000
        completed: Bar | None = None
        if self._current_second is not None and tick_second != self._current_second:
            completed = self._emit()
        if self._current_second is None or tick_second != self._current_second:
            self._current_second = tick_second
            self._bar_dt = tick.dt.replace(microsecond=0)
            self._open = None
            self._high = None
            self._low = None
            self._close = None
            self._tick_count = 0
            self._current_total_volume = None
        last = tick.last
        if last is None:
            last = self._last_known_last          # Forward fill.
        else:
            self._last_known_last = last
        if last is not None:
            if self._open is None:
                self._open = last
            if self._high is None or last > self._high:
                self._high = last
            if self._low is None or last < self._low:
                self._low = last
            self._close = last
            self._tick_count += 1
        if tick.total_volume is not None:
            self._current_total_volume = tick.total_volume
        return completed

    def flush(self) -> Bar | None:
        """Force-output the current unfinished bar for market-close cleanup."""
        if self._current_second is not None and self._tick_count > 0:
            return self._emit()
        self._reset()
        return None

    def drain(self) -> list[Bar]:
        """Return all completed bars and clear the cache."""
        bars = self._completed_bars[:]
        self._completed_bars.clear()
        return bars

    def _emit(self) -> Bar | None:
        if self._open is None or self._bar_dt is None:
            self._reset()
            return None
        volume = 0.0
        if self._current_total_volume is not None:
            if self._last_total_volume is not None and not self._first_bar:
                vol_delta = self._current_total_volume - self._last_total_volume
                volume = max(vol_delta, 0)
            self._last_total_volume = self._current_total_volume
        self._first_bar = False
        bar = Bar(dt=self._bar_dt, open=self._open, high=self._high, low=self._low,
                  close=self._close, volume=volume)
        if self._on_bar is not None:
            self._on_bar(bar)
        self._completed_bars.append(bar)
        self._reset()
        return bar

    def _reset(self) -> None:
        self._current_second = None
        self._bar_dt = None
        self._open = None
        self._high = None
        self._low = None
        self._close = None
        self._tick_count = 0
        self._current_total_volume = None


# ======================================================================
# Engine: core trading state machine.
# ======================================================================

def _json_dumps_lower_keys_round3(d: dict) -> str:
    """Lowercase dict keys, round values to 3 decimals, and output compact JSON."""
    out = {}
    for k, v in (d or {}).items():
        kk = str(k).strip().lower()
        if isinstance(v, (int, float)):
            out[kk] = r3(v)
        else:
            out[kk] = v
    return json.dumps(out, ensure_ascii=False, separators=(",", ":"))


def _new_buy_state() -> dict:
    """Create a new buy-state dictionary, one per strategy.

    Fields:
    - pending_buy: (limit_price, shares, order_time) or None
    - params_used: copy of strategy params used when the buy order was triggered
    - stage: current stage (0/1/2)
    - last_limit_update_time: time when the limit price was last updated
    - order_id: Schwab order ID in live mode
    - last_live_limit: last limit submitted in live mode
    - cmd_pending: whether a command is currently executing in OrderWorker
    """
    return {
        "pending_buy": None,
        "params_used": None,
        "stage": 0,
        "last_limit_update_time": None,
        "order_id": None,
        "last_live_limit": None,
        "cmd_pending": False,
    }


class Engine:
    """Single-position trading state machine for live trading.

    State-machine flow:
    flat -> BUY_CREATED(create buy) -> BUY_FILLED(buy fill) ->
    SELL_CREATED(create sell) -> SELL_FILLED(sell fill) -> cooldown -> flat

    Sends real orders through SchwabGateway, or uses dry_run mode.
    """

    def __init__(
        self,
        config: dict,                                  # Global config dictionary.
        symbol_key: str = "qqq",                       # Symbol key, lowercase.
        live_gateway: object | None = None,            # Live gateway, a SchwabGateway instance.
    ) -> None:
        self._config = config
        self._symbol_key = symbol_key
        g = config["global"]

        # Global parameters.
        self._market_close_time: dtime = g["market_close_time"]       # Market close time.
        self._buy_cutoff_minutes: int = g["buy_cutoff_minutes"]       # Minutes before close when buying is blocked.
        self._max_history: int = g["max_history"]                     # Maximum retained price history length.
        self._slope_short_window: int = g["slope_short_window"]       # Short-term slope window.
        self._slope_long_window: int = g["slope_long_window"]          # Long-term slope window.
        self._rolling_window_n: int = int(g.get("rolling_window_n", 12))  # Rolling window size.
        self._buy_limit_update_interval_s: float = float(g.get("buy_limit_update_interval_seconds", 1))  # Limit update interval.

        self._live_gw = live_gateway                       # Live gateway reference.

        sc = resolve_symbol_config(config, symbol_key)
        enabled = sc.get("enabled_strategies", ["a", "b"])
        self._strategies = get_strategies(config, enabled)
        # Buy-state dictionary per strategy.
        self._buy_states = {p["name"]: _new_buy_state() for p in self._strategies}

        # Price history.
        self._history_all: list[float] = []        # All historical close prices.
        self._rolling_closes: list[float] = []     # Close prices in the rolling window.

        # Position state.
        self._position_owner: str | None = None    # Strategy name that owns the position.
        self._position_params: dict | None = None  # Strategy params used for the position.
        self._held_shares: int = 0                 # Held shares.
        self._entry_price: float | None = None     # Entry price.
        self._entry_time: datetime | None = None   # Entry time.

        # Sell state.
        self._pending_sell: tuple | None = None    # (sell_price, shares, order_time) or None.
        self._sell_stage: int = 0                  # Sell stage.

        self._sell_order_id: str | None = None             # Live sell order ID.
        self._sell_last_live_limit: float | None = None    # Last live sell-order limit.
        self._awaiting_market_sell: bool = False            # Whether waiting for a market sell fill.
        self._market_sell_order_id: str | None = None      # Market sell order ID.

        self._cooldown_until: datetime | None = None  # Cooldown end time.

        # MFE/MAE tracking: maximum favorable/adverse excursion.
        self._mfe: float = 0.0                     # Maximum Favorable Excursion
        self._mae: float = 0.0                     # Maximum Adverse Excursion
        self._best_price: float | None = None      # Highest price during the position.
        self._worst_price: float | None = None     # Lowest price during the position.

        self._capital: float = float(sc["initial_capital"])  # Available capital.
        self._symbol: str = sc.get("symbol", symbol_key.upper())  # Stock symbol.

        self._live_orders_sent: int = 0             # Number of live orders sent.
        self._live_fills_confirmed: int = 0         # Number of live fills confirmed.

        # Sell-command pending-confirmation flag.
        self._sell_cmd_pending: bool = False

        # Asynchronous order execution queues.
        self._order_cmd_queue: _queue.Queue[OrderCommand | None] = _queue.Queue()
        self._order_event_queue: _queue.Queue[OrderResult] = _queue.Queue()

        # Start the OrderWorker background thread.
        self._order_worker: OrderWorker | None = None
        if self._live_gw is not None:
            self._order_worker = OrderWorker(
                gateway=self._live_gw, symbol=self._symbol,
                cmd_queue=self._order_cmd_queue,
                event_queue=self._order_event_queue,
            )
            self._order_worker.start()
            logger.info("OrderWorker thread started for %s", self._symbol)

        # Structured trade log in JSON Lines format.
        log_dir = Path("logs")
        log_dir.mkdir(parents=True, exist_ok=True)
        trade_log_path = log_dir / f"trades-{self._symbol}-{_now().strftime('%Y%m%d')}.jsonl"
        self._trade_log_file = open(trade_log_path, "a", encoding="utf-8")
        logger.info("Structured trade log: %s", trade_log_path)

        # Counter for periodically cleaning up old orders.
        self._bar_count_for_cleanup: int = 0

    @property
    def capital(self) -> float:
        """Current available capital."""
        return self._capital

    @property
    def live_summary(self) -> dict:
        """Live-mode summary stats: orders sent and fills confirmed."""
        return {"orders_sent": self._live_orders_sent, "fills_confirmed": self._live_fills_confirmed}

    def _log_trade_event(self, dt: datetime, event: str, details: str, price: float) -> None:
        """Write a trading event to the structured JSON Lines log file."""
        record = {
            "ts": dt.strftime("%Y-%m-%d %H:%M:%S"),
            "event": event,
            "symbol": self._symbol,
            "price": round(price, 3),
            "capital": round(self._capital, 2),
            "position_owner": self._position_owner,
            "held_shares": self._held_shares,
            "entry_price": round(self._entry_price, 3) if self._entry_price else None,
            "mfe": round(self._mfe, 3) if self._entry_price else None,
            "mae": round(self._mae, 3) if self._entry_price else None,
            "details": details,
        }
        try:
            self._trade_log_file.write(json.dumps(record, ensure_ascii=False) + "\n")
            self._trade_log_file.flush()
        except Exception:
            logger.warning("Failed to write trade log", exc_info=True)

    def stop_worker(self) -> None:
        """Stop the OrderWorker background thread during program exit."""
        if self._order_worker is not None:
            self._order_cmd_queue.put(None)
            self._order_worker.stop()
            self._order_worker.join(timeout=5)
            logger.info("OrderWorker thread joined")

    def _drain_order_events(self, dt: datetime, high_price: float, low_price: float) -> list[str]:
        """Drain completed OrderResult objects from the event queue and update Engine state.

        Return generated (event, event_details) tuples for on_bar.
        """
        events_out: list[tuple[str, str]] = []
        while True:
            try:
                result = self._order_event_queue.get_nowait()
            except _queue.Empty:
                break

            rt = result.result_type

            # ---- Buy-related results ----
            if rt == "BUY_SUBMITTED":
                name = result.strategy_name
                st = self._buy_states.get(name)
                if st is not None:
                    st["order_id"] = result.order_id
                    st["last_live_limit"] = result.limit_price
                    st["cmd_pending"] = False
                    self._live_orders_sent += 1
                    logger.info("ENGINE BUY submitted (async): strat=%s id=%s limit=%s",
                                name, result.order_id, result.limit_price)

            elif rt == "BUY_REPLACED":
                name = result.strategy_name
                st = self._buy_states.get(name)
                if st is not None:
                    st["order_id"] = result.order_id
                    st["last_live_limit"] = result.limit_price
                    st["cmd_pending"] = False
                    self._live_orders_sent += 1

            elif rt == "BUY_FILLED":
                name = result.strategy_name
                st = self._buy_states.get(name)
                if st is not None and st.get("pending_buy") is not None:
                    st["cmd_pending"] = False
                    self._live_fills_confirmed += 1
                    fill_price = result.fill_price or 0
                    fill_qty = result.fill_quantity or 1
                    cost = fill_price * fill_qty
                    self._capital -= cost
                    self._position_owner = name
                    self._held_shares = fill_qty
                    self._entry_price = fill_price
                    self._entry_time = dt
                    self._position_params = dict(st["params_used"]) if st["params_used"] else None
                    st["pending_buy"] = None
                    st["params_used"] = None
                    st["stage"] = 0
                    st["last_limit_update_time"] = None
                    st["order_id"] = None
                    st["last_live_limit"] = None
                    self._best_price = high_price
                    self._worst_price = low_price
                    self._mfe = self._best_price - self._entry_price
                    self._mae = self._entry_price - self._worst_price
                    events_out.append(("BUY_FILLED",
                        f"owner={name} qty={fill_qty} fill={fill_price:.3f} capital={self._capital:.2f}"))
                    logger.info("ENGINE BUY filled (async): strat=%s price=%.3f qty=%d",
                                name, fill_price, fill_qty)
                    # Cancel pending buy orders from other strategies.
                    for p in self._strategies:
                        if p["name"] != name:
                            ost = self._buy_states[p["name"]]
                            if ost.get("order_id") and not ost.get("cmd_pending"):
                                self._order_cmd_queue.put(OrderCommand(
                                    cmd_type="CANCEL_BUY", strategy_name=p["name"],
                                    order_id=ost["order_id"]))
                                ost["cmd_pending"] = True
                            ost["pending_buy"] = None
                            ost["params_used"] = None
                            ost["stage"] = 0
                            ost["last_limit_update_time"] = None

            elif rt == "BUY_CANCELLED":
                name = result.strategy_name
                st = self._buy_states.get(name)
                if st is not None:
                    st["order_id"] = None
                    st["last_live_limit"] = None
                    st["cmd_pending"] = False
                    logger.info("ENGINE BUY cancelled (async): strat=%s", name)

            elif rt == "BUY_ABORTED":
                name = result.strategy_name
                st = self._buy_states.get(name)
                if st is not None:
                    st["cmd_pending"] = False
                    params_snapshot = dict(st["params_used"]) if st["params_used"] else None
                    st["pending_buy"] = None
                    st["params_used"] = None
                    st["stage"] = 0
                    st["last_limit_update_time"] = None
                    st["order_id"] = None
                    st["last_live_limit"] = None
                    logger.warning("ENGINE BUY aborted (has position): strat=%s", name)
                    # If engine doesn't track a position, adopt the orphan position
                    if self._position_owner is None and self._held_shares == 0:
                        logger.warning("ENGINE: orphan position detected — adopting")
                        acct_info = result.raw if isinstance(result.raw, dict) else {}
                        positions = acct_info.get("positions", [])
                        pos = next((p for p in positions
                                    if p["symbol"].upper() == self._symbol.upper()), None)
                        if pos:
                            fill_qty = int(pos["quantity"])
                            fill_price = pos.get("market_value", 0) / fill_qty if fill_qty else price
                        else:
                            fill_qty = 1
                            fill_price = price
                        self._position_owner = name
                        self._held_shares = fill_qty
                        self._entry_price = fill_price
                        self._entry_time = dt
                        self._position_params = params_snapshot
                        self._capital -= fill_price * fill_qty
                        self._best_price = high_price
                        self._worst_price = low_price
                        self._mfe = self._best_price - self._entry_price
                        self._mae = self._entry_price - self._worst_price
                        events_out.append(("BUY_FILLED",
                            f"owner={name} qty={fill_qty} fill={fill_price:.3f} "
                            f"capital={self._capital:.2f} (orphan_adopted)"))

            elif rt in ("BUY_REJECTED", "BUY_REPLACE_REJECTED"):
                name = result.strategy_name
                st = self._buy_states.get(name)
                if st is not None:
                    st["cmd_pending"] = False
                    logger.warning("ENGINE %s: strat=%s", rt, name)

            # ---- Sell-related results ----
            elif rt == "SELL_SUBMITTED":
                self._sell_order_id = result.order_id
                self._sell_last_live_limit = result.limit_price
                self._sell_cmd_pending = False
                self._live_orders_sent += 1
                # Reset order_time to now so reprice/timeout counts from actual submission
                if self._pending_sell is not None:
                    sell_price, sell_shares, _ = self._pending_sell
                    self._pending_sell = (sell_price, sell_shares, dt)
                logger.info("ENGINE SELL submitted (async): id=%s limit=%s",
                            result.order_id, result.limit_price)

            elif rt == "SELL_REPLACED":
                self._sell_order_id = result.order_id
                self._sell_last_live_limit = result.limit_price
                self._sell_cmd_pending = False
                self._live_orders_sent += 1

            elif rt == "SELL_FILLED":
                self._sell_cmd_pending = False
                if self._held_shares <= 0:
                    logger.warning("ENGINE SELL_FILLED ignored — no position (duplicate fill event)")
                else:
                    self._live_fills_confirmed += 1
                    fill_qty = result.fill_quantity or 0
                    fill_price = result.fill_price or 0
                    was_market_sell = self._awaiting_market_sell
                    cooldown_s = (self._position_params.get("sell_timeout_cooldown_seconds", 5)
                                  if self._position_params else 5)
                    fully_sold = self._handle_sell_fill(fill_qty, fill_price, dt)
                    event_tag = "SELL_FILLED" if fully_sold else "SELL_PARTIAL_FILLED"
                    events_out.append((event_tag,
                        f"owner={self._position_owner} qty={fill_qty} fill={fill_price:.3f} "
                        f"remaining={self._held_shares} MFE={self._mfe:.3f} MAE={self._mae:.3f}"))
                    if fully_sold:
                        self._awaiting_market_sell = False
                        self._market_sell_order_id = None
                        if was_market_sell:
                            self._cooldown_until = dt + timedelta(seconds=cooldown_s)

            elif rt == "SELL_CANCELLED":
                self._sell_order_id = None
                self._sell_last_live_limit = None
                self._sell_cmd_pending = False
                logger.info("ENGINE SELL cancelled (async)")

            elif rt in ("SELL_ABORTED", "SELL_REJECTED", "SELL_REPLACE_REJECTED"):
                self._sell_cmd_pending = False
                logger.warning("ENGINE %s", rt)

            elif rt == "MARKET_SELL_SUBMITTED":
                self._market_sell_order_id = result.order_id
                self._sell_cmd_pending = False
                self._awaiting_market_sell = True
                self._live_orders_sent += 1
                logger.warning("ENGINE MARKET SELL submitted (async): id=%s", result.order_id)

            elif rt == "MARKET_SELL_NO_POSITION":
                self._sell_cmd_pending = False
                logger.warning("ENGINE MARKET SELL no position, inferring already sold")
                # Add proceeds back to capital using entry price as estimate
                inferred_qty = self._held_shares or 0
                inferred_price = self._entry_price or 0
                if inferred_qty > 0 and inferred_price > 0:
                    self._capital += inferred_qty * inferred_price
                events_out.append(("SELL_FILLED_INFERRED",
                    f"owner={self._position_owner} qty={inferred_qty} "
                    f"inferred_price={inferred_price:.3f}"))
                self._clear_position()

            # ---- Generic fill detection from OrderWorker periodic polling ----
            elif rt == "FILL_DETECTED":
                oid = result.order_id
                handled = False
                # Check whether it matches a sell order.
                if oid in (self._sell_order_id, self._market_sell_order_id):
                    if self._held_shares <= 0:
                        logger.warning("ENGINE FILL_DETECTED(sell) ignored — no position (duplicate)")
                    else:
                        self._live_fills_confirmed += 1
                        fill_qty = result.fill_quantity or 0
                        fill_price = result.fill_price or 0
                        was_market_sell = self._awaiting_market_sell
                        cooldown_s = (self._position_params.get("sell_timeout_cooldown_seconds", 5)
                                      if self._position_params else 5)
                        fully_sold = self._handle_sell_fill(fill_qty, fill_price, dt)
                        event_tag = "SELL_FILLED" if fully_sold else "SELL_PARTIAL_FILLED"
                        events_out.append((event_tag,
                            f"owner={self._position_owner} qty={fill_qty} fill={fill_price:.3f} "
                            f"remaining={self._held_shares}"))
                        if fully_sold:
                            self._awaiting_market_sell = False
                            self._market_sell_order_id = None
                            if was_market_sell:
                                self._cooldown_until = dt + timedelta(seconds=cooldown_s)
                    handled = True
                # Check whether it matches a buy order.
                if not handled:
                    for p in self._strategies:
                        st = self._buy_states[p["name"]]
                        if st.get("order_id") == oid and st.get("pending_buy") is not None:
                            self._live_fills_confirmed += 1
                            fill_price = result.fill_price or 0
                            fill_qty = result.fill_quantity or 1
                            cost = fill_price * fill_qty
                            self._capital -= cost
                            self._position_owner = p["name"]
                            self._held_shares = fill_qty
                            self._entry_price = fill_price
                            self._entry_time = dt
                            self._position_params = dict(st["params_used"]) if st["params_used"] else None
                            st["pending_buy"] = None
                            st["params_used"] = None
                            st["stage"] = 0
                            st["last_limit_update_time"] = None
                            st["order_id"] = None
                            st["last_live_limit"] = None
                            st["cmd_pending"] = False
                            self._best_price = high_price
                            self._worst_price = low_price
                            self._mfe = self._best_price - self._entry_price
                            self._mae = self._entry_price - self._worst_price
                            events_out.append(("BUY_FILLED",
                                f"owner={p['name']} qty={fill_qty} fill={fill_price:.3f} "
                                f"capital={self._capital:.2f}"))
                            # Cancel other strategies.
                            for other in self._strategies:
                                if other["name"] != p["name"]:
                                    ost = self._buy_states[other["name"]]
                                    if ost.get("order_id") and not ost.get("cmd_pending"):
                                        self._order_cmd_queue.put(OrderCommand(
                                            cmd_type="CANCEL_BUY", strategy_name=other["name"],
                                            order_id=ost["order_id"]))
                                        ost["cmd_pending"] = True
                                    ost["pending_buy"] = None
                                    ost["params_used"] = None
                                    ost["stage"] = 0
                                    ost["last_limit_update_time"] = None
                            handled = True
                            break

        return events_out

    def on_bar(self, bar: Bar) -> dict:
        """Process one bar and return the full state snapshot dictionary.

        Core logic:
        0) Consume asynchronous OrderWorker results (non-blocking)
        A) Update MFE/MAE while holding a position
        A2) Force liquidation before market close
        B) When holding a position, manage sells (create/reprice/timeout), all non-blocking
        C) When flat, manage buys (signal evaluation/create new order), all non-blocking
        """
        dt = bar.dt
        open_price = bar.open
        high_price = bar.high
        low_price = bar.low
        close_price = bar.close
        volume = bar.volume
        price = close_price
        hl_diff = high_price - low_price

        self._history_all.append(price)
        self._rolling_closes.append(close_price)
        if len(self._rolling_closes) > self._rolling_window_n:
            self._rolling_closes.pop(0)

        close_range = None
        rank_position = None
        if len(self._rolling_closes) >= 1:
            close_range = max(self._rolling_closes) - min(self._rolling_closes)
            cur = self._rolling_closes[-1]
            sorted_vals = sorted(self._rolling_closes)
            k = sum(1 for x in self._rolling_closes if x == cur)
            seen = 0
            for i, v in enumerate(sorted_vals, start=1):
                if v == cur:
                    seen += 1
                    if seen == k:
                        rank_position = i
                        break

        keep_last_n(self._history_all, self._max_history)

        slope_short = calc_slope(self._history_all, self._slope_short_window)
        slope_long = calc_slope(self._history_all, self._slope_long_window)

        market_close_dt = datetime.combine(dt.date(), self._market_close_time, tzinfo=dt.tzinfo)
        buy_cutoff_dt = market_close_dt - timedelta(minutes=self._buy_cutoff_minutes)
        too_close_to_close = dt >= buy_cutoff_dt

        cooldown_active = self._cooldown_until is not None and dt < self._cooldown_until
        cooldown_remaining_s = (self._cooldown_until - dt).total_seconds() if cooldown_active else 0.0
        if self._cooldown_until is not None and dt >= self._cooldown_until:
            self._cooldown_until = None
            cooldown_active = False
            cooldown_remaining_s = 0.0

        event = ""
        event_details = ""

        # 0) Consume asynchronous OrderWorker results (non-blocking).
        async_events = self._drain_order_events(dt, high_price, low_price)
        if async_events:
            # Use the first event as this bar's primary event.
            event, event_details = async_events[0]
            # Log subsequent events as well.
            for ev_tag, ev_detail in async_events[1:]:
                logger.info("%s | %s | %s", dt, ev_tag, ev_detail)
                self._log_trade_event(dt, ev_tag, ev_detail, price)

        # A) Update in-position MFE/MAE: maximum favorable/adverse excursion.
        if self._position_owner is not None and self._entry_price is not None:
            self._best_price = high_price if self._best_price is None else max(self._best_price, high_price)
            self._worst_price = low_price if self._worst_price is None else min(self._worst_price, low_price)
            self._mfe = self._best_price - self._entry_price
            self._mae = self._entry_price - self._worst_price

        # A2) Force liquidation before close, within 1 minute of market close.
        force_close_dt = market_close_dt - timedelta(minutes=1)
        if (self._position_owner is not None and dt >= force_close_dt
                and not self._awaiting_market_sell and not self._sell_cmd_pending):
            logger.warning("FORCE CLOSE: position %s x%d at %s (market closing at %s)",
                           self._position_owner, self._held_shares, dt, market_close_dt)
            if self._pending_sell is not None and self._sell_order_id and not self._sell_cmd_pending:
                self._order_cmd_queue.put(OrderCommand(
                    cmd_type="CANCEL_SELL", order_id=self._sell_order_id))
                self._pending_sell = None
            self._order_cmd_queue.put(OrderCommand(
                cmd_type="MARKET_SELL", quantity=self._held_shares,
                reason="FORCE_CLOSE"))
            self._sell_cmd_pending = True
            self._awaiting_market_sell = True
            if event == "":
                event = "FORCE_CLOSE_MARKET_SELL"
                event_details = (f"owner={self._position_owner} qty={self._held_shares} "
                                 f"close_price={price:.3f} MFE={self._mfe:.3f} MAE={self._mae:.3f}")

        # B) Holding a position => manage sell orders (non-blocking).
        if self._position_owner is not None and self._position_params is not None:
            if self._awaiting_market_sell:
                pass  # Fill detection is handled by OrderWorker periodic polling + _drain_order_events.

            elif not self._awaiting_market_sell and not self._sell_cmd_pending:
                if self._pending_sell is None:
                    sell_tp = self._position_params["sell_take_profit"]
                    sell_price = self._entry_price + sell_tp
                    self._pending_sell = (sell_price, self._held_shares, dt)
                    self._sell_stage = 0
                    if event == "":
                        event = "SELL_CREATED"
                        event_details = (f"owner={self._position_owner} qty={self._held_shares} "
                                         f"limit={sell_price:.3f} tp={sell_tp:.3f}")
                    self._order_cmd_queue.put(OrderCommand(
                        cmd_type="SUBMIT_SELL", quantity=self._held_shares,
                        limit_price=sell_price, strategy_name=self._position_owner or ""))
                    self._sell_cmd_pending = True

                if self._pending_sell is not None and not self._sell_cmd_pending:
                    sell_price, sell_shares, order_time = self._pending_sell
                    elapsed = (dt - order_time).total_seconds()
                    new_stage = calc_stage(elapsed, self._position_params["sell_timeout_seconds"])

                    # Stage changed -> reprice.
                    if new_stage != self._sell_stage:
                        self._sell_stage = new_stage
                        new_tp = adjust_sell_tp(self._position_params["sell_take_profit"], self._sell_stage)
                        new_sell_price = self._entry_price + new_tp
                        self._pending_sell = (new_sell_price, sell_shares, order_time)
                        if event == "":
                            event = "SELL_REPRICE"
                            event_details = (f"stage={self._sell_stage} elapsed={elapsed:.1f}s "
                                             f"new_tp={new_tp:.3f} new_limit={new_sell_price:.3f}")
                        if self._sell_order_id:
                            self._order_cmd_queue.put(OrderCommand(
                                cmd_type="REPLACE_SELL", order_id=self._sell_order_id,
                                quantity=sell_shares, limit_price=new_sell_price))
                            self._sell_cmd_pending = True

                    # Timeout -> cancel limit order + market sell.
                    if (self._pending_sell is not None and not self._sell_cmd_pending
                            and dt - order_time > timedelta(seconds=self._position_params["sell_timeout_seconds"])):
                        if self._sell_order_id:
                            self._order_cmd_queue.put(OrderCommand(
                                cmd_type="CANCEL_SELL", order_id=self._sell_order_id))
                        self._pending_sell = None
                        self._order_cmd_queue.put(OrderCommand(
                            cmd_type="MARKET_SELL", quantity=self._held_shares,
                            reason="SELL_TIMEOUT_MARKET"))
                        self._sell_cmd_pending = True
                        self._awaiting_market_sell = True
                        if event == "":
                            event = "SELL_TIMEOUT_MARKET"
                            event_details = _json_dumps_lower_keys_round3({
                                "owner": self._position_owner, "qty": self._held_shares,
                                "close_price": price, "mfe": self._mfe, "mae": self._mae,
                            })

            winner_name = ""
            signal_map = {}

        else:
            # C) Flat => manage pending buy orders + check signals (non-blocking).
            for p in self._strategies:
                name = p["name"]
                st = self._buy_states[name]
                if st["pending_buy"] is None or st["params_used"] is None:
                    continue
                if st.get("cmd_pending"):
                    continue  # Wait for OrderWorker response.

                buy_price, buy_shares, order_time = st["pending_buy"]
                elapsed = (dt - order_time).total_seconds()
                timeout_s = st["params_used"]["buy_timeout_seconds"]
                new_stage = calc_stage(elapsed, timeout_s)

                # Stage changed -> reprice.
                if new_stage != st["stage"] and event == "":
                    st["stage"] = new_stage
                    new_buf = adjust_buy_buffer(st["params_used"]["buy_price_buffer"], st["stage"])
                    new_limit = price + new_buf
                    st["pending_buy"] = (new_limit, buy_shares, order_time)
                    event = "BUY_REPRICE"
                    event_details = (f"strat={name} stage={st['stage']} elapsed={elapsed:.1f}s "
                                     f"new_limit={new_limit:.3f}")
                    if st.get("order_id"):
                        old_limit = st.get("last_live_limit") or 0
                        if abs(new_limit - old_limit) >= 0.001:
                            self._order_cmd_queue.put(OrderCommand(
                                cmd_type="REPLACE_BUY", strategy_name=name,
                                order_id=st["order_id"], quantity=buy_shares,
                                limit_price=new_limit))
                            st["cmd_pending"] = True

                # Periodic limit update; skip if already past timeout so the timeout check can fire.
                if not st.get("cmd_pending") and elapsed <= timeout_s:
                    interval_s = self._buy_limit_update_interval_s
                    allow_update = True
                    if interval_s > 0:
                        lut = st.get("last_limit_update_time")
                        if lut is not None:
                            age_since_update = (dt - lut).total_seconds()
                            allow_update = age_since_update >= interval_s
                    if allow_update and st.get("order_id"):
                        new_buf = adjust_buy_buffer(st["params_used"]["buy_price_buffer"], st["stage"])
                        new_limit = price + new_buf
                        old_limit = st.get("last_live_limit") or 0
                        if abs(new_limit - old_limit) >= 0.001:
                            st["pending_buy"] = (new_limit, buy_shares, order_time)
                            st["last_limit_update_time"] = dt
                            self._order_cmd_queue.put(OrderCommand(
                                cmd_type="REPLACE_BUY", strategy_name=name,
                                order_id=st["order_id"], quantity=buy_shares,
                                limit_price=new_limit))
                            st["cmd_pending"] = True

                # Timeout -> cancel buy order.
                if (not st.get("cmd_pending") and st["pending_buy"] is not None
                        and dt - order_time > timedelta(seconds=timeout_s)):
                    if st.get("order_id"):
                        self._order_cmd_queue.put(OrderCommand(
                            cmd_type="CANCEL_BUY", strategy_name=name,
                            order_id=st["order_id"]))
                        st["cmd_pending"] = True
                    st["pending_buy"] = None
                    st["params_used"] = None
                    st["stage"] = 0
                    st["last_limit_update_time"] = None
                    if event == "":
                        event = "BUY_TIMEOUT"
                        event_details = f"strat={name} timeout={timeout_s}s"

            signal_map = {p["name"]: buy_signal_for_strategy(p, price, self._history_all)
                          for p in self._strategies}
            candidates = [p for p in self._strategies if signal_map[p["name"]]]
            winner = max(candidates, key=lambda x: x["priority"]) if candidates else None
            winner_name = winner["name"] if winner else ""

            if (self._position_owner is None and not cooldown_active
                    and not too_close_to_close and winner is not None):
                # Cancel pending buy orders from lower-priority strategies.
                for p in self._strategies:
                    if p["name"] == winner_name:
                        continue
                    if p["priority"] < winner["priority"]:
                        st = self._buy_states[p["name"]]
                        if st["pending_buy"] is not None or st.get("order_id"):
                            if st.get("order_id") and not st.get("cmd_pending"):
                                self._order_cmd_queue.put(OrderCommand(
                                    cmd_type="CANCEL_BUY", strategy_name=p["name"],
                                    order_id=st["order_id"]))
                                st["cmd_pending"] = True
                            st["pending_buy"] = None
                            st["params_used"] = None
                            st["stage"] = 0
                            st["last_limit_update_time"] = None
                            if event == "":
                                event = "BUY_CANCELLED_BY_HIGHER_PRIORITY"
                                event_details = f"winner={winner_name} cancelled={p['name']}"

                # Submit a new buy order.
                stw = self._buy_states[winner_name]
                if stw["pending_buy"] is None and not stw.get("cmd_pending"):
                    if hl_diff >= winner["hl_diff_threshold"]:
                        ceiling = winner["price_ceiling"]
                        ceiling_ok = True if ceiling is None else price <= ceiling
                        if ceiling_ok:
                            buy_price = price + winner["buy_price_buffer"]
                            buy_shares = math.floor(self._capital / buy_price) if buy_price > 0 else 0
                            if buy_shares < 1:
                                if event == "":
                                    event = "BUY_SKIPPED_INSUFFICIENT_CAPITAL"
                                    event_details = f"capital={self._capital:.2f} buy_price={buy_price:.3f}"
                            else:
                                stw["pending_buy"] = (buy_price, buy_shares, dt)
                                stw["params_used"] = dict(winner)
                                stw["stage"] = 0
                                stw["last_limit_update_time"] = dt
                                if event == "":
                                    event = "BUY_CREATED"
                                    event_details = f"winner={winner_name} qty={buy_shares} limit={buy_price:.3f}"
                                self._order_cmd_queue.put(OrderCommand(
                                    cmd_type="SUBMIT_BUY", strategy_name=winner_name,
                                    quantity=buy_shares, limit_price=buy_price))
                                stw["cmd_pending"] = True

        if event:
            if event == "SELL_TIMEOUT_MARKET" or event == "FORCE_CLOSE_MARKET_SELL":
                logger.warning("%s | %s | %s", dt, event, event_details)
            elif event in ("BUY_REPRICE", "SELL_REPRICE"):
                logger.debug("%s | %s | %s", dt, event, event_details)
            else:
                logger.info("%s | %s | %s", dt, event, event_details)
            self._log_trade_event(dt, event, event_details, price)

        # Periodically clean up old orders, every 300 bars, about 5 minutes.
        self._bar_count_for_cleanup += 1
        if self._bar_count_for_cleanup >= 300 and self._live_gw is not None:
            self._bar_count_for_cleanup = 0
            self._live_gw.cleanup_old_orders()

        buy_snapshot = {}
        for p in self._strategies:
            st = self._buy_states[p["name"]]
            if st["pending_buy"] is None:
                buy_snapshot[p["name"]] = {"limit": None, "qty": 0, "age_s": None, "stage": 0}
            else:
                limit, qty, ot = st["pending_buy"]
                buy_snapshot[p["name"]] = {
                    "limit": float(limit), "qty": int(qty),
                    "age_s": (dt - ot).total_seconds(), "stage": int(st["stage"]),
                }

        sell_limit = None
        sell_age_s = None
        sell_qty = 0
        if self._pending_sell is not None:
            sell_limit, sell_qty, ot = self._pending_sell
            sell_age_s = (dt - ot).total_seconds()

        return {
            "dt": dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "Open": open_price, "High": high_price, "Low": low_price,
            "Close": close_price, "Volume": volume, "HL_Diff": hl_diff,
            "close_range": close_range, "rank_position": rank_position,
            "slope_short": slope_short, "slope_long": slope_long,
            "winner": winner_name,
            "signal_A": bool(signal_map.get("A", False)) if isinstance(signal_map, dict) else None,
            "signal_B": bool(signal_map.get("B", False)) if isinstance(signal_map, dict) else None,
            "event": event, "event_details": event_details,
            "capital": self._capital,
            "position_owner": self._position_owner, "held_shares": self._held_shares,
            "entry_price": self._entry_price,
            "seconds_in_trade": (dt - self._entry_time).total_seconds() if self._entry_time else None,
            "MFE": self._mfe if self._entry_price is not None else None,
            "MAE": self._mae if self._entry_price is not None else None,
            "pending_sell_limit": sell_limit, "pending_sell_qty": sell_qty,
            "pending_sell_age_s": sell_age_s, "sell_stage": self._sell_stage,
            "cooldown_active": cooldown_active, "cooldown_remaining_s": cooldown_remaining_s,
            "A_buy_limit": buy_snapshot.get("A", {}).get("limit"),
            "A_buy_qty": buy_snapshot.get("A", {}).get("qty"),
            "A_buy_age_s": buy_snapshot.get("A", {}).get("age_s"),
            "A_buy_stage": buy_snapshot.get("A", {}).get("stage"),
            "B_buy_limit": buy_snapshot.get("B", {}).get("limit"),
            "B_buy_qty": buy_snapshot.get("B", {}).get("qty"),
            "B_buy_age_s": buy_snapshot.get("B", {}).get("age_s"),
            "B_buy_stage": buy_snapshot.get("B", {}).get("stage"),
        }

    # ------------------------------------------------------------------
    # Sell-fill handling and position clearing.
    # ------------------------------------------------------------------

    def _handle_sell_fill(self, fill_qty: int, fill_price: float, dt: datetime) -> bool:
        """Handle a sell fill, including partial fills.

        Update capital and held_shares. If fully sold, call _clear_position().
        If a residual position remains, update _pending_sell quantity and immediately submit a new limit sell,
        preserving the original order_time and sell_stage so the reprice/timeout flow continues.

        Returns:
            True  - fully sold and position cleared
            False - partial fill, residual position remains and a new sell order was submitted
        """
        proceeds = fill_qty * fill_price
        self._capital += proceeds
        self._held_shares -= fill_qty
        if self._held_shares <= 0:
            self._held_shares = 0
            self._clear_position()
            return True
        # Partial fill: keep the existing sell flow and update only the quantity.
        logger.warning("PARTIAL SELL FILL: sold=%d remaining=%d, continuing sell logic",
                       fill_qty, self._held_shares)
        # Update _pending_sell: keep original price and order_time, update quantity only.
        if self._pending_sell is not None:
            sell_price, _, order_time = self._pending_sell
            self._pending_sell = (sell_price, self._held_shares, order_time)
        return False

    def _clear_position(self) -> None:
        """Clear all position and sell state after a sell fill or market sell."""
        self._position_owner = None
        self._position_params = None
        self._held_shares = 0
        self._entry_price = None
        self._entry_time = None
        self._pending_sell = None
        self._sell_stage = 0
        self._mfe = 0.0
        self._mae = 0.0
        self._best_price = None
        self._worst_price = None
        self._sell_order_id = None
        self._sell_last_live_limit = None
        self._awaiting_market_sell = False
        self._market_sell_order_id = None


# ======================================================================
# CLI interface: provides stream and trade subcommands.
# ======================================================================

def cmd_stream(args: argparse.Namespace) -> None:
    """stream subcommand: start the real-time Schwab data stream and print each Tick."""
    adapter = SchwabClientAdapter(env_path=args.env)
    feed = SchwabStreamFeed(adapter=adapter, symbol=args.symbol, csv_log_dir=args.csv_log_dir)
    tick_count = 0
    logger.info("Starting live stream for %s ...", args.symbol)
    try:
        for tick in feed.ticks():
            tick_count += 1
            print(f"[TICK #{tick_count:>6}] {tick.dt} | "
                  f"{tick.symbol} BID={tick.bid} ASK={tick.ask} "
                  f"LAST={tick.last} VOL={tick.total_volume}")
    except KeyboardInterrupt:
        pass
    logger.info("Total ticks received: %d", tick_count)


def cmd_trade(args: argparse.Namespace) -> None:
    """trade subcommand: connect to the Schwab real-time stream and run the live trading engine."""
    from dotenv import load_dotenv
    load_dotenv(dotenv_path=args.env)

    config = build_default_config()
    symbol = args.symbol.upper()
    symbol_key = symbol.lower()

    if symbol_key not in config["symbols"]:
        config["symbols"][symbol_key] = {
            "symbol": symbol, "initial_capital": args.capital,
            "enabled_strategies": ["b"],
        }
    else:
        config["symbols"][symbol_key]["initial_capital"] = args.capital

    adapter = SchwabClientAdapter(env_path=args.env)

    live_enabled = os.getenv("TS_LIVE_ENABLED", "false").lower() == "true"
    if not live_enabled:
        logger.error("TS_LIVE_ENABLED is not 'true'. Set it in .env to enable live trading.")
        sys.exit(1)
    schwab_gw = SchwabGateway(adapter=adapter, dry_run=args.dry_run)
    logger.warning("LIVE MODE ACTIVE%s", " (DRY_RUN)" if args.dry_run else "")

    def _on_stream_disconnect():
        """WebSocket disconnect callback: check position and market-sell immediately if needed."""
        logger.warning("DISCONNECT CALLBACK: checking position for %s", symbol)
        acct = schwab_gw.verify_account(symbol=symbol)
        if acct.get("has_position"):
            pos_list = [p for p in acct.get("positions", [])
                        if p["symbol"].upper() == symbol.upper()]
            qty = int(pos_list[0]["quantity"]) if pos_list else 0
            if qty > 0:
                logger.warning("DISCONNECT LIQUIDATION: selling %d shares of %s at MARKET",
                               qty, symbol)
                intent = OrderIntent(
                    intent_type="CREATE_SELL", symbol=symbol, side="SELL",
                    order_type="MARKET", quantity=qty, reason="DISCONNECT_LIQUIDATION")
                ev = schwab_gw.submit_order(intent)
                logger.warning("DISCONNECT LIQUIDATION submitted: %s", ev.event_type)
        else:
            logger.info("DISCONNECT CALLBACK: no position in %s, nothing to do", symbol)

    feed = SchwabStreamFeed(
        adapter=adapter, symbol=symbol, csv_log_dir=args.csv_log_dir,
        acct_activity_handler=schwab_gw.enqueue_acct_activity,
        on_disconnect=_on_stream_disconnect,
    )

    engine = Engine(config=config, symbol_key=symbol_key, live_gateway=schwab_gw)

    logger.info("=" * 60)
    logger.info("  Trade mode:    LIVE%s", " (DRY_RUN)" if args.dry_run else "")
    logger.info("  Symbol:        %s", symbol)
    logger.info("  Capital:       $%.2f", args.capital)
    logger.info("  CSV log dir:   %s", args.csv_log_dir)
    logger.info("=" * 60)

    tick_count = 0
    bar_count = 0
    trade_events = 0

    def on_bar(bar):
        nonlocal bar_count, trade_events
        bar_count += 1
        row = engine.on_bar(bar)
        ev = row.get("event", "")
        if ev:
            trade_events += 1
            capital = row.get("capital", 0)
            position = row.get("position_owner", "")
            shares = row.get("held_shares", 0)
            pos_str = f" | POS={position}x{shares}" if position else ""
            print(f"  [{bar.dt}] {ev}: {row.get('event_details', '')}"
                  f" | capital=${capital:.2f}{pos_str}")
        if bar_count % 60 == 0:
            logger.info("STATUS: bars=%d events=%d capital=$%.2f position=%s shares=%d",
                        bar_count, trade_events, row.get("capital", 0),
                        row.get("position_owner", "none"), row.get("held_shares", 0))

    aggregator = BarAggregator(on_bar=on_bar)

    logger.info("Starting LIVE trading for %s ... (Ctrl+C to stop)", symbol)
    try:
        for tick in feed.ticks():
            tick_count += 1
            aggregator.on_tick(tick)
    except KeyboardInterrupt:
        logger.info("Interrupted by user.")

    aggregator.flush()
    engine.stop_worker()

    logger.info("=" * 60)
    logger.info("  SESSION SUMMARY")
    logger.info("  Ticks:    %d", tick_count)
    logger.info("  Bars:     %d", bar_count)
    logger.info("  Events:   %d", trade_events)
    logger.info("  Capital:  $%.2f", engine.capital)
    ls = engine.live_summary
    logger.info("  Schwab orders sent:    %d", ls["orders_sent"])
    logger.info("  Schwab fills confirmed: %d", ls["fills_confirmed"])
    logger.info("=" * 60)


def main() -> None:
    """Program entry point: parse command-line arguments and dispatch to the selected subcommand."""
    parser = argparse.ArgumentParser(description="live_trade_standalone - Schwab live trading")
    sub = parser.add_subparsers(dest="command")

    p_stream = sub.add_parser("stream", help="Real-time Schwab LEVELONE_EQUITIES data stream")
    p_stream.add_argument("--symbol", default="QQQ")
    p_stream.add_argument("--env", default=None)
    p_stream.add_argument("--csv-log-dir", default="logs/ticks")
    p_stream.set_defaults(func=cmd_stream)

    p_trade = sub.add_parser("trade", help="Connect to the Schwab real-time stream and run the trading engine")
    p_trade.add_argument("--symbol", default="QQQ")
    p_trade.add_argument("--capital", type=float, default=10000.0)
    p_trade.add_argument("--env", default=None)
    p_trade.add_argument("--csv-log-dir", default="logs/ticks")
    p_trade.add_argument("--dry-run", action="store_true")
    p_trade.set_defaults(func=cmd_trade)

    args = parser.parse_args()
    if args.command is None:
        parser.print_help()
        sys.exit(1)

    args.func(args)


if __name__ == "__main__":
    main()

# Trade Simulator v103 - Schwab Live Trading

A live/simulated trading system based on [schwabdev](https://github.com/tylerebowers/Schwab-API-Python). It drives automated trading strategies from the Schwab WebSocket real-time market data stream.

## Feature Overview

- **Real-time market data stream** - Subscribes to the Schwab LEVELONE_EQUITIES WebSocket and receives tick-by-tick data
- **1-second bar aggregation** - Aggregates ticks into OHLCV bars in real time for the strategy engine
- **Dual-strategy engine** - Includes Strategy A (high priority) and Strategy B (low priority), generating buy/sell intents automatically from rolling-window signal evaluation
- **Staged order management** - Buy/sell orders automatically adjust limit prices over time (buffer / take-profit), with timeout cancellation and cooldown support
- **Asynchronous order execution** - A dedicated `OrderWorker` thread handles all REST API calls without blocking market data ingestion
- **API rate-limit protection** - Global call throttling, exponential backoff for 429 responses, and `verify_account` caching
- **Forced pre-close liquidation** - Automatically sells at market 1 minute before market close to avoid overnight positions
- **Automatic WebSocket reconnect** - Reconnects after 30 seconds without ticks (up to 3 attempts), checks positions on disconnect, and exits at market if needed
- **Structured trade logs** - Records each trade in JSON Lines format (`logs/trades-*.jsonl`)
- **Trading modes**:
  - `live` - Sends real orders through the Schwab API (requires `TS_LIVE_ENABLED=true`)
  - `live --dry-run` - Uses a real connection and records activity without submitting orders
- **Tick CSV logs** - Automatically saves market data to `logs/ticks/` for review and replay

## Project Structure

```text
├── live_trade_standalone.py              # Main program (all modules merged into one standalone file)
├── live_trade_standalone_full_backup.py  # Full backup with extended commands such as replay/backtest
├── requirements.txt                      # Python dependencies
├── logs/
│   ├── ticks/                            # Tick market-data CSV logs
│   │   └── QQQ-03-20-2026-stream.csv
│   └── trades-QQQ-*.jsonl                # Structured trade logs (JSON Lines)
└── README.md
```

## Requirements

- Python >= 3.9
- Schwab developer account and API credentials

## Installation

```bash
pip install -r requirements.txt
```

Dependencies:
- `schwabdev` - Schwab API Python client
- `python-dotenv` - Environment variable management

## Configuration

Create a `.env` file in the project directory or at a specified path, then add your Schwab API credentials:

```env
SCHWAB_APP_KEY=your_app_key
SCHWAB_APP_SECRET=your_app_secret
SCHWAB_CALLBACK_URL=https://127.0.0.1:8009
SCHWAB_ACCOUNT_NUMBER=your_account_number

# Live mode must be explicitly enabled
TS_LIVE_ENABLED=true
```

## Usage

### Real-Time Market Data Stream (View Ticks Only, No Trading)

```bash
python live_trade_standalone.py stream --symbol QQQ
```

### Live Trading (Live Mode)

Sends real orders through the Schwab API. `TS_LIVE_ENABLED=true` must be set in `.env` first:

```bash
python live_trade_standalone.py trade --symbol QQQ
```

### Dry Run Mode

Connects to the real API but does not submit orders. Use this to validate the connection and logic:

```bash
python live_trade_standalone.py trade --symbol QQQ --dry-run
```

### Command-Line Arguments

| Argument | Default | Description |
|------|--------|------|
| `--symbol` | `QQQ` | Trading symbol |
| `--capital` | `10000.0` | Initial capital in USD |
| `--env` | `None` | `.env` file path |
| `--csv-log-dir` | `logs/ticks` | Directory for Tick CSV logs |
| `--dry-run` | `False` | Dry run with a real connection but no submitted orders |

### Control Share Quantity With `--capital`

Buy quantity is calculated as `shares = floor(capital / buy_price)`, so `--capital` can indirectly control the number of shares per trade.

**Trade only 1 share**: set capital greater than 1x the share price but less than 2x the share price. For example, when QQQ is around $480:

```bash
# Buy only 1 share: floor(500 / 480) = 1
python live_trade_standalone.py trade --symbol QQQ --capital 500

# Buys 2 shares: floor(960 / 480) = 2
python live_trade_standalone.py trade --symbol QQQ --capital 960
```

> **Note**: The actual buy limit price is current price + `buy_price_buffer` (Strategy B defaults to `-$0.15`), so capital only needs to be slightly above the share price to cover 1 share.

## Architecture

The system uses a **3-thread architecture** that fully separates market data ingestion from order execution:

```text
┌───────────────────────────────────────────────────────────────────────┐
│  Thread 1 (schwabdev)      Thread 2 (Main)         Thread 3 (OrderWorker)  │
│  ───────────────────     ────────────────        ────────────────────   │
│  Schwab WebSocket          tick_queue               cmd_queue              │
│       │                        │                       │                   │
│       ▼                        ▼                       ▼                   │
│  SchwabStreamFeed ──▸ BarAggregator ──▸ Engine ──▸ OrderWorker          │
│                          │                  │              │              │
│                          ▼                  ▼              ▼              │
│                    Signal Logic        event_queue  SchwabGateway         │
│                    (buy/sell)               │        (REST API)          │
│                                             ▼                             │
│                                     Engine._drain_order_events()          │
└───────────────────────────────────────────────────────────────────────┘
```

- **Thread 1 (schwabdev)**: Receives WebSocket market data and puts ticks into `tick_queue`
- **Thread 2 (Main)**: Consumes ticks, aggregates bars, and runs the Engine state machine; it makes **no REST calls**
- **Thread 3 (OrderWorker)**: Reads commands from `cmd_queue`, executes all REST API calls, and puts results into `event_queue`

Inter-thread communication uses two thread-safe queues:
- `_order_cmd_queue`: Engine -> OrderWorker (`OrderCommand`)
- `_order_event_queue`: OrderWorker -> Engine (`OrderResult`)

**Core modules** (all in the single-file `live_trade_standalone.py`):

| Module | Description |
|------|------|
| `Tick` / `Bar` | Data models for market-data ticks and 1-second bars |
| `OrderIntent` / `OrderEvent` / `TrackedOrder` | Order data models for intents, events, and lifecycle tracking |
| `OrderCommand` / `OrderResult` | Cross-thread communication data models for commands and results |
| `build_default_config()` | Configuration management and the single source of truth for strategy parameters |
| `buy_signal_for_strategy()` | Signal logic for rolling-window buy-signal evaluation |
| `calc_stage()` / `adjust_buy_buffer()` / `adjust_sell_tp()` | Stage system for automatic order adjustment over time |
| `SchwabClientAdapter` | Schwab API client wrapper |
| `SchwabStreamFeed` | Real-time market data source for WebSocket subscription and tick parsing |
| `SchwabGateway` | Order execution gateway for place/cancel/replace/fill confirmation, with API rate-limit protection |
| `OrderWorker` | Order worker thread that asynchronously executes all REST API calls |
| `BarAggregator` | Tick-to-bar aggregator |
| `Engine` | Core trading engine for strategy scheduling, position management, and order lifecycle |

## Live Trading Logic

### Overall State Machine

The Engine maintains a **single-position trading state machine**. The full flow is:

```text
FLAT -> buy signal triggered -> BUY_CREATED (submit limit buy)
                               │
                    ┌──────────┼──────────┐
                    ▼          ▼          ▼
              BUY_REPRICE  BUY_FILLED  BUY_TIMEOUT
             (staged       (buy fill)  (timeout cancel)
              repricing)
                               │
                               ▼
                         SELL_CREATED (submit limit sell)
                               │
                    ┌──────────┼──────────┐
                    ▼          ▼          ▼
              SELL_REPRICE SELL_FILLED SELL_TIMEOUT
             (staged      (sell fill)  (convert to market sell)
              repricing)
                               │          │
                               ▼          ▼
                              FLAT    Cooldown
                            (direct       │
                             loop)        ▼
                                        FLAT (loop)

Note: Cooldown is triggered only after market sells (timeout / forced liquidation). After a limit sell fill, the engine returns directly to FLAT.
Note: 1 minute before market close, the engine automatically liquidates regardless of current state (cancel unfilled orders + market-sell held position).
```

### Data Flow Processing

1. **Tick acquisition** - `SchwabStreamFeed` subscribes to LEVELONE_EQUITIES through WebSocket and continuously receives tick-by-tick data. If no ticks arrive for 30 seconds, it reconnects automatically and liquidates if needed.
2. **Bar aggregation** - `BarAggregator` aggregates all ticks within the same second into one 1-second OHLCV bar.
3. **Engine processing** - Each bar triggers `Engine.on_bar()`, which first calls `_drain_order_events()` to consume asynchronous OrderWorker results, then executes strategy logic based on position state.
4. **Order execution** - Strategy order intents are sent to the `OrderWorker` thread through `OrderCommand`; REST API calls are executed asynchronously.

### Buy Signal (Strategy B Example)

When each bar arrives, the engine calls `buy_signal_for_strategy()` for each enabled strategy to determine whether a buy should trigger:

- **Strategy B condition**: use the closing prices of the most recent 12 bars, require amplitude (max - min) to be between `0 ~ $0.30`, and require the current price to be below the second-lowest price in the window
- **Strategy A condition**: currently placeholder logic, including `price < 0`, so it never triggers; it is reserved for more complex strategies
- When multiple strategies trigger simultaneously, the strategy with the **highest priority** is selected (A=100, B=50)
- Pending buy orders from lower-priority strategies are cancelled automatically

**Pre-buy checks**:
- Stop buying 5 minutes before market close (`buy_cutoff_minutes`)
- Do not buy during cooldown
- In live mode, call `verify_account()` first to confirm the account has no position before submitting

### Buy Order Management

After a signal triggers, the buy is submitted as a **limit order**:

- **Initial limit** = current price + `buy_price_buffer` (Strategy B defaults to `-$0.15`, below market price)
- **Quantity** = `floor(available capital / buy price)`, with a minimum of 1 share
- After submission, the timeout countdown starts

**Staged limit adjustment** (automatic repricing within the buy timeout window):

The timeout window (Strategy B = 30 seconds) is divided into 3 stages:

| Stage | Time Range | Buffer Adjustment | Effect |
|------|--------|------------|------|
| Stage 0 | 0 ~ 10s | `base + $0.00` | Original limit price |
| Stage 1 | 10 ~ 20s | `base + $0.05` | Raise limit by $0.05 |
| Stage 2 | 20 ~ 30s | `base + $0.10` | Raise limit by $0.10 |

The limit price also updates every 1 second (`buy_limit_update_interval_seconds`) to follow the current price, ensuring the limit is always based on the latest market data.

**Timeout handling**: after `buy_timeout_seconds`, the buy order is cancelled (`BUY_TIMEOUT`) and the state returns to flat.

### Sell Order Management

Immediately after a buy fill, the engine creates a sell limit order:

- **Initial sell price** = entry price + `sell_take_profit` (Strategy B defaults to `+$0.18`)

**Staged take-profit adjustment** (automatically lowers the take-profit target within the sell timeout window):

The timeout window (Strategy B = 12 seconds) is divided into 3 stages:

| Stage | Time Range | Take-Profit Adjustment | Effect |
|------|--------|---------|------|
| Stage 0 | 0 ~ 4s | `base_tp` | Original take profit ($0.18) |
| Stage 1 | 4 ~ 8s | `base_tp x 0.2` | Lower to $0.036 |
| Stage 2 | 8 ~ 12s | `base_tp x 0.1` | Lower to $0.018 |

**Timeout handling**: after `sell_timeout_seconds`:
1. Cancel the current limit sell order
2. Immediately submit a **market sell order** (`SELL_TIMEOUT_MARKET`) to ensure the position is closed
3. Wait for market sell fill confirmation

### Cooldown

Cooldown is entered **only after a market sell** (timeout-to-market / forced pre-close liquidation). New buys are blocked during cooldown. After a limit sell fill, there is **no cooldown** and the engine returns directly to flat while waiting for the next buy signal.

| Strategy | Cooldown After Market Sell |
|------|---------------------|
| Strategy A | 60 seconds |
| Strategy B | 5 seconds |

### MFE / MAE Tracking

While a position is open, the engine continuously tracks:
- **MFE (Maximum Favorable Excursion)** = highest price during the position - entry price, measuring maximum unrealized gain
- **MAE (Maximum Adverse Excursion)** = entry price - lowest price during the position, measuring maximum unrealized loss

MFE/MAE is recorded on every sell for strategy review and optimization.

### Live Order Execution (SchwabGateway + OrderWorker)

`SchwabGateway` interacts with the Schwab API, and `OrderWorker` calls it from a dedicated thread:

| Operation | API Call | Description |
|------|---------|------|
| Place order | `client.place_order()` | Submit a limit/market order and return the Schwab order ID |
| Replace | `client.replace_order()` | Modify the limit price of an unfilled order (replace = cancel old order + create new order) |
| Cancel | `client.cancel_order()` | Cancel an unfilled order |
| Query fill | `client.order_details()` | Poll order status and detect FILLED |
| Account verification | `client.account()` | Confirm position state and funds before ordering (5s cache) |

Order status is tracked through `TrackedOrder`: `PENDING -> WORKING -> FILLED / CANCELLED / REPLACED / REJECTED`

**Dry Run mode**: all order operations are logged only; the Schwab API is not called for order submission.

### API Rate-Limit Protection

`SchwabGateway` includes three layers of rate-limit protection to avoid triggering Schwab API request limits (about 120 requests/minute):

| Layer | Mechanism | Description |
|------|------|------|
| Throttle | Minimum call interval 0.5s | Forces a wait between consecutive REST calls to prevent bursts |
| Backoff | 429 exponential backoff (2s -> 30s) | Automatically backs off after a 429 response; all REST calls block during the backoff window |
| Cache | `verify_account` 5s TTL | Caches account query results for 5 seconds and reuses the cache for back-to-back calls |

### Forced Pre-Close Liquidation

1 minute before market close, the engine automatically forces liquidation:
- If there is an unfilled buy order, cancel it and return to flat
- If a position is open, cancel the pending sell order and immediately submit a market sell

### Automatic WebSocket Reconnect

If no ticks are received for 30 consecutive seconds, the WebSocket is considered disconnected and the system automatically performs:

1. **Position-protection liquidation** - Call `verify_account()` to check the actual position. If shares are held, immediately submit a market sell through `SchwabGateway` (bypassing the OrderWorker queue for reliability).
2. **Automatic reconnect** - `stop()` -> wait 2 seconds -> `start()` to resubscribe to the market data stream.
3. **Retry limit** - Reconnect up to 3 times; stop the trading loop if all attempts fail.
4. **Automatic recovery** - After a successful reconnect and a valid tick, reset the reconnect counter and resume normal trading.

### Structured Trade Logs

Each trade (buy + sell) is recorded as a JSON Lines file:
- Path: `logs/trades-{SYMBOL}-{DATE}.jsonl`
- Includes: strategy name, buy/sell prices and times, position duration, P&L, MFE/MAE, and more

### Partial Fill Handling

Schwab orders may partially fill, such as a request to buy 3 shares filling only 1 share. The system handles this fully at both the Gateway and Engine layers.

#### Gateway Layer: Detection and Residual Cancellation

Partial fills are detected through two channels:

| Channel | Detection Method | Handling |
|------|---------|------|
| ACCT_ACTIVITY stream | `filledQuantity < orderQuantity` | Immediately send `cancel_order` to cancel the unfilled remainder |
| REST polling | Order status = `PARTIALLY_FILLED` | Immediately send `cancel_order` to cancel the unfilled remainder |

Regardless of which channel detects it first, the Gateway:
1. Writes the actual fill quantity (`fill_qty`) and fill price into `OrderEvent`
2. Attempts to cancel the remaining unfilled quantity at Schwab
3. Marks the order as `FILLED`, using the actual filled quantity as truth

#### Engine Layer: Partial Buy Fill

When a buy partially fills, the Engine continues with the **actual filled quantity** as the position size:

```text
Requested buy 3 shares -> actually filled 1 share -> Gateway cancels remaining 2 shares
                                    │
                                    ▼
                          Engine holds 1 share -> creates sell limit order (1 share)
```

- `_held_shares` = actual filled quantity, not requested quantity
- Later sell order quantity automatically follows the actual position
- Capital is updated by the actual filled quantity

#### Engine Layer: Partial Sell Fill

When a sell partially fills, the Engine **does not create a new sell order**. Instead, it updates the remaining quantity and lets the existing order continue:

```text
Holding 3 shares -> limit sell fills 1 share (partial fill)
                 │
                 ▼
         _held_shares: 3 -> 2
         _pending_sell quantity updated to 2
         Original sell order continues repricing / timeout-to-market
                 │
                 ▼
         Another 2 shares fill -> _held_shares = 0 -> _clear_position()
```

Concrete logic (`_handle_sell_fill`):

| Case | `_held_shares` | Action |
|------|---------------|------|
| Fully sold | `= 0` | Call `_clear_position()`; if it was a market sell, enter cooldown |
| Partially sold | `> 0` | Update the quantity in `_pending_sell`, keep the original price and original `order_time`, and continue the repricing/timeout flow |

- Partial sells do not enter cooldown and do not clear the position
- The existing stage and order_time stay unchanged; repricing and timeout logic continue normally
- `_clear_position()` and cooldown are triggered only after the full quantity is sold

### Default Strategy Parameters

| Parameter | Strategy A | Strategy B |
|------|-----------|-----------|
| Priority | 100 (high) | 50 (low) |
| Signal window (`list_len`) | 28 bars | 12 bars |
| Buy timeout | 20 seconds | 30 seconds |
| Sell timeout | 12 seconds | 12 seconds |
| Take-profit target | $0.20 | $0.18 |
| Buy price buffer | $0.00 | -$0.15 |
| Cooldown | 60 seconds | 5 seconds |
| Status | Placeholder (does not trigger) | Active |

## License

Private - personal use only.

# Stock Trading Research and Automation

This repository contains a small stock-trading research workspace with three related parts:

- `choose_stock/` screens ticker lists with Yahoo Finance data.
- `trade_simulator_v103/` runs offline backtests and parameter sweeps on historical CSV market data.
- `trade_simulator_v103_schwabdev/` connects to Schwab for real-time market data, dry-run trading, and optional live order execution.

The project is focused on QQQ-style short-term strategy research: identify active symbols, test strategy parameters offline, then validate the same execution ideas against a real Schwab market-data stream before enabling live trading.

## Repository Layout

```text
stock/
├─ choose_stock/
│  ├─ choose_stock.py          # Yahoo Finance ticker screener
│  ├─ stock_list.txt           # Input ticker list
│  ├─ NQ100.txt                # Nasdaq 100-style ticker list
│  └─ list2.txt                # Additional ticker list
├─ trade_simulator_v103/
│  ├─ main.py                  # Offline backtest entry point
│  ├─ config.py                # Strategy and sweep configuration
│  ├─ engine.py                # Backtest trading engine
│  ├─ sweep.py                 # Parameter-grid runner
│  ├─ utils.py                 # Shared utilities
│  ├─ data/                    # Historical CSV market data
│  ├─ sweep_outputs/           # Generated backtest outputs
│  └─ README.md                # Detailed backtest guide
└─ trade_simulator_v103_schwabdev/
   ├─ live_trade_standalone.py # Schwab stream/trading program
   ├─ requirements.txt         # Schwab live-trading dependencies
   ├─ logs/                    # Trade and tick logs
   ├─ session-notes-*.md       # Research notes and known issues
   └─ README.md                # Detailed Schwab live-trading guide
```

## Components

### Stock Screener

`choose_stock/choose_stock.py` loads ticker symbols from a text file, downloads one day of data with `yfinance`, filters for liquid names, and ranks candidates using a composite score based on high-low range, volume, turnover, and range-to-price ratio.

Run from the `choose_stock` directory:

```shell
cd choose_stock
python choose_stock.py
```

The default input file is `stock_list.txt`. The script prints the top 20 ranked tickers.

Required Python packages:

```shell
pip install yfinance pandas numpy tqdm
```

### Offline Backtesting

`trade_simulator_v103/` is the modular backtest version of the trading engine. It preserves the original strategy behavior while splitting the code into configuration, engine, utilities, and sweep layers.

Run from the repository root:

```shell
python trade_simulator_v103/main.py
```

The default entry point runs a parameter grid backtest through `run_grid(None)` and writes outputs to `trade_simulator_v103/sweep_outputs/`.

Typical outputs include:

- resolved parameter snapshots as JSON
- annotated trade CSV files
- aggregated sweep result CSV files

Historical input CSV files live in `trade_simulator_v103/data/`. The simulator expects market data columns such as `america/new_york`, `open`, `high`, `low`, `close`, and `volume`.

See [trade_simulator_v103/README.md](trade_simulator_v103/README.md) for the full configuration and strategy guide.

### Schwab Live and Dry-Run Trading

`trade_simulator_v103_schwabdev/` contains a standalone Schwab trading program built around the `schwabdev` Python client. It can stream real-time LEVELONE_EQUITIES data, aggregate ticks into 1-second OHLCV bars, run the strategy engine, and manage orders asynchronously through a worker thread.

Install dependencies:

```shell
cd trade_simulator_v103_schwabdev
pip install -r requirements.txt
```

Create a local `.env` file in `trade_simulator_v103_schwabdev/` with Schwab credentials:

```env
SCHWAB_APP_KEY=your_app_key
SCHWAB_APP_SECRET=your_app_secret
SCHWAB_CALLBACK_URL=https://127.0.0.1:8009
SCHWAB_ACCOUNT_NUMBER=your_account_number
TS_LIVE_ENABLED=true
```

View the real-time stream without trading:

```shell
python live_trade_standalone.py stream --symbol QQQ
```

Run with a real Schwab connection but no submitted orders:

```shell
python live_trade_standalone.py trade --symbol QQQ --dry-run
```

Run live trading only after confirming credentials, account state, parameters, and risk controls:

```shell
python live_trade_standalone.py trade --symbol QQQ
```

See [trade_simulator_v103_schwabdev/README.md](trade_simulator_v103_schwabdev/README.md) for the full architecture, state machine, order-management behavior, and live-trading safeguards.

## Strategy Summary

The simulator and live-trading program use a single-position state machine. When flat, strategies evaluate rolling 1-second bars and may create a limit buy. After a fill, the engine places a limit sell with staged repricing. If a sell times out, the live system can force a market sell and enter cooldown.

The Schwab version adds production-facing protections such as:

- API throttling and exponential backoff for rate limits
- asynchronous REST order handling so market-data ingestion is not blocked
- automatic WebSocket reconnect handling
- forced pre-close liquidation
- structured JSON Lines trade logs
- tick CSV logs for replay and review

## Data, Credentials, and Safety

- Keep `.env` files and API credentials out of Git.
- Treat anything in live mode as capable of sending real orders.
- Prefer `--dry-run` before any live session.
- Review generated logs after each session, especially `logs/trades-*.jsonl` and `logs/ticks/*.csv`.
- The existing session notes include known strategy and implementation issues that should be reviewed before live use.

## Development Notes

- Offline strategy changes generally belong in `trade_simulator_v103/engine.py` and `trade_simulator_v103/config.py`.
- Sweep parameters should be added through `sweep_config.grid` in the backtest config.
- Live-trading changes should preserve the separation between stream ingestion, engine state, and the `OrderWorker` REST thread.
- After changing strategy behavior, run the offline backtest first, then validate with Schwab dry-run mode before considering live trading.

## Project Status

This is a personal trading research project. The live-trading README marks the code as private/personal use, and the session notes document active research findings plus known bugs that may affect trading behavior.
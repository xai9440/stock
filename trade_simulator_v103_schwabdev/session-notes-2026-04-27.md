# QQQ Trading Bot - Session Notes (April 27, 2026)

## Strategy B Performance Analysis

### What Strategy B Does
- **Signal**: Buy when current bar is the lowest in a 12-second window
- **Buy execution**: Limit order placed ~$0.15 below market, repriced in stages over 30s
- **Sell execution**: Limit order with take-profit starting at $0.036, repriced down to $0.018, then forced market sell after ~15s timeout

### Day's Trading Summary

| Metric | Value |
|--------|-------|
| Total completed round-trips | ~45+ |
| Wins (limit sell filled) | ~25 (~58%) |
| Losses (SELL_TIMEOUT_MARKET) | ~18 |
| Buy timeouts (never filled) | ~20+ |
| Typical win | +$0.02 to +$0.04/share |
| Typical loss | -$0.04 to -$0.10/share |
| Worst loss | -$0.23 (entry 663.34, sold 663.11) |
| Net P&L | Approximately breakeven to slightly negative |
| Starting capital | $800.00 |
| Final capital | ~$800.00 |

### Key Problems Identified

#### 1. Initial Limit Too Far Below Market (-$0.15)
- Buy almost never fills at initial price
- Requires 1-2 reprices over 11-21 seconds
- By the time buy fills (20-40s after signal), the dip is over

#### 2. Stale Signal by Time of Fill
- Strategy B says "this is a dip NOW"
- But actual fill happens 20-40 seconds later at a repriced (higher) price
- The information advantage is gone

#### 3. Asymmetric Payoff (Negative Skew)
- Wins are tiny ($0.02-$0.04) because sell reprice quickly lowers take-profit to $0.018
- Losses are bigger ($0.04-$0.10+) because 15s sell timeout forces market order into declining price
- Win rate ~58% but avg loss > avg win = net zero or negative

#### 4. Massive Buy Timeout Streaks in Uptrends
- From ~14:56 to 15:17 (20+ minutes): consecutive BUY_CREATED → BUY_TIMEOUT cycles
- Strategy B fires repeatedly but initial limit is too far below in a rising market
- Bot is completely idle during profitable trends

### Conclusion
**Strategy B does detect real dips.** The signal itself works. But the execution pipeline destroys the edge:
- Slow fills make the signal stale
- Tiny profit targets cap upside
- Forced market sells on timeout create outsized losses
- Net result ≈ zero after commissions/spread

### Potential Improvements (Not Implemented)
1. **Faster fills**: tighter initial limit (e.g., -$0.03 instead of -$0.15) or market orders
2. **Larger profit target**: hold longer for bigger moves instead of taking $0.02
3. **Better loss management**: wider sell timeout, or no forced market sell at all — just let the limit sit

---

## Wash Sale Rule Discussion

### Situation
- Schwab showing $65 disallowed wash sale loss on QQQ trades
- User's actual account loss is only ~$1.27
- Multiple same-day round-trips in QQQ triggered wash sale accounting

### Explanation
- **Wash sale rule**: If you sell at a loss and buy the same security within 30 days before/after, the loss is "disallowed" and added to the cost basis of the new purchase
- With rapid-fire trading (45+ round-trips), losses cascade forward through each subsequent buy
- The $65 is the cumulative sum of individual trade losses being shuffled forward
- The $1.27 is the real economic loss

### Resolution
- After closing ALL QQQ positions and waiting 30+ days with NO trades in QQQ, the full $65 disallowed loss becomes deductible on taxes
- The $1.27 real loss is what actually matters economically
- The wash sale "disallowed" amount is just accounting — it doesn't mean money is lost forever

---

## Latency Analysis

### Stream Latency
- Schwab streaming data arrives ~1 second apart (timestamps show consistent 1s intervals)
- Stream data has sparse updates (many fields blank per tick)

### Order Execution Latency
- From BUY_CREATED to BUY_FILLED: typically 20-40 seconds (due to repricing, not raw latency)
- From SELL_CREATED to SELL_FILLED: 5-15 seconds when limit hit, or forced market at ~15s
- Orphan adopts (fills detected from stale orders) suggest some order state sync delay

---

## Known Bugs (Not Yet Fixed)
1. **Sell filled twice** — dual detection via stream + polling
2. **Capital not updated on SELL_FILLED_INFERRED**
3. **Sell reprice timer starting from buy_filled** instead of sell_created
4. **Buy order created without strategy B signal** after sell fill
5. **History clearing in `_clear_position()`** unnecessary

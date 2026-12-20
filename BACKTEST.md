# Sniper backtest (verified data, Dec 19 2026)

Data: ~4,800 pump.fun launches from the last 2-26 h (Helius getTransactionsForAddress, rebuilt
trades checked against pump.fun's own trade tape: trade counts equal on 6/8 sample coins, within 2
on the rest, buy volume within 1-5%). Exit prices for 345 coins with 15+ early buyers (pump.fun
tape, GeckoTerminal candles for a few busy coins). Cache in `data/`; `python backtest/replay.py`
(current rules) and `python backtest/variants.py` (96 variants) run in about a second.

| Rules | Trades | Wins | Mean net/trade | Median |
|---|---|---|---|---|
| Current Tracker rules | 8 | 2 | -4.2% | -29% |
| Best loose variant (15+ buyers, top wallet <=50%, no dump filter, -50% stop, TP +50/+100) | 164 | 15 | -3.4% (older half -4.1%, newer -2.8%) | -3.5% |

Best variant detail: 150/164 exits are the 10-minute time stop, 43 coins had no trades at all after
entry; a handful of +50% to +250% winners don't cover the ~3.3% round-trip cost on the rest.
Every one of the 96 variants with 15+ trades has a negative mean.

Known gaps: insider check not replayed; bots.txt is today's list; vet window 300 s (live sees
~255-419 s); candle exits walk low before high (conservative); fills from the constant-product
model, no latency slippage; the dev's first buy is sometimes credited to a different wallet.

Verdict: no tested version of this sniper has positive expectancy after costs. Not go-live material.

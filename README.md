# Sniper-paper
Paper-trading scanner for new pump.fun tokens (GeckoTerminal data, optional Helius insider check).
Run `python analyze.py` for a summary of results.csv (drops stale/graduated and non-SOL rows,
re-costs every row at 7% round trip).


## callout-watch
`callout_watch.py` runs in free mode (polls pump.fun's public callouts feed and 5m Movers board) or,
when `PUMP_API_KEY` is set, holds the official callout stream (Developer API) on GitHub Actions
(`.github/workflows/callout-watch.yml`), filters by caller track record or crowd size, runs on-chain
rug checks through Helius, and sends Telegram alerts (ntfy fallback). Research alerts only: it never trades.
Filter rules are at the top of the script. Secrets: PUMP_API_KEY, HELIUS_KEY, TELEGRAM_BOT_TOKEN,
TELEGRAM_CHAT_ID, or just CALLOUT_NTFY_TOPIC for ntfy alerts (PUMP_API_KEY optional). Test: Actions > callout-watch > Run workflow > test_alert.

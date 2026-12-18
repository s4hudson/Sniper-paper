# Sniper-paper
Paper-trading scanner for new pump.fun tokens (GeckoTerminal data, optional Helius insider check).
Run `python analyze.py` for a summary of results.csv (drops stale/graduated and non-SOL rows,
re-costs every row at 7% round trip).

## pump-watch
`pump_watch.py` polls pump.fun's callouts feed and 5m Movers board every 30s (GitHub Actions,
`.github/workflows/pump-watch.yml`) and sends an ntfy alert to `NTFY_TOPIC` when a coin passes fixed
holder checks and is a 5m mover or a social hit. Rules are at the top of the script. Alerts are leads, not trades.

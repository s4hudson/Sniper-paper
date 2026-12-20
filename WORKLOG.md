# Worklog

## Dec 19 2026 — v6 hardening (branch claude/project-thread-hwepkd)
Audits: engineering/QA and security/skeptical, run independently on main @6cd8abd.

| # | Finding | Severity | Fix | Test |
|---|---|---|---|---|
| C1 | Positions were opened during vetting and not watched until all tokens were vetted; drops in that gap were booked as `stop 15s` (explains the -61% average stop vs a -35% stop) | Critical | Vet everything first, then open all positions together at a fresh price; per-position entry time | `test_crash_during_vetting_is_not_booked_as_stop` |
| H1 | Helius key could appear in logged exception text | High | `scrub()` on every log line and alert; RPC errors log only the error type | `test_scrub_and_rpc_errors_never_contain_key` |
| H2 | Results written only at the end; a timeout lost the whole run; stdout buffered | High | Rows appended as each position closes; open positions saved to `open_positions.json` and recovered next run; 20-min run budget; `python -u`; Save step `if: always()` with push retries | `test_killed_run_is_recovered_next_run`, `test_run_budget_*` |
| H3 | Helius errors silently disabled the insider filter (trade stayed PASS) | High | RPC retries 429/5xx/network; a failed check gives verdict UNCHECKED, reported separately | `test_insider_check_failure_marks_unchecked` |
| H4 | bots.txt blacklisted any wallet in 2 dumped tokens (keyed by name) | High | Needs 3 distinct pools (keyed by pool address); appended, not rewritten | `test_bot_list_*` |
| M | Flat on-chain prices dropped as "stale" (survivorship) | Medium | Only GeckoTerminal-priced flat rows count as stale | `test_onchain_flat_price_is_kept_not_stale` |
| M | Graduation before first read booked as 0% | Medium | Exit "graduated before first read", excluded from stats | — |
| M | CSV formula injection from token names | Medium | `safe_cell()` | `test_formula_token_name_is_neutralised_in_csv` |
| M | analyze.py mixed sources and kept mc>=300 rows | Medium | Drops mc>=300 and no-measurement rows; splits by price source and UNCHECKED | `python analyze.py` in CI |
| L | Same token could be traded twice; time_utc was exit time; test alert on every run; GT 5xx not retried | Low | Dedupe on pool/mint; time_utc = entry, new exit_utc/hold_s; alert only on `test_alert` input; retries with Retry-After | `test_second_run_*`, `test_get_*` |
| L | Stray `github/` workflow copy, committed `__pycache__`, unpinned `requests` | Low | Removed; `.gitignore`; `requirements.txt` pinned; tests workflow; backtest workflow read-only | — |

### Re-audit (mutation checks) and follow-up fixes
- Medium: killed run could write a position twice -> recovery skips pools already in results.csv (`test_recovery_does_not_duplicate_written_row`).
- Medium: slow Helius during the insider check could overrun the budget -> RPC deadline during vetting; check fails as UNCHECKED.
- Low: entries priced one by one with chain prices read earlier -> GT prices first, then one on-chain read and one shared entry time.
- Low: corrupt open_positions.json silently dropped -> kept as `.corrupt` and an alert is sent.
- Low: "budget" exits counted as full holds -> excluded in analyze.py. Header migration now atomic.
- Tests that let fixes regress were replaced. Mutations now caught: in-loop row write, budget cap, UNCHECKED verdict, notify scrubbing, recovery dedupe, C1 entry timing, save/recover state. One survives: per-pick entry time (the fake API has no delay between picks).

Open (not fixed): Actions pinned by tag not SHA; flat 7% cost model; no size-based price impact; HELIUS_KEY rotation and ntfy topic hardening (owner); strategy has negative paper expectancy.

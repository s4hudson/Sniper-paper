# GO-LIVE checklist (Sniper-paper)

**Status: NOT GO-LIVE READY** (Dec 19 2026, v6). The paper scanner is now tested and
hardened, but the strategy loses money on paper and no live execution exists (by design).

Legend: PASS = verified with evidence · FAIL = tested, not met · BLOCKED = needs the owner's
decision, money or credentials · NOT TESTED = not verified yet.

## General
| Requirement | Status | Evidence / what's missing |
|---|---|---|
| Critical functionality implemented | FAIL | Paper scanning works. Live execution (wallet, signing, swaps) does not exist and is BLOCKED: it needs a funded key and an owner decision. |
| No known critical/high defects | PASS (paper) | Audit findings C1, H1-H4 fixed. A re-audit with mutation checks found 2 medium + 5 low issues and weak tests; all fixed and the 5 key mutations are now caught (WORKLOG.md). |
| Mandatory tests passing | PASS | `python -m pytest -q`: 36 tests (unit, failure, recovery, budget, end-to-end with fake API + clock). CI: `.github/workflows/tests.yml`. |
| No unresolved security issues | BLOCKED | Key now scrubbed from logs (tested). Owner should rotate HELIUS_KEY (a fragment may have been logged by callout_watch.py) and use a long random ntfy topic. Actions are tag-pinned, not SHA-pinned (low). |
| API failures / missing data | PASS | Retries on 429/5xx/network with backoff (tests `test_get_*`, `test_prices_multi_failure_*`); Helius failure marks the trade UNCHECKED instead of PASS. |
| Startup, shutdown, recovery | PASS (sim) / NOT TESTED (live) | 20-min run budget; results appended as each position closes; open positions saved to `open_positions.json` and recovered as "lost (run killed)" next run (`test_killed_run_is_recovered_next_run`). Needs a real run on main to confirm. |
| Configuration & deployment verified | NOT TESTED | Workflow runs from `main`; verify on the first runs after merge. |
| Logging & monitoring | PARTIAL | Unbuffered logs, ntfy alert on uncaught errors, Save step runs even after failures. No alert when the step is killed by its timeout, on a header refusal, or when the results push fails (shows only as a failed Actions run). |
| No accidental real-money execution | PASS | No wallet/signing/swap code; `PAPER_ONLY` guard; `test_paper_only_and_no_execution_code`. |
| Documentation | PASS | README.md, this file, WORKLOG.md. |
| Independent audits | PASS | Engineering/QA + security/skeptical audits, then a re-audit of the fix diff. |
| End-to-end under realistic conditions | NOT TESTED | Fake-API end-to-end passes; needs a few days of real runs on main. |

## Trading
| Requirement | Status | Evidence / what's missing |
|---|---|---|
| Reliable market data | FAIL (GT) / PASS (chain) | On-chain curve price with HELIUS_KEY is near real time. GeckoTerminal fallback is 30-60 s stale. |
| Execution logic verified | BLOCKED | No execution layer. |
| Risk controls independently tested | FAIL | Per-trade stop/TP/time stop are unit tested. No account-level controls (daily loss cap, max open, kill switch) because nothing trades. |
| Slippage & fees | FAIL | Flat 7% round-trip guess. No size-based price impact; real fees never measured. |
| Duplicate-order prevention | PASS (paper) | Pools/mints already in results.csv are skipped; recovery skips pools already written (`test_second_run_*`, `test_recovery_does_not_duplicate_written_row`). |
| Position & balance reconciliation | BLOCKED | No wallet. |
| Paper results sufficient | FAIL | `python analyze.py`: n=18 usable, 3 wins, mean -7.7% after 7% cost, -19% without the best trade. All 18 are pre-v6 rows, and their stop exits were distorted by bug C1, so they are not a clean test of the strategy either. Bar: 100+ trades, mean > +10%, still > 0 without the best trade. |
| Paper/live separation | PASS | Paper only; nothing can execute. |

## What it would take
1. Let v6 collect 100+ trades on one frozen rule set with on-chain pricing (weeks at ~1 trade per 20 runs).
2. Model fills for a fixed SOL size against curve reserves; measure real fees once.
3. Only if the bar above is met: owner decides on a live layer (dedicated hot wallet with a hard cap, kill switch, daily loss cap, reconciliation), built and tested on tiny size.

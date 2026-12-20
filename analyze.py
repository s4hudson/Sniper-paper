"""Summarize results.csv. Usage: python analyze.py [cost_pct]

Rows that measure nothing are dropped before the stats:
- stale: price never moved (pump.fun pool graduated to PumpSwap, feed froze)
- non-SOL quote pairs (mc numbers are wrong for these)
- entries at or above 300 SOL mc (graduating; price feed freezes)
- rows that measured nothing: run killed mid-hold, no price read, graduated before first read
On-chain rows (price_src=chain) whose price never moved are kept: no trades on the curve is
a real outcome (you'd be stuck), not a broken feed.
Older rows (before the Dec 17 2026 fix) were costed at 4%; every row is re-costed
to the same cost so old and new trades compare fairly.
"""
import csv, sys, statistics as st

COST = float(sys.argv[1]) if len(sys.argv) > 1 else 7.0

def f(x, d=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return d

rows = list(csv.DictReader(open("results.csv", newline="")))
good, dropped = [], {"stale": 0, "non-SOL": 0, "mc>=300": 0, "no measurement": 0}
NO_MEASURE = ("lost (run killed)", "no price read", "graduated before first read", "budget")
for r in rows:
    old_cost = f(r.get("cost_pct"), 4.0) if r.get("cost_pct") else 4.0
    r["net"] = f(r["net_pct"]) + old_cost - COST
    stale = r["exit"] == "stale price" or (r.get("price_src") != "chain" and
        not r.get("price_moves") and f(r["peak_pct"]) == 0 and f(r["net_pct"]) == -old_cost)
    if not r["token"].endswith("/ SOL"):
        dropped["non-SOL"] += 1
    elif r["exit"] in NO_MEASURE:
        dropped["no measurement"] += 1
    elif f(r["mc_sol"]) >= 300:
        dropped["mc>=300"] += 1
    elif stale:
        dropped["stale"] += 1
    else:
        good.append(r)

def line(name, rs):
    n = [r["net"] for r in rs]
    if not n:
        return f"{name:<22} n=0"
    no_best = sorted(n)[:-1]
    return (f"{name:<22} n={len(n):<3} win={sum(x > 0 for x in n):<2} "
            f"mean={st.mean(n):+6.1f}%  median={st.median(n):+6.1f}%  "
            f"mean w/o best={st.mean(no_best) if no_best else 0:+6.1f}%  "
            f"best={max(n):+.0f}% worst={min(n):+.0f}%")

print(f"{len(rows)} rows, cost {COST}% round trip. Dropped: {dropped}")
print(line("usable", good))
for v in ("PASS", "WATCH", "INSIDER", "UNCHECKED"):
    print(line("  " + v, [r for r in good if r["verdict"] == v]))
print(line("  on-chain price", [r for r in good if r.get("price_src") == "chain"]))
print(line("  GeckoTerminal price", [r for r in good if r.get("price_src") != "chain"]))
print(line("  mc < 60 SOL", [r for r in good if f(r["mc_sol"]) < 60]))
print(line("  mc 60-300 SOL", [r for r in good if 60 <= f(r["mc_sol"]) < 300]))
print(line("  runup < 50% at entry", [r for r in good if f(r["runup_pct"]) < 50]))
print(line("  runup >= 50% at entry", [r for r in good if f(r["runup_pct"]) >= 50]))
print(line("  buyers >= 100", [r for r in good if f(r["buyers"]) >= 100]))
print(line("  buyers < 100", [r for r in good if f(r["buyers"]) < 100]))
fills = [f(r["fill_net_pct"]) for r in good if r.get("fill_net_pct")]
if fills:
    print(f"Modelled fills (fixed SOL size vs curve reserves, 1.25% fee each side + priority): "
          f"n={len(fills)} mean={st.mean(fills):+.1f}% median={st.median(fills):+.1f}%")
risky = [r for r in good if r.get("risk_block")]
if risky:
    print(line("  would be blocked by risk rules", risky))
stops = [r for r in good if r["exit"].startswith("stop")]
if stops:
    print(f"Stop exits: {len(stops)}, avg net {st.mean(r['net'] for r in stops):+.0f}% "
          f"(stop is -35%; before v6 the gap was mostly positions left unwatched during vetting)")
print("\nGo-live bar (suggested): 100+ usable trades, mean > +10% after cost, "
      "and mean w/o best still > 0.")

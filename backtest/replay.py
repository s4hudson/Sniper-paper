"""Replay the sniper rules on the cached launches in data/ (seconds, no network).

Usage: python backtest/replay.py
Rule overrides for quick variants via env: STOP, TP1, TP2, HOLD_SECS, ENTRY_DELAY, COST.
"""
import csv, glob, gzip, json, os, statistics as st, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import Tracker as T  # noqa: E402
import sniper_tape_backtest as TB  # noqa: E402

for k in ("STOP", "TP1", "TP2", "HOLD_SECS", "COST"):
    if os.environ.get(k):
        setattr(T, k, float(os.environ[k]))
if os.environ.get("ENTRY_DELAY"):
    TB.ENTRY_DELAY = float(os.environ["ENTRY_DELAY"])
DATA = os.environ.get("DATA_DIR", "data")


def _lines(fh):
    """Lines of a cache file; a run cut off mid-write leaves a truncated gzip, keep what's whole."""
    try:
        for line in fh:
            if line.endswith("\n"):
                yield line
    except (EOFError, OSError):
        return


def expand(c):
    ms, side, sol, price, trader, blk, txi, evi = c
    return {"blockTimeMs": ms, "blockId": str(blk), "txIndex": txi, "eventIndex": evi, "kind": "swap",
            "venue": "pump", "side": "buy" if side == "b" else "sell", "priceQuote": price,
            "valueNative": sol, "trader": {"address": trader}}


def main():
    t = time.time()
    recs, patches = {}, {}
    for f in sorted(glob.glob(os.path.join(DATA, "*.jsonl.gz"))):
        with gzip.open(f, "rt") as fh:
            for line in _lines(fh):
                r = json.loads(line)
                if r.get("patch"):
                    patches[r["sig"]] = r; continue
                if r["sig"] in recs and r.get("src") == "helius-gtfa" and r.get("v", 1) < 2:
                    continue
                recs[r["sig"]] = r
    for sig, pt in patches.items():  # exit candles fetched separately, merged by launch
        if sig in recs:
            if pt.get("trades_after") is not None:
                recs[sig]["trades"] = [x for x in recs[sig]["trades"] if x[0] / 1000 <= recs[sig]["t0"] + 305] + pt["trades_after"]
                recs[sig].pop("candles", None)
            else:
                recs[sig]["candles"] = pt["candles"]
            recs[sig]["until"] = pt["until"]
    bots = T.load_bots()
    rows = []
    for r in recs.values():
        if not r.get("mint"):
            TB.bump(TB.counts, "not a create"); continue
        if r.get("too_busy"):
            TB.bump(TB.counts, "too busy"); continue
        if r.get("trades") is None:
            TB.bump(TB.counts, "SKIP (few trades)"); continue
        if r.get("src") == "helius-gtfa" and r.get("v", 1) < 2:
            continue  # v1 rebuild missed custodial-vault trades (checked against pump.fun's tape)
        if r.get("complete") is False or r.get("truncated"):
            TB.bump(TB.counts, "data incomplete (busy coin)"); continue
        res = TB.simulate(r["mint"], r["t0"], [expand(c) for c in r["trades"]], bots, r.get("candles"))
        if res and r.get("until") is not None and r["until"] < r["t0"] + TB.ENTRY_DELAY + T.HOLD_SECS:
            TB.bump(TB.counts, "no exit data"); continue  # vetted on early data only
        if res:
            rows.append(res)
    n = len(recs)
    TB.log(f"rules: stop {T.STOP} tp1 {T.TP1} tp2 {T.TP2} hold {T.HOLD_SECS}s entry +{TB.ENTRY_DELAY}s cost {T.COST}%")
    TB.log(f"launches {n} | traded {len(rows)} ({100 * len(rows) / max(n, 1):.2f}%) | "
           f"{dict(sorted(TB.counts.items()))}")
    for name, sel in (("all", rows), ("PASS", [r for r in rows if r["verdict"] == "PASS"]),
                      ("WATCH", [r for r in rows if r["verdict"] == "WATCH"])):
        if not sel:
            TB.log(f"{name}: no trades"); continue
        for key in ("net_flat", "net_fill"):
            v = sorted(float(r[key]) for r in sel if r[key] not in ("", None))
            if v:
                TB.log(f"{name} {key}: n={len(v)} wins={sum(x > 0 for x in v)} mean={st.mean(v):+.1f}% "
                       f"median={st.median(v):+.1f}% mean w/o best={st.mean(v[:-1]) if len(v) > 1 else 0:+.1f}%")
        ex = {}
        for r in sel:
            ex[r["exit"].split()[0]] = ex.get(r["exit"].split()[0], 0) + 1
        TB.log(f"{name} exits: {ex}")
    if rows:
        with open("replay_out.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
    TB.log(f"replayed in {time.time() - t:.1f}s")


if __name__ == "__main__":
    main()

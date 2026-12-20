"""(Known-bot share is not varied.) Replay many rule variants on the cached launches (seconds). Each variant changes the
vetting thresholds and/or exits; results are split into the older and newer half of
launches, because a variant that only works in one half is probably luck.

Usage: python backtest/variants.py [min_trades]
"""
import itertools, os, statistics as st, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import Tracker as T  # noqa: E402
import replay as R  # noqa: E402
import sniper_tape_backtest as TB  # noqa: E402
import glob, gzip, json  # noqa: E402


def load():
    recs, patches = {}, {}
    for f in sorted(glob.glob(os.path.join(R.DATA, "*.jsonl.gz"))):
        with gzip.open(f, "rt") as fh:
            for line in R._lines(fh):
                r = json.loads(line)
                if r.get("patch"):
                    patches[r["sig"]] = r; continue
                if r.get("src") == "helius-gtfa" and r.get("v", 1) < 2:
                    continue
                recs[r["sig"]] = r
    for sig, pt in patches.items():
        if sig in recs:
            if pt.get("trades_after") is not None:
                recs[sig]["trades"] = [x for x in recs[sig]["trades"] if x[0] / 1000 <= recs[sig]["t0"] + 305] + pt["trades_after"]
                recs[sig].pop("candles", None)
            else:
                recs[sig]["candles"] = pt["candles"]
            recs[sig]["until"] = pt["until"]
    return [r for r in recs.values() if r.get("mint") and r.get("trades") and r.get("complete") is not False
            and r.get("until", 0) >= r["t0"] + 300 + T.HOLD_SECS]


def make_vet(min_buyers, max_top, max_per, dump_ratio):
    def vet(trades, bots):
        v = ORIG_VET(trades, bots)
        flags = []
        if v["buyers"] < min_buyers: flags.append("few buyers")
        if v["top"] > max_top: flags.append("one wallet dominates")
        if v["per"] > max_per: flags.append("fake volume?")
        if v["buy_total"] > 0 and v["sell_total"] >= dump_ratio * v["buy_total"]: flags.append("dumped")
        v["flags"], v["verdict"] = flags, ("PASS" if not flags else "SKIP")
        return v
    return vet


ORIG_VET = T.vet


def run(recs, vet, stop, tp1, tp2):
    T.vet, T.STOP, T.TP1, T.TP2 = vet, stop, tp1, tp2
    TB.counts.clear()
    out = []
    for r in recs:
        res = TB.simulate(r["mint"], r["t0"], [R.expand(c) for c in r["trades"]], BOTS, r.get("candles"))
        if res:
            out.append((r["t0"], float(res["net_fill"]) if res["net_fill"] not in ("", None) else res["net_flat"]))
    T.vet = ORIG_VET
    return out


if __name__ == "__main__":
    min_n = int(sys.argv[1]) if len(sys.argv) > 1 else 20
    BOTS = T.load_bots()
    recs = load()
    mid = st.median(r["t0"] for r in recs) if recs else 0
    print(f"{len(recs)} launches with exit prices; split at the median launch time")
    grid = itertools.product([15, 25, 40], [30, 50], [5, 10], [0.9, 1.2, 99], [-35, -50], [(100, 200), (50, 100)])
    rows = []
    for mb, top, per, dump, stop, (tp1, tp2) in grid:
        res = run(recs, make_vet(mb, top, per, dump), stop, tp1, tp2)
        if len(res) < min_n:
            continue
        nets = [n for _, n in res]
        a = [n for t, n in res if t < mid]; b = [n for t, n in res if t >= mid]
        rows.append((st.mean(nets), len(nets), sum(n > 0 for n in nets), st.mean(a) if a else 0,
                     st.mean(b) if b else 0, mb, top, per, dump, stop, tp1, tp2))
    rows.sort(reverse=True)
    print("mean%  n  wins | older-half newer-half | min_buyers max_top% max_trades/buyer dump_ratio stop tp1 tp2")
    for r in rows[:15]:
        print(f"{r[0]:+6.1f} {r[1]:3d} {r[2]:3d} | {r[3]:+6.1f} {r[4]:+6.1f} | {r[5]} {r[6]} {r[7]} {r[8]} {r[9]} {r[10]} {r[11]}")
    if rows:
        print(f"... {len(rows)} variants with >= {min_n} trades; worst mean {rows[-1][0]:+.1f}%")

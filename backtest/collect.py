"""Collect pump.fun launches + their early trade tape into a local cache (data/), so
backtests replay from disk in seconds instead of re-downloading.

Usage (needs HELIUS_KEY): python backtest/collect.py [h_from] [h_to] [max_launches]
Time-boxed by COLLECT_MINUTES (default 25): writes what it has and exits cleanly.
Per launch: 1 Helius call (create tx), 1 Helius call (signature count on the bonding
curve in the vet window), and pump.fun tape pages only when that count is >= PREFILTER
(a coin with fewer early transactions can't reach the vet's 15-trade minimum).
Already-collected launches (by create signature) are skipped, so runs add up.
"""
import bisect, glob, gzip, json, os, random, sys, threading, time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import sniper_tape_backtest as TB  # noqa: E402
import Tracker as T  # noqa: E402

DATA = os.environ.get("DATA_DIR", "data")
PREFILTER = int(os.environ.get("PREFILTER", "10"))
BUDGET = float(os.environ.get("COLLECT_MINUTES", "25")) * 60
KEEP_SECS = TB.ENTRY_DELAY + T.HOLD_SECS + 120
PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"


def _lines(fh):
    """Lines of a cache file; a run cut off mid-write leaves a truncated gzip, keep what's whole."""
    try:
        for line in fh:
            if line.endswith("\n"):
                yield line
    except (EOFError, OSError):
        return


def curve_of(mint):
    from solders.pubkey import Pubkey
    return str(Pubkey.find_program_address([b"bonding-curve", bytes(Pubkey.from_string(mint))],
                                           Pubkey.from_string(PUMP_PROGRAM))[0])


def compact(x):
    return [x["blockTimeMs"], x["side"][0], float(x.get("valueNative") or 0), float(x["priceQuote"]),
            (x.get("trader") or {}).get("address"), int(x["blockId"]), x["txIndex"], x["eventIndex"]]


def seen_sigs():
    s = set()
    for f in glob.glob(os.path.join(DATA, "*.jsonl.gz")):
        with gzip.open(f, "rt") as fh:
            for line in _lines(fh):
                s.add(json.loads(line)["sig"])
    return s


def early_count(curve, t0, sig, anchor):
    """Transactions on the curve in [t0, t0 + WAIT_SECS] (1-2 calls, paged from an anchor)."""
    n, before = 0, anchor
    for _ in range(4):
        sigs = TB.rpc("getSignaturesForAddress", [curve, {"limit": 1000, "before": before, "until": sig}])
        n += sum(1 for x in sigs if x.get("blockTime") and t0 <= x["blockTime"] <= t0 + T.WAIT_SECS
                 and not x.get("err"))
        if len(sigs) < 1000:
            return n
        before = sigs[-1]["signature"]
    return n


def main():
    h_from, h_to, cap = (float(sys.argv[1]) if len(sys.argv) > 1 else 2,
                         float(sys.argv[2]) if len(sys.argv) > 2 else 26,
                         int(sys.argv[3]) if len(sys.argv) > 3 else 100000)
    t_start = now = time.time()
    lo_t, hi_t = now - h_to * 3600, now - h_from * 3600
    creates, before = [], None
    while True:
        sigs = TB.rpc("getSignaturesForAddress", [TB.MINT_AUTH, {"limit": 1000, **({"before": before} if before else {})}])
        if not sigs:
            break
        creates += [(s["blockTime"], s["signature"]) for s in sigs if s.get("blockTime") and not s.get("err")]
        before = sigs[-1]["signature"]
        if sigs[-1].get("blockTime", now) < lo_t:
            break
    by_time = sorted(creates)
    times = [t for t, _ in by_time]
    have = seen_sigs()
    todo = [c for c in by_time if lo_t <= c[0] <= hi_t and c[1] not in have]
    random.seed(int(now))
    random.shuffle(todo)
    todo = todo[:cap]
    os.makedirs(DATA, exist_ok=True)
    path = os.path.join(DATA, time.strftime("run-%Y%m%d-%H%M%S.jsonl.gz", time.gmtime(now)))
    out = gzip.open(path, "wt")
    lock, stats = threading.Lock(), {"saved": 0, "taped": 0, "prefiltered": 0, "skipped": 0}
    TB.log(f"{len(todo)} new launches to collect ({len(have)} already cached); budget {BUDGET / 60:.0f} min")

    def work(c):
        if time.time() - t_start > BUDGET:
            return
        _, sig = c
        try:
            l = TB.launch(sig)
            if not l:
                rec = {"sig": sig, "mint": None}
            else:
                mint, t0 = l
                k = bisect.bisect_right(times, t0 + T.WAIT_SECS + 5)
                anchor = by_time[k][1] if k < len(by_time) else None
                n = early_count(curve_of(mint), t0, sig, anchor) if anchor else PREFILTER
                rec = {"sig": sig, "mint": mint, "t0": t0, "n_early": n, "trades": None}
                if n >= PREFILTER:
                    trs = TB.tape(mint, t0 - 5)
                    if trs is None:
                        rec["too_busy"] = True
                    else:
                        rec["trades"] = [compact(x) for x in trs
                                         if x.get("kind") == "swap" and x.get("venue") == "pump"
                                         and x["side"] in ("buy", "sell")
                                         and x["blockTimeMs"] / 1000 <= t0 + KEEP_SECS]
                    stats["taped"] += 1
                else:
                    stats["prefiltered"] += 1
        except Exception as ex:
            stats["skipped"] += 1
            TB.log("error:", type(ex).__name__, str(ex)[:150]); return
        with lock:
            out.write(json.dumps(rec, separators=(",", ":")) + "\n")
            stats["saved"] += 1
            if stats["saved"] % 200 == 0:
                out.flush()
                TB.log(f"{stats} in {(time.time() - t_start) / 60:.1f} min | calls {TB.calls}")

    with ThreadPoolExecutor(TB.THREADS) as ex:
        list(ex.map(work, todo))
    out.close()
    TB.log(f"DONE {stats} in {(time.time() - t_start) / 60:.1f} min -> {path} | calls {TB.calls}")


if __name__ == "__main__":
    main()

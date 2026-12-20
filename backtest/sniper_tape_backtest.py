"""Fast backtest of the Tracker (sniper) rules on past pump.fun launches, using pump.fun's
own trade tape instead of fetching every transaction from Helius.

Usage (needs HELIUS_KEY, only to list launches): python backtest/sniper_tape_backtest.py [h_from] [h_to] [sample]

Per launch: 1 Helius call (the create tx -> mint, launch time) + a few pump.fun tape pages
(100 trades each, newest first, cursor-paged until launch is reached). The tape carries
trader, side, SOL size and price for every trade, so the same data drives:
  - vetting: trades in the first WAIT_SECS, fed to Tracker.vet() unchanged;
  - entry: price of the last trade at launch + ENTRY_DELAY (live entries ~300 s);
  - exits: Tracker's own apply_price/finish on the price sampled every CHAIN_CHECK_SECS
    (like the live 5-second curve checks), fill model with reserves implied by price.

The tape endpoint (frontend-api-v3 /trades/<chain>/<mint>) is pump.fun's internal web API,
used with polite pacing (owner approved this feed for the callout monitor).
Gaps: insider check not replayed; bots.txt is today's list; coins with more than
MAX_PAGES*100 trades are skipped (share reported).
"""
import csv, math, os, random, statistics as st, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import Tracker as T  # noqa: E402

HKEY = os.environ.get("HELIUS_KEY", "")
RPC = "https://mainnet.helius-rpc.com/?api-key=" + HKEY
MINT_AUTH = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"
CHAIN = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"
TAPE = "https://frontend-api-v3.pump.fun/trades/" + CHAIN + "/"
K = 30e9 * 1.073e15
ENTRY_DELAY = 300
# Live vetting reads GeckoTerminal's trades at ~255-419 s of age (indexing delay + WAIT_SECS),
# so it sees roughly the first ENTRY_DELAY seconds, not just WAIT_SECS.
VET_SECS = float(os.environ.get("VET_SECS", "300"))
MAX_PAGES = int(os.environ.get("MAX_PAGES", "60"))
THREADS = int(os.environ.get("THREADS", "3"))  # polite: one runner, a few requests at a time
SHARD, NSHARDS = int(os.environ.get("SHARD", "0")), int(os.environ.get("NSHARDS", "1"))
UA = {"User-Agent": "Mozilla/5.0 (sniper-paper backtest)", "accept": "application/json"}
lock = threading.Lock()
counts, calls = {}, {"rpc": 0, "tape": 0, "rpc429": 0, "tape429": 0}


def log(*a):
    print(*(str(x).replace(HKEY, "***") if HKEY else str(x) for x in a), flush=True)


def bump(d, k, n=1):
    with lock:
        d[k] = d.get(k, 0) + n


def rpc(method, params):
    for i in range(8):
        bump(calls, "rpc")
        try:
            r = requests.post(RPC, json={"jsonrpc": "2.0", "id": 1, "method": method,
                                         "params": params}, timeout=30)
        except requests.RequestException:
            time.sleep(2 * (i + 1)); continue
        if r.status_code == 429 or r.status_code >= 500:
            bump(calls, "rpc429"); time.sleep(1.5 * (i + 1)); continue
        j = r.json()
        if "error" in j:
            raise Exception(f"{method}: {j['error']}")
        return j["result"]
    raise Exception(f"{method}: gave up")


class CursorExpired(Exception):
    """pump.fun cursors are signed and expire; seen after long 429 back-offs."""


def tape_page(mint, cursor):
    for i in range(6):
        bump(calls, "tape")
        try:
            r = requests.get(TAPE + mint, params={"limit": 100, **({"cursor": cursor} if cursor else {})},
                             headers=UA, timeout=20)
        except requests.RequestException:
            time.sleep(2 * (i + 1)); continue
        if r.status_code == 429 or r.status_code >= 500:
            bump(calls, "tape429"); time.sleep(3 * (i + 1)); continue
        if r.status_code == 401 and cursor:
            raise CursorExpired()
        if not r.ok:
            raise Exception(f"tape {r.status_code}: {r.text[:120]}")
        return r.json()
    raise Exception("tape: gave up")


def tape(mint, t0):
    """All trades of `mint` from launch onward, oldest first. None if too busy."""
    for attempt in range(3):
        try:
            return _tape(mint, t0)
        except CursorExpired:
            bump(counts, "cursor expired (retried)")
    raise Exception("tape: cursor kept expiring")


def _tape(mint, t0):
    out, cursor = [], None
    for _ in range(MAX_PAGES):
        d = tape_page(mint, cursor)
        tr = d.get("trades") or []
        out += tr
        cursor = d.get("cursor")
        if not cursor or not tr or tr[-1]["blockTimeMs"] / 1000 <= t0:
            return sorted(out, key=lambda x: (x["blockTimeMs"], int(x["blockId"]), x["txIndex"],
                                              x["eventIndex"]))
    return None


def as_vet_trade(x):
    return {"attributes": {"kind": x["side"], "volume_in_usd": float(x.get("valueNative") or 0),
                           "tx_from_address": (x.get("trader") or {}).get("address"),
                           "block_timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                                            time.gmtime(x["blockTimeMs"] / 1000))}}


def reserves(p):
    """Constant-product reserves (lamports, raw tokens) at price p SOL/token."""
    vs = math.sqrt(p * 1e9 / 1e6 * K)
    return vs, K / vs


def launch(sig):
    tx = rpc("getTransaction", [sig, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 1}])
    if not tx:
        return None
    best = None
    for b in tx["meta"].get("postTokenBalances") or []:
        amt = float(b["uiTokenAmount"].get("uiAmount") or 0)
        if best is None or amt > best[0]:
            best = (amt, b["mint"])
    if not best or best[0] < 5e8:
        return None
    return best[1], tx["blockTime"]


def candle_path(candles, t_entry, hold):
    """5-second-ish price reads from 1-minute candles [t, o, h, l, c] after entry: each
    minute is walked open -> low -> high -> close (or open -> high -> low -> close when
    it closed down), so a stop that a wick could hit is checked before a target."""
    out = []
    for t, o, h, l, c in sorted(x[:5] for x in candles):
        if t + 60 <= t_entry or t > t_entry + hold:
            continue
        seq = (o, l, h, c) if c >= o else (o, h, l, c)
        for k, p in enumerate(seq):
            tt = t + 15 * k
            if t_entry < tt <= t_entry + hold:
                out.append((tt, float(p)))
    return out


def simulate(mint, t0, trs, bots, candles=None):
    """Returns a result row dict, or None (with a count) if the launch isn't traded.
    candles: optional 1-minute candles for the exits (busy coins whose full tape is too big)."""
    if trs is None:
        bump(counts, "too busy"); return None
    swaps = [x for x in trs if x.get("kind") == "swap" and x.get("venue") == "pump"
             and x["side"] in ("buy", "sell")]
    early = [x for x in swaps if t0 <= x["blockTimeMs"] / 1000 <= t0 + VET_SECS]
    if len(early) < 15:
        bump(counts, "SKIP (few trades)"); return None
    v = T.vet([as_vet_trade(x) for x in early[-300:]], bots)
    bump(counts, v["verdict"])
    if v["verdict"] == "SKIP":
        for fl in v["flags"]:
            bump(counts, "flag: " + ("known bots" if fl.startswith("known bots") else fl))
        return None
    t_entry = t0 + ENTRY_DELAY
    before = [x for x in swaps if x["blockTimeMs"] / 1000 <= t_entry]
    if not before:
        bump(counts, "no price at entry"); return None
    e = float(before[-1]["priceQuote"])
    mc = e * 1e9
    if mc >= T.MAX_ENTRY_MC_SOL:
        bump(counts, "mc>=300"); return None
    pos = T.new_position(v=v["verdict"], name=mint[:6], addr=mint, entry=e, mc=mc,
                         buyers=v["buyers"], per=v["per"], top=v["top"], run=0, fresh="",
                         ins="not replayed", pool="", mint=mint, age=ENTRY_DELAY, src="chain",
                         t_entry=t_entry, risk="")
    T.fill_open(pos, reserves(e))
    if candles is not None:
        path = candle_path(candles, t_entry, T.HOLD_SECS)
        if not path:
            bump(counts, "no candles after entry"); return None
    else:
        path = [(x["blockTimeMs"] / 1000, float(x["priceQuote"])) for x in swaps
                if t_entry < x["blockTimeMs"] / 1000 <= t_entry + T.HOLD_SECS]
    k, p = 0, e
    t = t_entry
    while t < t_entry + T.HOLD_SECS and not pos["done"]:
        t += T.CHAIN_CHECK_SECS            # live bot reads the curve every 5 s
        while k < len(path) and path[k][0] <= t:
            p = path[k][1]; k += 1
        T.apply_price(pos, p, t, reserves(p))
    T.finish(pos, t_entry + T.HOLD_SECS)
    return dict(launch=time.strftime("%Y-%m-%d %H:%M", time.gmtime(t0)), mint=mint,
                verdict=v["verdict"], buyers=v["buyers"], top=round(v["top"]),
                per=round(v["per"], 1), mc_sol=round(mc), exit=pos["exit"], peak=round(pos["peak"]),
                trough=round(pos["trough"]), net_flat=round(pos["real"] - T.COST, 1),
                net_fill=T.fill_net_pct(pos))


def main():
    h_from, h_to, sample = (float(sys.argv[1]) if len(sys.argv) > 1 else 2,
                            float(sys.argv[2]) if len(sys.argv) > 2 else 26,
                            int(sys.argv[3]) if len(sys.argv) > 3 else 2000)
    t_start, now = time.time(), time.time()
    lo_t, hi_t = now - h_to * 3600, now - h_from * 3600
    creates, before = [], None
    while True:
        opts = {"limit": 1000, **({"before": before} if before else {})}
        sigs = rpc("getSignaturesForAddress", [MINT_AUTH, opts])
        if not sigs:
            break
        creates += [s["signature"] for s in sigs
                    if s.get("blockTime") and lo_t <= s["blockTime"] <= hi_t and not s.get("err")]
        before = sigs[-1]["signature"]
        if sigs[-1].get("blockTime", now) < lo_t:
            break
    log(f"{len(creates)} launches in window {h_from}-{h_to}h ago; sampling {sample}")
    random.seed(42)
    picks = random.sample(creates, min(sample, len(creates)))[SHARD::NSHARDS]
    log(f"shard {SHARD + 1}/{NSHARDS}: {len(picks)} launches")
    bots = T.load_bots()
    out = open(f"backtest/tape_{SHARD}.csv", "w", newline="")
    w, rows, done = None, [], [0]

    def work(sig):
        try:
            l = launch(sig)
            if not l:
                bump(counts, "not a create"); return
            mint, t0 = l
            r = simulate(mint, t0, tape(mint, t0 - 5), bots)
        except Exception as ex:
            bump(counts, "error"); log("error:", type(ex).__name__, str(ex)[:150]); return
        finally:
            with lock:
                done[0] += 1
                if done[0] % 100 == 0:
                    log(f"{done[0]}/{len(picks)} in {(time.time() - t_start) / 60:.1f} min | "
                        f"rows {len(rows)} | {dict(sorted(counts.items()))} | calls {calls}")
        if r:
            nonlocal w
            with lock:
                rows.append(r)
                if w is None:
                    w = csv.DictWriter(out, fieldnames=list(r)); w.writeheader()
                w.writerow(r); out.flush()

    with ThreadPoolExecutor(THREADS) as ex:
        list(ex.map(work, picks))
    out.close()
    import json
    json.dump({"counts": counts, "calls": calls, "n": len(picks)}, open(f"backtest/tape_{SHARD}.json", "w"))
    log(f"FINAL in {(time.time() - t_start) / 60:.1f} min | counts {dict(sorted(counts.items()))} | calls {calls}")
    seen = len(picks)
    log(f"too busy: {counts.get('too busy', 0)}/{seen}; traded: {len(rows)}/{seen} "
        f"= {100 * len(rows) / max(seen, 1):.2f}% of launches")
    for name, sel in (("all", rows), ("PASS", [r for r in rows if r["verdict"] == "PASS"]),
                      ("WATCH", [r for r in rows if r["verdict"] == "WATCH"])):
        if not sel:
            log(f"{name}: no trades"); continue
        for key in ("net_flat", "net_fill"):
            n = sorted(float(r[key]) for r in sel if r[key] not in ("", None))
            if n:
                log(f"{name} {key}: n={len(n)} wins={sum(x > 0 for x in n)} mean={st.mean(n):+.1f}% "
                    f"median={st.median(n):+.1f}% mean w/o best={st.mean(n[:-1]) if len(n) > 1 else 0:+.1f}%")
        ex_ = {}
        for r in sel:
            ex_[r["exit"].split()[0]] = ex_.get(r["exit"].split()[0], 0) + 1
        log(f"{name} exits: {ex_}")


def summarize(folder):
    """Merge shard outputs (tape_*.csv / tape_*.json) and print the combined result."""
    import glob, json
    rows, counts_all, n = [], {}, 0
    for f in glob.glob(os.path.join(folder, "**", "tape_*.json"), recursive=True):
        j = json.load(open(f)); n += j["n"]
        for k, v in j["counts"].items():
            counts_all[k] = counts_all.get(k, 0) + v
    for f in glob.glob(os.path.join(folder, "**", "tape_*.csv"), recursive=True):
        rows += list(csv.DictReader(open(f)))
    log(f"launches {n} | traded {len(rows)} ({100 * len(rows) / max(n, 1):.2f}%) | {dict(sorted(counts_all.items()))}")
    for name, sel in (("all", rows), ("PASS", [r for r in rows if r["verdict"] == "PASS"]),
                      ("WATCH", [r for r in rows if r["verdict"] == "WATCH"])):
        if not sel:
            log(f"{name}: no trades"); continue
        for key in ("net_flat", "net_fill"):
            v = sorted(float(r[key]) for r in sel if r[key] not in ("", None))
            if v:
                log(f"{name} {key}: n={len(v)} wins={sum(x > 0 for x in v)} mean={st.mean(v):+.1f}% "
                    f"median={st.median(v):+.1f}% mean w/o best={st.mean(v[:-1]) if len(v) > 1 else 0:+.1f}%")
        ex_ = {}
        for r in sel:
            ex_[r["exit"].split()[0]] = ex_.get(r["exit"].split()[0], 0) + 1
        log(f"{name} exits: {ex_}")
    with open(os.path.join(folder, "sniper_tape_all.csv"), "w", newline="") as f:
        if rows:
            w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--summarize":
        summarize(sys.argv[2])
    else:
        main()

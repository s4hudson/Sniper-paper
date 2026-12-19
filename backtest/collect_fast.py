"""Fast collector: Helius getTransactionsForAddress (available on the free plan) returns
hundreds of full transactions per call, oldest first, filtered by time.

  1. All launches in the window: pump.fun mint-authority history, ~350 creates per call.
  2. Per sampled launch: ONE call for the bonding curve's transactions from launch to
     launch + KEEP_SECS, rebuilt into trades (trader, side, SOL through the curve, price).

Writes the same cache format as collect.py (data/*.jsonl.gz), so replay.py reads both.
Usage (needs HELIUS_KEY): python backtest/collect_fast.py [h_from] [h_to] [sample]
Time-boxed by COLLECT_MINUTES (default 9).
"""
import gzip, json, os, random, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import Tracker as T  # noqa: E402
import collect as C  # noqa: E402

KEY = os.environ["HELIUS_KEY"]
RPC = "https://mainnet.helius-rpc.com/?api-key=" + KEY
MINT_AUTH = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"
KEEP_SECS = 300 + T.HOLD_SECS + 120
DATA = os.environ.get("DATA_DIR", "data")
BUDGET = float(os.environ.get("COLLECT_MINUTES", "9")) * 60
THREADS = int(os.environ.get("THREADS", "10"))
RPS = float(os.environ.get("RPS", "9"))  # free plan: 10 requests/s
lock = threading.Lock()
stats = {"calls": 0, "429": 0, "launches": 0, "saved": 0, "errors": 0, "mb": 0.0}
_next = [0.0]


def log(*a):
    print(*(str(x).replace(KEY, "***") for x in a), flush=True)


def pace():
    with lock:
        t = max(time.time(), _next[0])
        _next[0] = t + 1 / RPS
    time.sleep(max(0, t - time.time()))


def gtfa(addr, gte, lt, token=None, details="full"):
    opts = {"transactionDetails": details, "sortOrder": "asc", "limit": 1000,
            "encoding": "jsonParsed", "maxSupportedTransactionVersion": 1,
            "filters": {"blockTime": {"gte": int(gte), "lt": int(lt)}}}
    if token:
        opts["paginationToken"] = token
    for i in range(8):
        pace()
        with lock:
            stats["calls"] += 1
        try:
            r = requests.post(RPC, json={"jsonrpc": "2.0", "id": 1, "method": "getTransactionsForAddress",
                                         "params": [addr, opts]}, timeout=60)
        except requests.RequestException:
            time.sleep(2 * (i + 1)); continue
        if r.status_code == 429 or r.status_code >= 500:
            with lock:
                stats["429"] += 1
            time.sleep(1 + i); continue
        with lock:
            stats["mb"] += len(r.content) / 1e6
        j = r.json()
        if "error" in j:
            raise Exception(f"gtfa: {j['error']}")
        return j["result"]
    raise Exception("gtfa: gave up")


def keys(tx):
    return [k["pubkey"] if isinstance(k, dict) else k for k in tx["transaction"]["message"]["accountKeys"]]


def trades_from(txs, mint, curve):
    """Compact trades [ms, side, sol, price, trader, slot, idx, 0] from curve transactions."""
    out = []
    for n, tx in enumerate(txs):
        m = tx.get("meta") or {}
        if m.get("err"):
            continue
        ks = keys(tx)
        if curve not in ks:
            continue
        ci = ks.index(curve)
        d_sol = abs(m["postBalances"][ci] - m["preBalances"][ci]) / 1e9
        pre = {b.get("owner"): float(b["uiTokenAmount"].get("uiAmount") or 0)
               for b in m.get("preTokenBalances") or [] if b["mint"] == mint}
        post = {b.get("owner"): float(b["uiTokenAmount"].get("uiAmount") or 0)
                for b in m.get("postTokenBalances") or [] if b["mint"] == mint}
        owners = set(pre) | set(post)
        if not owners or d_sol == 0:
            continue
        pool = max(owners, key=lambda o: max(pre.get(o, 0), post.get(o, 0)))
        moves = {o: post.get(o, 0) - pre.get(o, 0) for o in owners if o and o not in (curve, pool)}
        moves = {o: d for o, d in moves.items() if d}
        if not moves:
            continue
        trader, d_tok = max(moves.items(), key=lambda kv: abs(kv[1]))
        price = d_sol / abs(d_tok)  # SOL per token for this fill
        out.append([tx["blockTime"] * 1000, "b" if d_tok > 0 else "s", d_sol, price, trader,
                    tx.get("slot", 0), n, 0])
    return out


def launches(lo, hi):
    """(sig, mint, t0) for every create in [lo, hi), via the mint authority's history."""
    out, token = [], None
    while True:
        res = gtfa(MINT_AUTH, lo, hi, token)
        for tx in res.get("data") or []:
            if (tx.get("meta") or {}).get("err"):
                continue
            best = None
            for b in tx["meta"].get("postTokenBalances") or []:
                amt = float(b["uiTokenAmount"].get("uiAmount") or 0)
                if best is None or amt > best[0]:
                    best = (amt, b["mint"])
            if best and best[0] >= 5e8:
                out.append((tx["transaction"]["signatures"][0], best[1], tx["blockTime"]))
        token = res.get("paginationToken")
        if not token or not res.get("data"):
            return out


def main():
    h_from, h_to, sample = (float(sys.argv[1]) if len(sys.argv) > 1 else 2,
                            float(sys.argv[2]) if len(sys.argv) > 2 else 26,
                            int(sys.argv[3]) if len(sys.argv) > 3 else 100000)
    t_start = now = time.time()
    lo, hi = now - h_to * 3600, now - h_from * 3600
    have = C.seen_sigs()
    # list launches in parallel hour slices
    slices = [(lo + k * 3600, min(hi, lo + (k + 1) * 3600)) for k in range(int((hi - lo) // 3600) + 1)]
    slices = [(a, b) for a, b in slices if int(b) - int(a) >= 1]  # an empty range is a 400
    with ThreadPoolExecutor(THREADS) as ex:
        allx = [x for part in ex.map(lambda s: launches(*s), slices) for x in part]
    todo = [x for x in allx if x[0] not in have]
    log(f"{len(allx)} launches listed in {(time.time() - t_start):.0f}s ({len(have)} cached) | {stats}")
    random.seed(int(now)); random.shuffle(todo)
    todo = todo[:sample]
    os.makedirs(DATA, exist_ok=True)
    path = os.path.join(DATA, time.strftime("fast-%Y%m%d-%H%M%S.jsonl.gz", time.gmtime(now)))
    out = gzip.open(path, "wt")

    def work(x):
        if time.time() - t_start > BUDGET:
            return
        sig, mint, t0 = x
        try:
            curve = C.curve_of(mint)
            res = gtfa(curve, t0 - 2, t0 + KEEP_SECS)
            txs = res.get("data") or []
            for _ in range(4):  # busy coins: follow pages (oldest first) to cover the hold
                if not res.get("paginationToken"):
                    break
                res = gtfa(curve, t0 - 2, t0 + KEEP_SECS, res["paginationToken"])
                txs += res.get("data") or []
            rec = {"sig": sig, "mint": mint, "t0": t0, "trades": trades_from(txs, mint, curve),
                   "src": "helius-gtfa", "truncated": bool(res.get("paginationToken"))}
        except Exception as e:
            with lock:
                stats["errors"] += 1
            log("error:", type(e).__name__, str(e)[:150]); return
        with lock:
            out.write(json.dumps(rec, separators=(",", ":")) + "\n")
            stats["saved"] += 1
            if stats["saved"] % 500 == 0:
                out.flush()
                log(f"{stats['saved']} saved in {(time.time() - t_start) / 60:.1f} min | {stats}")

    with ThreadPoolExecutor(THREADS) as ex:
        list(ex.map(work, todo))
    out.close()
    log(f"DONE {stats['saved']} launches in {(time.time() - t_start) / 60:.1f} min -> {path} | {stats}")


if __name__ == "__main__":
    main()

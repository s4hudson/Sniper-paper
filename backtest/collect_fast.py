"""Fast collector: Helius getTransactionsForAddress (available on the free plan) returns
hundreds of full transactions per call, oldest first, filtered by time.

  1. All launches in the window: pump.fun mint-authority history, ~350 creates per call.
  2. Per sampled launch: ONE call for the bonding curve's transactions from launch to
     launch + KEEP_SECS, rebuilt into trades (trader, side, SOL through the curve, price).

Writes the same cache format as collect.py (data/*.jsonl.gz), so replay.py reads both.
Usage (needs HELIUS_KEY): python backtest/collect_fast.py [h_from] [h_to] [sample]
Time-boxed by COLLECT_MINUTES (default 9).
"""
import collections, gzip, json, os, random, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import Tracker as T  # noqa: E402
import collect as C  # noqa: E402
import sniper_tape_backtest as TB  # noqa: E402

KEY = os.environ["HELIUS_KEY"]
RPC = "https://mainnet.helius-rpc.com/?api-key=" + KEY
MINT_AUTH = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"
KEEP_SECS = 300 + T.HOLD_SECS + 120
DATA = os.environ.get("DATA_DIR", "data")
BUDGET = float(os.environ.get("COLLECT_MINUTES", "9")) * 60
THREADS = int(os.environ.get("THREADS", "10"))
RPS = float(os.environ.get("RPS", "9"))  # free plan: 10 requests/s
MAX_PAGES = int(os.environ.get("MAX_PAGES", "8"))
VET_PAGES = int(os.environ.get("VET_PAGES", "20"))  # first 5 min of a busy coin
BOTS = T.load_bots()
CANDLE_MIN_BUYERS = int(os.environ.get("CANDLE_MIN_BUYERS", "15"))
EXIT_THREADS = int(os.environ.get("EXIT_THREADS", "2"))  # pump.fun tape, polite
GT_GRACE = float(os.environ.get("GT_GRACE_MINUTES", "3")) * 60
import queue  # noqa: E402
gt_queue = queue.Queue()
VET_SECS = 300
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
    # status=succeeded: busy coins are full of failed bot transactions, which filled pages
    opts = {"transactionDetails": details, "sortOrder": "asc", "limit": 1000,
            "encoding": "jsonParsed", "maxSupportedTransactionVersion": 1,
            "filters": {"blockTime": {"gte": int(gte), "lt": int(lt)}, "status": "succeeded"}}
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


def pages(addr, gte, lt, max_pages=MAX_PAGES):
    """All successful transactions of addr in [gte, lt), oldest first. (txs, complete?)"""
    txs, token = [], None
    for _ in range(max_pages):
        res = gtfa(addr, gte, lt, token)
        txs += res.get("data") or []
        token = res.get("paginationToken")
        if not token or not res.get("data"):
            return txs, True
    return txs, False


GT = "https://api.geckoterminal.com/api/v2/networks/solana/pools/"
gt_lock = threading.Lock()


def gt_candles(pool, t0):
    """1-minute candles (price in SOL) covering launch .. launch + KEEP_SECS; None if absent.
    GeckoTerminal's public API allows ~30 calls/min, so calls are serialized and paced."""
    url = (f"{GT}{pool}/ohlcv/minute?aggregate=1&limit=30&currency=token&token=base"
           f"&before_timestamp={int(t0 + KEEP_SECS + 60)}")
    for i in range(5):
        with gt_lock:
            time.sleep(2.1)
            try:
                r = requests.get(url, headers={"accept": "application/json"}, timeout=20)
            except requests.RequestException:
                continue
        if r.status_code == 429:
            time.sleep(10 * (i + 1)); continue
        if not r.ok:
            return None
        cs = (r.json().get("data") or {}).get("attributes", {}).get("ohlcv_list") or []
        return [c[:5] for c in cs] or None
    return None


def keys(tx):
    return [k["pubkey"] if isinstance(k, dict) else k for k in tx["transaction"]["message"]["accountKeys"]]


def trades_from(txs, mint, curve):
    """Compact trades [ms, side, sol, price, trader, slot, idx, 0] from curve transactions.
    Side comes from the curve's SOL (in = buy). The pool side is the token account moving
    against it; the trader is the token owner if it signed, else the transaction's first
    signer (custodial bot vaults hold tokens for many users; pump.fun credits the signer)."""
    out = []
    for n, tx in enumerate(txs):
        m = tx.get("meta") or {}
        if m.get("err"):
            continue
        ak = tx["transaction"]["message"]["accountKeys"]
        ks = [k["pubkey"] if isinstance(k, dict) else k for k in ak]
        signers = [k["pubkey"] for k in ak if isinstance(k, dict) and k.get("signer")] or ks[:1]
        if curve not in ks:
            continue
        ci = ks.index(curve)
        d_sol = (m["postBalances"][ci] - m["preBalances"][ci]) / 1e9
        if d_sol == 0:
            continue
        pre = collections.defaultdict(float); post = collections.defaultdict(float)
        for b in m.get("preTokenBalances") or []:
            if b["mint"] == mint:
                pre[b.get("owner")] += float(b["uiTokenAmount"].get("uiAmount") or 0)
        for b in m.get("postTokenBalances") or []:
            if b["mint"] == mint:
                post[b.get("owner")] += float(b["uiTokenAmount"].get("uiAmount") or 0)
        moves = {o: post[o] - pre[o] for o in set(pre) | set(post) if o}
        moves = {o: d for o, d in moves.items() if abs(d) > 1e-9}
        buy = d_sol > 0
        user_side = {o: d for o, d in moves.items() if (d > 0) == buy}
        pool_side = {o: d for o, d in moves.items() if (d > 0) != buy}
        if pool_side:
            pool = max(pool_side, key=lambda o: abs(pool_side[o]))
        elif buy and user_side:  # create tx: the pool's token account is new, so it "gains" too
            pool = max(user_side, key=lambda o: user_side[o])
            user_side = {o: d for o, d in user_side.items() if o != pool}
        else:
            continue
        user_side.pop(pool, None)
        if not pool_side:  # create tx: other accounts minted half the supply are vaults, not buyers
            user_side = {o: d for o, d in user_side.items() if d < 5e8}
        tot = sum(abs(d) for d in user_side.values())
        if not tot:
            continue
        # several users in one transaction (bundles): one trade each, SOL split by tokens
        for owner, d_tok in sorted(user_side.items(), key=lambda kv: -abs(kv[1])):
            trader = owner if owner in signers or len(user_side) > 1 else signers[0]
            sol = abs(d_sol) * abs(d_tok) / tot
            out.append([tx["blockTime"] * 1000, "b" if buy else "s", sol, abs(d_sol) / tot,
                        trader, tx.get("slot", 0), n, 0])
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


def done_sigs():
    """Launches already cached with complete data (incomplete ones are fetched again)."""
    import glob
    s = set()
    for f in glob.glob(os.path.join(DATA, "*.jsonl.gz")):
        with gzip.open(f, "rt") as fh:
            for line in C._lines(fh):
                r = json.loads(line)
                if r.get("patch"):
                    continue
                if r.get("complete") is not False and not r.get("truncated") and \
                        (r.get("src") != "helius-gtfa" or r.get("v", 1) >= 2):
                    s.add(r["sig"])
                else:
                    s.discard(r["sig"])
    return s


def main():
    h_from, h_to, sample = (float(sys.argv[1]) if len(sys.argv) > 1 else 2,
                            float(sys.argv[2]) if len(sys.argv) > 2 else 26,
                            int(sys.argv[3]) if len(sys.argv) > 3 else 100000)
    t_start = now = time.time()
    lo, hi = now - h_to * 3600, now - h_from * 3600
    have = done_sigs()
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
            vet_end = t0 + VET_SECS + 5
            txs, done = pages(curve, t0 - 2, vet_end, VET_PAGES)
            early = trades_from(txs, mint, curve)
            rec = {"sig": sig, "mint": mint, "t0": t0, "trades": early, "src": "helius-gtfa", "v": 2,
                   "complete": done, "until": vet_end}
            # exit prices for every coin with enough early buyers come from GeckoTerminal
            # (~30 calls/min), on its own thread so Helius workers never wait for it
            if done and len({x[4] for x in early if x[1] == "b" and x[0] / 1000 <= t0 + VET_SECS}) >= CANDLE_MIN_BUYERS:
                gt_queue.put((sig, curve, t0, mint))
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

    def exit_worker():
        """Exit prices: pump.fun's tape (trades after the vet window); GeckoTerminal candles
        only when the tape is too long (busy coins)."""
        while True:
            item = gt_queue.get()
            if item is None:
                gt_queue.put(None); return
            sig, curve, t0, mint = item
            if time.time() - t_start > BUDGET + GT_GRACE:
                continue
            patch = None
            try:
                trs = TB.tape(mint, t0 - 5)
            except Exception:
                trs = None
            if trs is not None:
                after = [C.compact(x) for x in trs if x.get("kind") == "swap" and x.get("venue") == "pump"
                         and x["side"] in ("buy", "sell") and t0 + VET_SECS + 5 < x["blockTimeMs"] / 1000 <= t0 + KEEP_SECS]
                patch = {"sig": sig, "patch": True, "trades_after": after, "until": t0 + KEEP_SECS, "exit_src": "tape"}
            else:
                cs = gt_candles(curve, t0)
                if cs is not None:
                    patch = {"sig": sig, "patch": True, "candles": cs, "until": t0 + KEEP_SECS, "exit_src": "gt"}
            if patch:
                with lock:
                    out.write(json.dumps(patch, separators=(",", ":")) + "\n")
                    stats["candidates"] = stats.get("candidates", 0) + 1

    # backfill: cached coins with enough early buyers but no exit candles yet
    import glob
    cached, patched = {}, set()
    for f in glob.glob(os.path.join(DATA, "*.jsonl.gz")):
        with gzip.open(f, "rt") as fh:
            for line in C._lines(fh):
                r = json.loads(line)
                if r.get("patch"):
                    patched.add(r["sig"])
                elif r.get("src") == "helius-gtfa" and r.get("v", 1) >= 2 and r.get("complete") is not False:
                    cached[r["sig"]] = r
    back = [r for s_, r in cached.items() if s_ not in patched and not r.get("candles")
            and len({x[4] for x in r["trades"] if x[1] == "b" and x[0] / 1000 <= r["t0"] + VET_SECS}) >= CANDLE_MIN_BUYERS]
    for r in back:
        gt_queue.put((r["sig"], C.curve_of(r["mint"]), r["t0"], r["mint"]))
    log(f"backfilling exit candles for {len(back)} cached coins")
    ex_threads = [threading.Thread(target=exit_worker, daemon=True) for _ in range(EXIT_THREADS)]
    for th in ex_threads:
        th.start()
    with ThreadPoolExecutor(THREADS) as ex:
        list(ex.map(work, todo))
    log(f"Helius part done; {gt_queue.qsize()} coins still waiting for candles")
    gt_queue.put(None)
    for th in ex_threads:
        th.join(timeout=GT_GRACE + 60)
    out.close()
    log(f"DONE {stats['saved']} launches in {(time.time() - t_start) / 60:.1f} min -> {path} | {stats}")


if __name__ == "__main__":
    main()

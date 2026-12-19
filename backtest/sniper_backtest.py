"""On-chain backtest of the Tracker (sniper) rules on past pump.fun launches.

Usage (needs HELIUS_KEY): python backtest/sniper_backtest.py [hours_from] [hours_to] [sample]
  e.g. 2 26 400 = a random sample of 400 launches created 2-26 hours ago.

How it works
  1. Launches: signatures of pump.fun's mint-authority account, which signs every token
     create (checked at start: the first create found must mint ~1B tokens to a curve).
  2. Early trades: the bonding curve's transactions in the first WAIT_SECS after launch,
     rebuilt from chain (buyer, side, SOL size) and fed to Tracker.vet() unchanged.
  3. Exits: GeckoTerminal 1-minute candles (price in SOL) of the curve pool, from entry
     (launch + ENTRY_DELAY, matching live entry ages) for HOLD_SECS, with Tracker's stop/TP rules.
  4. Costs: flat Tracker.COST, and the fill model (PAPER_SIZE_SOL against curve reserves
     implied by price, 1.25% fee each side, priority fee).

Known gaps: the insider check is not replayed (it only labels trades, it doesn't block
them); bots.txt is today's list (slight lookahead); 1-minute candles are coarser than the
live 5-second checks, so wicks stop out more often than live and TP1 books exactly +100%;
launches with more than ~40,000 transactions are skipped (share reported: survivorship
bias, these are the biggest runners). Fills assume no latency slippage.
"""
import csv, json, math, os, random, statistics as st, sys, time
import requests
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import Tracker as T  # noqa: E402

HKEY = os.environ["HELIUS_KEY"]
RPC = "https://mainnet.helius-rpc.com/?api-key=" + HKEY
MINT_AUTH = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"
GT = "https://api.geckoterminal.com/api/v2/networks/solana"
K = 30e9 * 1.073e15  # pump.fun curve: 30 SOL (lamports) x 1.073B tokens (raw, 6 decimals)
H_FROM, H_TO, SAMPLE = (float(sys.argv[1]) if len(sys.argv) > 1 else 2,
                        float(sys.argv[2]) if len(sys.argv) > 2 else 26,
                        int(sys.argv[3]) if len(sys.argv) > 3 else 400)
calls = {"rpc": 0, "gt": 0}
counts_g = {}  # diagnostics: anchor use, SKIP flags
MAX_SIG_PAGES = 10  # newest-first fallback: a curve with >10k txs since launch is skipped
# Live runs enter ~255-419 s after launch (median ~300): GT indexing + WAIT_SECS + vetting.
ENTRY_DELAY = 300
RPC_THREADS = int(os.environ.get("RPC_THREADS", "10"))
BATCH = int(os.environ.get("RPC_BATCH", "50"))
BATCH_OK = BATCH > 1
T_START = time.time()


def log(*a):
    print(*(str(x).replace(HKEY, "***") for x in a), flush=True)


def rpc(method, params):
    for i in range(6):
        time.sleep(0.12)
        calls["rpc"] += 1
        try:
            r = requests.post(RPC, json={"jsonrpc": "2.0", "id": 1, "method": method,
                                         "params": params}, timeout=30)
        except requests.RequestException as e:
            time.sleep(2 * (i + 1)); continue
        if r.status_code == 429 or r.status_code >= 500:
            calls["429"] = calls.get("429", 0) + 1
            time.sleep(3 * (i + 1)); continue
        j = r.json()
        if "error" in j:
            raise Exception(f"{method}: {j['error']}")
        return j["result"]
    raise Exception(f"{method}: gave up")


def gt(path):
    for i in range(6):
        calls["gt"] += 1
        r = requests.get(GT + path, headers={"accept": "application/json"}, timeout=20)
        if r.status_code == 429:
            time.sleep(20 * (i + 1)); continue
        time.sleep(2.1)
        return r.json() if r.ok else {}
    return {}


def get_tx(sig):
    return rpc("getTransaction", [sig, {"encoding": "jsonParsed",
                                        "maxSupportedTransactionVersion": 1}])


def get_txs(sigs):
    """Fetch many transactions with JSON-RPC batches of BATCH (one HTTP request each).
    Falls back to single parallel calls if the RPC refuses batches."""
    global BATCH_OK
    out = []
    if BATCH_OK:
        for k in range(0, len(sigs), BATCH):
            body = [{"jsonrpc": "2.0", "id": n, "method": "getTransaction",
                     "params": [sg, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 1}]}
                    for n, sg in enumerate(sigs[k:k + BATCH])]
            for i in range(6):
                calls["batch"] = calls.get("batch", 0) + 1
                try:
                    r = requests.post(RPC, json=body, timeout=60)
                except requests.RequestException:
                    time.sleep(2 * (i + 1)); continue
                if r.status_code == 429 or r.status_code >= 500:
                    calls["429"] = calls.get("429", 0) + 1
                    time.sleep(3 * (i + 1)); continue
                j = r.json()
                if not isinstance(j, list):
                    log("batch refused:", str(j)[:200]); BATCH_OK = False
                    break
                byid = {x.get("id"): x.get("result") for x in j}
                out += [byid.get(n) for n in range(len(body))]
                break
            if not BATCH_OK:
                break
        else:
            return out
    with ThreadPoolExecutor(RPC_THREADS) as ex:
        return list(ex.map(get_tx, sigs))


def keys(tx):
    return [k["pubkey"] if isinstance(k, dict) else k for k in tx["transaction"]["message"]["accountKeys"]]


PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"


def bonding_curve(mint):
    """pump.fun's bonding-curve PDA for a mint: seeds ["bonding-curve", mint]."""
    from solders.pubkey import Pubkey
    return str(Pubkey.find_program_address([b"bonding-curve", bytes(Pubkey.from_string(mint))],
                                           Pubkey.from_string(PUMP_PROGRAM))[0])


def launch_from_create(tx):
    """(mint, curve, t0) from a create tx. The mint is the token that got ~all supply; the
    curve is derived from it (not taken from the token holder, which can be a shared vault)
    and must appear in the create transaction, or the launch is rejected."""
    best = None
    for b in tx["meta"].get("postTokenBalances") or []:
        amt = float(b["uiTokenAmount"].get("uiAmount") or 0)
        if best is None or amt > best[0]:
            best = (amt, b["mint"])
    if not best or best[0] < 5e8:
        return None
    curve = bonding_curve(best[1])
    if curve not in keys(tx):
        return None
    return best[1], curve, tx["blockTime"]


def trade_from_tx(tx, mint, curve):
    """Rebuild one swap of `mint`: trader, buy/sell, SOL moved through the curve.
    SOL comes from the bonding curve's own lamport change, so ATA rent, tips and bot fees
    paid by the trader don't count as volume. None if it isn't a trade of `mint`."""
    if tx["meta"].get("err"):
        return None
    ks = keys(tx)
    if curve not in ks:
        return None
    ci = ks.index(curve)
    d_sol = abs(tx["meta"]["postBalances"][ci] - tx["meta"]["preBalances"][ci]) / 1e9
    pre = {b.get("owner"): float(b["uiTokenAmount"].get("uiAmount") or 0)
           for b in tx["meta"].get("preTokenBalances") or [] if b["mint"] == mint}
    post = {b.get("owner"): float(b["uiTokenAmount"].get("uiAmount") or 0)
            for b in tx["meta"].get("postTokenBalances") or [] if b["mint"] == mint}
    pool_side = max(set(pre) | set(post), key=lambda o: max(pre.get(o, 0), post.get(o, 0)), default=None)
    # the pool's token vault is by far the largest holder in the first minutes
    moves = {o: post.get(o, 0) - pre.get(o, 0) for o in set(pre) | set(post)
             if o and o != curve and o != pool_side}
    moves = {o: d for o, d in moves.items() if d}
    if not moves or d_sol == 0:
        return None
    trader, d_tok = max(moves.items(), key=lambda kv: abs(kv[1]))
    return {"attributes": {"kind": "buy" if d_tok > 0 else "sell", "volume_in_usd": d_sol,
                           "tx_from_address": trader,
                           "block_timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(tx["blockTime"]))}}


def early_sigs(curve, t0, until, anchor=None, create_sig=None):
    """Signatures on the curve between t0 and until (oldest first). None if too busy.
    anchor: a signature from slightly after `until` (another launch's create). Paging the
    curve backwards from it reaches launch in one or two pages instead of walking back from
    now, so busy coins (the runners) aren't dropped. Falls back to walking from now if the
    RPC ignores an anchor that doesn't touch the address."""
    if anchor:
        out, before = [], anchor
        for _ in range(5):
            opts = {"limit": 1000, "before": before}
            if create_sig:
                opts["until"] = create_sig
            sigs = rpc("getSignaturesForAddress", [curve, opts])
            if sigs and max(x.get("blockTime") or 0 for x in sigs) > until + 30:
                counts_g["anchor ignored"] = counts_g.get("anchor ignored", 0) + 1
                break  # RPC started from now, not from the anchor
            out += [x for x in sigs if x.get("blockTime") and t0 <= x["blockTime"] <= until
                    and not x.get("err")]
            if create_sig and len(sigs) < 1000 or not sigs or sigs[-1].get("blockTime", 0) < t0:
                counts_g["anchor ok"] = counts_g.get("anchor ok", 0) + 1
                if create_sig:
                    out.append({"signature": create_sig, "blockTime": t0})
                return sorted(out, key=lambda x: x["blockTime"])
            before = sigs[-1]["signature"]
    out, before = [], None
    for _ in range(MAX_SIG_PAGES):
        opts = {"limit": 1000}
        if before:
            opts["before"] = before
        sigs = rpc("getSignaturesForAddress", [curve, opts])
        if not sigs:
            break
        out += [s for s in sigs if s.get("blockTime") and t0 <= s["blockTime"] <= until and not s.get("err")]
        if sigs[-1].get("blockTime", 0) < t0 or len(sigs) < 1000:
            return sorted(out, key=lambda s: s["blockTime"])
        before = sigs[-1]["signature"]
    return None


def fill_pct(entry_p, exits):
    """Fill model: exits = [(fraction_of_tokens, price)], prices in SOL per token."""
    size = T.PAPER_SIZE_SOL * 1e9

    def res(p):  # reserves on a constant-product curve at price p (lamports per raw token)
        pr = p * 1e9 / 1e6
        vs = math.sqrt(pr * K)
        return vs, K / vs
    vs, vt = res(entry_p)
    x = size * (1 - T.CURVE_FEE)
    tokens = vt - vs * vt / (vs + x)
    held, x_net, out = tokens, x, 0.0
    for frac, p in exits:
        vs, vt = res(p)
        q = min(tokens * frac, held)
        a, b = vs + x_net, vt - held
        y = a - a * b / (b + q)
        x_net, held = x_net - y, held - q
        out += y * (1 - T.CURVE_FEE) - T.PRIORITY_FEE_SOL * 1e9
    return (out / (size + T.PRIORITY_FEE_SOL * 1e9) - 1) * 100


def simulate(candles, t_entry):
    """Tracker's exits on 1-minute candles [t, o, h, l, c, v].
    Entry is at the open of the first candle starting at or after t_entry; only that candle
    and later ones can trigger exits (an earlier candle's wick happened before we owned it).
    Returns None when no candle falls in the hold window (no price data, not a trade)."""
    c = sorted(x for x in candles if t_entry <= x[0] <= t_entry + T.HOLD_SECS)
    if not c:
        return None
    t_in, e = c[0][0], c[0][1]
    if e <= 0:
        return None
    left, real, peak, fills, last = 1.0, 0.0, 0.0, [], e
    for t, o, h, l, cl, v in c:
        if t > t_in + T.HOLD_SECS:
            break
        lo, hi = (l / e - 1) * 100, (h / e - 1) * 100
        peak = max(peak, hi)
        if lo <= T.STOP:                       # stop first when a candle hits both
            px = min(o, e * (1 + T.STOP / 100))
            real += left * (px / e - 1) * 100; fills.append((left, px))
            return real, "stop", peak, e, fills
        if left == 1.0 and hi >= T.TP1:
            real += 0.5 * T.TP1; left = 0.5; fills.append((0.5, e * (1 + T.TP1 / 100)))
        if hi >= T.TP2:
            real += left * T.TP2; fills.append((left, e * (1 + T.TP2 / 100)))
            return real, "3x", peak, e, fills
        last = cl
    real += left * (last / e - 1) * 100; fills.append((left, last))
    return real, "time stop", peak, e, fills


def main():
    now = time.time()
    lo_t, hi_t = now - H_TO * 3600, now - H_FROM * 3600
    creates, before = [], None
    while True:
        opts = {"limit": 1000}
        if before:
            opts["before"] = before
        sigs = rpc("getSignaturesForAddress", [MINT_AUTH, opts])
        if not sigs:
            break
        creates += [(s["blockTime"], s["signature"]) for s in sigs
                    if s.get("blockTime") and lo_t <= s["blockTime"] <= hi_t and not s.get("err")]
        before = sigs[-1]["signature"]
        if sigs[-1].get("blockTime", now) < lo_t:
            break
    log(f"{len(creates)} launches in window {H_FROM}-{H_TO}h ago")
    random.seed(42)
    sample = random.sample(creates, min(SAMPLE, len(creates)))
    by_time = sorted(creates)
    times = [t for t, _ in by_time]
    bots = T.load_bots()
    rows, counts, checked = [], {}, False
    out = open("backtest/sniper_out.csv", "w", newline="")
    w = None
    import bisect
    for i, (_, sig) in enumerate(sample):
        if i % 25 == 0:  # at the top: `continue` below used to skip this, so runs showed no progress
            log(f"{i}/{len(sample)} done in {(time.time() - T_START) / 60:.1f} min | {counts} | trades {len(rows)} | calls {calls} | {counts_g}")
        try:
            tx = get_tx(sig)
            l = tx and launch_from_create(tx)
            if not l:
                counts["not a create"] = counts.get("not a create", 0) + 1
                continue
            if not checked:
                log("mint-authority check OK: first create =", l[0], "curve", l[1]); checked = True
            mint, curve, t0 = l
            if not mint.endswith("pump"):
                counts_g["mint not *pump"] = counts_g.get("mint not *pump", 0) + 1
            k = bisect.bisect_right(times, t0 + T.WAIT_SECS + 5)
            anchor = by_time[k][1] if k < len(by_time) else None
            ts, c0 = time.time(), calls["rpc"]
            es = early_sigs(curve, t0, t0 + T.WAIT_SECS, anchor, sig)
            if i < 12:
                log(f"timing #{i}: sigs {time.time() - ts:.1f}s {calls['rpc'] - c0} calls, "
                    f"{'busy' if es is None else len(es)} sigs, anchor={counts_g}")
            if es is None:
                if not counts.get("too busy"):
                    log("too busy example: curve", curve, "mint", mint)
                counts["too busy"] = counts.get("too busy", 0) + 1; continue
            if len(es) < 15:  # fewer than 15 trades -> fewer than 15 buyers -> SKIP
                counts["SKIP (few trades)"] = counts.get("SKIP (few trades)", 0) + 1; continue
            txs = get_txs([x["signature"] for x in es[-300:]])
            if i < 12:
                log(f"timing #{i}: {len(txs)} txs fetched by {time.time() - ts:.1f}s")
            trades = [tr for t in txs if t for tr in [trade_from_tx(t, mint, curve)] if tr]
            v = T.vet(trades, bots)
            counts[v["verdict"]] = counts.get(v["verdict"], 0) + 1
            if v["verdict"] == "SKIP":
                for fl in v["flags"]:
                    fl = "known bots" if fl.startswith("known bots") else fl
                    counts_g["flag: " + fl] = counts_g.get("flag: " + fl, 0) + 1
                if counts.get("SKIP", 0) <= 3:
                    log("SKIP example:", mint, v["flags"], "buyers", v["buyers"], "top", round(v["top"]),
                        "per", round(v["per"], 1), "buy", round(v["buy_total"], 2), "sell", round(v["sell_total"], 2))
                continue
            t_entry = t0 + ENTRY_DELAY
            tg = time.time()
            j = gt(f"/pools/{curve}/ohlcv/minute?aggregate=1&limit=60&currency=token&token=base"
                   f"&before_timestamp={int(t_entry + T.HOLD_SECS + 120)}")
            if counts.get("PASS", 0) + counts.get("WATCH", 0) <= 5:
                log(f"timing: GT candles {time.time() - tg:.1f}s")
            cs = sorted(j.get("data", {}).get("attributes", {}).get("ohlcv_list") or [])
            sim = simulate(cs, t_entry)
            if not sim:
                counts["no candles"] = counts.get("no candles", 0) + 1; continue
            real, ex, peak, e, fills = sim
            mc = e * 1e9
            if mc >= T.MAX_ENTRY_MC_SOL:
                counts["mc>=300"] = counts.get("mc>=300", 0) + 1; continue
            rows.append(dict(launch=time.strftime("%Y-%m-%d %H:%M", time.gmtime(t0)), mint=mint,
                             curve=curve, verdict=v["verdict"], buyers=v["buyers"],
                             top=round(v["top"]), mc_sol=round(mc), exit=ex, peak=round(peak),
                             net_flat=round(real - T.COST, 1), net_fill=round(fill_pct(e, fills), 1)))
            if w is None:
                w = csv.DictWriter(out, fieldnames=list(rows[0])); w.writeheader()
            w.writerow(rows[-1]); out.flush()
        except Exception as e:
            counts["error"] = counts.get("error", 0) + 1
            log("error:", type(e).__name__, str(e)[:120])
    log("FINAL counts:", counts, "| calls:", calls)
    log("diagnostics:", counts_g)
    seen = sum(counts.values())
    busy = counts.get("too busy", 0)
    log(f"too busy (skipped, likely the biggest runners): {busy}/{seen} = "
        f"{100 * busy / max(seen, 1):.1f}% of sampled launches")
    for name, sel in (("all", rows), ("PASS", [r for r in rows if r["verdict"] == "PASS"]),
                      ("WATCH", [r for r in rows if r["verdict"] == "WATCH"])):
        if not sel:
            log(f"{name}: no trades"); continue
        for k in ("net_flat", "net_fill"):
            n = sorted(r[k] for r in sel)
            log(f"{name} {k}: n={len(n)} wins={sum(x > 0 for x in n)} mean={st.mean(n):+.1f}% "
                f"median={st.median(n):+.1f}% mean w/o best={st.mean(n[:-1]) if len(n) > 1 else 0:+.1f}%")
    out.close()

if __name__ == "__main__":
    main()

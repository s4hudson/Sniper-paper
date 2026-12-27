import requests, time, os, csv, base64, struct
from collections import defaultdict, Counter
from datetime import datetime, timezone

BASE = "https://api.geckoterminal.com/api/v2/networks/solana"
H = {"accept": "application/json"}
TOPIC = os.environ.get("NTFY_TOPIC", "")
HKEY = os.environ.get("HELIUS_KEY", "")
RPC = "https://mainnet.helius-rpc.com/?api-key=" + HKEY
SEED_BOTS = {
    "Gygj9QQby4j2jryqyqBHvLP7ctv2SaANgh4sCb69BUpA",
    "FHpcNSe6tb2n15bAdq4BkeYWGyZKFD7yLYrH92ng7wCT",
    "8SvzHjy5FK9875uNEK5hbU1iszoDLSna6akxKt4LLb99",
}
STOP, TP1, TP2 = -35, 100, 200
# Round-trip cost in %: pump.fun fee ~1% each way + priority fee + slippage on thin curves.
COST = 7
# GeckoTerminal caches API responses ~30-60s, so polling faster than this mostly re-reads
# the same price. Exits are therefore approximate (a real stop would fill worse).
HOLD_SECS, CHECK_SECS, EARLY_N = 600, 20, 10
# With a Helius key, open positions are priced straight from the pump.fun bonding-curve
# account (real time, one getMultipleAccounts call for all positions), so the stop sees
# the price within ~CHAIN_CHECK_SECS instead of a 30-60s old cached price.
# ~120 RPC calls per 10-min hold; keep an eye on Helius credits.
CHAIN_CHECK_SECS = 5
PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
WSOL = "So11111111111111111111111111111111111111112"
# pump.fun tokens graduate to PumpSwap around ~380-410 SOL market cap. After that the
# pump-fun pool stops trading and its price freezes, so a paper trade there measures nothing.
MAX_ENTRY_MC_SOL = 300
HEADER = ["time_utc", "token", "verdict", "buyers", "trades_per_buyer", "top_pct",
          "runup_pct", "peak_pct", "net_pct", "exit", "mc_sol",
          "fresh_early_buyers", "insider_flags",
          # added Dec 17 2026 (older rows are blank here)
          "trough_pct", "price_moves", "age_at_entry_s", "cost_pct", "pool", "mint",
          "price_src"]

def notify(msg):
    print("NOTIFY:", msg)
    if TOPIC:
        try:
            requests.post("https://ntfy.sh/" + TOPIC, data=msg.encode("utf-8"), timeout=10)
        except Exception as e:
            print("notify failed:", e)

def get(url, tries=4):
    for i in range(tries):
        r = requests.get(url, headers=H, timeout=20)
        if r.status_code == 429:
            time.sleep(15 * (i + 1))
            continue
        r.raise_for_status()
        return r.json()
    raise Exception("still rate limited")

def _price_mc(a):
    price = float(a.get("base_token_price_usd") or 0)
    fdv = float(a.get("fdv_usd") or 0)
    sol = float(a.get("quote_token_price_usd") or 0)
    return price, (fdv / sol if sol else 0)

def pool_info(addr):
    return _price_mc(get(f"{BASE}/pools/{addr}")["data"]["attributes"])

def prices_multi(addrs):
    """One API call for up to 30 pools: {address: price_usd}."""
    out = {}
    for i in range(0, len(addrs), 30):
        chunk = addrs[i:i + 30]
        try:
            for p in get(f"{BASE}/pools/multi/{','.join(chunk)}")["data"]:
                out[p["attributes"]["address"]] = _price_mc(p["attributes"])[0]
        except Exception as e:
            print("  multi price failed, falling back:", e)
            for a in chunk:
                try:
                    out[a] = pool_info(a)[0]
                except Exception:
                    pass
    return out

def curve_prices(addrs):
    """Read pump.fun bonding curves on-chain: {address: (price_in_sol_ratio, complete)}.
    GeckoTerminal's pump-fun pool address is the bonding-curve account. Layout after the
    8-byte discriminator: virtual_token_reserves, virtual_sol_reserves, real_token_reserves,
    real_sol_reserves, token_total_supply (u64 each), then complete (bool)."""
    out = {}
    if not HKEY or not addrs:
        return out
    for i in range(0, len(addrs), 100):
        chunk = addrs[i:i + 100]
        try:
            vals = rpc("getMultipleAccounts", [chunk, {"encoding": "base64"}])["value"]
        except Exception as e:
            print("  curve read failed:", e)
            continue
        for a, acc in zip(chunk, vals):
            if not acc or acc.get("owner") != PUMP_PROGRAM:
                continue
            d = base64.b64decode(acc["data"][0])
            if len(d) < 49:
                continue
            vt, vs = struct.unpack_from("<2Q", d, 8)
            complete = bool(d[48])
            if complete:  # graduated: reserves are zeroed, so there is no curve price
                out[a] = (None, True)
            elif vt:
                out[a] = (vs / vt, False)
    return out

def age_secs(created):
    try:
        t = datetime.fromisoformat(created.replace("Z", "+00:00"))
        return int((datetime.now(timezone.utc) - t).total_seconds())
    except Exception:
        return ""

# ---------- insider check (Helius) ----------
def rpc(method, params):
    time.sleep(0.15)
    r = requests.post(RPC, json={"jsonrpc": "2.0", "id": 1, "method": method,
                                 "params": params}, timeout=20)
    r.raise_for_status()
    j = r.json()
    if "error" in j:
        raise Exception(j["error"])
    return j["result"]

def oldest_sig(addr, max_pages):
    before, last = None, None
    for _ in range(max_pages):
        opts = {"limit": 1000}
        if before:
            opts["before"] = before
        sigs = rpc("getSignaturesForAddress", [addr, opts])
        if not sigs:
            return last, True
        last = sigs[-1]
        if len(sigs) < 1000:
            return last, True
        before = last["signature"]
    return last, False

def get_tx(sig):
    return rpc("getTransaction", [sig, {"encoding": "jsonParsed",
                                        "maxSupportedTransactionVersion": 0}])

def first_key(tx):
    k = tx["transaction"]["message"]["accountKeys"][0]
    return k["pubkey"] if isinstance(k, dict) else k

def creator_of(mint):
    s, complete = oldest_sig(mint, 3)
    if not s or not complete:
        return None
    tx = get_tx(s["signature"])
    return first_key(tx) if tx else None

def funder_of(wallet):
    s, complete = oldest_sig(wallet, 1)
    if not s or not complete:
        return None, False  # busy old wallet: not fresh, funder unknown
    fresh = bool(s.get("blockTime")) and time.time() - s["blockTime"] < 86400
    tx = get_tx(s["signature"])
    if not tx:
        return None, fresh
    for ins in tx["transaction"]["message"]["instructions"]:
        pr = ins.get("parsed")
        if not isinstance(pr, dict):
            continue
        info = pr.get("info", {})
        if pr.get("type") == "transfer" and info.get("destination") == wallet:
            return info.get("source"), fresh
        if pr.get("type") == "createAccount" and info.get("newAccount") == wallet:
            return info.get("source"), fresh
    payer = first_key(tx)
    return (payer if payer != wallet else None), fresh

def insider_check(mint, early):
    flags, fresh_n = [], 0
    try:
        creator = creator_of(mint)
        funders = {}
        for w in early:
            f, fresh = funder_of(w)
            if fresh:
                fresh_n += 1
            if f:
                funders[w] = f
        if creator and creator in funders.values():
            flags.append("creator funded a buyer")
        top = Counter(funders.values()).most_common(1)
        if top and top[0][1] >= 3:
            flags.append(f"{top[0][1]} buyers share a funder")
        if fresh_n >= 5:
            flags.append(f"{fresh_n}/{len(early)} fresh wallets")
        return flags, fresh_n, True
    except Exception as e:
        print("  insider check error:", e)
        return [], fresh_n, False

# ---------- main ----------
try:
    with open("bots.txt") as f:
        bots = set(l.strip() for l in f if l.strip())
except FileNotFoundError:
    bots = set()
bots |= SEED_BOTS

# Opt-in only: the 15-min scheduler also starts runs with workflow_dispatch, so keying this on
# the event name sent a "test run" push on every single run (96 a day).
if os.environ.get("TEST_PING"):
    notify("Tracker v5 online (test run). Insider check: " + ("ON" if HKEY else "OFF - no key"))

seen, pools, skipped_quote = set(), [], 0
for p in get(BASE + "/new_pools?page=1")["data"]:
    a = p["attributes"]
    if p["relationships"]["dex"]["data"]["id"] != "pump-fun" or a["address"] in seen:
        continue
    seen.add(a["address"])
    quote = p["relationships"]["quote_token"]["data"]["id"].split("_", 1)[1]
    if quote != WSOL:  # non-SOL pairs (USDC, xStocks...) gave nonsense mc and -14% avg
        skipped_quote += 1
        continue
    mint = p["relationships"]["base_token"]["data"]["id"].split("_", 1)[1]
    pools.append((a["name"], a["address"], mint, float(a.get("base_token_price_usd") or 0),
                  a.get("pool_created_at") or ""))
print("Skipped non-SOL pairs:", skipped_quote)
pools = pools[:20]
print("Tracking", len(pools), "tokens. Waiting 3 minutes...")
time.sleep(180)

bad_hits = defaultdict(set)
positions = []
for name, addr, mint, p0, created in pools:
    time.sleep(6)
    try:
        trades = get(f"{BASE}/pools/{addr}/trades")["data"]
    except Exception as e:
        print(name, "skipped:", e)
        continue
    buy_usd, sell_total = defaultdict(float), 0.0
    for t in trades:
        x = t["attributes"]
        usd = float(x.get("volume_in_usd") or 0)
        if x.get("kind") == "buy":
            buy_usd[x.get("tx_from_address")] += usd
        else:
            sell_total += usd
    buyers = len(buy_usd)
    buy_total = sum(buy_usd.values())
    top = max(buy_usd.values(), default=0) / buy_total * 100 if buy_total else 0
    per = len(trades) / buyers if buyers else 0
    dumped = buy_total > 0 and sell_total >= 0.9 * buy_total
    bot_share = sum(v for w, v in buy_usd.items() if w in bots) / buy_total * 100 if buy_total else 0

    flags = []
    if buyers < 25: flags.append("few buyers")
    if top > 30: flags.append("one wallet dominates")
    if per > 5: flags.append("fake volume?")
    if dumped: flags.append("dumped")
    if bot_share > 20: flags.append(f"known bots {bot_share:.0f}%")

    if not flags: verdict = "PASS"
    elif flags == ["few buyers"] and buyers >= 15: verdict = "WATCH"
    else: verdict = "SKIP"
    if per > 5 or dumped:
        for w in buy_usd: bad_hits[w].add(name)

    print(f"{verdict} {name}: {buyers} buyers | {per:.1f}/buyer | buys ${buy_total:.0f} "
          f"vs sells ${sell_total:.0f} | top {top:.0f}% | {', '.join(flags) or 'clean'}")

    if verdict == "SKIP":
        continue

    ins_flags, fresh_n, ok = [], "", False
    if HKEY:
        buys = sorted((t["attributes"] for t in trades if t["attributes"].get("kind") == "buy"),
                      key=lambda x: x.get("block_timestamp") or "")
        early = []
        for x in buys:
            w = x.get("tx_from_address")
            if w and w not in early:
                early.append(w)
            if len(early) == EARLY_N:
                break
        ins_flags, fresh_n, ok = insider_check(mint, early)
        print(f"  insider check: {', '.join(ins_flags) or 'clean'} | fresh wallets {fresh_n}/{len(early)}")
        if ins_flags:
            verdict = "INSIDER"  # still paper-traded so we can measure the filter
    ins_text = "; ".join(ins_flags) if ins_flags else ("clean" if ok else "not checked")

    time.sleep(6)
    try:
        pe, mc = pool_info(addr)
    except Exception as e:
        print("  price failed:", e)
        continue
    run = (pe / p0 - 1) * 100 if p0 else 0
    if mc >= MAX_ENTRY_MC_SOL:
        print(f"  skip {name}: mc {mc:.0f} SOL, at or near graduation (price feed freezes)")
        continue
    src = "gt"
    cv = curve_prices([addr]).get(addr)
    if cv:
        if cv[1]:
            print(f"  skip {name}: bonding curve already complete (graduated)")
            continue
        pe, src = cv[0], "chain"  # entry in the same units as the on-chain checks
    notify(f"{verdict}: {name} | {buyers} buyers | mc {mc:.0f} SOL | up {run:+.0f}% since listing "
           f"| insiders: {ins_text}. Paper trade started.")
    positions.append({"v": verdict, "name": name, "addr": addr, "entry": pe, "mc": mc,
                      "buyers": buyers, "per": per, "top": top, "run": run,
                      "fresh": fresh_n, "ins": ins_text, "pool": addr, "mint": mint,
                      "age": age_secs(created),
                      "left": 1.0, "real": 0.0, "done": False, "peak": 0.0,
                      "trough": 0.0, "moves": 0, "prev": pe, "src": src,
                      "last": 0.0, "exit": "time stop"})

new_bots = {w for w, s in bad_hits.items() if len(s) >= 2} - bots
bots |= new_bots
print("New bot wallets:", len(new_bots), "| total:", len(bots))
with open("bots.txt", "w") as f:
    f.write("\n".join(sorted(bots)) + "\n")

start = time.time()
any_chain = any(p["src"] == "chain" for p in positions)
last_gt = 0.0
while positions and time.time() - start < HOLD_SECS and not all(p["done"] for p in positions):
    time.sleep(CHAIN_CHECK_SECS if any_chain else CHECK_SECS)
    el = int(time.time() - start)
    live = [pos for pos in positions if not pos["done"]]
    chain = curve_prices([p["addr"] for p in live if p["src"] == "chain"])
    gt_live = [p["addr"] for p in live if p["src"] == "gt"]
    gt = {}
    if gt_live and time.time() - last_gt >= CHECK_SECS:
        gt, last_gt = prices_multi(gt_live), time.time()
    for pos in live:
        if pos["src"] == "chain":
            cv = chain.get(pos["addr"])
            if not cv:
                continue
            p, complete = cv
            if complete:  # graduated mid-hold: close at the last curve price
                pos["real"] += pos["left"] * pos["last"]
                pos["left"], pos["done"], pos["exit"] = 0, True, f"graduated {el}s"
                continue
        else:
            p = gt.get(pos["addr"])
        if not p:
            continue
        if p != pos["prev"]:
            pos["moves"] += 1
            pos["prev"] = p
        chg = (p / pos["entry"] - 1) * 100 if pos["entry"] else 0
        pos["last"], pos["peak"] = chg, max(pos["peak"], chg)
        pos["trough"] = min(pos["trough"], chg)
        if chg <= STOP:
            pos["real"] += pos["left"] * chg
            pos["left"], pos["done"], pos["exit"] = 0, True, f"stop {el}s"
            continue
        if pos["left"] == 1.0 and chg >= TP1:
            pos["real"] += 0.5 * chg
            pos["left"] = 0.5
        if chg >= TP2:
            pos["real"] += pos["left"] * chg
            pos["left"], pos["done"], pos["exit"] = 0, True, f"3x {el}s"

old_rows = []
if os.path.exists("results.csv"):
    with open("results.csv", newline="") as f:
        old_rows = list(csv.reader(f))[1:]
with open("results.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(HEADER)
    for r in old_rows:
        w.writerow(r + [""] * (len(HEADER) - len(r)))
    for pos in positions:
        if not pos["done"]:
            pos["real"] += pos["left"] * pos["last"]
            if pos["moves"] == 0:
                pos["exit"] = "stale price"  # feed never moved: likely graduated; exclude from stats
        net = pos["real"] - COST
        w.writerow([datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"), pos["name"],
                    pos["v"], pos["buyers"], f"{pos['per']:.1f}", f"{pos['top']:.0f}",
                    f"{pos['run']:.0f}", f"{pos['peak']:.0f}", f"{net:.0f}", pos["exit"],
                    f"{pos['mc']:.0f}", pos["fresh"], pos["ins"],
                    f"{pos['trough']:.0f}", pos["moves"], pos["age"], COST,
                    pos["pool"], pos["mint"], pos["src"]])
        notify(f"RESULT {pos['v']} {pos['name']}: net {net:+.0f}% | peak {pos['peak']:+.0f}% | {pos['exit']}")

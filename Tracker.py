"""Paper-trading scanner for new pump.fun tokens. PAPER ONLY: this program has no wallet,
no signing and no swap code, and must never be given any. See GO_LIVE.md.

One run (about 15 min, started by .github/workflows/run.yml):
  1. scan GeckoTerminal new_pools for pump.fun SOL pairs not traded before
  2. wait for early trades, then vet every candidate (buyers, concentration, dumps, known
     bots, optional Helius insider check)
  3. open paper positions for all candidates that pass, together, at a fresh price
  4. watch them (on-chain bonding-curve price with HELIUS_KEY, else GeckoTerminal) and
     apply stop / take-profit / time stop
  5. append one row per closed position to results.csv as soon as it closes

Open positions are saved to open_positions.json while held, so a run that is killed leaves
a record; the next run writes those rows with exit "lost (run killed)" and analyze.py keeps
them out of the stats.
"""
import base64, csv, json, os, struct, sys, time
from collections import Counter, defaultdict
from datetime import datetime, timezone

import requests

PAPER_ONLY = True  # there is no live execution path; tests assert this stays true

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
# the same price. On-chain curve reads (with HELIUS_KEY) are near real time.
HOLD_SECS, CHECK_SECS, CHAIN_CHECK_SECS, EARLY_N = 600, 20, 5, 10
WAIT_SECS = 180          # let early trades happen before vetting
MAX_CANDIDATES = 20
# Hard wall-clock budget for the whole run (job timeout is 25 min). Vetting stops early and
# holds are cut short (exit "budget"), so the run always finishes and saves its rows.
RUN_BUDGET_SECS = 20 * 60
BOT_MIN_TOKENS = 3       # a wallet must hit this many distinct suspicious pools in one run
PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
WSOL = "So11111111111111111111111111111111111111112"
# pump.fun tokens graduate to PumpSwap around ~380-410 SOL market cap. After that the
# pump-fun pool stops trading and its price freezes, so a paper trade there measures nothing.
MAX_ENTRY_MC_SOL = 300
RESULTS, BOTS, OPEN = "results.csv", "bots.txt", "open_positions.json"
# Fill model (on-chain positions only): buy a fixed SOL size against the bonding curve's
# constant-product reserves, sell back against the reserves read at exit, pay the curve fee
# on both sides plus a priority fee per transaction. Fee: 1.25% per trade (0.95% protocol +
# 0.30% creator) per pump.fun's schedule as of May 2026; check pump.fun/docs/fees.
PAPER_SIZE_SOL = float(os.environ.get("PAPER_SIZE_SOL", "0.05"))
CURVE_FEE = 0.0125
PRIORITY_FEE_SOL = 0.0002   # estimate per transaction; measure from a real wallet
# Account-level risk rules (the owner's trading rules, in paper form). In paper mode they
# are recorded in the risk_block column but don't stop data collection unless
# RISK_ENFORCE=1. A file named KILL in the repo, or TRACKER_KILL=1, stops new positions.
MAX_TRADES_PER_DAY, MAX_OPEN, MAX_LOSERS_IN_ROW = 4, 2, 3
DAILY_LOSS_CAP_PCT = 50     # realized loss in % of one position size per UTC day (~$10 on $20)
RISK_ENFORCE = os.environ.get("RISK_ENFORCE") == "1"
LAST_RESERVES = {}          # pool -> (virtual_sol, virtual_token) from the latest curve read
HEADER = ["time_utc", "token", "verdict", "buyers", "trades_per_buyer", "top_pct",
          "runup_pct", "peak_pct", "net_pct", "exit", "mc_sol",
          "fresh_early_buyers", "insider_flags",
          # added Dec 17 2026 (older rows are blank here)
          "trough_pct", "price_moves", "age_at_entry_s", "cost_pct", "pool", "mint",
          "price_src",
          # added Dec 19 2026 (v6): time_utc is now the entry time
          "exit_utc", "hold_s",
          # v7: modelled fill for PAPER_SIZE_SOL against curve reserves (chain rows only),
          # and the account-level risk rule that would have blocked this entry
          "size_sol", "fill_net_pct", "risk_block"]

T0 = time.time()
RPC_DEADLINE = None  # while vetting: RPC calls stop (and the check fails) past this time


def scrub(s):
    """Remove the Helius key from anything that is printed or sent."""
    s = str(s)
    return s.replace(HKEY, "***") if HKEY else s


def log(*a):
    print(*(scrub(x) for x in a), flush=True)


def notify(msg):
    log("NOTIFY:", msg)
    if TOPIC:
        try:
            requests.post("https://ntfy.sh/" + TOPIC, data=scrub(msg).encode("utf-8"), timeout=10)
        except Exception as e:
            log("notify failed:", type(e).__name__)


def _is_number(s):
    try:
        float(s)
        return True
    except (TypeError, ValueError):
        return False


def safe_cell(v):
    """Stop spreadsheet formula injection from token names."""
    s = str(v)
    return "'" + s if s[:1] in ("=", "+", "-", "@") and not _is_number(s) else s


def get(url, tries=5):
    """GET with retry on 429, 5xx and network errors. Raises after the last try."""
    err = None
    for i in range(tries):
        try:
            r = requests.get(url, headers=H, timeout=20)
        except requests.RequestException as e:
            err = type(e).__name__
            time.sleep(5 * (i + 1))
            continue
        if r.status_code == 429 or r.status_code >= 500:
            err = f"HTTP {r.status_code}"
            wait = r.headers.get("Retry-After")
            time.sleep(min(float(wait), 60) if _is_number(wait) else 15 * (i + 1))
            continue
        r.raise_for_status()
        return r.json()
    raise Exception(f"GET failed after {tries} tries: {err}")


def _price_mc(a):
    price = float(a.get("base_token_price_usd") or 0)
    fdv = float(a.get("fdv_usd") or 0)
    sol = float(a.get("quote_token_price_usd") or 0)
    return price, (fdv / sol if sol else 0)


def pool_info(addr):
    return _price_mc(get(f"{BASE}/pools/{addr}", tries=2)["data"]["attributes"])


def prices_multi(addrs):
    """One API call for up to 30 pools: {address: price_usd}. Failures skip the tick."""
    out = {}
    for i in range(0, len(addrs), 30):
        chunk = addrs[i:i + 30]
        try:
            for p in get(f"{BASE}/pools/multi/{','.join(chunk)}", tries=2)["data"]:
                out[p["attributes"]["address"]] = _price_mc(p["attributes"])[0]
        except Exception as e:
            log("  multi price failed:", e)
    return out


# ---------- Helius RPC ----------
def rpc(method, params, tries=4):
    err = None
    for i in range(tries):
        if RPC_DEADLINE and time.time() > RPC_DEADLINE:
            raise Exception(f"rpc {method}: run budget reached")
        time.sleep(0.15)
        try:
            r = requests.post(RPC, json={"jsonrpc": "2.0", "id": 1, "method": method,
                                         "params": params}, timeout=20)
        except requests.RequestException as e:
            err = type(e).__name__  # never print the exception: its text holds the URL+key
            time.sleep(2 * (i + 1))
            continue
        if r.status_code == 429 or r.status_code >= 500:
            err = f"HTTP {r.status_code}"
            time.sleep(2 * (i + 1))
            continue
        if r.status_code >= 400:
            raise Exception(f"rpc {method}: HTTP {r.status_code}")
        j = r.json()
        if "error" in j:
            raise Exception(f"rpc {method}: {scrub(j['error'])}")
        return j["result"]
    raise Exception(f"rpc {method} failed after {tries} tries: {err}")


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
            log("  curve read failed:", e)
            continue
        for a, acc in zip(chunk, vals):
            if not acc or acc.get("owner") != PUMP_PROGRAM:
                continue
            d = base64.b64decode(acc["data"][0])
            if len(d) < 49:
                continue
            vt, vs = struct.unpack_from("<2Q", d, 8)
            if vt and vs:
                LAST_RESERVES[a] = (vs, vt)
            if d[48]:  # graduated: reserves are zeroed, so there is no curve price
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
                                        "maxSupportedTransactionVersion": 1}])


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
    """Returns (flags, fresh_count, checked_ok). checked_ok is False if any RPC failed."""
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
        log("  insider check error:", e)
        return [], fresh_n, False


# ---------- pure logic (unit tested) ----------
def vet(trades, bots):
    """Score one pool's early trades. Returns a dict with verdict PASS / WATCH / SKIP."""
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
    bot_share = (sum(v for w, v in buy_usd.items() if w in bots) / buy_total * 100
                 if buy_total else 0)
    flags = []
    if buyers < 25: flags.append("few buyers")
    if top > 30: flags.append("one wallet dominates")
    if per > 5: flags.append("fake volume?")
    if dumped: flags.append("dumped")
    if bot_share > 20: flags.append(f"known bots {bot_share:.0f}%")
    if not flags: verdict = "PASS"
    elif flags == ["few buyers"] and buyers >= 15: verdict = "WATCH"
    else: verdict = "SKIP"
    early = []
    for x in sorted((t["attributes"] for t in trades if t["attributes"].get("kind") == "buy"),
                    key=lambda x: x.get("block_timestamp") or ""):
        w = x.get("tx_from_address")
        if w and w not in early:
            early.append(w)
        if len(early) == EARLY_N:
            break
    return {"verdict": verdict, "flags": flags, "buyers": buyers, "per": per, "top": top,
            "buy_total": buy_total, "sell_total": sell_total, "suspicious": per > 5 or dumped,
            "wallets": set(buy_usd), "early": early}


def buy_tokens(vs, vt, sol):
    """Tokens received for `sol` lamports-equivalent paid in (fee taken first)."""
    x = sol * (1 - CURVE_FEE)
    return vt - vs * vt / (vs + x)


def fill_open(pos, res):
    if not res:
        return
    vs, vt = res
    size = PAPER_SIZE_SOL * 1e9               # curve reserves are in lamports
    x = size * (1 - CURVE_FEE)
    tokens = buy_tokens(vs, vt, size)
    # x_net / held: what our own trade added to the curve, so later sells are priced
    # against reserves that include it (reads from other wallets' trades don't)
    pos["fill"] = {"tokens": tokens, "held": tokens, "x_net": x,
                   "sol_in": size + PRIORITY_FEE_SOL * 1e9, "sol_out": 0.0, "res": [vs, vt]}


def fill_sell(pos, frac, res):
    """Sell `frac` of the original tokens at reserves `res` (or the last ones seen)."""
    f = pos.get("fill")
    if not f or frac <= 0:
        return
    vs, vt = res or f["res"]
    f["res"] = [vs, vt]
    q = min(f["tokens"] * frac, f["held"])
    vs_a, vt_a = vs + f["x_net"], vt - f["held"]      # pool as it would be with our buy in it
    y = vs_a - vs_a * vt_a / (vt_a + q)               # SOL out before fee
    f["x_net"] -= y
    f["held"] -= q
    f["sol_out"] += y * (1 - CURVE_FEE) - PRIORITY_FEE_SOL * 1e9


def fill_net_pct(pos):
    f = pos.get("fill")
    if not f or pos.get("exit") == "lost (run killed)" or not f.get("sol_out"):
        return ""
    return f"{(f['sol_out'] / f['sol_in'] - 1) * 100:.1f}"


def new_position(**kw):
    p = {"left": 1.0, "real": 0.0, "done": False, "peak": 0.0, "trough": 0.0, "moves": 0,
         "last": 0.0, "reads": 0, "exit": "time stop", "t_exit": None}
    p.update(kw)
    p["prev"] = p["entry"]
    return p


def apply_price(pos, p, t, res=None):
    """Update one open position with a new price p at time t (seconds since epoch).
    res: curve reserves (vs, vt) at this read, for the fill model."""
    held = int(t - pos["t_entry"])
    if p != pos["prev"]:
        pos["moves"] += 1
        pos["prev"] = p
    pos["reads"] += 1
    chg = (p / pos["entry"] - 1) * 100 if pos["entry"] else 0
    pos["last"], pos["peak"] = chg, max(pos["peak"], chg)
    pos["trough"] = min(pos["trough"], chg)
    if res and pos.get("fill"):
        pos["fill"]["res"] = list(res)
    if chg <= STOP:
        close(pos, chg, f"stop {held}s", t, res)
        return
    if pos["left"] == 1.0 and chg >= TP1:
        pos["real"] += 0.5 * chg
        pos["left"] = 0.5
        fill_sell(pos, 0.5, res)
    if chg >= TP2:
        close(pos, chg, f"3x {held}s", t, res)


def close(pos, chg, why, t, res=None):
    fill_sell(pos, pos["left"], res)
    pos["real"] += pos["left"] * chg
    pos["left"], pos["done"], pos["exit"], pos["t_exit"] = 0, True, why, t


def finish(pos, t, why="time stop"):
    """Close a position that is still open at the end of its hold."""
    if pos["done"]:
        return
    if pos["reads"] == 0:
        close(pos, 0, "no price read", t)          # nothing measured; excluded from stats
    elif pos["moves"] == 0 and pos["src"] == "gt":
        close(pos, pos["last"], "stale price", t)  # GT feed froze (likely graduated)
    else:
        close(pos, pos["last"], why, t)


def row(pos):
    net = pos["real"] - COST
    t_exit = pos.get("t_exit") or time.time()
    ts = lambda t, f: datetime.fromtimestamp(t, timezone.utc).strftime(f)
    return [ts(pos["t_entry"], "%Y-%m-%d %H:%M"), safe_cell(pos["name"]), pos["v"],
            pos["buyers"], f"{pos['per']:.1f}", f"{pos['top']:.0f}", f"{pos['run']:.0f}",
            f"{pos['peak']:.0f}", f"{net:.0f}", pos["exit"], f"{pos['mc']:.0f}", pos["fresh"],
            safe_cell(pos["ins"]), f"{pos['trough']:.0f}", pos["moves"], pos["age"], COST,
            pos["pool"], pos["mint"], pos["src"], ts(t_exit, "%Y-%m-%d %H:%M:%S"),
            int(t_exit - pos["t_entry"]), PAPER_SIZE_SOL if pos.get("fill") else "",
            fill_net_pct(pos), pos.get("risk", "")]


# ---------- storage ----------
def ensure_results_header():
    """Create results.csv, or extend an old header in place (columns are only appended)."""
    if not os.path.exists(RESULTS):
        with open(RESULTS, "w", newline="") as f:
            csv.writer(f).writerow(HEADER)
        return
    with open(RESULTS, newline="") as f:
        rows = list(csv.reader(f))
    if rows and rows[0] == HEADER:
        return
    if rows and HEADER[:len(rows[0])] != rows[0]:
        raise SystemExit("results.csv header is not a prefix of HEADER; refusing to rewrite")
    with open(RESULTS + ".tmp", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        for r in rows[1:]:
            w.writerow(r + [""] * (len(HEADER) - len(r)))
    os.replace(RESULTS + ".tmp", RESULTS)


def append_row(r):
    with open(RESULTS, "a", newline="") as f:
        csv.writer(f).writerow(r)


def traded_keys():
    """Pools and mints already in results.csv, so a token is never paper-traded twice."""
    keys = set()
    if os.path.exists(RESULTS):
        with open(RESULTS, newline="") as f:
            for r in csv.DictReader(f):
                for k in ("pool", "mint"):
                    if r.get(k):
                        keys.add(r[k])
    return keys


def save_open(positions):
    tmp = OPEN + ".tmp"
    with open(tmp, "w") as f:
        json.dump([p for p in positions if not p["done"]], f)
    os.replace(tmp, OPEN)


def recover_open():
    """Write rows for positions left open by a run that was killed. Returns how many."""
    if not os.path.exists(OPEN):
        return 0
    try:
        with open(OPEN) as f:
            left = json.load(f)
    except Exception as e:
        os.replace(OPEN, OPEN + ".corrupt")
        notify(f"open_positions.json unreadable ({type(e).__name__}); kept as .corrupt")
        return 0
    done = traded_keys()
    n = 0
    for pos in left:
        if pos.get("pool") in done:   # its row was written just before the kill
            continue
        pos["exit"], pos["t_exit"] = "lost (run killed)", time.time()
        append_row(row(pos))
        n += 1
    os.remove(OPEN)
    return n


def load_bots():
    try:
        with open(BOTS) as f:
            return set(l.strip() for l in f if l.strip()) | SEED_BOTS
    except FileNotFoundError:
        return set(SEED_BOTS)


def risk_check(n_open_now, today=None):
    """Which of the owner's account-level rules would block a new entry now ('' if none).
    Uses results.csv rows entered today (UTC): modelled fill if present, else net_pct."""
    if os.environ.get("TRACKER_KILL") == "1" or os.path.exists("KILL"):
        return "kill switch"
    today = today or datetime.fromtimestamp(time.time(), timezone.utc).strftime("%Y-%m-%d")
    nets, n_trades = [], 0
    if os.path.exists(RESULTS):
        with open(RESULTS, newline="") as f:
            for r in csv.DictReader(f):
                if not r["time_utc"].startswith(today) or r.get("risk_block"):
                    continue  # a trade the rules themselves blocked would never have happened
                n_trades += 1  # killed or budget-closed runs were still real entries
                if r["exit"] in ("lost (run killed)", "no price read", "graduated before first read",
                                 "budget"):
                    continue  # no honest P/L for these
                v = r.get("fill_net_pct") or r.get("net_pct")
                if _is_number(v):
                    nets.append(float(v))
    if n_trades + n_open_now >= MAX_TRADES_PER_DAY:
        return f"{MAX_TRADES_PER_DAY} trades today"
    if n_open_now >= MAX_OPEN:
        return f"{MAX_OPEN} open"
    if sum(nets) <= -DAILY_LOSS_CAP_PCT:
        return "daily loss cap"
    if len(nets) >= MAX_LOSERS_IN_ROW and all(x < 0 for x in nets[-MAX_LOSERS_IN_ROW:]):
        return f"{MAX_LOSERS_IN_ROW} losers in a row"
    return ""


def budget_left():
    return RUN_BUDGET_SECS - (time.time() - T0)


def write_result(pos):
    if pos.get("written"):
        return
    append_row(row(pos))
    pos["written"] = True
    net = pos["real"] - COST
    notify(f"RESULT {pos['v']} {pos['name']}: net {net:+.0f}% | peak {pos['peak']:+.0f}% | {pos['exit']}")


# ---------- main ----------
def main():
    assert PAPER_ONLY, "live execution is not implemented"
    ensure_results_header()
    lost = recover_open()
    if lost:
        log(f"Recovered {lost} position(s) from a killed run (written as 'lost').")
    bots = load_bots()
    done_keys = traded_keys()

    if os.environ.get("TRACKER_TEST_ALERT") == "1":
        notify("Tracker v6 online (test run). Insider check: " + ("ON" if HKEY else "OFF - no key"))

    seen, pools, skipped = set(), [], Counter()
    for p in get(BASE + "/new_pools?page=1")["data"]:
        a = p["attributes"]
        if p["relationships"]["dex"]["data"]["id"] != "pump-fun" or a["address"] in seen:
            continue
        seen.add(a["address"])
        quote = p["relationships"]["quote_token"]["data"]["id"].split("_", 1)[1]
        if quote != WSOL:  # non-SOL pairs (USDC, xStocks...) gave nonsense mc and -14% avg
            skipped["non-SOL"] += 1
            continue
        mint = p["relationships"]["base_token"]["data"]["id"].split("_", 1)[1]
        if a["address"] in done_keys or mint in done_keys:
            skipped["already traded"] += 1
            continue
        pools.append((a["name"], a["address"], mint, float(a.get("base_token_price_usd") or 0),
                      a.get("pool_created_at") or ""))
    pools = pools[:MAX_CANDIDATES]
    log("Skipped:", dict(skipped), "| tracking", len(pools), "tokens. Waiting", WAIT_SECS, "s")
    if not pools:
        return
    time.sleep(WAIT_SECS)

    # 1) vet every candidate first. Nothing is held yet, so slow checks can't hide a stop.
    bad_hits, picks = defaultdict(set), []
    for name, addr, mint, p0, created in pools:
        if budget_left() < HOLD_SECS + 120:
            log("Run budget: no time left to vet more tokens.")
            break
        time.sleep(6)
        try:
            trades = get(f"{BASE}/pools/{addr}/trades", tries=2)["data"]
        except Exception as e:
            log(name, "skipped:", e)
            continue
        v = vet(trades, bots)
        if v["suspicious"]:
            for w in v["wallets"]:
                bad_hits[w].add(addr)
        log(f"{v['verdict']} {name}: {v['buyers']} buyers | {v['per']:.1f}/buyer | buys "
            f"${v['buy_total']:.0f} vs sells ${v['sell_total']:.0f} | top {v['top']:.0f}% | "
            f"{', '.join(v['flags']) or 'clean'}")
        if v["verdict"] == "SKIP":
            continue
        verdict, ins_flags, fresh_n, ok = v["verdict"], [], "", False
        if HKEY:
            global RPC_DEADLINE
            RPC_DEADLINE = T0 + RUN_BUDGET_SECS - HOLD_SECS - 60
            ins_flags, fresh_n, ok = insider_check(mint, v["early"])
            RPC_DEADLINE = None
            log(f"  insider check: {', '.join(ins_flags) or ('clean' if ok else 'FAILED')} "
                f"| fresh wallets {fresh_n}/{len(v['early'])}")
            if ins_flags:
                verdict = "INSIDER"    # still paper-traded so we can measure the filter
            elif not ok:
                verdict = "UNCHECKED"  # the filter did not run; kept apart in the stats
        ins = "; ".join(ins_flags) if ins_flags else ("clean" if ok else "not checked")
        picks.append(dict(name=name, addr=addr, mint=mint, p0=p0, created=created, v=v,
                          verdict=verdict, ins=ins, fresh=fresh_n))

    new_bots = {w for w, s in bad_hits.items() if len(s) >= BOT_MIN_TOKENS} - bots
    if new_bots:
        with open(BOTS, "a") as f:
            f.write("".join(w + "\n" for w in sorted(new_bots)))
    log("New bot wallets:", len(new_bots), "| total:", len(bots | new_bots))

    # 2) open every passing position together, at a fresh price
    positions, priced = [], []
    for c in picks:
        try:
            priced.append((c,) + pool_info(c["addr"]))
        except Exception as e:
            log(f"  {c['name']}: price failed:", e)
    # on-chain prices read right before entry, all at once, so no pick waits unwatched
    chain_now = curve_prices([c["addr"] for c, _, _ in priced])
    t_entry = time.time()
    for c, pe, mc in priced:
        run = (pe / c["p0"] - 1) * 100 if c["p0"] else 0
        if mc >= MAX_ENTRY_MC_SOL:
            log(f"  skip {c['name']}: mc {mc:.0f} SOL, at or near graduation (price feed freezes)")
            continue
        src, cv = "gt", chain_now.get(c["addr"])
        if cv:
            if cv[1]:
                log(f"  skip {c['name']}: bonding curve already complete (graduated)")
                continue
            pe, src = cv[0], "chain"  # entry in the same units as the on-chain checks
        risk = risk_check(sum(1 for p in positions if not p.get("risk")))
        if risk:
            log(f"  risk rule: {risk}" + (" -> not entering" if RISK_ENFORCE else " (recorded only)"))
            if RISK_ENFORCE:
                continue
        v = c["v"]
        pos = new_position(v=c["verdict"], name=c["name"], addr=c["addr"], entry=pe, mc=mc,
                           buyers=v["buyers"], per=v["per"], top=v["top"], run=run,
                           fresh=c["fresh"], ins=c["ins"], pool=c["addr"], mint=c["mint"],
                           age=age_secs(c["created"]), src=src, t_entry=t_entry, risk=risk)
        if src == "chain":
            fill_open(pos, LAST_RESERVES.get(c["addr"]))
        positions.append(pos)
        notify(f"{pos['v']}: {pos['name']} | {pos['buyers']} buyers | mc {mc:.0f} SOL | up "
               f"{run:+.0f}% since listing | insiders: {pos['ins']}. Paper trade started.")
    save_open(positions)

    # 3) hold
    any_chain = any(p["src"] == "chain" for p in positions)
    last_gt = 0.0
    hold_end = min(time.time() + HOLD_SECS, T0 + RUN_BUDGET_SECS)
    while positions and not all(p["done"] for p in positions) and time.time() < hold_end:
        time.sleep(CHAIN_CHECK_SECS if any_chain else CHECK_SECS)
        t = time.time()
        live = [p for p in positions if not p["done"]]
        chain = curve_prices([p["addr"] for p in live if p["src"] == "chain"])
        gt_live = [p["addr"] for p in live if p["src"] == "gt"]
        gt = {}
        if gt_live and t - last_gt >= CHECK_SECS:
            gt, last_gt = prices_multi(gt_live), t
        for pos in live:
            if pos["src"] == "chain":
                cv = chain.get(pos["addr"])
                if not cv:
                    continue
                p, complete = cv
                if complete:  # graduated mid-hold: close at the last curve price
                    if pos["reads"]:
                        close(pos, pos["last"], f"graduated {int(t - pos['t_entry'])}s", t)
                    else:
                        close(pos, 0, "graduated before first read", t)
                    continue
            else:
                p = gt.get(pos["addr"])
            if not p:
                continue
            apply_price(pos, p, t, LAST_RESERVES.get(pos["addr"]) if pos["src"] == "chain" else None)
        for pos in live:
            if pos["done"]:
                write_result(pos)
        save_open(positions)  # a kill between the two is fine: recovery skips written pools

    t = time.time()
    for pos in positions:
        if not pos["done"]:
            finish(pos, t, "budget" if t >= T0 + RUN_BUDGET_SECS else "time stop")
    for pos in positions:
        write_result(pos)
    if os.path.exists(OPEN):
        os.remove(OPEN)


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as e:
        log("FATAL:", type(e).__name__, e)
        notify(f"Tracker run FAILED: {type(e).__name__}: {scrub(e)[:200]}")
        sys.exit(1)

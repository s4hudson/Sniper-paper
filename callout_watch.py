"""pump.fun callout watch -> Telegram alerts. Research alerts only: never trades, signs or holds keys.

Data source (picked automatically):
  PUMP_API_KEY set -> official Developer API (https://docs.pump.fun): callout stream (SSE) + leaderboard.
  no key           -> free mode: polls pump.fun's public site feed (read-only, no login) every POLL_SECS,
                      plus the 5m Movers board, and builds its own caller track record over time.
Rug checks: on-chain through Helius RPC (mint/freeze authority, holder concentration); in free mode
also pump.fun's bundler / dev / sniper / top-10 shares.

Pipeline per callout: Solana only -> valid mint -> new callout id -> caller or crowd filter
-> market cap band -> on-chain rug checks -> one alert per coin (again only if MC doubles).

Filters (fixed rules; change here, never loosen to get more alerts):
  Caller quality (leaderboard, last 30 days): >= 5 scored calls, >= 25% hit 2x, median peak >= 1.3x
  Crowd: >= 5 distinct callers on the coin within 30 min (lets unknown-but-swarmed coins through)
  Market cap: $15K - $1M at callout
  Rug (hard fail): mint authority set, freeze authority set, top-10 wallets > 30%, any wallet > 10%;
                   free mode also: bundlers > 20%, dev > 5%, snipers > 10%
  Mover (free mode): on the 5m Movers board with >= +50% in 5m, >= 150 buyers, buy/sell volume >= 1.1
  Risk score 0-5 (top10 > 20%, a wallet > 5%, MC < $30K, single caller, no pump.fun stats): > 3 rejected.
  Phone pushes: only risk 0, once per coin (Dec 2026: pushing every flagged coin was ~300 a day).
  Everything else that passes is still logged as an "alert" event with pushed=false.
  Free-mode caller record: own tally of each caller's peak multiple per call (calls older than 1h),
  same thresholds as the leaderboard. Until a caller has 5 scored calls only the crowd/mover rules fire.
"""
import json, os, re, sys, time, random
from collections import defaultdict, deque
from datetime import datetime, timezone
import requests

API = "https://api.pump.fun/v1"
FREE = "https://frontend-api-v3.pump.fun"
SOL_CHAIN = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"
POLL_SECS = int(os.environ.get("POLL_SECS", "30"))
KEY = os.environ.get("PUMP_API_KEY", "")
TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")
NTFY = os.environ.get("NTFY_TOPIC", "")          # phone alerts (also the fallback if Telegram fails)
RPC = "https://mainnet.helius-rpc.com/?api-key=" + os.environ.get("HELIUS_KEY", "")
RUN_MINUTES = float(os.environ.get("RUN_MINUTES", "55"))
STATE = "callout_state.json"

CALLER_MIN_CALLS, CALLER_MIN_2X, CALLER_MIN_MEDIAN = 5, 25.0, 1.3
CROWD_CALLERS, CROWD_MINUTES = 5, 30
MC_MIN, MC_MAX = 15_000, 1_000_000
TOP10_MAX, ONE_WALLET_MAX = 30.0, 10.0
PF_MAX = dict(bundler_share_bps=20, dev_share_bps=5, sniper_share_bps=10, top10_share_bps=30)
MOVER_CH5M, MOVER_BUYERS, MOVER_BS = 50, 150, 1.1
MAX_RISK = 3                  # coins scoring 4-5 on the risk score are rejected
PUSH_MAX_RISK = 0             # only flagged coins at or below this are pushed; the rest are logged only
STALE_MINUTES = 15            # no callouts for this long -> warn once
FAIL_ALERT_AFTER = 5          # consecutive failures before a failure alert
SYSTEM = "11111111111111111111111111111111"
MINT_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")

S = requests.Session()
S.headers.update({"accept": "application/json"})
if KEY:
    S.headers["Authorization"] = "Bearer " + KEY
else:  # free mode: identify as an ordinary browser visit to pump.fun; no auth, nothing bypassed
    S.headers.update({"origin": "https://pump.fun", "referer": "https://pump.fun/",
                      "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                                    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"})


def log(event, **kw):  # structured JSON lines (one per event) for the Actions log
    print(json.dumps({"t": datetime.now(timezone.utc).isoformat(timespec="seconds"), "event": event, **kw}), flush=True)


def now():
    return time.time()


# ---------- state ----------
def load_state():
    try:
        st = json.load(open(STATE))
    except Exception:
        st = {}
    st.setdefault("last_event_id", None)
    st.setdefault("seen", [])            # recent callout ids (bounded)
    st.setdefault("alerted", {})         # mint -> {mc, t, sym}
    st.setdefault("fails", 0)
    st.setdefault("heartbeat_day", "")
    st.setdefault("calls", {})           # free mode caller record: userId -> {mint: [ts, peak_multiple]}
    return st


def save_state(st):
    st["seen"] = st["seen"][-5000:]
    cutoff = now() - 7 * 86400
    st["alerted"] = {m: v for m, v in st["alerted"].items() if v.get("ts", now()) > cutoff}
    month = now() - 30 * 86400
    st["calls"] = {u: kept for u, c in st["calls"].items()
                   if (kept := {m: v for m, v in c.items() if v[0] > month})}
    tmp = STATE + ".tmp"
    json.dump(st, open(tmp, "w"), separators=(",", ":"))
    os.replace(tmp, STATE)


# ---------- HTTP with retries ----------
def call(method, url, tries=4, **kw):
    for i in range(tries):
        try:
            r = S.request(method, url, timeout=(10, 20), **kw)
            if r.status_code in (429, 500, 502, 503, 504):
                wait = float(r.headers.get("Retry-After") or 2 ** i + random.random())
                log("http_retry", url=url.split("?")[0], status=r.status_code, wait=wait)
                time.sleep(min(wait, 60))
                continue
            if 400 <= r.status_code < 500:
                r.raise_for_status()  # client errors are final: don't hammer
            r.raise_for_status()
            return r.json()
        except requests.HTTPError as e:
            if e.response is not None and 400 <= e.response.status_code < 500:
                raise
            if i == tries - 1:
                raise
            log("http_error", url=url.split("?")[0], err=repr(e)[:150])
            time.sleep(2 ** i)
        except requests.RequestException as e:
            if i == tries - 1:
                raise
            log("http_error", url=url.split("?")[0], err=repr(e)[:150])
            time.sleep(2 ** i)
    raise RuntimeError("retries exhausted: " + url.split("?")[0])


def rpc(method, params):
    r = requests.post(RPC, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout=15)
    r.raise_for_status()
    j = r.json()
    if "error" in j:
        raise RuntimeError(f"rpc {method}: {j['error']}")
    return j["result"]


# ---------- notifications ----------
def notify(html, plain=None):
    """Telegram first; ntfy fallback. Returns True if anything was delivered."""
    if TG_TOKEN and TG_CHAT:
        for i in range(3):
            try:
                r = requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage", timeout=10,
                                  json={"chat_id": TG_CHAT, "text": html, "parse_mode": "HTML",
                                        "disable_web_page_preview": True})
                if r.ok:
                    return True
                log("telegram_error", status=r.status_code, body=r.text[:200])  # body never contains the token
                if r.status_code == 429:
                    time.sleep(r.json().get("parameters", {}).get("retry_after", 5))
            except requests.RequestException as e:
                log("telegram_error", err=type(e).__name__)
            time.sleep(2 ** i)
    if NTFY:
        try:
            text = plain or re.sub("<[^>]+>", "", html).replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")
            title, _, body = text.partition("\n")
            m = re.search(r"https://pump\.fun/coin/\w+", html)
            hdr = {"Title": title[:120].encode("utf-8"), "Tags": "rotating_light"}
            if m:
                hdr["Click"] = m.group(0)  # tapping the alert opens the coin on pump.fun
            r = requests.post("https://ntfy.sh/" + NTFY, data=(body or title).encode("utf-8"), headers=hdr, timeout=10)
            r.raise_for_status()
            return True
        except requests.RequestException as e:
            log("ntfy_error", err=type(e).__name__)
    log("notify_failed")
    return False


def esc(s):
    return str(s or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def push_alert(st, mint, risk, text):
    """Push a flagged coin only if it is low risk and was never pushed before.
    Returns (pushed, delivered); delivered is None when no push was attempted."""
    if risk > PUSH_MAX_RISK or (st["alerted"].get(mint) or {}).get("pushed"):
        return False, None
    ok = notify(text)
    return ok, ok


# ---------- filters ----------
class Callers:
    """Caller-quality stats from the official callout leaderboard, refreshed hourly."""
    def __init__(self, st=None):
        self.by_user, self.loaded, self.st = {}, 0, st

    def record(self, uid, mint, mult):
        """Free mode: keep the best peak multiple seen for each (caller, coin)."""
        if not uid or mult is None:
            return
        c = self.st["calls"].setdefault(uid, {})
        prev = c.get(mint)
        c[mint] = [prev[0] if prev else now(), max(mult, prev[1] if prev else 0)]

    def refresh(self):
        if not KEY:
            return
        if now() - self.loaded < 3600:
            return
        j = call("GET", API + "/callout-leaderboard?period=1m")
        rows = j if isinstance(j, list) else j.get("items") or j.get("leaderboard") or j.get("data") or []
        self.by_user = {r["userId"]: r for r in rows if r.get("userId")}
        self.loaded = now()
        log("leaderboard", callers=len(self.by_user))

    def quality(self, uid):
        if not KEY:
            scored = [v[1] for v in self.st["calls"].get(uid, {}).values() if v[0] < now() - 3600]
            if not scored:
                return None
            scored.sort()
            r = {"calloutsWithMultiple": len(scored),
                 "twoXPercent": round(100 * sum(m >= 2 for m in scored) / len(scored)),
                 "medianMultiple": round(scored[len(scored) // 2], 2), "own": True}
        else:
            r = self.by_user.get(uid)
        if not r:
            return None
        ok = ((r.get("calloutsWithMultiple") or 0) >= CALLER_MIN_CALLS
              and (r.get("twoXPercent") or 0) >= CALLER_MIN_2X
              and (r.get("medianMultiple") or 0) >= CALLER_MIN_MEDIAN)
        return ok, r


_board_stats = {}   # mint -> (ts, coin dict) from the Movers/Trending boards


def remember_board(coins):
    for x in coins:
        if x.get("mint"):
            _board_stats[x["mint"]] = (now(), x)


def pf_coin(mint):
    """pump.fun holder stats, only from boards we already read. The per-coin endpoint refuses
    datacenter IPs (403); that block is respected, not worked around."""
    hit = _board_stats.get(mint)
    return hit[1] if hit and now() - hit[0] < 900 else None


def pf_fails(x):
    return [f"{k.split('_')[0]} {(x.get(k) or 0) / 100:.0f}%" for k, lim in PF_MAX.items()
            if (x.get(k) or 0) / 100 > lim]


def rug_check(mint, coin=None):
    """Hard checks. Returns (fails, facts). Raises on RPC failure (caller retries later)."""
    fails, facts = [], {}
    coin = coin or (None if KEY else pf_coin(mint))
    if coin:
        fails += pf_fails(coin)
        facts.update(bundle=(coin.get("bundler_share_bps") or 0) / 100, dev=(coin.get("dev_share_bps") or 0) / 100,
                     snipers=(coin.get("sniper_share_bps") or 0) / 100)
        if fails:
            return fails, facts
    elif not KEY:
        facts["no_pf_stats"] = True
    info = rpc("getAccountInfo", [mint, {"encoding": "jsonParsed"}])["value"]
    p = info["data"]["parsed"]["info"]
    if p.get("mintAuthority"):
        fails.append("mint authority set")
    if p.get("freezeAuthority"):
        fails.append("freeze authority set")
    supply = int(p["supply"]) or 1
    largest = rpc("getTokenLargestAccounts", [mint])["value"][:20]
    accts = rpc("getMultipleAccounts", [[a["address"] for a in largest], {"encoding": "jsonParsed"}])["value"]
    owners = [(a or {}).get("data", {}).get("parsed", {}).get("info", {}).get("owner") for a in accts]
    oinfo = rpc("getMultipleAccounts", [[o for o in owners if o], {"encoding": "base64", "dataSlice": {"offset": 0, "length": 0}}])["value"]
    is_wallet = {o: bool(x and x.get("owner") == SYSTEM) for o, x in zip([o for o in owners if o], oinfo)}
    # Only system-owned wallets count as holders; bonding curve / pool vaults (program accounts) are excluded.
    wallets = [int(a["amount"]) / supply * 100 for a, o in zip(largest, owners) if o and is_wallet.get(o)]
    top10 = sum(sorted(wallets, reverse=True)[:10])
    biggest = max(wallets, default=0)
    facts.update(top10=round(top10, 1), biggest=round(biggest, 1))
    if top10 > TOP10_MAX:
        fails.append(f"top10 {top10:.0f}%")
    if biggest > ONE_WALLET_MAX:
        fails.append(f"one wallet {biggest:.0f}%")
    return fails, facts


# ---------- processing ----------
crowd = defaultdict(deque)   # mint -> deque[(ts, userId)]
_rug_fail_until = {}         # mint -> retry-after timestamp


def handle(c, st, callers, live=True):
    pos = c.get("position") or {}
    co = pos.get("callout") or {}
    cid = co.get("calloutId") or f"{c.get('coinMint')}:{pos.get('userId')}"
    if cid in st["seen"]:
        if not KEY:  # free feed repeats items; keep the caller record's peak multiple fresh
            callers.record(pos.get("userId"), c.get("coinMint"), co.get("maxMultiplier"))
        return
    st["seen"].append(cid)
    if (c.get("chain") or "").lower() != "solana":
        return
    mint = c.get("coinMint") or ""
    if not MINT_RE.match(mint):
        log("bad_mint", callout=cid, mint=mint[:60])
        return
    uid = pos.get("userId")
    if not KEY:
        callers.record(uid, mint, co.get("maxMultiplier") or co.get("multiple"))
    q = crowd[mint]
    q.append((now(), uid))
    while q and q[0][0] < now() - CROWD_MINUTES * 60:
        q.popleft()
    n_callers = len({u for _, u in q})
    if not live:
        return  # backfill only seeds the crowd counter; no alerts for old callouts

    cq = callers.quality(uid)
    caller_ok = bool(cq and cq[0])
    crowd_ok = n_callers >= CROWD_CALLERS
    if not (caller_ok or crowd_ok):
        return
    mc = c.get("marketCap") or co.get("calledOutAtMcap") or 0
    if not MC_MIN <= mc <= MC_MAX:
        log("reject", mint=mint, why="mc", mc=round(mc))
        return
    prev = st["alerted"].get(mint)
    if prev and mc < 2 * prev["mc"]:
        return
    if _rug_fail_until.get(mint, 0) > now():
        return
    try:
        fails, facts = rug_check(mint)
    except Exception as e:
        _rug_fail_until[mint] = now() + 120
        log("rug_check_error", mint=mint, err=repr(e)[:150])
        return
    if fails:
        log("reject", mint=mint, why="rug", fails=fails)
        return
    sent = send_alert(st, c, pos, co, cq, n_callers, facts, mc, prev)
    if sent is None:
        return
    st["alerted"][mint] = {"mc": mc, "ts": now(), "sym": c.get("symbol"),
                           "pushed": sent or bool(prev and prev.get("pushed"))}
    save_state(st)


def send_alert(st, c, pos, co, cq, n_callers, facts, mc, prev):
    """Returns None if rejected on risk, else whether a push was delivered."""
    mint, sym = c["coinMint"], esc(c.get("symbol"))
    stats = cq[1] if cq else {}
    caller = esc(pos.get("userName"))
    x = pos.get("xUsername")
    risk = sum([facts["top10"] > 20, facts["biggest"] > 5, mc < 30_000, n_callers < 2,
                bool(facts.get("no_pf_stats"))])  # 0 best .. 5 worst
    if risk > MAX_RISK:
        log("reject", mint=mint, why="risk", risk=risk)
        return None
    lines = [
        f"<b>{esc(c.get('coinName'))} (${sym})</b>" + (" - MC doubled since last alert" if prev else ""),
        f"<code>{mint}</code>",
        f"Caller: {caller}" + (f" (@{esc(x)})" if x else "") + (" - DEV" if co.get("authorIsDev") else ""),
        (f"Caller 30d{' (own record)' if stats.get('own') else ''}: {stats.get('calloutsWithMultiple')} calls, {stats.get('twoXPercent')}% hit 2x, "
         f"median {stats.get('medianMultiple')}x" if stats else "Caller: not on leaderboard (crowd trigger)"),
        f"Callers on coin (30m): {n_callers} | MC ${mc / 1000:.0f}K",
        f"Rug checks passed: no mint/freeze authority, top10 {facts['top10']}%, max wallet {facts['biggest']}%"
        + (f", bundlers {facts['bundle']:.0f}%, dev {facts['dev']:.0f}%, snipers {facts['snipers']:.0f}%" if "bundle" in facts else "")
        + (" (bundler/dev/sniper stats unavailable for this coin: check manually)" if facts.get("no_pf_stats") else ""),
        f"Risk score: {risk}/5 (higher = riskier)",
        f"Thesis: {esc((co.get('thesis') or '')[:160])}",
        f'<a href="https://pump.fun/coin/{mint}">pump.fun</a> | <a href="https://solscan.io/token/{mint}">Solscan</a>',
        f"Detected {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC. Lead only, not a trade signal.",
    ]
    pushed, ok = push_alert(st, mint, risk, "\n".join(lines))
    log("alert", mint=mint, sym=c.get("symbol"), pushed=pushed, delivered=ok, risk=risk, mc=round(mc))
    return pushed


def callout_age(c):
    ts = ((c.get("position") or {}).get("callout") or {}).get("calloutTimestamp") or ""
    try:
        return now() - datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return 1e9


def backfill(st, callers):
    j = call("GET", API + "/home-feed/new")  # official mode only
    items = j.get("coins", []) if isinstance(j, dict) else j
    for c in items:
        # anything newer than 5 min is treated as live so a restart doesn't drop alerts
        handle(c, st, callers, live=callout_age(c) < 300)
    log("backfill", items=len(items))


def stream(st, callers, end):
    """Hold the SSE stream until `end`, reconnecting as the docs require."""
    last_callout = now()
    stale_warned = False
    while now() < end:
        headers = {"accept": "text/event-stream"}
        if st["last_event_id"]:
            headers["Last-Event-ID"] = st["last_event_id"]
        try:
            with S.get(API + "/home-feed/new/stream", headers=headers, stream=True, timeout=(10, 30)) as r:
                if r.status_code == 429:
                    wait = float(r.headers.get("Retry-After") or 10)
                    log("stream_429", wait=wait, body=r.text[:120])
                    time.sleep(min(wait, 300))
                    continue
                r.raise_for_status()
                st["fails"] = 0
                ev, data, eid = None, [], None
                for raw in r.iter_lines(decode_unicode=True):  # 30s read timeout = docs' "no line for 30s"
                    callers.refresh()
                    if now() >= end:
                        return
                    if raw is None:
                        continue
                    if raw == "":
                        if ev == "callout" and data:
                            try:
                                handle(json.loads("".join(data)), st, callers)
                                last_callout, stale_warned = now(), False
                            except Exception as e:
                                log("callout_error", err=repr(e)[:200])
                            if eid:
                                st["last_event_id"] = eid
                        elif ev == "reset":
                            log("stream_reset", data="".join(data)[:120])
                            backfill(st, callers)
                        elif ev == "limit":
                            log("stream_daily_limit", data="".join(data)[:200])
                            notify("pump.fun callout watch: daily stream limit hit, paused until 00:00 UTC")
                            return
                        ev, data, eid = None, [], None
                        if now() - last_callout > STALE_MINUTES * 60 and not stale_warned:
                            notify(f"pump.fun callout watch: no callouts for {STALE_MINUTES} min (feed stale?)")
                            stale_warned = True
                        continue
                    if raw.startswith(":"):
                        continue  # ping / closing comment
                    k, _, v = raw.partition(":")
                    v = v[1:] if v.startswith(" ") else v
                    if k == "event":
                        ev = v
                    elif k == "data":
                        data.append(v)
                    elif k == "id":
                        eid = v
        except Exception as e:
            st["fails"] += 1
            log("stream_error", err=repr(e)[:200], fails=st["fails"])
            if st["fails"] == FAIL_ALERT_AFTER:
                notify(f"pump.fun callout watch: {FAIL_ALERT_AFTER} stream failures in a row ({type(e).__name__}). Still retrying.")
            time.sleep(min(2 ** min(st["fails"], 6), 60))
        finally:
            save_state(st)
        time.sleep(2)  # server sends retry: 2000


def movers(st):
    """Free mode: 5m Movers board -> mover alerts (same holder + rug checks)."""
    q = "&offset=0&chains=" + requests.utils.quote(SOL_CHAIN)
    board = call("GET", f"{FREE}/coins/boards/movers?window=5m&limit=50" + q)
    remember_board(board.get("coins", []))
    try:  # trending board widens holder-stat coverage for callout coins
        remember_board(call("GET", f"{FREE}/coins/boards/trending?window=1h&limit=150" + q).get("coins", []))
    except Exception as e:
        log("trending_error", err=repr(e)[:120])
    coins = [x for x in board.get("coins", []) if x.get("chain_id") == SOL_CHAIN
             and MC_MIN <= (x.get("usd_market_cap") or 0) <= MC_MAX and not pf_fails(x)]
    if not coins:
        return
    act = call("POST", f"{FREE}/coins/market-activity/batch", json={"addresses": [x["mint"] for x in coins],
               "intervals": ["5m", "1h"], "metrics": ["priceChangePercent", "numBuyers", "numSellers",
                                                      "buyVolumeUSD", "sellVolumeUSD"]})
    for x in coins:
        a5 = (act.get(x["mint"]) or {}).get("5m") or {}
        a1 = (act.get(x["mint"]) or {}).get("1h") or {}
        bs = (a5.get("buyVolumeUSD") or 0) / a5["sellVolumeUSD"] if a5.get("sellVolumeUSD") else 0
        if not ((a5.get("priceChangePercent") or 0) >= MOVER_CH5M and (a5.get("numBuyers") or 0) >= MOVER_BUYERS
                and bs >= MOVER_BS):
            continue
        mint, mc = x["mint"], x["usd_market_cap"]
        prev = st["alerted"].get(mint)
        if prev and mc < 2 * prev["mc"]:
            continue
        try:
            fails, facts = rug_check(mint, x)
        except Exception as e:
            log("rug_check_error", mint=mint, err=repr(e)[:150])
            continue
        if fails:
            log("reject", mint=mint, why="rug", fails=fails)
            continue
        n = len({u for _, u in crowd.get(mint, ())})
        risk = sum([facts["top10"] > 20, facts["biggest"] > 5, mc < 30_000, n < 2])
        if risk > MAX_RISK:
            log("reject", mint=mint, why="risk", risk=risk)
            continue
        lines = [
            f"<b>{esc(x.get('name'))} (${esc(x.get('symbol'))})</b> - 5m MOVER" + (" - MC doubled since last alert" if prev else ""),
            f"<code>{mint}</code>",
            f"5m {a5.get('priceChangePercent', 0):+.0f}% | 1h {a1.get('priceChangePercent') or 0:+.0f}% | "
            f"buyers/sellers {a5.get('numBuyers')}/{a5.get('numSellers')} | buy/sell vol {bs:.2f}",
            f"MC ${mc / 1000:.0f}K (ATH ${(x.get('ath_market_cap') or 0) / 1000:.0f}K) | holders {x.get('holder_count')} | callers (30m) {n}",
            f"Rug checks passed: no mint/freeze authority, top10 {facts['top10']}%, max wallet {facts['biggest']}%, "
            f"bundlers {facts['bundle']:.0f}%, dev {facts['dev']:.0f}%, snipers {facts['snipers']:.0f}%",
            f"Risk score: {risk}/5 (higher = riskier)",
            f'<a href="https://pump.fun/coin/{mint}">pump.fun</a> | <a href="https://solscan.io/token/{mint}">Solscan</a>',
            f"Detected {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC. Lead only, not a trade signal.",
        ]
        pushed, ok = push_alert(st, mint, risk, "\n".join(lines))
        log("alert", kind="mover", mint=mint, sym=x.get("symbol"), pushed=pushed, delivered=ok, risk=risk, mc=round(mc))
        st["alerted"][mint] = {"mc": mc, "ts": now(), "sym": x.get("symbol"),
                               "pushed": pushed or bool(prev and prev.get("pushed"))}
        save_state(st)


def poll_free(st, callers, end):
    """Free mode: poll the public feed + movers board until `end`."""
    last_new, stale_warned, tick = now(), False, 0
    while now() < end:
        t0 = now()
        try:
            movers(st)  # also refreshes board holder stats used by callout rug checks
            feed = call("GET", f"{FREE}/home-feed?pageSize=150&chain=all&platform=WEB")
            items = feed.get("coins", [])
            before = len(st["seen"])
            for c in reversed(items):  # oldest first, so crowd counts build in order
                handle(c, st, callers, live=callout_age(c) < 600)  # older callouts only seed counts
            if len(st["seen"]) > before:
                last_new, stale_warned = now(), False
            st["fails"] = 0
            log("poll", items=len(items), new=len(st["seen"]) - before)
        except Exception as e:
            st["fails"] += 1
            log("poll_error", err=repr(e)[:200], fails=st["fails"])
            if st["fails"] == FAIL_ALERT_AFTER:
                notify(f"pump.fun callout watch: {FAIL_ALERT_AFTER} failed polls in a row ({type(e).__name__}). "
                       "The free feed may be blocked; still retrying.")
        if now() - last_new > STALE_MINUTES * 60 and not stale_warned:
            notify(f"pump.fun callout watch: no new callouts for {STALE_MINUTES} min (feed stale?)")
            stale_warned = True
        if tick % 10 == 0:
            save_state(st)
        tick += 1
        time.sleep(max(1, POLL_SECS - (now() - t0)))


def main():
    if os.environ.get("TEST_ALERT"):
        ok = notify("<b>pump.fun callout watch: test alert</b>\n<code>So11111111111111111111111111111111111111112</code>\n"
                    "If you can read this, phone alerts work.")
        log("test_alert", delivered=ok)
        sys.exit(0 if ok else 1)
    missing = [] if os.environ.get("HELIUS_KEY") else ["HELIUS_KEY"]
    if not ((TG_TOKEN and TG_CHAT) or NTFY):
        missing.append("TELEGRAM_BOT_TOKEN+TELEGRAM_CHAT_ID (or NTFY_TOPIC)")
    if missing:
        log("missing_secrets", names=missing)
        sys.exit(1)
    st = load_state()
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if st["heartbeat_day"] != day:
        notify(f"pump.fun callout watch running ({day}). Coins flagged in the last 24h: "
               f"{sum(1 for v in st['alerted'].values() if v.get('ts', 0) > now() - 86400)}")
        st["heartbeat_day"] = day
    callers = Callers(st)
    log("start", mode="official" if KEY else "free")
    if KEY:
        callers.refresh()
        backfill(st, callers)
        stream(st, callers, now() + RUN_MINUTES * 60)
    else:
        poll_free(st, callers, now() + RUN_MINUTES * 60)
    save_state(st)
    log("run_end", alerted_total=len(st["alerted"]))


if __name__ == "__main__":
    main()

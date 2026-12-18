"""pump.fun callout watch -> Telegram alerts. Research alerts only: never trades, signs or holds keys.

Data: official pump.fun Developer API (https://docs.pump.fun), callout stream (SSE) + callout leaderboard.
Rug checks: on-chain through Helius RPC (mint/freeze authority, holder concentration).

Pipeline per callout: Solana only -> valid mint -> new callout id -> caller or crowd filter
-> market cap band -> on-chain rug checks -> one alert per coin (again only if MC doubles).

Filters (fixed rules; change here, never loosen to get more alerts):
  Caller quality (leaderboard, last 30 days): >= 5 scored calls, >= 25% hit 2x, median peak >= 1.3x
  Crowd: >= 5 distinct callers on the coin within 30 min (lets unknown-but-swarmed coins through)
  Market cap: $15K - $1M at callout
  Rug (hard fail): mint authority set, freeze authority set, top-10 wallets > 30%, any wallet > 10%
"""
import json, os, re, sys, time, random
from collections import defaultdict, deque
from datetime import datetime, timezone
import requests

API = "https://api.pump.fun/v1"
KEY = os.environ.get("PUMP_API_KEY", "")
TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")
NTFY = os.environ.get("NTFY_TOPIC", "")          # fallback if Telegram fails
RPC = "https://mainnet.helius-rpc.com/?api-key=" + os.environ.get("HELIUS_KEY", "")
RUN_MINUTES = float(os.environ.get("RUN_MINUTES", "55"))
STATE = "callout_state.json"

CALLER_MIN_CALLS, CALLER_MIN_2X, CALLER_MIN_MEDIAN = 5, 25.0, 1.3
CROWD_CALLERS, CROWD_MINUTES = 5, 30
MC_MIN, MC_MAX = 15_000, 1_000_000
TOP10_MAX, ONE_WALLET_MAX = 30.0, 10.0
STALE_MINUTES = 15            # no callouts for this long -> warn once
FAIL_ALERT_AFTER = 5          # consecutive failures before a failure alert
SYSTEM = "11111111111111111111111111111111"
MINT_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")

S = requests.Session()
S.headers.update({"Authorization": "Bearer " + KEY, "accept": "application/json"})


def log(event, **kw):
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
    return st


def save_state(st):
    st["seen"] = st["seen"][-5000:]
    cutoff = now() - 7 * 86400
    st["alerted"] = {m: v for m, v in st["alerted"].items() if v.get("ts", now()) > cutoff}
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
            r.raise_for_status()
            return r.json()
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
            requests.post("https://ntfy.sh/" + NTFY, data=(plain or re.sub("<[^>]+>", "", html)).encode(), timeout=10)
            return True
        except requests.RequestException as e:
            log("ntfy_error", err=type(e).__name__)
    log("notify_failed")
    return False


def esc(s):
    return str(s or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ---------- filters ----------
class Callers:
    """Caller-quality stats from the official callout leaderboard, refreshed hourly."""
    def __init__(self):
        self.by_user, self.loaded = {}, 0

    def refresh(self):
        if now() - self.loaded < 3600:
            return
        j = call("GET", API + "/callout-leaderboard?period=1m")
        rows = j if isinstance(j, list) else j.get("items") or j.get("leaderboard") or j.get("data") or []
        self.by_user = {r["userId"]: r for r in rows if r.get("userId")}
        self.loaded = now()
        log("leaderboard", callers=len(self.by_user))

    def quality(self, uid):
        r = self.by_user.get(uid)
        if not r:
            return None
        ok = ((r.get("calloutsWithMultiple") or 0) >= CALLER_MIN_CALLS
              and (r.get("twoXPercent") or 0) >= CALLER_MIN_2X
              and (r.get("medianMultiple") or 0) >= CALLER_MIN_MEDIAN)
        return ok, r


def rug_check(mint):
    """Hard on-chain checks. Returns (fails, facts). Raises on RPC failure (caller retries later)."""
    fails, facts = [], {}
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


def handle(c, st, callers, live=True):
    pos = c.get("position") or {}
    co = pos.get("callout") or {}
    cid = co.get("calloutId") or f"{c.get('coinMint')}:{pos.get('userId')}"
    if cid in st["seen"]:
        return
    st["seen"].append(cid)
    if (c.get("chain") or "").lower() != "solana":
        return
    mint = c.get("coinMint") or ""
    if not MINT_RE.match(mint):
        log("bad_mint", callout=cid, mint=mint[:60])
        return
    uid = pos.get("userId")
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
    try:
        fails, facts = rug_check(mint)
    except Exception as e:
        log("rug_check_error", mint=mint, err=repr(e)[:150])
        return
    if fails:
        log("reject", mint=mint, why="rug", fails=fails)
        return
    send_alert(c, pos, co, cq, n_callers, facts, mc, prev)
    st["alerted"][mint] = {"mc": mc, "ts": now(), "sym": c.get("symbol")}
    save_state(st)


def send_alert(c, pos, co, cq, n_callers, facts, mc, prev):
    mint, sym = c["coinMint"], esc(c.get("symbol"))
    stats = cq[1] if cq else {}
    caller = esc(pos.get("userName"))
    x = pos.get("xUsername")
    risk = sum([facts["top10"] > 20, facts["biggest"] > 5, mc < 30_000, n_callers < 2])  # 0 best .. 4 worst
    lines = [
        f"<b>{esc(c.get('coinName'))} (${sym})</b>" + (" - MC doubled since last alert" if prev else ""),
        f"<code>{mint}</code>",
        f"Caller: {caller}" + (f" (@{esc(x)})" if x else "") + (" - DEV" if co.get("authorIsDev") else ""),
        (f"Caller 30d: {stats.get('calloutsWithMultiple')} calls, {stats.get('twoXPercent')}% hit 2x, "
         f"median {stats.get('medianMultiple')}x" if stats else "Caller: not on leaderboard (crowd trigger)"),
        f"Callers on coin (30m): {n_callers} | MC ${mc / 1000:.0f}K",
        f"Rug checks passed: no mint/freeze authority, top10 {facts['top10']}%, max wallet {facts['biggest']}%",
        f"Risk score: {risk}/4 (higher = riskier)",
        f"Thesis: {esc((co.get('thesis') or '')[:160])}",
        f'<a href="https://pump.fun/coin/{mint}">pump.fun</a> | <a href="https://solscan.io/token/{mint}">Solscan</a>',
        f"Detected {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC. Lead only, not a trade signal.",
    ]
    ok = notify("\n".join(lines))
    log("alert", mint=mint, sym=c.get("symbol"), delivered=ok, risk=risk)


def backfill(st, callers):
    j = call("GET", API + "/home-feed/new")
    items = j.get("coins", []) if isinstance(j, dict) else j
    for c in items:
        # anything newer than 5 min is treated as live so a restart doesn't drop alerts
        ts = (c.get("position") or {}).get("callout", {}).get("calloutTimestamp") or ""
        try:
            age = now() - datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
        except ValueError:
            age = 1e9
        handle(c, st, callers, live=age < 300)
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


def main():
    if os.environ.get("TEST_ALERT"):
        ok = notify("<b>pump.fun callout watch: test alert</b>\n<code>So11111111111111111111111111111111111111112</code>\n"
                    "If you can read this, phone alerts work.")
        log("test_alert", delivered=ok)
        sys.exit(0 if ok else 1)
    missing = [n for n, v in (("PUMP_API_KEY", KEY), ("HELIUS_KEY", os.environ.get("HELIUS_KEY")),
                              ("TELEGRAM_BOT_TOKEN", TG_TOKEN), ("TELEGRAM_CHAT_ID", TG_CHAT)) if not v]
    if missing:
        log("missing_secrets", names=missing)
        sys.exit(1)
    st = load_state()
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if st["heartbeat_day"] != day:
        notify(f"pump.fun callout watch running ({day}). Alerts in the last 24h: "
               f"{sum(1 for v in st['alerted'].values() if v.get('ts', 0) > now() - 86400)}")
        st["heartbeat_day"] = day
    callers = Callers()
    callers.refresh()
    backfill(st, callers)
    stream(st, callers, now() + RUN_MINUTES * 60)
    save_state(st)
    log("run_end", alerted_total=len(st["alerted"]))


if __name__ == "__main__":
    main()

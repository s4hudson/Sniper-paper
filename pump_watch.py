"""pump.fun watch: callouts (social) feed + 5m Movers board -> ntfy phone alerts.

Fixed rules (no AI judgment, never trades):
  Holder checks (pump.fun's own stats): bundlers<=20%, dev<=5%, snipers<=10%, top10<=30%,
  market cap $15K-$1M, Solana only.
  Mover hit:  5m price change >= +50%, >= 150 buyers in 5m, 5m buy/sell volume >= 1.1.
  Social hit: >= 5 callouts in the latest 150-post feed, or a caller with >= 50K followers
              in the last 30 min.
An alert fires once per coin, and again only if market cap has doubled since the last alert.
"""
import json, os, sys, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import requests

API = "https://frontend-api-v3.pump.fun"
SOL = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"
H = {"accept": "application/json", "origin": "https://pump.fun", "referer": "https://pump.fun/",
     "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"}
TOPIC = os.environ.get("NTFY_TOPIC", "")
STATE = "pump_alerted.json"
RUN_MINUTES = float(os.environ.get("RUN_MINUTES", "55"))
EVERY_SECS = int(os.environ.get("EVERY_SECS", "30"))
COIN_TTL = 120  # seconds to reuse a coin lookup for feed-only coins
S = requests.Session()
S.headers.update(H)
POOL = ThreadPoolExecutor(8)
_coin_cache = {}

MAX = dict(bundle=20, dev=5, snipers=10, top10=30)
MC_MIN, MC_MAX = 15_000, 1_000_000
MOVER_CH5M, MOVER_BUYERS, MOVER_BS = 50, 150, 1.1
SOCIAL_CALLS, BIG_FOLLOWERS, BIG_MINUTES = 5, 50_000, 30
METRICS = ["priceChangePercent", "volumeUSD", "numBuyers", "numSellers", "buyVolumeUSD", "sellVolumeUSD"]


def get(path):
    r = S.get(API + path, timeout=15)
    r.raise_for_status()
    return r.json()


def post(path, body):
    r = S.post(API + path, json=body, timeout=15)
    r.raise_for_status()
    return r.json()


def notify(title, msg, url=None):
    print("NOTIFY:", title, "|", msg.replace("\n", " | "))
    if not TOPIC:
        return
    headers = {"Title": title.encode("utf-8"), "Tags": "rotating_light"}
    if url:
        headers["Click"] = url
    try:
        requests.post("https://ntfy.sh/" + TOPIC, data=msg.encode("utf-8"), headers=headers, timeout=10)
    except Exception as e:
        print("notify failed:", e)


def ts_ms(s):
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000
    except Exception:
        return 0


def coin(m):
    hit = _coin_cache.get(m)
    if hit and time.time() - hit[0] < COIN_TTL:
        return hit[1]
    try:
        x = get(f"/coins-v3/{m}?includeLiveStreamInfo=false")
    except Exception as e:
        print("coin lookup failed", m, repr(e)[:120])
        x = {}
    _coin_cache[m] = (time.time(), x)
    return x


def holder_fails(x):
    pct = lambda k: (x.get(k) or 0) / 100
    fails = [f"{n} {pct(k):.0f}%" for n, k in (("bundle", "bundler_share_bps"), ("dev", "dev_share_bps"),
             ("snipers", "sniper_share_bps"), ("top10", "top10_share_bps")) if pct(k) > MAX[n]]
    mc = x.get("usd_market_cap") or 0
    if not MC_MIN <= mc <= MC_MAX:
        fails.append(f"mc ${mc / 1000:.0f}K")
    return fails


def scan():
    now = time.time() * 1000
    f_mv = POOL.submit(get, "/coins/boards/movers?window=5m&limit=50&offset=0&chains=" + requests.utils.quote(SOL))
    f_feed = POOL.submit(get, "/home-feed?pageSize=150&chain=all&platform=WEB")
    movers, feed = f_mv.result(), f_feed.result()

    social = {}
    for it in feed.get("coins", []):
        if it.get("chain") != "solana":
            continue
        p = it.get("position") or {}
        c = p.get("callout") or {}
        s = social.setdefault(it["coinMint"], {"n": 0, "big": [], "dev": False})
        s["n"] += 1
        s["dev"] |= bool(c.get("authorIsDev"))
        ago = (now - ts_ms(c.get("calloutTimestamp", ""))) / 60000
        if (p.get("followerCount") or 0) >= BIG_FOLLOWERS and ago <= BIG_MINUTES:
            s["big"].append(f"{p.get('userName')}({round(p['followerCount'] / 1000)}K)")
    for s in social.values():
        s["hit"] = s["n"] >= SOCIAL_CALLS or bool(s["big"])

    # Board coins come with holder stats. Feed coins only matter if they are a social hit,
    # so only those get a lookup (cached, in parallel).
    info = {x["mint"]: x for x in movers.get("coins", []) if x.get("chain_id") == SOL}
    need = [m for m, s in social.items() if s["hit"] and m not in info]
    info.update(zip(need, POOL.map(coin, need)))

    # Cheap filter first: activity stats are only fetched for coins that pass the holder checks.
    ok = [m for m, x in info.items() if x and not holder_fails(x)][:100]
    act = {}
    for part in POOL.map(lambda i: post("/coins/market-activity/batch", {"addresses": ok[i:i + 50],
                         "intervals": ["5m", "1h"], "metrics": METRICS}), range(0, len(ok), 50)):
        act.update(part)

    hits = []
    for m in ok:
        x, a5, a1 = info[m], (act.get(m) or {}).get("5m") or {}, (act.get(m) or {}).get("1h") or {}
        s = social.get(m, {"n": 0, "big": [], "dev": False, "hit": False})
        bs = (a5.get("buyVolumeUSD") or 0) / a5["sellVolumeUSD"] if a5.get("sellVolumeUSD") else 0
        mover = ((a5.get("priceChangePercent") or 0) >= MOVER_CH5M
                 and (a5.get("numBuyers") or 0) >= MOVER_BUYERS and bs >= MOVER_BS)
        if not (mover or s["hit"]):
            continue
        hits.append(dict(mint=m, sym=x.get("symbol"),
                         why="+".join(w for w, y in (("mover", mover), ("social", s["hit"])) if y),
                         mc=x.get("usd_market_cap") or 0, ath=x.get("ath_market_cap") or 0,
                         age_min=round((now - (x.get("created_timestamp") or now)) / 60000),
                         grad=bool(x.get("complete")), ch5=a5.get("priceChangePercent"),
                         ch1h=a1.get("priceChangePercent"), buyers=a5.get("numBuyers"),
                         sellers=a5.get("numSellers"), bs=round(bs, 2), holders=x.get("holder_count"),
                         calls=s["n"], big=s["big"], dev_called=s["dev"]))
    return hits


def fmt(h):
    lines = [
        f"{h['why']} | MC ${h['mc'] / 1000:.0f}K (ATH ${h['ath'] / 1000:.0f}K) | age {h['age_min']}m"
        + (" | graduated" if h["grad"] else ""),
        f"5m {h['ch5'] or 0:+.0f}% | 1h {h['ch1h'] or 0:+.0f}% | buyers/sellers {h['buyers']}/{h['sellers']}"
        f" | buy/sell vol {h['bs']}",
        f"callouts {h['calls']}" + (f" | big callers: {' '.join(h['big'])}" if h["big"] else "")
        + (" | DEV called it" if h["dev_called"] else ""),
        h["mint"],
        "Lead only. Check thin liquidity and early-caller exits before anything.",
    ]
    return "\n".join(lines)


def main():
    state = json.load(open(STATE)) if os.path.exists(STATE) else {}
    end = time.time() + RUN_MINUTES * 60
    errors = 0
    while True:
        try:
            hits = scan()
            errors = 0
            stamp = datetime.now(timezone.utc).strftime("%H:%M:%S")
            print(f"{stamp} hits={len(hits)}")
            for h in hits:
                prev = state.get(h["mint"])
                if prev and h["mc"] < 2 * prev["mc"]:
                    continue
                tag = "doubled since alert" if prev else "new"
                notify(f"pump.fun {h['sym']} ({tag})", fmt(h), "https://pump.fun/coin/" + h["mint"])
                state[h["mint"]] = {"sym": h["sym"], "mc": h["mc"],
                                    "t": datetime.now(timezone.utc).isoformat(timespec="seconds")}
                json.dump(state, open(STATE, "w"), indent=1)
        except Exception as e:
            errors += 1
            print("scan failed:", repr(e)[:300])
            if errors == 5:
                notify("pump.fun watch failing", f"5 failed scans in a row: {repr(e)[:200]}")
        if time.time() + EVERY_SECS > end:
            break
        time.sleep(EVERY_SECS)
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()

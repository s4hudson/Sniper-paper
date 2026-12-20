"""One-off backtest of the "survivor pullback" rules on GeckoTerminal 1-minute candles.

Usage: python backtest/survivor_backtest.py [min_age_h] [max_age_h]
Lists PumpSwap pools (top 200 by 24h tx count + top 200 by 24h volume), keeps those whose
pool was created between min_age_h and max_age_h ago, replays the rules on the first
7 hours of each pool and prints results for each rule version. Writes backtest/out.csv.
Bias: the pool list favours coins that are still actively traded.
"""
import csv, sys, time, requests

BASE = "https://api.geckoterminal.com/api/v2/networks/solana"
MIN_AGE, MAX_AGE = (float(a) for a in (sys.argv[1:3] or (36, 240)))
SIZE, COSTS = 5.0, (0.07, 0.04)
VERSIONS = {"original ($50K min)": dict(min_mc=50e3, pb_min=0.3, ts=15),
            "v2 ($30K min)": dict(min_mc=30e3, pb_min=0.3, ts=15)}

def get(path):
    for i in range(8):
        try:
            r = requests.get(BASE + path, headers={"accept": "application/json"}, timeout=20)
        except requests.RequestException:
            time.sleep(10); continue
        if r.status_code == 429:
            time.sleep(20 * (i + 1)); continue
        if not r.ok:
            return {}
        return r.json()
    return {}

def sim(c, min_mc, pb_min, ts):
    t0 = c[0]["t"]
    fh = [x for x in c if x["t"] < t0 + 3600]
    fh_avg5 = sum(x["v"] for x in fh) / max(1, len(fh)) * 5
    for i in range(30, len(c) - 1):
        age = (c[i]["t"] - t0) / 60
        if age < 30: continue
        if age > 360: break
        mc = c[i]["c"] * 1e9
        if mc < min_mc or mc > 1e6: continue
        hi = max(range(i), key=lambda k: c[k]["h"]); H = c[hi]["h"]
        li = min(range(hi, i), key=lambda k: c[k]["l"]) if hi < i else hi; L = c[li]["l"]
        pb = 1 - L / H
        if pb < pb_min or pb > 0.6 or i - li < 5: continue
        HL = min(x["l"] for x in c[max(li + 1, i - 10):i])
        if not HL > L: continue
        R = max(x["h"] for x in c[i - 15:i]); av = sum(x["v"] for x in c[i - 15:i]) / 15
        if not (c[i]["c"] > R and c[i]["v"] > av): continue
        if c[i]["c"] > 1.5 * c[i - 5]["c"]: continue
        if sum(x["v"] for x in c[i - 4:i + 1]) < 0.25 * fh_avg5: continue
        e = c[i + 1]["o"]; stop = HL * 0.98
        if stop >= e or (e - stop) / e > 0.4: continue
        half, out, exit_ = False, 0.0, ""
        for b in c[i + 1:]:
            held = (b["t"] - c[i + 1]["t"]) / 60
            st = e if half else stop
            if b["l"] <= st:
                out += (0.5 if half else 1) * SIZE * min(b["o"], st) / e
                exit_ = "TP1 then breakeven" if half else "stop"; break
            if not half and b["h"] >= e * 1.5:
                half = True; out += 0.5 * SIZE * 1.5
            if half and b["h"] >= e * 2:
                out += 0.5 * SIZE * 2; exit_ = "TP1+TP2"; break
            if not half and held >= ts and b["c"] <= e:
                out += SIZE * b["c"] / e; exit_ = "time stop"; break
            if held >= 360:
                out += (0.5 if half else 1) * SIZE * b["c"] / e; exit_ = "6h max"; break
        if not exit_:
            out += (0.5 if half else 1) * SIZE * c[-1]["c"] / e; exit_ = "end of data"
        return dict(entry_t=c[i + 1]["t"], age_min=round(age), entry_mc_k=round(e * 1e9 / 1000),
                    stop_pct=round((e - stop) / e * 100), exit=exit_, gross=round(out - SIZE, 2))
    return None

now = time.time(); pools, seen = [], set()
for sort in ("h24_tx_count_desc", "h24_volume_usd_desc"):
    for page in range(1, 11):
        for d in get(f"/dexes/pumpswap/pools?sort={sort}&page={page}").get("data", []):
            a = d["attributes"]
            ct = time.mktime(time.strptime(a["pool_created_at"][:19], "%Y-%m-%dT%H:%M:%S")) - time.timezone
            age = (now - ct) / 3600
            if MIN_AGE <= age <= MAX_AGE and a["name"].endswith("/ SOL") and a["address"] not in seen:
                seen.add(a["address"]); pools.append((a["address"], a["name"], ct))
        time.sleep(2.2)
print(f"{len(pools)} pools aged {MIN_AGE}-{MAX_AGE}h", flush=True)

rows, checked = [], 0
for addr, name, ct in pools:
    j = get(f"/pools/{addr}/ohlcv/minute?aggregate=1&limit=1000&currency=usd&token=base"
            f"&before_timestamp={int(ct + 7 * 3600)}")
    time.sleep(2.2)
    lst = (j.get("data") or {}).get("attributes", {}).get("ohlcv_list") or []
    c = sorted(({"t": x[0], "o": x[1], "h": x[2], "l": x[3], "c": x[4], "v": x[5]} for x in lst), key=lambda x: x["t"])
    if len(c) < 60: continue
    checked += 1
    for v, p in VERSIONS.items():
        r = sim(c, **p)
        if r:
            rows.append(dict(version=v, coin=name.replace(" / SOL", ""), pool=addr,
                             entry_utc=time.strftime("%Y-%m-%d %H:%M", time.gmtime(r.pop("entry_t"))), **r))

print(f"{checked} pools with enough candles")
for v in VERSIONS:
    g = sorted((r["gross"] for r in rows if r["version"] == v), reverse=True)
    if not g:
        print(f"{v}: no trades"); continue
    s = sum(g)
    line = f"{v}: n={len(g)} wins={sum(x > 0 for x in g)} gross=${s:+.2f}"
    for cost in COSTS:
        line += f" | net@{cost:.0%}=${s - len(g) * SIZE * cost:+.2f} (${(s - len(g) * SIZE * cost) / len(g):+.2f}/trade)"
    line += f" | net@7% without top 2=${sum(g[2:]) - (len(g) - 2) * SIZE * 0.07:+.2f}"
    print(line)
with open("backtest/out.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=["version", "coin", "pool", "entry_utc", "age_min", "entry_mc_k", "stop_pct", "exit", "gross"])
    w.writeheader(); w.writerows(rows)

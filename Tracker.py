import requests, time, os, csv
from collections import defaultdict
from datetime import datetime, timezone

BASE = "https://api.geckoterminal.com/api/v2/networks/solana"
H = {"accept": "application/json"}
TOPIC = os.environ.get("NTFY_TOPIC", "")
SEED_BOTS = {
    "Gygj9QQby4j2jryqyqBHvLP7ctv2SaANgh4sCb69BUpA",
    "FHpcNSe6tb2n15bAdq4BkeYWGyZKFD7yLYrH92ng7wCT",
    "8SvzHjy5FK9875uNEK5hbU1iszoDLSna6akxKt4LLb99",
}
STOP, TP1, TP2, COST, CHECKS = -35, 100, 200, 4, 10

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

def price(addr):
    a = get(f"{BASE}/pools/{addr}")["data"]["attributes"]
    return float(a.get("base_token_price_usd") or 0)

try:
    with open("bots.txt") as f:
        bots = set(l.strip() for l in f if l.strip())
except FileNotFoundError:
    bots = set()
bots |= SEED_BOTS

if os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch":
    notify("Tracker online (test run)")

seen, pools = set(), []
for p in get(BASE + "/new_pools?page=1")["data"]:
    a = p["attributes"]
    if p["relationships"]["dex"]["data"]["id"] != "pump-fun" or a["address"] in seen:
        continue
    seen.add(a["address"])
    pools.append((a["name"], a["address"], float(a.get("base_token_price_usd") or 0)))
pools = pools[:8]
print("Tracking", len(pools), "tokens. Waiting 3 minutes...")
time.sleep(180)

bad_hits = defaultdict(set)
positions = []
for name, addr, p0 in pools:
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

    if verdict in ("PASS", "WATCH"):
        time.sleep(6)
        try:
            pe = price(addr)
            run = (pe / p0 - 1) * 100 if p0 else 0
            notify(f"{verdict}: {name} | {buyers} buyers | up {run:+.0f}% since listing. Paper trade started.")
            positions.append({"v": verdict, "name": name, "addr": addr, "entry": pe,
                              "buyers": buyers, "per": per, "top": top, "run": run,
                              "left": 1.0, "real": 0.0, "done": False, "peak": 0.0,
                              "last": 0.0, "exit": "time stop"})
        except Exception as e:
            print("  price failed:", e)

new_bots = {w for w, s in bad_hits.items() if len(s) >= 2} - bots
bots |= new_bots
print("New bot wallets:", len(new_bots), "| total:", len(bots))
with open("bots.txt", "w") as f:
    f.write("\n".join(sorted(bots)) + "\n")

for i in range(CHECKS if positions else 0):
    time.sleep(60)
    for pos in positions:
        if pos["done"]: continue
        time.sleep(3)
        try: p = price(pos["addr"])
        except Exception: continue
        chg = (p / pos["entry"] - 1) * 100 if pos["entry"] else 0
        pos["last"], pos["peak"] = chg, max(pos["peak"], chg)
        if chg <= STOP:
            pos["real"] += pos["left"] * chg
            pos["left"], pos["done"], pos["exit"] = 0, True, f"stop min {i+1}"
            continue
        if pos["left"] == 1.0 and chg >= TP1:
            pos["real"] += 0.5 * chg
            pos["left"] = 0.5
        if chg >= TP2:
            pos["real"] += pos["left"] * chg
            pos["left"], pos["done"], pos["exit"] = 0, True, f"3x min {i+1}"

new_file = not os.path.exists("results.csv")
with open("results.csv", "a", newline="") as f:
    w = csv.writer(f)
    if new_file:
        w.writerow(["time_utc", "token", "verdict", "buyers", "trades_per_buyer",
                    "top_pct", "runup_pct", "peak_pct", "net_pct", "exit"])
    for pos in positions:
        if not pos["done"]:
            pos["real"] += pos["left"] * pos["last"]
        net = pos["real"] - COST
        w.writerow([datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"), pos["name"],
                    pos["v"], pos["buyers"], f"{pos['per']:.1f}", f"{pos['top']:.0f}",
                    f"{pos['run']:.0f}", f"{pos['peak']:.0f}", f"{net:.0f}", pos["exit"]])
        notify(f"RESULT {pos['name']}: net {net:+.0f}% | peak {pos['peak']:+.0f}% | {pos['exit']}")

"""Diagnose: which pump.fun tape trades does the Helius rebuild miss, and why?"""
import gzip, glob, json, os, random, sys, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); sys.argv = sys.argv[:1]
import collect_fast as F, collect as C, sniper_tape_backtest as TB
recs = [json.loads(l) for f in sorted(glob.glob("data/fast-*.jsonl.gz")) for l in gzip.open(f, "rt")]
recs = [r for r in recs if r.get("mint") and r.get("trades") and r.get("complete") is not False
        and not r.get("truncated") and len(r["trades"]) >= 15]
random.seed(1)
for r in random.sample(recs, 8):
    mint, t0 = r["mint"], r["t0"]; curve = C.curve_of(mint)
    tape = [x for x in TB.tape(mint, t0 - 5) if x.get("kind") == "swap" and t0 - 2 <= x["blockTimeMs"] / 1000 < t0 + 300]
    tids = {x["txId"] for x in tape}
    txs, done = F.pages(curve, t0 - 2, t0 + 305, 30)
    txs_any, _ = (lambda: (None, None))()
    hsigs = {t["transaction"]["signatures"][0]: t for t in txs}
    print(mint, "tape", len(tids), "helius txs", len(hsigs), "complete", done, "in both", len(tids & set(hsigs)))
    missing = list(tids - set(hsigs))[:3]
    print("  tape-only examples:", missing)
    reasons = collections.Counter()
    for s, tx in hsigs.items():
        if s not in tids: continue
        got = F.trades_from([tx], mint, curve)
        if not got:
            m = tx["meta"]; ks = F.keys(tx); ci = ks.index(curve) if curve in ks else None
            if sum(reasons.values()) < 2:
                print("   FAIL tx", s[:20], "curve idx", ci, "pre", [(b.get("owner"), b["mint"][:6], b["uiTokenAmount"].get("uiAmount")) for b in m.get("preTokenBalances") or []],
                      "post", [(b.get("owner"), b["mint"][:6], b["uiTokenAmount"].get("uiAmount")) for b in m.get("postTokenBalances") or []])
            reasons[("curve in keys" if ci is not None else "curve NOT in keys",
                     "dSOL=0" if ci is not None and m["postBalances"][ci] == m["preBalances"][ci] else "dSOL ok",
                     "tok bal rows %d" % len([b for b in (m.get("postTokenBalances") or []) if b["mint"] == mint]))] += 1
    print("  rebuild failures in shared txs:", dict(reasons))
    got = F.trades_from(txs, mint, curve)
    tb = {x["trader"]["address"] for x in tape if x["side"] == "buy"}; hb = {x[4] for x in got if x[1] == "b"}
    tsol = sum(float(x["valueNative"]) for x in tape if x["side"] == "buy"); hsol = sum(x[2] for x in got if x[1] == "b")
    ttx = collections.Counter(x["txId"] for x in tape); htx = collections.Counter(
        t["transaction"]["signatures"][0] for t in txs for _ in F.trades_from([t], mint, curve))
    diff = [(s[:12], ttx[s], htx.get(s, 0)) for s in ttx if ttx[s] != htx.get(s, 0)][:4]
    print("  per-tx diffs (tape, rebuilt):", diff)
    for s_, _, _ in diff[:1]:
        t = next((t for t in txs if t["transaction"]["signatures"][0].startswith(s_)), None)
        if t:
            m = t["meta"]; ks = F.keys(t)
            print("   tx keys", len(ks), "curve idx", ks.index(curve) if curve in ks else None,
                  "dSOL", (m["postBalances"][ks.index(curve)] - m["preBalances"][ks.index(curve)]) if curve in ks else None,
                  "pre", [(b.get("owner"), b["uiTokenAmount"].get("uiAmount")) for b in m.get("preTokenBalances") or [] if b["mint"] == mint],
                  "post", [(b.get("owner"), b["uiTokenAmount"].get("uiAmount")) for b in m.get("postTokenBalances") or [] if b["mint"] == mint])
    print(f"  MATCH trades tape {len(tape)} rebuilt {len(got)} | buyers tape {len(tb)} rebuilt {len(hb)} overlap {len(tb & hb)} | buy SOL ratio {hsol / tsol if tsol else 0:.3f}")
    # also: does gtfa without status filter return the missing ones?
    res = F.gtfa(curve, t0 - 2, t0 + 305)
    print("  first page size", len(res.get("data") or []), "token", bool(res.get("paginationToken")))
# rev 4

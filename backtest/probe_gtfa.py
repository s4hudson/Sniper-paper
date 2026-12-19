"""Probe: can this Helius key use getTransactionsForAddress, and how much pump.fun data
does one call return? Prints counts, sizes and timing only (no key)."""
import json, os, time, requests
RPC = "https://mainnet.helius-rpc.com/?api-key=" + os.environ["HELIUS_KEY"]
GLOBAL = "4wTV1YmiEkRvAtNtsSGPtUrqRYQMe5SKy2uB4Jjaxnjf"   # pump.fun Global account (read by every trade)
MINT_AUTH = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"
now = int(time.time())
for name, addr, details, win in (("creates", MINT_AUTH, "full", 600), ("all trades", GLOBAL, "full", 60),
                                 ("all trades sigs", GLOBAL, "signatures", 60)):
    body = {"jsonrpc": "2.0", "id": 1, "method": "getTransactionsForAddress",
            "params": [addr, {"transactionDetails": details, "sortOrder": "asc", "limit": 1000,
                              "encoding": "json", "maxSupportedTransactionVersion": 1,
                              "filters": {"blockTime": {"gte": now - 7200 - win, "lt": now - 7200}}}]}
    t = time.time()
    r = requests.post(RPC, json=body, timeout=60)
    dt = time.time() - t
    try:
        j = r.json()
    except Exception:
        print(name, r.status_code, r.text[:200]); continue
    if "error" in j:
        print(name, "ERROR", json.dumps(j["error"])[:300]); continue
    res = j["result"]
    data = res.get("data", res) if isinstance(res, dict) else res
    print(f"{name}: http {r.status_code} {len(r.content)/1e6:.2f} MB in {dt:.1f}s, {len(data)} items in {win}s window, "
          f"keys {list(res)[:5] if isinstance(res, dict) else 'list'}")
    if isinstance(res, dict) and data:
        span = None
        try:
            span = data[-1].get("blockTime", 0) - data[0].get("blockTime", 0)
        except Exception:
            pass
        print(f"   time span of these items: {span}s; paginationToken: {bool(res.get('paginationToken'))}")

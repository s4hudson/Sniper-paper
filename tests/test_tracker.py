"""Tests for Tracker.py. Run: python -m pytest -q

No network: requests.get/post are replaced by a fake GeckoTerminal/Helius, and Tracker's
`time` module by a fake clock, so a full 15-minute run takes milliseconds.
"""
import csv, importlib, json, os, re, sys, types
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


class Clock:
    def __init__(self, t=1_800_000_000.0):
        self.t = t
        self.hooks = []          # callables run on every sleep (to move prices over time)

    def time(self):
        return self.t

    def sleep(self, s):
        self.t += s
        for h in self.hooks:
            h(self.t)


class Resp:
    def __init__(self, code=200, body=None, headers=None):
        self.status_code, self._body, self.headers = code, body or {}, headers or {}

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise Exception(f"HTTP {self.status_code}")


class FakeGT:
    """Minimal GeckoTerminal: new_pools, pools/{a}, pools/{a}/trades, pools/multi/..."""
    def __init__(self):
        self.pools = {}          # addr -> dict(name, mint, price, mc_sol, trades, quote)
        self.fail = {}           # url substring -> list of status codes to return first
        self.calls = []

    def add(self, addr, name="TOK / SOL", mint=None, price=1.0, mc_sol=40, buyers=40,
            sells=0.0, quote="So11111111111111111111111111111111111111112", wallets=None):
        wp = wallets if wallets is not None else addr
        trades = [{"attributes": {"kind": "buy", "volume_in_usd": 10, "tx_from_address": f"{wp}w{i}",
                                  "block_timestamp": f"2026-01-01T00:00:{i:02d}Z"}} for i in range(buyers)]
        if sells:
            trades.append({"attributes": {"kind": "sell", "volume_in_usd": sells,
                                          "tx_from_address": "seller"}})
        self.pools[addr] = dict(name=name, mint=mint or addr + "mint", price=price,
                                mc_sol=mc_sol, trades=trades, quote=quote)

    def attrs(self, addr):
        p = self.pools[addr]
        return {"address": addr, "name": p["name"], "base_token_price_usd": str(p["price"]),
                "quote_token_price_usd": "100", "fdv_usd": str(p["mc_sol"] * 100),
                "pool_created_at": "2026-01-01T00:00:00Z"}

    def get(self, url, headers=None, timeout=None):
        self.calls.append(url)
        for k, codes in self.fail.items():
            if k in url and codes:
                return Resp(codes.pop(0))
        if "/new_pools" in url:
            data = [{"attributes": self.attrs(a),
                     "relationships": {"dex": {"data": {"id": "pump-fun"}},
                                       "quote_token": {"data": {"id": "solana_" + p["quote"]}},
                                       "base_token": {"data": {"id": "solana_" + p["mint"]}}}}
                    for a, p in self.pools.items()]
            return Resp(200, {"data": data})
        m = re.search(r"/pools/multi/(.+)$", url)
        if m:
            return Resp(200, {"data": [{"attributes": self.attrs(a)}
                                       for a in m.group(1).split(",") if a in self.pools]})
        m = re.search(r"/pools/([^/]+)/trades$", url)
        if m:
            return Resp(200, {"data": self.pools[m.group(1)]["trades"]})
        m = re.search(r"/pools/([^/]+)$", url)
        if m:
            return Resp(200, {"data": {"attributes": self.attrs(m.group(1))}})
        return Resp(404)

    def post(self, url, json=None, data=None, timeout=None):
        return Resp(200, {"result": None})


@pytest.fixture
def T(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("HELIUS_KEY", raising=False)
    monkeypatch.delenv("NTFY_TOPIC", raising=False)
    import Tracker
    importlib.reload(Tracker)
    clock, gt = Clock(), FakeGT()
    Tracker.time = types.SimpleNamespace(time=clock.time, sleep=clock.sleep)
    Tracker.T0 = clock.t
    monkeypatch.setattr(Tracker.requests, "get", gt.get)
    monkeypatch.setattr(Tracker.requests, "post", gt.post)
    Tracker.clock, Tracker.gt = clock, gt
    return Tracker


def rows():
    with open("results.csv", newline="") as f:
        return list(csv.DictReader(f))


# ---------- unit: exit math ----------
def pos(T, **kw):
    return T.new_position(v="PASS", name="X", addr="a", entry=1.0, mc=40, buyers=30, per=1,
                          top=5, run=0, fresh="", ins="clean", pool="a", mint="m", age=60,
                          src="chain", t_entry=0, **kw)


def test_stop_closes_full_position(T):
    p = pos(T)
    T.apply_price(p, 0.6, 30)
    assert p["done"] and p["exit"] == "stop 30s" and p["real"] == pytest.approx(-40)


def test_tp1_sells_half_then_time_stop(T):
    p = pos(T)
    T.apply_price(p, 2.2, 10)            # +120%: half sold
    assert not p["done"] and p["left"] == 0.5 and p["real"] == pytest.approx(60)
    T.apply_price(p, 1.5, 20)            # +50%
    T.finish(p, 600)
    assert p["real"] == pytest.approx(60 + 25) and p["exit"] == "time stop"


def test_tp1_and_tp2_same_tick_books_full_move(T):
    p = pos(T)
    T.apply_price(p, 3.5, 5)
    assert p["done"] and p["real"] == pytest.approx(250)


def test_stop_after_tp1_only_closes_remaining_half(T):
    p = pos(T)
    T.apply_price(p, 2.0, 5)             # +100%: half at +100
    T.apply_price(p, 0.5, 9)             # -50%: rest stopped
    assert p["real"] == pytest.approx(50 - 25)


def test_finish_with_no_read_is_marked(T):
    p = pos(T)
    T.finish(p, 600)
    assert p["exit"] == "no price read" and p["real"] == 0


def test_onchain_flat_price_is_kept_not_stale(T):
    p = pos(T)
    T.apply_price(p, 1.0, 5)
    T.finish(p, 600)
    assert p["exit"] == "time stop"


def test_gt_flat_price_is_stale(T):
    p = pos(T, )
    p["src"] = "gt"
    T.apply_price(p, 1.0, 5)
    T.finish(p, 600)
    assert p["exit"] == "stale price"


# ---------- unit: vetting, safety helpers ----------
def mk_trades(n, usd=10, sells=0):
    t = [{"attributes": {"kind": "buy", "volume_in_usd": usd, "tx_from_address": f"w{i}"}} for i in range(n)]
    if sells:
        t.append({"attributes": {"kind": "sell", "volume_in_usd": sells, "tx_from_address": "s"}})
    return t


def test_vet_verdicts(T):
    assert T.vet(mk_trades(30), set())["verdict"] == "PASS"
    assert T.vet(mk_trades(18), set())["verdict"] == "WATCH"
    assert T.vet(mk_trades(10), set())["verdict"] == "SKIP"
    d = T.vet(mk_trades(30, sells=290), set())
    assert d["verdict"] == "SKIP" and "dumped" in d["flags"] and d["suspicious"]
    assert T.vet(mk_trades(30), {f"w{i}" for i in range(10)})["verdict"] == "SKIP"


def test_vet_empty(T):
    d = T.vet([], set())
    assert d["verdict"] == "SKIP" and d["buyers"] == 0


def test_safe_cell_blocks_formulas(T):
    assert T.safe_cell("=HYPERLINK(1)") == "'=HYPERLINK(1)"
    assert T.safe_cell("@x") == "'@x" and T.safe_cell("-12") == "-12" and T.safe_cell("PEPE") == "PEPE"


def test_scrub_and_rpc_errors_never_contain_key(T, monkeypatch):
    T.HKEY = "SECRETKEY123"
    T.RPC = "https://x/?api-key=SECRETKEY123"
    assert "SECRETKEY123" not in T.scrub("url: /?api-key=SECRETKEY123")

    def boom(url, json=None, timeout=None):
        raise T.requests.ConnectionError(f"Max retries exceeded with url: {url}")
    monkeypatch.setattr(T.requests, "post", boom)
    with pytest.raises(Exception) as e:
        T.rpc("getMultipleAccounts", [])
    assert "SECRETKEY123" not in str(e.value) and "SECRETKEY123" not in repr(e.value)


def test_paper_only_and_no_execution_code(T):
    assert T.PAPER_ONLY is True
    src = open(os.path.join(ROOT, "Tracker.py")).read()
    for banned in ("sendTransaction", "sendRawTransaction", "Keypair", "solders", "private_key",
                   "signTransaction", "jup.ag", "/swap", "swapTransaction"):
        assert banned not in src, banned


# ---------- failure handling ----------
def test_get_retries_429_and_5xx_then_succeeds(T):
    T.gt.add("p1")
    T.gt.fail["/pools/p1"] = [429, 502]
    assert T.get(T.BASE + "/pools/p1")["data"]["attributes"]["address"] == "p1"


def test_get_raises_after_max_tries(T):
    T.gt.add("p1")
    T.gt.fail["/pools/p1"] = [500] * 9
    with pytest.raises(Exception):
        T.get(T.BASE + "/pools/p1", tries=3)


def test_get_network_error_retried(T, monkeypatch):
    n = {"i": 0}

    def flaky(url, headers=None, timeout=None):
        n["i"] += 1
        if n["i"] < 3:
            raise T.requests.ConnectionError("down")
        return Resp(200, {"ok": 1})
    monkeypatch.setattr(T.requests, "get", flaky)
    assert T.get("u") == {"ok": 1}


def test_prices_multi_failure_returns_empty_not_crash(T):
    T.gt.add("p1")
    T.gt.fail["/pools/multi"] = [500, 500]
    assert T.prices_multi(["p1"]) == {}


def test_insider_check_failure_marks_unchecked(T, monkeypatch):
    def down(*a, **k):
        raise Exception("rpc down")
    monkeypatch.setattr(T, "rpc", down)
    flags, fresh, ok = T.insider_check("mint", ["w1"])
    assert flags == [] and ok is False


# ---------- end to end ----------
def test_end_to_end_run_writes_row_and_cleans_up(T):
    T.gt.add("good", name="GOOD / SOL", price=1.0)
    T.gt.add("thin", name="THIN / SOL", buyers=5)                       # SKIP
    T.gt.add("usdc", name="X / USDC", quote="EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")
    T.gt.add("grad", name="GRAD / SOL", mc_sol=390)                     # near graduation
    T.clock.hooks.append(lambda t: T.gt.pools["good"].update(
        price=1.0 + (t - T.T0 - 200) / 600 if t - T.T0 > 200 else 1.0))
    T.main()
    r = rows()
    assert [x["token"] for x in r] == ["GOOD / SOL"]
    assert r[0]["verdict"] == "PASS" and r[0]["price_src"] == "gt"
    assert int(r[0]["hold_s"]) >= 590 and r[0]["exit"] == "time stop"
    assert not os.path.exists("open_positions.json")


def test_second_run_does_not_trade_same_token_again(T):
    T.gt.add("good", name="GOOD / SOL")
    T.clock.hooks.append(lambda t: T.gt.pools["good"].update(price=1 + (t % 7) / 100))
    T.main()
    n = len(rows())
    T.T0 = T.clock.t
    T.main()
    assert len(rows()) == n == 1


def test_crash_during_vetting_is_not_booked_as_stop(T):
    """Regression for audit C1: A crashes while B is vetted. A must be entered after vetting
    at the post-crash price, not booked as a -70% 'stop' from before entry."""
    T.gt.add("a", name="A / SOL", price=1.0)
    T.gt.add("b", name="B / SOL", price=1.0)
    start = T.clock.t
    T.clock.hooks.append(lambda t: T.gt.pools["a"].update(price=0.3 if t - start > 190 else 1.0))
    T.clock.hooks.append(lambda t: T.gt.pools["b"].update(price=1 + ((t // 20) % 3) / 100))
    T.main()
    a = [x for x in rows() if x["token"] == "A / SOL"][0]
    assert not a["exit"].startswith("stop") and float(a["net_pct"]) > -35


def test_killed_run_is_recovered_next_run(T, monkeypatch):
    T.gt.add("good", name="GOOD / SOL")
    T.clock.hooks.append(lambda t: T.gt.pools["good"].update(price=1 + (t % 5) / 100))
    real = T.prices_multi
    calls = {"n": 0}

    def dies(addrs):
        calls["n"] += 1
        if calls["n"] > 3:
            raise KeyboardInterrupt  # simulates the job being killed mid-hold
        return real(addrs)
    monkeypatch.setattr(T, "prices_multi", dies)
    with pytest.raises(KeyboardInterrupt):
        T.main()
    assert os.path.exists("open_positions.json") and rows() == []
    monkeypatch.setattr(T, "prices_multi", real)
    T.T0 = T.clock.t
    T.main()
    r = rows()
    assert len(r) == 1 and r[0]["exit"] == "lost (run killed)"
    assert not os.path.exists("open_positions.json")


def test_run_budget_cuts_hold_and_still_saves(T):
    T.RUN_BUDGET_SECS = T.WAIT_SECS + 6 + 300 + T.HOLD_SECS  # vetting allowed, hold cut
    T.gt.add("good", name="GOOD / SOL")
    T.clock.hooks.append(lambda t: T.gt.pools["good"].update(price=1 + (t % 5) / 100))
    T.main()
    r = rows()
    assert len(r) == 1 and T.clock.t - T.T0 <= T.RUN_BUDGET_SECS + T.CHECK_SECS + 5


def test_budget_too_small_skips_vetting(T):
    T.RUN_BUDGET_SECS = T.WAIT_SECS + 60
    T.gt.add("good", name="GOOD / SOL")
    T.main()
    assert rows() == []


def test_new_pools_outage_exits_cleanly_without_rows(T):
    T.gt.fail["/new_pools"] = [500] * 10
    with pytest.raises(Exception):
        T.main()
    assert rows() == []


def test_formula_token_name_is_neutralised_in_csv(T):
    T.gt.add("evil", name="=cmd|' /C calc'!A0 / SOL")
    T.clock.hooks.append(lambda t: T.gt.pools["evil"].update(price=1 + (t % 5) / 100))
    T.main()
    assert rows()[0]["token"].startswith("'=")


# ---------- storage ----------
def test_old_header_is_extended_and_rows_kept(T):
    old = T.HEADER[:13]
    with open("results.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(old)
        w.writerow(["2026-12-14 21:41", "seeders / SOL"] + ["1"] * 11)
    T.ensure_results_header()
    r = rows()
    assert list(r[0].keys()) == T.HEADER and r[0]["token"] == "seeders / SOL"


def test_unknown_header_is_refused(T):
    with open("results.csv", "w") as f:
        f.write("a,b,c\n1,2,3\n")
    with pytest.raises(SystemExit):
        T.ensure_results_header()


def test_bot_list_needs_three_distinct_pools(T):
    for a in ("d1", "d2"):                       # same wallets dump in two pools: not enough
        T.gt.add(a, name=a.upper() + " / SOL", sells=10_000, wallets="shared")
    T.main()
    assert not os.path.exists("bots.txt") or "sharedw0" not in open("bots.txt").read()


def test_bot_list_flags_wallet_in_three_dumped_pools(T):
    for a in ("d1", "d2", "d3"):
        T.gt.add(a, name=a.upper() + " / SOL", sells=10_000, wallets="shared")
    T.main()
    assert "sharedw0" in open("bots.txt").read()


# ---------- added after the re-audit (mutation gaps) ----------
def test_closed_row_is_on_disk_before_run_ends(T):
    """H2: a stopped position's row must be written as soon as it closes."""
    T.gt.add("a", name="A / SOL")
    T.gt.add("b", name="B / SOL")
    start, seen = T.clock.t, {}

    def prices(t):
        T.gt.pools["a"]["price"] = 0.5 if t - start > 300 else 1.0     # A stops at ~300s
        T.gt.pools["b"]["price"] = 1 + ((t // 20) % 3) / 100
        if t - start > 500 and os.path.exists("results.csv"):
            seen["rows_mid_run"] = len(rows())
    T.clock.hooks.append(prices)
    T.main()
    assert seen["rows_mid_run"] == 1 and len(rows()) == 2


def test_run_budget_really_binds(T, monkeypatch):
    """Slow APIs between vetting and entry must not push the run past its budget."""
    T.gt.add("good", name="GOOD / SOL")
    T.clock.hooks.append(lambda t: T.gt.pools["good"].update(price=1 + ((t // 20) % 3) / 100))
    real = T.pool_info

    def slow(addr):
        T.clock.sleep(500)            # e.g. GeckoTerminal 429 backoff
        return real(addr)
    monkeypatch.setattr(T, "pool_info", slow)
    T.main()
    r = rows()
    assert len(r) == 1 and r[0]["exit"] == "budget"
    assert int(r[0]["hold_s"]) < T.HOLD_SECS
    assert T.clock.t <= T.T0 + T.RUN_BUDGET_SECS + T.CHECK_SECS


def test_notify_never_sends_key(T, monkeypatch):
    T.HKEY, T.TOPIC = "SECRETKEY123", "topic"
    sent = []
    monkeypatch.setattr(T.requests, "post", lambda url, data=None, timeout=None, **k: sent.append(data) or Resp())
    T.notify("error at /?api-key=SECRETKEY123")
    assert sent and b"SECRETKEY123" not in sent[0]


def test_failed_insider_check_trades_as_unchecked(T, monkeypatch):
    T.HKEY = "k"
    monkeypatch.setattr(T, "insider_check", lambda mint, early: ([], 0, False))
    monkeypatch.setattr(T, "curve_prices", lambda addrs: {})
    T.gt.add("good", name="GOOD / SOL")
    T.clock.hooks.append(lambda t: T.gt.pools["good"].update(price=1 + (t % 5) / 100))
    T.main()
    assert rows()[0]["verdict"] == "UNCHECKED"


def test_recovery_does_not_duplicate_written_row(T):
    T.ensure_results_header()
    p = pos(T)
    p["t_entry"] = T.clock.t
    T.close(p, -40, "stop 30s", T.clock.t)
    T.write_result(p)
    p["done"] = False                       # killed before the saved state was updated
    with open("open_positions.json", "w") as f:
        json.dump([p], f)
    assert T.recover_open() == 0 and len(rows()) == 1


def test_corrupt_open_positions_kept_and_reported(T):
    T.ensure_results_header()
    with open("open_positions.json", "w") as f:
        f.write("{not json")
    assert T.recover_open() == 0
    assert os.path.exists("open_positions.json.corrupt")


def test_all_positions_share_one_entry_time(T):
    T.gt.add("a", name="A / SOL")
    T.gt.add("b", name="B / SOL")
    T.clock.hooks.append(lambda t: [p.update(price=1 + ((t // 20) % 3) / 100) for p in T.gt.pools.values()])
    T.main()
    assert len({r["time_utc"] for r in rows()}) == 1
    assert len({r["hold_s"] for r in rows()}) == 1


# ---------- v7: fill model and risk rules ----------
VS, VT = 32_000_000_000, 1_000_000_000_000_000   # ~32 SOL virtual, 1e15 raw tokens


def test_round_trip_at_unchanged_reserves_costs_only_fees(T):
    p = pos(T)
    T.fill_open(p, (VS, VT))
    T.close(p, 0, "time stop", 10, (VS, VT))
    fee_only = ((1 - T.CURVE_FEE) ** 2 * T.PAPER_SIZE_SOL - T.PRIORITY_FEE_SOL) / (T.PAPER_SIZE_SOL + T.PRIORITY_FEE_SOL) - 1
    assert float(T.fill_net_pct(p)) == pytest.approx(fee_only * 100, abs=0.1)


def test_bigger_size_pays_more_impact_when_price_moved(T):
    def net(size):
        T.PAPER_SIZE_SOL = size
        p = pos(T)
        T.fill_open(p, (VS, VT))
        T.close(p, 50, "x", 10, (VS * 1.22, VT / 1.22))   # price +~49% from other buyers
        return float(T.fill_net_pct(p))
    small, big = net(0.05), net(5.0)
    assert small > big and 30 < small < 50


def test_partial_sell_then_close_sells_everything_once(T):
    p = pos(T)
    T.fill_open(p, (VS, VT))
    T.apply_price(p, 2.1, 5, (VS * 1.45, VT / 1.45))      # TP1: half sold
    assert p["fill"]["held"] == pytest.approx(p["fill"]["tokens"] / 2)
    T.finish(p, 600)
    assert p["fill"]["held"] == pytest.approx(0, abs=1)


def test_gt_position_has_no_fill_model(T):
    p = pos(T)
    p["src"] = "gt"
    T.close(p, 10, "x", 5)
    assert T.fill_net_pct(p) == ""


def write_today(T, nets):
    T.ensure_results_header()
    import datetime as dt
    day = dt.datetime.fromtimestamp(T.clock.t, dt.timezone.utc).strftime("%Y-%m-%d")
    for n in nets:
        r = [""] * len(T.HEADER)
        r[0], r[1], r[8], r[9] = day + " 01:00", "X / SOL", str(n), "time stop"
        T.append_row(r)


def test_risk_rules(T, monkeypatch):
    assert T.risk_check(0) == ""
    assert T.risk_check(2) == "2 open"
    write_today(T, [-10, -10, -10])
    assert T.risk_check(0) == "3 losers in a row"
    write_today(T, [-30])
    assert T.risk_check(0) == "4 trades today"


def test_daily_loss_cap(T):
    write_today(T, [-60])
    assert T.risk_check(0) == "daily loss cap"


def test_kill_switch(T, monkeypatch):
    monkeypatch.setenv("TRACKER_KILL", "1")
    assert T.risk_check(0) == "kill switch"


def test_risk_recorded_not_enforced_by_default(T):
    write_today(T, [-60])
    T.gt.add("good", name="GOOD / SOL")
    T.clock.hooks.append(lambda t: T.gt.pools["good"].update(price=1 + ((t // 20) % 3) / 100))
    T.main()
    r = [x for x in rows() if x["token"] == "GOOD / SOL"]
    assert len(r) == 1 and r[0]["risk_block"] == "daily loss cap"


def test_risk_enforced_blocks_entry(T):
    write_today(T, [-60])
    T.RISK_ENFORCE = True
    T.gt.add("good", name="GOOD / SOL")
    T.main()
    assert [x for x in rows() if x["token"] == "GOOD / SOL"] == []


def test_risk_ignores_rows_it_blocked_and_counts_budget_and_killed(T):
    T.ensure_results_header()
    import datetime as dt
    day = dt.datetime.fromtimestamp(T.clock.t, dt.timezone.utc).strftime("%Y-%m-%d")
    rb = T.HEADER.index("risk_block")

    def add(net, ex, block=""):
        r = [""] * len(T.HEADER)
        r[0], r[1], r[8], r[9], r[rb] = day + " 01:00", "X / SOL", str(net), ex, block
        T.append_row(r)
    for _ in range(5):
        add(-80, "stop", "4 trades today")  # trades that would never have happened
    assert T.risk_check(0) == ""
    add(-100, "lost (run killed)")
    add(-90, "budget")
    assert T.risk_check(0) == ""          # neither counts toward the loss cap
    assert T.risk_check(2) == "4 trades today"  # but both were real entries


def test_lost_row_has_no_fill_value(T):
    p = pos(T)
    p["fill"] = {"sol_in": 0.05, "sol_out": 0.0}
    p["exit"] = "lost (run killed)"
    assert T.fill_net_pct(p) == ""

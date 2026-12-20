import os, sys
os.environ.setdefault("HELIUS_KEY", "test")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "backtest"))
_argv, sys.argv = sys.argv, ["x"]
import sniper_backtest as B  # noqa: E402
sys.argv = _argv


def test_pre_entry_wick_cannot_exit():
    assert B.simulate([[-30, 1, 3.5, 0.1, 1, 0], [30, 1, 1, 1, 1, 0]], 0)[1] == "time stop"


def test_no_candles_in_hold_is_not_a_trade():
    assert B.simulate([[10000, 1, 1, 1, 1, 0]], 0) is None
    assert B.simulate([[-60, 1, 1, 1, 1, 0]], 0) is None


def test_tp_then_3x():
    r = B.simulate([[0, 1, 2.1, 1, 1.5, 0], [60, 1.5, 3.2, 1.4, 3, 0]], 0)
    assert r[0] == 150 and r[1] == "3x"


def _tx(curve, mint, trader, sol_pre, sol_post, tok_pre, tok_post, payer="bot"):
    bal = lambda o, a: {"owner": o, "mint": mint, "uiTokenAmount": {"uiAmount": a}}
    return {"blockTime": 0, "transaction": {"message": {"accountKeys": [payer, curve]}},
            "meta": {"err": None, "fee": 5000, "preBalances": [10**10, sol_pre],
                     "postBalances": [10**9, sol_post],
                     "preTokenBalances": [bal(curve, 1e9), bal(trader, tok_pre)],
                     "postTokenBalances": [bal(curve, 1e9 - (tok_post - tok_pre)), bal(trader, tok_post)]}}


def test_trade_volume_from_curve_not_payer():
    # payer spent 9 SOL (rent, tips, router fees) but only 0.5 SOL reached the curve
    tr = B.trade_from_tx(_tx("C", "M", "W", 3 * 10**9, int(3.5e9), 0, 1000), "M", "C")["attributes"]
    assert tr["kind"] == "buy" and abs(tr["volume_in_usd"] - 0.5) < 1e-9 and tr["tx_from_address"] == "W"
    tr = B.trade_from_tx(_tx("C", "M", "W", int(3.5e9), 3 * 10**9, 1000, 0), "M", "C")["attributes"]
    assert tr["kind"] == "sell"
    assert B.trade_from_tx(_tx("C", "M", "W", 3e9, 3e9, 0, 0), "M", "C") is None


def test_curve_is_derived_from_mint():
    assert B.bonding_curve("DntwyB6kotPm9ixA8Z88Vkh1wa6MvaCv9rJAcftvpump") == \
        "EdLdRokQMZ8xhVH8nRur2gqjfxte6KVuwwz4RD1oSr6J"


def test_shared_vault_is_not_the_trader():
    tx = _tx("C", "M", "W", 3 * 10**9, int(3.5e9), 0, 1000)
    for side in ("preTokenBalances", "postTokenBalances"):
        tx["meta"][side][0]["owner"] = "VAULT"  # tokens held by a vault, not the curve PDA
    assert B.trade_from_tx(tx, "M", "C")["attributes"]["tx_from_address"] == "W"


def test_tape_sim_uses_tracker_exits():
    _a, sys.argv = sys.argv, ["x"]
    import sniper_tape_backtest as TB
    sys.argv = _a
    t0 = 1_000_000
    def tr(dt, side, p, who):
        return {"blockTimeMs": (t0 + dt) * 1000, "blockId": "1", "txIndex": dt, "eventIndex": 0,
                "kind": "swap", "venue": "pump", "side": side, "priceQuote": str(p),
                "valueNative": "0.1", "trader": {"address": who}}
    trs = [tr(i, "buy", 3e-8, f"w{i}") for i in range(1, 31)]        # 30 buyers, even sizes
    trs += [tr(300, "buy", 3e-8, "x"), tr(400, "buy", 9.5e-8, "y")]   # entry 3e-8, then 3.2x
    r = TB.simulate("M", t0, trs, set())
    assert r and r["verdict"] == "PASS" and r["exit"].startswith("3x")
    assert TB.simulate("M", t0, None, set()) is None


def test_replay_roundtrip(tmp_path, monkeypatch):
    import gzip, json
    _a, sys.argv = sys.argv, ["x"]
    import sniper_tape_backtest as TB, collect as C
    sys.argv = _a
    t0 = 1_000_000
    tape = [{"blockTimeMs": (t0 + i) * 1000, "blockId": "1", "txIndex": i, "eventIndex": 0, "kind": "swap",
             "venue": "pump", "side": "buy", "priceQuote": "3e-08", "valueNative": "0.1",
             "trader": {"address": f"w{i}"}} for i in range(1, 31)]
    tape += [dict(tape[0], blockTimeMs=(t0 + 400) * 1000, txIndex=400, priceQuote="9.5e-08",
                  trader={"address": "y"})]
    rec = {"sig": "s", "mint": "M", "t0": t0, "n_early": 30, "trades": [C.compact(x) for x in tape]}
    with gzip.open(tmp_path / "run-x.jsonl.gz", "wt") as f:
        f.write(json.dumps(rec) + "\n")
    import replay as R
    monkeypatch.setattr(R, "DATA", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    R.main()
    rows = list(__import__("csv").DictReader(open(tmp_path / "replay_out.csv")))
    assert len(rows) == 1 and rows[0]["exit"].startswith("3x")


def test_truncated_cache_is_read(tmp_path):
    import gzip, json
    import collect as C
    raw = gzip.compress((json.dumps({"sig": "a", "mint": None}) + "\n" +
                         json.dumps({"sig": "b", "mint": None}) + "\n").encode())
    (tmp_path / "run-t.jsonl.gz").write_bytes(raw[:-12])  # cut off the gzip trailer
    C.DATA = str(tmp_path)
    assert "a" in C.seen_sigs()


def test_fast_trades_from_curve_tx():
    os.environ.setdefault("HELIUS_KEY", "test")
    import collect_fast as F
    tx = _tx("C", "M", "W", 3 * 10**9, int(3.5e9), 0, 1000)
    tx["slot"] = 5
    tx["transaction"]["message"]["accountKeys"] = [{"pubkey": "bot", "signer": True}, {"pubkey": "C"}]
    out = F.trades_from([tx], "M", "C")
    # owner W didn't sign (custodial vault style), so the signer is credited
    assert out and out[0][1] == "b" and abs(out[0][2] - 0.5) < 1e-9 and out[0][4] == "bot"
    tx["transaction"]["message"]["accountKeys"][0] = {"pubkey": "W", "signer": True}
    assert F.trades_from([tx], "M", "C")[0][4] == "W"


def test_candle_path_checks_wick_low_first():
    _a, sys.argv = sys.argv, ["x"]
    import sniper_tape_backtest as TB
    sys.argv = _a
    path = TB.candle_path([[60, 1, 3, 0.5, 2], [0, 9, 9, 9, 9]], 50, 600)
    assert [p for _, p in path] == [1, 0.5, 3, 2]  # candle at 0 ends before entry+... only t>entry kept

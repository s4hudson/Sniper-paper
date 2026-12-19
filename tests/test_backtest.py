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

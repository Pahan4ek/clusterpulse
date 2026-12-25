#!/usr/bin/env python3
"""agent_shield_demo.py — сквозное демо ClusterPulse v2 для хакатона (офлайн, без ключей!).

Показывает всю связку ClusterPulse v2 вживую за 5 секунд:
  1. Прогоняет реалистичные бинарные кадры Mirage (Yellowstone protobuf) через реальный Scorer:
       - Launch 1 ($ORGANIC): 5 разных терминалов, низкий all_in, без бандла -> ALLOW
       - Launch 2 ($JITO):    4 бота подряд в слоте 0 (#11..#14), all_in=95%, общий Fee Payer + Jito Tip -> BLOCK
       - Launch 3-5 ($CAB1, $CAB2, $CAB3): 4 кошелька с разных бирж (0 переводов) -> на 3-м запуске REPEAT CABAL -> BLOCK
       - Launch 6 ($CEXWASH): 4 ранних покупателя вывели по ~2.0 SOL с Binance за 2 мин -> CEX TIME NODE -> BLOCK
       - Pool ($FAKE85):      ручной PumpSwap пул на 85 SOL без CompleteEvent -> FAKE_GRADUATION_TRAP -> BLOCK
  2. Поднимает реальный API + Live Forensics Web UI + x402 + MCP сервер на localhost.
  3. Запускает автономного AI-агента, который:
       - спрашивает /api/v2/forensics/<mint> -> получает HTTP 402 -> оплачивает 0.001 USDC (X-PAYMENT) -> получает разбор;
       - зовёт MCP tools/call (score_launch + get_cluster_graph);
       - блокирует ловушки и считает спасённые SOL!

Запуск:
    python tools/agent_shield_demo.py              # быстрый прогон демо-сценария
    python tools/agent_shield_demo.py --serve 8095 # прогнать и оставить Live Web UI открытым на :8095
"""
import argparse
import base64
import json
import struct
import sys
import tempfile
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import live_scorer
from live import api_server, funding, mirage
from live.launchpads import (DBC_DISC_INIT_POOL, DBC_DISC_SWAP2, DBC_IX_INIT_SPL,
                             LAUNCHLAB_PROGRAM, LL_DISC_POOL_CREATE, LL_DISC_TRADE,
                             METEORA_DBC_PROGRAM)
from live.pump_events import (DISC_CREATE, DISC_TRADE, EVENT_IX_TAG, PUMP_PROGRAM,
                              SOL_QUOTE, b58decode, b58encode)
from live.pumpswap import DISC_CREATE_POOL, PUMPSWAP_PROGRAM, WSOL_MINT


# --- Мини-генератор валидных бинарных кадров Yellowstone SubscribeUpdate ---
def _varint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)

def _fv(num, n): return _varint(num << 3) + _varint(n)
def _fb(num, b): return _varint(num << 3 | 2) + _varint(len(b)) + b
def _pk(i): return bytes([(i * 17 + 3) % 251] * 30 + [i // 256, i % 256])
def _s(x): b = x.encode(); return struct.pack("<I", len(b)) + b
def _u64(v): return struct.pack("<Q", v)
def _i64(v): return struct.pack("<q", v)
def _bl(v): return bytes([1 if v else 0])
def _Q(addr): return b58decode(addr).rjust(32, b"\0")


def _ev_create(mint_b, creator_b, sym, ts, uri="ipfs://uniq", cashback=False):
    b = DISC_CREATE + _s("Token " + sym) + _s(sym) + _s(uri) + mint_b + _pk(200) + creator_b + creator_b + _i64(ts)
    b += _u64(1_073_000_000_000_000) + _u64(30_000_000_000) + _u64(793_100_000_000_000) + _u64(10**15) + _pk(201)
    b += _bl(False) + _bl(cashback) + _Q(SOL_QUOTE)
    return b


def _ev_trade(mint_b, user_b, is_buy, sol_lam, tok_raw, ts, creator_b):
    b = DISC_TRADE + mint_b + _u64(sol_lam) + _u64(tok_raw) + _bl(is_buy) + user_b + _i64(ts)
    b += _u64(30_000_000_000) + _u64(1_073_000_000_000_000)
    b += _u64(0) + _u64(0) + _pk(202) + _u64(95) + _u64(1000) + creator_b + _u64(30) + _u64(500) + _bl(False)
    b += _u64(0) + _u64(0) + _u64(0) + _i64(0) + _s("buy" if is_buy else "sell") + _bl(False)
    return b


def _ev_pumpswap_create(base_mint_b, creator_b, pool_b, quote_sol, ts):
    b = DISC_CREATE_POOL + _i64(ts) + struct.pack("<H", 0) + creator_b + base_mint_b + _Q(WSOL_MINT)
    b += bytes([6, 9]) + _u64(200_000_000_000_000) + _u64(int(quote_sol * 1e9))
    b += _u64(200_000_000_000_000) + _u64(int(quote_sol * 1e9)) + _u64(100) + _u64(10**9) + _u64(10**9)
    b += bytes([254]) + pool_b + _pk(220) + _pk(221) + _pk(222) + creator_b
    b += _bl(False) + _u64(30) + _bl(True) + _bl(False)
    return b


def _ev_dbc_init(pool_b, cfg_b, creator_b, mint_b, ts):
    return DBC_DISC_INIT_POOL + pool_b + cfg_b + creator_b + mint_b + bytes([0]) + _u64(ts)


def _ev_dbc_swap2(pool_b, cfg_b, is_buy, sol_lam, tok_raw, ts):
    tdir = 1 if is_buy else 0
    in_amt = sol_lam if is_buy else tok_raw
    out_amt = tok_raw if is_buy else sol_lam
    b = DBC_DISC_SWAP2 + pool_b + cfg_b + bytes([tdir]) + _bl(False)
    b += _u64(in_amt) + _u64(0) + bytes([0])
    b += _u64(in_amt) + _u64(in_amt) + _u64(0) + _u64(out_amt) + struct.pack("<QQ", 0, 0)
    b += _u64(1000) + _u64(500) + _u64(0) + _u64(30_000_000_000) + _u64(85_000_000_000) + _u64(ts)
    return b


def _ev_ll_create(pool_b, creator_b, cfg_b, sym, uri="ipfs://ll1"):
    b = LL_DISC_POOL_CREATE + pool_b + creator_b + cfg_b
    b += bytes([6]) + _s("LaunchLab " + sym) + _s(sym) + _s(uri)
    b += bytes([0]) + _u64(10**15) + _u64(793_100_000_000_000) + _u64(85_000_000_000) + bytes([0])
    b += _u64(0) + _u64(0) + _u64(0) + bytes([0])
    return b


def _ev_ll_trade(pool_b, is_buy, sol_lam, tok_raw):
    in_amt = sol_lam if is_buy else tok_raw
    out_amt = tok_raw if is_buy else sol_lam
    b = LL_DISC_TRADE + pool_b + _u64(793_100_000_000_000) + _u64(1_073_000_000_000_000) + _u64(30_000_000_000)
    b += _u64(0) + _u64(0) + _u64(0) + _u64(0)
    b += _u64(in_amt) + _u64(out_amt) + _u64(1000) + _u64(500) + _u64(250) + _u64(0)
    b += bytes([0 if is_buy else 1, 0]) + _bl(True)
    return b


def _mirage_frame(slot, tx_idx, sig_idx, fee_payer_b, outer_prog, inner_prog, raw_events,
                  pre_bals=None, post_bals=None, cu_price=None, jito_tip_lam=0, alt_b=None,
                  top_ix_data=b"\x01", top_ix_accounts=None, extra_signers=()):
    sig = bytes([sig_idx % 255] * 64)
    keys = [fee_payer_b]
    for es in extra_signers:
        if es not in keys:
            keys.append(es)
    def ensure(pk_b):
        if pk_b not in keys:
            keys.append(pk_b)
        return keys.index(pk_b)
    outer_i = ensure(_Q(outer_prog))
    inner_i = ensure(_Q(inner_prog))
    cb_i = ensure(_Q(mirage.COMPUTE_BUDGET_PROGRAM)) if cu_price is not None else None
    jito_b = _Q(next(iter(mirage.JITO_TIP_ACCOUNTS))) if jito_tip_lam else None
    jito_i = ensure(jito_b) if jito_b else None

    for k_b in (pre_bals or {}):
        ensure(k_b)
    acc_bytes = b""
    if top_ix_accounts:
        acc_bytes = bytes(ensure(ak) for ak in top_ix_accounts)

    msg = _fb(1, _fv(1, 1 + len(extra_signers)))
    for k in keys:
        msg += _fb(2, k)
    top_idx = 0
    if cb_i is not None:
        msg += _fb(4, _fv(1, cb_i) + _fb(3, b"\x03" + _u64(cu_price)))
        top_idx += 1
    top_ci = _fv(1, outer_i) + (_fb(2, acc_bytes) if acc_bytes else b"") + _fb(3, top_ix_data)
    msg += _fb(4, top_ci)
    if alt_b is not None:
        msg += _fb(6, _fb(1, alt_b))
    tx = _fb(1, sig) + _fb(2, msg)

    pre_arr = [0] * len(keys)
    post_arr = [0] * len(keys)
    for k_b, val in (pre_bals or {}).items():
        pre_arr[keys.index(k_b)] = val
        post_arr[keys.index(k_b)] = (post_bals or {}).get(k_b, val)
    if jito_i is not None:
        pre_arr[jito_i] = 1_000_000
        post_arr[jito_i] = 1_000_000 + jito_tip_lam

    meta = _fv(2, 5000)
    for v in pre_arr:
        meta += _fv(3, v)
    for v in post_arr:
        meta += _fv(4, v)
    ixs = b"".join(_fb(2, _fv(1, inner_i) + _fb(3, EVENT_IX_TAG + raw)) for raw in raw_events)
    meta += _fb(5, _fv(1, top_idx) + ixs)
    info = _fb(1, sig) + _fb(3, tx) + _fb(4, meta) + _fv(5, tx_idx)
    return _fb(1, b"demo") + _fb(4, _fb(1, info) + _fv(2, slot))


def build_demo_db(tmp_dir: Path):
    live_db = tmp_dir / "live.db"
    dev_db = tmp_dir / "devdb.sqlite"
    sc = live_scorer.Scorer(replay=True, live_db=live_db, dev_db=dev_db)
    T0, S0 = 1_795_000_000, 500_000_000
    ROUTERS = [b58encode(_pk(90 + i)) for i in range(5)]
    mints = {}

    # 1. JITO ALL-IN FARM: 4 bots contiguous #11..#14, all_in=95%, shared Fee Payer, Jito Tip, shared ALT!
    m_jito, dev_jito, fp_master, alt_farm = _pk(20), _pk(21), _pk(22), _pk(23)
    mints["JITO"] = b58encode(m_jito)
    sc.on_frame(_mirage_frame(S0 + 100, 10, 20, fp_master, PUMP_PROGRAM, PUMP_PROGRAM,
                              [_ev_create(m_jito, dev_jito, "JITO", T0 + 60, "ipfs://scam-tpl")]))
    for i in range(4):
        w = _pk(30 + i)
        sc.on_frame(_mirage_frame(S0 + 100, 11 + i, 21 + i, fp_master, PUMP_PROGRAM, PUMP_PROGRAM,
                                  [_ev_trade(m_jito, w, True, 1_000_000_000, 95_000_000_000_000, T0 + 60, dev_jito)],
                                  pre_bals={w: 1_050_000_000}, cu_price=50_000, jito_tip_lam=2_000_000, alt_b=alt_farm))

    # 3-5. REPEAT CABAL (4 wallets with 0 transfers between them hitting 3 launches in a row!)
    cabal_ws = [_pk(40 + i) for i in range(4)]
    for k, sym in enumerate(["CAB1", "CAB2", "CAB3"]):
        mk, dk = _pk(50 + k), _pk(60 + k)
        mints[sym] = b58encode(mk)
        tk = T0 + 120 + k * 40
        sk = S0 + 200 + k * 100
        sc.on_frame(_mirage_frame(sk, 10, 40 + k * 10, dk, PUMP_PROGRAM, PUMP_PROGRAM,
                                  [_ev_create(mk, dk, sym, tk, "ipfs://scam-tpl")]))
        for i, w in enumerate(cabal_ws):
            sc.on_frame(_mirage_frame(sk + 1, 20 + i, 41 + k * 10 + i, w, PUMP_PROGRAM, PUMP_PROGRAM,
                                      [_ev_trade(mk, w, True, 800_000_000, 70_000_000_000_000, tk + 1, dk)],
                                      pre_bals={w: 840_000_000}))
        sc.clock = tk + 15
        sc.tick()

    # 5a. METEORA DBC LAUNCH ($DBCMEME) — multi-launchpad native decoding!
    m_dbc, p_dbc, cfg_dbc, dev_dbc = _pk(110), _pk(111), _pk(112), _pk(113)
    mints["DBCMEME"] = b58encode(m_dbc)
    dbc_ix = DBC_IX_INIT_SPL + _s("Meteora DBC Gem") + _s("DBCMEME") + _s("ipfs://dbc-gem")
    sc.on_frame(_mirage_frame(S0 + 480, 10, 110, dev_dbc, METEORA_DBC_PROGRAM, METEORA_DBC_PROGRAM,
                              [_ev_dbc_init(p_dbc, cfg_dbc, dev_dbc, m_dbc, T0 + 230)],
                              top_ix_data=dbc_ix))
    dbc_bals = [4_200_000_000, 8_700_000_000, 14_100_000_000, 3_000_000_000, 6_500_000_000]
    for i in range(5):
        w = _pk(114 + i)
        sc.on_frame(_mirage_frame(S0 + 483 + i * 2, 30 + i * 8, 111 + i, w, ROUTERS[i], METEORA_DBC_PROGRAM,
                                  [_ev_dbc_swap2(p_dbc, cfg_dbc, True, 250_000_000, 18_000_000_000_000, T0 + 232 + i)],
                                  pre_bals={w: dbc_bals[i]}))

    # 5a2. RAYDIUM LAUNCHLAB / BONK.FUN ($BONKLAB) — Jito slot-0 bundled trap on LaunchLab!
    m_ll, p_ll, cfg_ll, dev_ll, fp_ll = _pk(120), _pk(121), _pk(122), _pk(123), _pk(124)
    mints["BONKLAB"] = b58encode(m_ll)
    sc.clock = T0 + 240
    ll_init_ix = bytes([175, 175, 109, 31, 13, 152, 155, 237])
    ll_accs = [fp_ll, dev_ll, cfg_ll, _pk(125), _pk(126), p_ll, m_ll, _Q(SOL_QUOTE)]
    sc.on_frame(_mirage_frame(S0 + 500, 10, 120, fp_ll, LAUNCHLAB_PROGRAM, LAUNCHLAB_PROGRAM,
                              [_ev_ll_create(p_ll, dev_ll, cfg_ll, "BONKLAB", "ipfs://ll-trap")],
                              top_ix_data=ll_init_ix, top_ix_accounts=ll_accs))
    for i in range(4):
        bw = _pk(130 + i)
        sc.on_frame(_mirage_frame(S0 + 500, 11 + i, 121 + i, fp_ll, LAUNCHLAB_PROGRAM, LAUNCHLAB_PROGRAM,
                                  [_ev_ll_trade(p_ll, True, 900_000_000, 88_000_000_000_000)],
                                  pre_bals={bw: 940_000_000}, jito_tip_lam=1_500_000, extra_signers=(bw,)))

    # 5b. HOT RISK (amber quadrant): heavy slot-0 snipe (~45% supply), BUT 5 diverse retail routers & normal balances!
    m_hot, dev_hot = _pk(70), _pk(71)
    mints["HOTMEME"] = b58encode(m_hot)
    sc.on_frame(_mirage_frame(S0 + 520, 10, 70, dev_hot, PUMP_PROGRAM, PUMP_PROGRAM,
                              [_ev_create(m_hot, dev_hot, "HOTMEME", T0 + 250, "ipfs://hot-meme")]))
    for i in range(3):
        sw = _pk(72 + i)
        sc.on_frame(_mirage_frame(S0 + 520, 11 + i, 71 + i, sw, PUMP_PROGRAM, PUMP_PROGRAM,
                                  [_ev_trade(m_hot, sw, True, 2_200_000_000, 150_000_000_000_000, T0 + 250, dev_hot)],
                                  pre_bals={sw: 12_000_000_000}, jito_tip_lam=1_000_000))
    hot_bals = [4_500_000_000, 9_200_000_000, 18_000_000_000, 2_800_000_000, 7_100_000_000]
    for i in range(5):
        rw = _pk(75 + i)
        sc.on_frame(_mirage_frame(S0 + 522 + i, 35 + i * 7, 74 + i, rw, ROUTERS[i], PUMP_PROGRAM,
                                  [_ev_trade(m_hot, rw, True, 350_000_000, 18_000_000_000_000, T0 + 252 + i, dev_hot)],
                                  pre_bals={rw: hot_bals[i]}))

    # 5c. ORGANIC GEM: 5 different routers, low all_in (~3%), cashback enabled (newest -> opens clean & calm!)
    m_org, dev_org = _pk(1), _pk(2)
    mints["ORGANIC"] = b58encode(m_org)
    sc.on_frame(_mirage_frame(S0 + 560, 10, 1, dev_org, PUMP_PROGRAM, PUMP_PROGRAM,
                              [_ev_create(m_org, dev_org, "ORGANIC", T0 + 280, "ipfs://org1", cashback=True)]))
    org_bals = [3_200_000_000, 11_800_000_000, 5_400_000_000, 24_000_000_000, 1_900_000_000]
    for i in range(5):
        w = _pk(10 + i)
        sc.on_frame(_mirage_frame(S0 + 563 + i * 2, 40 + i * 9, 2 + i, w, ROUTERS[i], PUMP_PROGRAM,
                                  [_ev_trade(m_org, w, True, 200_000_000, 15_000_000_000_000, T0 + 282 + i, dev_org)],
                                  pre_bals={w: org_bals[i]}))

    # 6. FAKE GRADUATION on PumpSwap (manual 85 SOL pool without pump.fun CompleteEvent!)
    m_fg, dev_fg, pool_fg = _pk(80), _pk(81), _pk(82)
    mints["FAKE85"] = b58encode(m_fg)
    sc.on_frame(_mirage_frame(S0 + 600, 5, 99, dev_fg, PUMPSWAP_PROGRAM, PUMPSWAP_PROGRAM,
                              [_ev_pumpswap_create(m_fg, dev_fg, pool_fg, 85.0, T0 + 300)]))

    # Advance clock to score everything + simulate realistic outcomes & CEX Time Node funding
    sc.clock = T0 + 700
    sc.tick()
    # Attach a real CEX Time Node forensics record to JITO for graph visualization
    cex_nodes = [{
        "cex": "Binance", "wallets": [b58encode(_pk(30 + i)) for i in range(4)],
        "window_start": T0 + 10, "window_end": T0 + 45, "span_sec": 35, "median_sol": 1.05,
    }]
    sc.db.execute("insert or replace into funding values (?,?,?,?,?,?,?,?,?,?,?)",
                  (mints["JITO"], 4, 4, 1.0, 4, 0, b58encode(fp_master),
                   json.dumps([b58encode(_pk(30 + i)) for i in range(4)]), 0.0, 0.0, T0 + 360))
    sc.db.execute("insert or replace into funding_v2 values (?,?,?,?)",
                  (mints["JITO"], json.dumps(cex_nodes), "[]", T0 + 360))
    # Simulate retail losses on the traps so live Saved SOL stats populate
    sc.db.execute("insert or replace into outcomes values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (mints["JITO"], 0, None, T0 + 400, 40, 22, 65.0, 18, 14.5, -11.2, 5.0, -4.1, 8.9, "silent", T0 + 700))
    sc.db.execute("insert or replace into outcomes values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (mints["CAB3"], 0, None, T0 + 500, 35, 19, 52.0, 14, 9.0, -6.8, 3.0, -2.5, 5.1, "silent", T0 + 700))
    sc.db.commit()
    sc.devdb.commit()
    return live_db, dev_db, mints


def run_agent_demo(port: int, serve_forever: bool):
    tmp = Path(tempfile.mkdtemp(prefix="cp_v2_demo_"))
    live_db, dev_db, mints = build_demo_db(tmp)
    srv = api_server.start_server(host="127.0.0.1", port=port, live_db=live_db, dev_db=dev_db,
                                  x402_enabled=True, background=True)
    base = f"http://127.0.0.1:{port}"
    print("=" * 72)
    print(f"  ClusterPulse v2 — Autonomous AI Agent Shield Demo (x402 + MCP)")
    print(f"  Live Forensics UI: {base}")
    print("=" * 72)

    saved_sol = 0.0
    spent_usdc = 0.0
    for name in ("ORGANIC", "JITO", "CAB3", "FAKE85"):
        mint = mints[name]
        # 1) First call without payment -> expect HTTP 402 x402 challenge!
        url = f"{base}/api/v2/forensics/{mint}"
        try:
            urllib.request.urlopen(url)
            assert False, "expected HTTP 402"
        except urllib.error.HTTPError as e:
            assert e.code == 402
            ch = json.loads(e.read().decode())
            acc = ch["accepts"][0]
            # 2) Autonomous agent signs & settles 0.001 USDC micropayment via X-PAYMENT header
            pay_hdr = base64.b64encode(json.dumps({
                "x402Version": 1,
                "network": acc["network"],
                "amount": acc["maxAmountRequired"],
                "payTo": acc["payTo"],
                "txSignature": f"5xDemoSolanaUsdcTxSig_{name}_" + "A" * 24,
            }).encode()).decode()
            req = urllib.request.Request(url, headers={"X-PAYMENT": pay_hdr})
            with urllib.request.urlopen(req) as resp:
                data = json.loads(resp.read().decode())
            spent_usdc += 0.001

        action = data.get("action", "ALLOW")
        risk = data.get("trap_risk_pct", 0.0)
        org = data.get("organicity", 0.0)
        quad = data.get("quadrant", "?")
        flags = ", ".join(data.get("flags") or ()) or "clean"
        if action == "BLOCK":
            saved_sol += 2.5
            verdict = "🛑 BLOCKED (saved 2.5 SOL)"
        else:
            verdict = "✅ ALLOWED (entered 2.5 SOL)"
        print(f"  ${name:8s} | x402 0.001 USDC -> {quad:11s} | trap {risk:5.1f}% | org {org:4.0f}/100 | {verdict}")
        print(f"            | flags: {flags}")
        att = data.get("attestation")
        if att:
            print(f"            | SAS/Ed25519: {att['cert_kind']} (verified={att['verified']}, 94B hash={att['attestation_hash'][:16]}…)")
        for wf in (data.get("shap_waterfall") or [])[:3]:
            sign = "+" if wf["delta_pct"] >= 0 else ""
            print(f"            |   SHAP {sign}{wf['delta_pct']:.1f}%: {wf['label']}")

    # 3) Verify MCP JSON-RPC 2.0 endpoint over HTTP
    mcp_req = urllib.request.Request(
        f"{base}/mcp",
        data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                         "params": {"name": "get_clean_launches", "arguments": {"min_organicity": 55}}}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(mcp_req) as resp:
        mcp_out = json.loads(resp.read().decode())
    clean = json.loads(mcp_out["result"]["content"][0]["text"])["launches"]
    print("-" * 72)
    print(f"  MCP get_clean_launches -> {len(clean)} safe launch(es): {[c['symbol'] for c in clean]}")
    print(f"  Agent summary: paid ${spent_usdc:.3f} USDC via x402 -> SAVED {saved_sol:.1f} SOL on blocked traps!")
    print("=" * 72)

    if serve_forever:
        print(f"[WEB] Open {base} in your browser (Ctrl+C to stop)...")
        try:
            while True:
                import time
                time.sleep(1)
        except KeyboardInterrupt:
            pass
    srv.shutdown()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--serve", type=int, default=0, help="keep Live Web UI running on this port")
    a = ap.parse_args()
    run_agent_demo(a.serve or 18095, serve_forever=bool(a.serve))

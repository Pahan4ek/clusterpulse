"""Офлайн-тесты ClusterPulse v2: 0-RPC Mirage, CEX Time Nodes, 2-hop, Cabal Graph,
чистый Python TreeSHAP, 2D-скоринг, PumpSwap Fake Graduation, MCP и x402 API.
    python tests/test_v2.py
"""
import base64
import json
import sqlite3
import struct
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from live import api_server, attestation, funding, launchpads, mirage, on_demand, scoring_v2
from live.cabal import CabalGraph, UriTracker, WalletOrganicityCache
from live.devdb import DevDB
from live.launchpads import (DBC_DISC_CURVE_COMPLETE, DBC_DISC_INIT_POOL, DBC_DISC_SWAP2,
                             DBC_IX_INIT_SPL, LAUNCHLAB_PROGRAM, LL_DISC_POOL_CREATE,
                             LL_DISC_TRADE, METEORA_DBC_PROGRAM, LaunchpadPoolRegistry,
                             decode_launchpad_event)
from live.mcp_server import ClusterPulseStore, MCPServer
from live.model import Model
from live.pump_events import (DISC_COMPLETE, DISC_CREATE, DISC_TRADE, EVENT_IX_TAG,
                              PUMP_PROGRAM, SOL_QUOTE, b58decode, b58encode)
from live.pumpswap import (DISC_CREATE_POOL, DISC_WITHDRAW, PUMPSWAP_PROGRAM, WSOL_MINT,
                           FakeGradDetector, decode_pumpswap_event)
import live_scorer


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
def _pk(i): return bytes([(i * 13 + 7) % 251] * 30 + [i // 256, i % 256])
def _s(x): b = x.encode(); return struct.pack("<I", len(b)) + b
def _u64(v): return struct.pack("<Q", v)
def _i64(v): return struct.pack("<q", v)
def _bl(v): return bytes([1 if v else 0])
def _Q(addr): return b58decode(addr).rjust(32, b"\0")


# ==============================================================================
# 1. Pure-Python TreeSHAP exact local accuracy on REAL model/live_model.json
# ==============================================================================
m = Model(ROOT / "model" / "live_model.json")
samples = [
    {"dev_supply": 0.05, "nondev_s0": 0.35, "s2_supply": 0.42, "s0_buyers": 6.0, "multi_tx": 2.0,
     "max_wal_per_tx": 4.0, "dev_prev_30d": None, "dev_prev_grad": None, "dev_grad_rate": None,
     "comp_before": 0.0, "n_wal_10s": 12.0, "net_supply_10s": 0.38},
    {"dev_supply": 0.01, "nondev_s0": 0.01, "s2_supply": 0.02, "s0_buyers": 1.0, "multi_tx": None,
     "max_wal_per_tx": None, "dev_prev_30d": 120.0, "dev_prev_grad": 4.0, "dev_grad_rate": 4 / 120,
     "comp_before": 3.0, "n_wal_10s": 25.0, "net_supply_10s": 0.08},
]
t0 = time.perf_counter()
for feats in samples:
    sh = m.shap_values(feats)
    logit_sum = sh["expected_logit"] + sum(sh["logit_shap"].values())
    prob_sum = sh["base_prob"] + sum(sh["prob_shap"].values())
    assert abs(logit_sum - sh["raw_logit"]) < 1e-8, (logit_sum, sh["raw_logit"])
    assert abs(prob_sum - sh["pred_prob"]) < 1e-9, (prob_sum, sh["pred_prob"])
    assert abs(sh["pred_prob"] - m.predict(feats)) < 1e-12
dt_ms = (time.perf_counter() - t0) * 1000 / len(samples)
print(f"TreeSHAP (real model): ок ({dt_ms:.1f} ms/launch, exact local accuracy < 1e-8)")


# ==============================================================================
# 2. Mirage parse_rich() 0-RPC extraction (packed & unpacked pre_balances, Jito, CU, ALT)
# ==============================================================================
M_B, DEV_B, FP_B, BOT_B, ALT_B = _pk(1), _pk(2), _pk(3), _pk(4), _pk(5)
JITO_ACC = next(iter(mirage.JITO_TIP_ACCOUNTS))
T0 = 1_795_100_000
ev_t = (DISC_TRADE + M_B + _u64(1_000_000_000) + _u64(50_000_000_000_000) + _bl(True) + BOT_B + _i64(T0)
        + _u64(30_000_000_000) + _u64(1_073_000_000_000_000))
keys = [FP_B, BOT_B, _Q(mirage.COMPUTE_BUDGET_PROGRAM), _Q(PUMP_PROGRAM), _Q(JITO_ACC)]
msg = _fb(1, _fv(1, 2)) + b"".join(_fb(2, k) for k in keys)
msg += _fb(4, _fv(1, 2) + _fb(3, b"\x02" + struct.pack("<I", 200_000)))      # SetComputeUnitLimit(200000)
msg += _fb(4, _fv(1, 2) + _fb(3, b"\x03" + _u64(50_000)))                     # SetComputeUnitPrice(50000)
msg += _fb(4, _fv(1, 3) + _fb(3, b"\x01"))
msg += _fb(6, _fb(1, ALT_B))
tx = _fb(1, bytes(range(64))) + _fb(2, msg)
# packed pre_balances & post_balances (proto3 wire_type 2)
pre_packed = b"".join(_varint(x) for x in [5_000_000_000, 1_050_000_000, 0, 0, 100_000])
post_packed = b"".join(_varint(x) for x in [4_995_000_000, 45_000_000, 0, 0, 2_100_000])
meta = (_fv(2, 5000) + _fb(3, pre_packed) + _fb(4, post_packed)
        + _fb(5, _fv(1, 2) + _fb(2, _fv(1, 3) + _fb(3, EVENT_IX_TAG + ev_t))))
info = _fb(1, bytes(range(64))) + _fb(3, tx) + _fb(4, meta) + _fv(5, 11)
fr = _fb(1, b"cp") + _fb(4, _fb(1, info) + _fv(2, 450_000_000))

res_rich = mirage.parse_rich(fr)
assert res_rich[0] == "tx" and res_rich[1] == 450_000_000
tm = res_rich[5]
assert tm["tx_index"] == 11
assert tm["fee_payer"] == b58encode(FP_B)
assert len(tm["signers"]) == 2 and tm["signers"][1] == b58encode(BOT_B)
assert tm["cu_limit"] == 200_000 and tm["cu_price"] == 50_000
assert tm["jito_tip_lamports"] == 2_000_000 and tm["jito_tip_account"] == JITO_ACC
assert tm["alt_tables"] == (b58encode(ALT_B),)
assert tm["pre_balances"][b58encode(BOT_B)] == 1_050_000_000
# обратная совместимость mirage.parse()
res_v1 = mirage.parse(fr)
assert len(res_v1) == 5 and res_v1 == res_rich[:5]
print("Mirage parse_rich (0-RPC): ок")


# ==============================================================================
# 3. CEX Time Nodes (0 extra RPC) + 2-hop transit expansion
# ==============================================================================
BIN = "5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9"
infos_cex = {
    "W1": {"funder": BIN, "lamports": 2_000_000_000, "fund_ts": 10_000, "n_prior": 1},
    "W2": {"funder": BIN, "lamports": 2_020_000_000, "fund_ts": 10_080, "n_prior": 1},
    "W3": {"funder": BIN, "lamports": 1_980_000_000, "fund_ts": 10_150, "n_prior": 2},
    "W4": {"funder": BIN, "lamports": 2_010_000_000, "fund_ts": 10_210, "n_prior": 1},
    "OUT_TIME": {"funder": BIN, "lamports": 2_000_000_000, "fund_ts": 50_000, "n_prior": 1},  # другое окно времени
    "OUT_AMT":  {"funder": BIN, "lamports": 9_500_000_000, "fund_ts": 10_090, "n_prior": 1},  # другая сумма
}
cex_cl = funding.detect_cex_time_nodes(infos_cex, {BIN: "Binance 1"})
assert len(cex_cl) == 1 and cex_cl[0]["cex"] == "Binance"
assert set(cex_cl[0]["wallets"]) == {"W1", "W2", "W3", "W4"}, cex_cl
assert cex_cl[0]["span_sec"] == 210

# 2-hop test: DEV -> TRANSIT -> BUYER_2HOP
def _tx_tr(src, dst, lam):
    return {"meta": {"err": None, "innerInstructions": []},
            "transaction": {"message": {"instructions": [
                {"program": "system", "parsed": {"type": "transfer", "info": {"source": src, "destination": dst, "lamports": lam}}}
            ]}}}

class TwoHopRPC:
    calls = errors = 0
    def sigs(self, addr, before=None, limit=1000):
        return [{"signature": f"s-{addr}", "blockTime": 1000}]
    def tx(self, sig):
        mp = {"s-DEV": ("FDEV", "DEV"), "s-B1": ("TR1", "B1"), "s-TR1": ("DEV", "TR1"),
              "s-B2": ("TR2", "B2"), "s-TR2": ("FDEV", "TR2"), "s-REAL": ("OTHER", "REAL")}
        src, dst = mp.get(sig, (None, None))
        return _tx_tr(src, dst, 1_000_000_000) if src else None

r2 = funding.analyse(TwoHopRPC(), "DEV", {"B1": ("b1", 2.0), "B2": ("b2", 1.5), "REAL": ("b3", 0.5)}, cex={})
assert "B1" in r2["cluster"] and "B2" in r2["cluster"] and "REAL" not in r2["cluster"], r2
assert len(r2["two_hop_links"]) == 2
print("CEX Time Nodes + 2-hop транзит: ок")


# ==============================================================================
# 4. Rolling 7-day Cabal Co-Trading Graph + WalletOrganicityCache + UriTracker
# ==============================================================================
tmp = Path(tempfile.mkdtemp(prefix="cp_v2_test_"))
cdb = sqlite3.connect(tmp / "cabal.db")
cg = CabalGraph(cdb)
cabal_ws = ["W_A", "W_B", "W_C", "W_D"]
# Запуск 1 и 2 — накапливаем память
c1 = cg.check_launch(cabal_ws, T0)
assert not c1["is_repeat_cabal"]
cg.record_launch("MINT1", T0, cabal_ws)
c2 = cg.check_launch(cabal_ws, T0 + 300)
assert not c2["is_repeat_cabal"]
cg.record_launch("MINT2", T0 + 300, cabal_ws)
# Запуск 3 — мгновенно срабатывает REPEAT CABAL!
c3 = cg.check_launch(cabal_ws, T0 + 600)
assert c3["is_repeat_cabal"] and c3["max_co_launches"] == 3 and len(c3["cabal_wallets"]) == 4, c3
cdb.commit()
# Перезагрузка из SQLite сохраняет повторы
cg2 = CabalGraph(cdb)
c3_reloaded = cg2.check_launch(cabal_ws, T0 + 900)
assert c3_reloaded["is_repeat_cabal"] and c3_reloaded["max_co_launches"] == 3

ut = UriTracker()
assert ut.add_and_count("ipfs://same", "D1", T0) == 0
assert ut.add_and_count("ipfs://same", "D2", T0 + 10) == 1
assert ut.add_and_count("ipfs://same", "D3", T0 + 20) == 2

wc = WalletOrganicityCache()
for k in range(3):
    wc.record_outcome({"ORG1": [10, 20, 1.0, 1.2], "SNIP1": [0, 0, 1.0, 2.5]}, "DEV", cluster_wallets={"SNIP1"})
org_s, snp_s, kn = wc.score_buyers(["ORG1", "SNIP1"])
assert org_s == 0.5 and snp_s == 0.5 and kn == 2
print("Cabal Co-Trading Graph + OrganicityCache + UriTracker: ок")


# ==============================================================================
# 5. PumpSwap Fake Graduation + AMM LP Drain (official pump_amm.json layout)
# ==============================================================================
M_FAKE, M_LEGIT, CREATOR_PS, POOL_FAKE, POOL_LEGIT = _pk(60), _pk(61), _pk(62), _pk(63), _pk(64)
def mk_create_pool(base_m, pool_a, sol_amt, ts):
    b = DISC_CREATE_POOL + _i64(ts) + struct.pack("<H", 0) + CREATOR_PS + base_m + _Q(WSOL_MINT)
    b += bytes([6, 9]) + _u64(200_000_000_000_000) + _u64(int(sol_amt * 1e9))
    b += _u64(200_000_000_000_000) + _u64(int(sol_amt * 1e9)) + _u64(100) + _u64(10**9) + _u64(10**9)
    b += bytes([254]) + pool_a + _pk(70) + _pk(71) + _pk(72) + CREATOR_PS + _bl(False) + _u64(30) + _bl(True) + _bl(False)
    return b

def mk_withdraw(pool_a, lp_in, lp_sup, quote_out_sol, rem_sol, ts):
    return (DISC_WITHDRAW + _i64(ts) + _u64(lp_in) + _u64(0) + _u64(0) + _u64(0) + _u64(0)
            + _u64(10**12) + _u64(int(rem_sol * 1e9)) + _u64(10**12) + _u64(int(quote_out_sol * 1e9))
            + _u64(lp_sup) + pool_a + CREATOR_PS + _pk(71) + _pk(72) + _pk(73))

ev_cp_fake = decode_pumpswap_event(mk_create_pool(M_FAKE, POOL_FAKE, 85.0, T0))
assert ev_cp_fake["kind"] == "create_pool" and ev_cp_fake["base_mint"] == b58encode(M_FAKE)
fg = FakeGradDetector()
a_fake = fg.on_create_pool(ev_cp_fake, 100, "sig_fg")
assert a_fake is not None and a_fake["kind"] == "FAKE_GRADUATION_TRAP" and a_fake["severity"] == "critical"

fg.mark_legit_graduation(b58encode(M_LEGIT))
ev_cp_legit = decode_pumpswap_event(mk_create_pool(M_LEGIT, POOL_LEGIT, 85.0, T0 + 10))
assert fg.on_create_pool(ev_cp_legit, 101, "sig_ok") is None  # легитимная выпускница -> нет ложного алерта!

ev_wd = decode_pumpswap_event(mk_withdraw(POOL_FAKE, 950_000_000, 1_000_000_000, 81.0, 4.0, T0 + 120))
a_wd = fg.on_withdraw(ev_wd, 200, "sig_wd")
assert a_wd is not None and a_wd["kind"] == "AMM_LP_DRAIN" and a_wd["was_fake_grad"] is True
print("PumpSwap Fake Graduation + AMM LP Drain: ок")


# ==============================================================================
# 6. Full End-to-End: Scorer + 2D Score + API Server + x402 (402 -> 200) + MCP
# ==============================================================================
sys.path.insert(0, str(ROOT / "tools"))
import agent_shield_demo as demo

live_db, dev_db, mints = demo.build_demo_db(tmp)
store = ClusterPulseStore(live_db=live_db, dev_db=dev_db)

s_org = store.score_launch(mints["ORGANIC"])
s_jito = store.score_launch(mints["JITO"])
s_cab3 = store.score_launch(mints["CAB3"])
s_fg = store.score_launch(mints["FAKE85"])

assert s_org["quadrant"] == "ORGANIC" and s_org["action"] == "ALLOW" and s_org["organicity"] >= 65, s_org
assert s_jito["quadrant"] == "LETHAL_TRAP" and s_jito["action"] == "BLOCK", s_jito
assert "all_in_burners" in s_jito["flags"] and "jito_bundle" in s_jito["flags"] and "copaid_feepayer" in s_jito["flags"], s_jito
assert s_cab3["action"] == "BLOCK" and "repeat_cabal" in s_cab3["flags"], s_cab3
assert s_fg["action"] == "BLOCK" and s_fg["pumpswap_alert"]["kind"] == "FAKE_GRADUATION_TRAP", s_fg

gr_jito = store.get_cluster_graph(mints["JITO"])
assert gr_jito["found"] and len(gr_jito["cex_time_nodes"]) == 1 and gr_jito["dev_cluster_size"] == 4

# MCP JSON-RPC 2.0 tests
mcp = MCPServer(store=store)
assert mcp.handle({"jsonrpc": "2.0", "id": 1, "method": "initialize"})["result"]["serverInfo"]["name"] == "clusterpulse-v2"
assert len(mcp.handle({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})["result"]["tools"]) == 6
r_call = mcp.handle({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                     "params": {"name": "score_launch", "arguments": {"mint": mints["JITO"]}}})
assert json.loads(r_call["result"]["content"][0]["text"])["action"] == "BLOCK"
r_att = mcp.handle({"jsonrpc": "2.0", "id": 4, "method": "tools/call",
                    "params": {"name": "verify_attestation", "arguments": {"mint": mints["ORGANIC"]}}})
att_data = json.loads(r_att["result"]["content"][0]["text"])
assert att_data["found"] and att_data["cert_kind"] == "CLEAN_LAUNCH_CERT" and att_data["verification"]["verified"] is True, att_data

# Cross-verify pure-Python RFC 8032 Ed25519 against cryptography Ed25519 + SPL Memo tx builder!
seed_test = bytes(range(32))
msg_test = b"ClusterPulseV2-Ed25519-CrossCheck"
assert attestation._py_ed25519_pubkey(seed_test) == attestation.ed25519_pubkey(seed_test)
sig_py = attestation._py_ed25519_sign(seed_test, msg_test)
sig_lib = attestation.ed25519_sign(seed_test, msg_test)
assert sig_py == sig_lib, "pure-Python Ed25519 must match cryptography byte-for-byte!"
assert attestation._py_ed25519_verify(attestation.ed25519_pubkey(seed_test), msg_test, sig_lib)
assert attestation.ed25519_verify(attestation._py_ed25519_pubkey(seed_test), msg_test, sig_py)
# Tampered signature fails verification
assert not attestation.ed25519_verify(attestation.ed25519_pubkey(seed_test), msg_test + b"!", sig_lib)
# 94-byte Borsh round-trip + SPL Memo legacy tx build
borsh_raw = bytes.fromhex(att_data["borsh_hex"])
assert len(borsh_raw) == 94 and borsh_raw[:4] == b"CPV2"
dec_att = attestation.decode_attestation_borsh(borsh_raw)
assert dec_att["mint"] == mints["ORGANIC"] and dec_att["cert_kind"] == "CLEAN_LAUNCH_CERT"
memo_tx = attestation.build_memo_tx(seed_test, "11111111111111111111111111111111", "CPV2|test")
assert len(memo_tx) > 100
print("On-chain Attestations (Ed25519 cross-check + 94B Borsh + SPL Memo + Clean Cert): ок")

# HTTP API + Web UI + x402 Gate tests
srv = api_server.start_server(host="127.0.0.1", port=0, live_db=live_db, dev_db=dev_db, x402_enabled=True, background=True)
port = srv.server_address[1]
base = f"http://127.0.0.1:{port}"
try:
    html = urllib.request.urlopen(f"{base}/").read().decode()
    assert "ClusterPulse v2" in html
    launches = json.loads(urllib.request.urlopen(f"{base}/api/launches").read().decode())["launches"]
    assert len(launches) >= 5
    fgs = json.loads(urllib.request.urlopen(f"{base}/api/fake-grads").read().decode())["alerts"]
    assert len(fgs) == 1 and fgs[0]["kind"] == "FAKE_GRADUATION_TRAP"

    # x402 without payment -> 402
    got_402 = False
    try:
        urllib.request.urlopen(f"{base}/api/v2/forensics/{mints['JITO']}")
    except urllib.error.HTTPError as e:
        got_402 = (e.code == 402)
        ch = json.loads(e.read().decode())
        acc = ch["accepts"][0]
    assert got_402 and acc["asset"] == api_server.USDC_SOLANA

    # x402 with valid X-PAYMENT -> 200
    pay = base64.b64encode(json.dumps({
        "x402Version": 1, "network": acc["network"], "amount": acc["maxAmountRequired"],
        "payTo": acc["payTo"], "txSignature": "TestSigSolanaUsdc1234567890ABCDEF",
    }).encode()).decode()
    req = urllib.request.Request(f"{base}/api/v2/forensics/{mints['JITO']}", headers={"X-PAYMENT": pay})
    paid_res = json.loads(urllib.request.urlopen(req).read().decode())
    assert paid_res["x402_settled"] is True and paid_res["action"] == "BLOCK"

    st = json.loads(urllib.request.urlopen(f"{base}/api/stats").read().decode())
    assert st["x402"]["paid_calls"] == 1 and st["x402"]["blocked_402"] == 1 and st["saved_sol_est"] > 0
    assert st["attestations"] >= 5 and st["clean_certs"] >= 1
    cert_http = json.loads(urllib.request.urlopen(f"{base}/api/v2/certificate/{mints['ORGANIC']}").read().decode())
    assert cert_http["cert_kind"] == "CLEAN_LAUNCH_CERT" and cert_http["verification"]["verified"] is True
    atts_http = json.loads(urllib.request.urlopen(f"{base}/api/v2/attestations").read().decode())["attestations"]
    assert len(atts_http) >= 5
finally:
    srv.shutdown()

print("End-to-End Scorer + 2D Score + Web UI + MCP + x402: ок")

# ==============================================================================
# 7. Multi-Launchpad Decoders (Meteora DBC + Raydium LaunchLab / Bonk.fun)
# ==============================================================================
# Verify demo DB already decoded DBCMEME (meteora_dbc) and BONKLAB (launchlab) end-to-end!
s_dbc = store.score_launch(mints["DBCMEME"])
s_ll = store.score_launch(mints["BONKLAB"])
assert s_dbc["found"] and s_dbc["launchpad"] == "meteora_dbc" and s_dbc["action"] == "ALLOW", s_dbc
assert s_ll["found"] and s_ll["launchpad"] == "launchlab" and s_ll["action"] == "BLOCK", s_ll
assert "jito_bundle" in s_ll["flags"] and "all_in_burners" in s_ll["flags"], s_ll

# Direct unit tests for Meteora DBC EvtCurveComplete + LaunchLab PoolStatus=Migrate
reg = LaunchpadPoolRegistry()
dbc_p, dbc_cfg, dbc_cr, dbc_m = _pk(150), _pk(151), _pk(152), _pk(153)
dbc_init_raw = DBC_DISC_INIT_POOL + dbc_p + dbc_cfg + dbc_cr + dbc_m + bytes([0]) + _u64(T0)
dbc_ix_data = DBC_IX_INIT_SPL + _s("Test DBC") + _s("TDBC") + _s("ipfs://tdbc")
ev_dbc_c = decode_launchpad_event(METEORA_DBC_PROGRAM, dbc_init_raw, top_data=dbc_ix_data)
assert ev_dbc_c["kind"] == "create" and ev_dbc_c["symbol"] == "TDBC" and ev_dbc_c["mint"] == b58encode(dbc_m)
assert len(reg.resolve(ev_dbc_c)) == 1
dbc_comp_raw = DBC_DISC_CURVE_COMPLETE + dbc_p + dbc_cfg + _u64(0) + _u64(85_000_000_000)
ev_dbc_done = decode_launchpad_event(METEORA_DBC_PROGRAM, dbc_comp_raw, fallback_ts=T0 + 90)
res_done = reg.resolve(ev_dbc_done)
assert len(res_done) == 1 and res_done[0]["kind"] == "complete" and res_done[0]["mint"] == b58encode(dbc_m)

ll_p, ll_cr, ll_cfg, ll_m = _pk(160), _pk(161), _pk(162), _pk(163)
ll_c_raw = (LL_DISC_POOL_CREATE + ll_p + ll_cr + ll_cfg + bytes([6]) + _s("Bonk Test") + _s("BTEST") + _s("ipfs://b")
            + bytes([0]) + _u64(10**15) + _u64(793_100_000_000_000) + _u64(85_000_000_000) + bytes([0])
            + _u64(0) + _u64(0) + _u64(0) + bytes([0]))
ll_accs = tuple(b58encode(x) for x in [_pk(164), ll_cr, ll_cfg, _pk(165), _pk(166), ll_p, ll_m, _Q(SOL_QUOTE)])
ev_ll_c = decode_launchpad_event(LAUNCHLAB_PROGRAM, ll_c_raw,
                                 top_data=bytes([175, 175, 109, 31, 13, 152, 155, 237]),
                                 top_accounts=ll_accs, fallback_ts=T0)
assert ev_ll_c["kind"] == "create" and ev_ll_c["symbol"] == "BTEST" and ev_ll_c["mint"] == b58encode(ll_m)
assert len(reg.resolve(ev_ll_c)) == 1
ll_tr_raw = (LL_DISC_TRADE + ll_p + _u64(0) + _u64(10**15) + _u64(30_000_000_000) + _u64(0) * 4
             + _u64(1_000_000_000) + _u64(50_000_000_000) + _u64(0) * 4 + bytes([0, 1]) + _bl(True))
ev_ll_tr = decode_launchpad_event(LAUNCHLAB_PROGRAM, ll_tr_raw, fallback_ts=T0 + 5)
res_ll_tr = reg.resolve(ev_ll_tr, tx_meta={"signers": (b58encode(_pk(167)),)})
assert len(res_ll_tr) == 2 and res_ll_tr[0]["kind"] == "trade" and res_ll_tr[1]["kind"] == "complete"
print("Multi-Launchpad (Meteora DBC + Raydium LaunchLab): ок")

# ==============================================================================
# 8. On-Demand Live Token Scanner (offline mocked HTTP -> full 2D + DB + Attestation)
# ==============================================================================
FAKE_LIVE_MINT = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"
assert on_demand.is_valid_solana_mint(FAKE_LIVE_MINT)
assert not on_demand.is_valid_solana_mint("not-a-valid-mint")

def _mock_fetcher(url):
    if "rugcheck.xyz" in url:
        return {
            "mint": FAKE_LIVE_MINT,
            "creator": "9AhKqLR67hwapvG8SA2JFXaCshXc9nALJjpKaHZrsbkw",
            "score_normalised": 68,
            "rugged": False,
            "totalHolders": 32,
            "totalMarketLiquidity": 850.0,
            "graphInsidersDetected": 4,
            "insiderNetworks": [{"size": 4, "wallets": [b58encode(_pk(170 + i)) for i in range(4)]}],
            "token": {"mintAuthority": "MintAuth11111111111111111111111111111111111", "freezeAuthority": None, "decimals": 6},
            "tokenMeta": {"name": "Mock Scam", "symbol": "MSCAM", "mutable": True},
            "topHolders": [
                {"owner": b58encode(_pk(180)), "pct": 38.5, "insider": True},
                {"owner": b58encode(_pk(181)), "pct": 22.0, "insider": False},
            ],
            "markets": [{"lp": {"lpLockedPct": 15.0}}],
            "risks": [{"name": "Single holder ownership", "level": "danger", "value": "38.5%"}],
            "launchpad": "meteora-dbc",
        }
    if "dexscreener.com" in url:
        return {
            "pairs": [{
                "chainId": "solana", "dexId": "meteora", "pairAddress": "PoolAddr1111111111111111111111111111111111",
                "baseToken": {"symbol": "MSCAM", "name": "Mock Scam"},
                "priceUsd": "0.00012", "fdv": 120000, "liquidity": {"usd": 850},
                "txns": {"h1": {"buys": 12, "sells": 9}}, "volume": {"h24": 5400},
            }]
        }
    if "/tokens/" in url and "/pools" in url:
        return {"data": [{"attributes": {"address": "PoolAddr1111111111111111111111111111111111", "fdv_usd": "120000"},
                          "relationships": {"dex": {"data": {"id": "meteora-dbc"}}}}]}
    if "/trades" in url:
        return {"data": [
            {"attributes": {"block_number": 400001, "kind": "buy", "tx_from_address": b58encode(_pk(190 + i)),
                            "from_token_amount": "1.0", "volume_in_usd": "120.0"}}
            for i in range(4)
        ]}
    if "new_pools" in url:
        return {"data": [{"attributes": {"address": "PoolNew111", "name": "NEW / SOL"},
                          "relationships": {"base_token": {"data": {"id": "solana_" + FAKE_LIVE_MINT}},
                                            "dex": {"data": {"id": "pump-fun"}}}}]}
    return None

fresh_pick = on_demand.fetch_fresh_mainnet_mint(fetcher=_mock_fetcher)
assert fresh_pick and fresh_pick["mint"] == FAKE_LIVE_MINT
scan_res = on_demand.scan_token(FAKE_LIVE_MINT, live_db=live_db, lang="ru", force=True, fetcher=_mock_fetcher)
assert scan_res["ok"] and scan_res["action"] == "BLOCK" and scan_res["launchpad"] == "meteora_dbc", scan_res
assert "mint_authority" in scan_res["flags"] and "jito_bundle" in scan_res["flags"], scan_res
assert scan_res["attestation"] and scan_res["attestation"]["verified"] is True
assert len(scan_res["cluster_graph"]["edges"]) >= 4
# Verify persisted cleanly into live_db and readable via ClusterPulseStore + get_cluster_graph!
persisted = store.score_launch(FAKE_LIVE_MINT)
assert persisted["found"] and persisted["scan_mode"] == "on_demand_mainnet" and persisted["action"] == "BLOCK"
persisted_gr = store.get_cluster_graph(FAKE_LIVE_MINT)
assert persisted_gr["found"] and len(persisted_gr["edges"]) >= 4
print("On-Demand Live Scanner (offline mock + DB persist + Attestation): ок")
print("ВСЁ ОК (v2)")

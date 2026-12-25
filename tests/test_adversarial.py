"""Adversarial evasion & defense regression suite for ClusterPulse v2."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from live.cabal import CabalGraph, UriTracker, normalize_uri
from live.model import Model
from live import scoring_v2


def test_cabal_decoy_eviction_blocked():
    """25 fresh '111...' vanity decoys must NOT evict known 'z...' cabal wallets."""
    cg = CabalGraph()
    cabal = ["zCabalA" + "1" * 37, "zCabalB" + "1" * 37, "zCabalC" + "1" * 37]
    # Establish cabal on 2 earlier normal launches
    cg.record_launch("m0", 1_700_000_000, cabal + ["other1", "other2"])
    cg.record_launch("m1", 1_700_000_100, cabal + ["other3", "other4"])
    # Attack launch: attacker floods 25 fresh '111...' decoys before cabal wallets
    decoys = [f"111Decoy{i:02d}" + "1" * 34 for i in range(25)]
    chk = cg.check_launch(decoys + cabal, 1_700_000_200)
    assert chk["is_repeat_cabal"] is True, f"Cabal evicted by decoys: {chk}"
    for w in cabal:
        assert w in chk["cabal_wallets"], f"Missing cabal wallet {w}"


def test_uri_normalization_blocks_cache_busters_and_gateway_swaps():
    ut = UriTracker()
    cid = "QmScamHash12345678901234567890"
    assert normalize_uri(f"https://ipfs.io/ipfs/{cid}?v=1") == f"ipfs:{cid}"
    assert normalize_uri(f"https://gateway.pinata.cloud/ipfs/{cid}#x") == f"ipfs:{cid}"
    assert normalize_uri(f"ipfs://{cid}") == f"ipfs:{cid}"
    assert ut.add_and_count(f"https://ipfs.io/ipfs/{cid}?v=1", "d1", 1000) == 0
    assert ut.add_and_count(f"https://gateway.pinata.cloud/ipfs/{cid}?v=2", "d2", 1010) == 1
    assert ut.add_and_count(f"ipfs://{cid}", "d3", 1020) == 2


def test_different_tokens_stay_different():
    a, b = "https://site.fun/metadata?mint=AAA", "https://site.fun/metadata?mint=BBB"
    assert normalize_uri(a) != normalize_uri(b)
    cid = "Qm" + "a" * 44
    assert normalize_uri(f"ipfs://{cid}/1.json") != normalize_uri(f"ipfs://{cid}/2.json")
    assert normalize_uri(f"https://ipfs.io/ipfs/{cid}/1.json?x=1") == normalize_uri(f"ipfs://{cid}/1.json")
    assert normalize_uri("http://[x") == "http://[x"
    ut = UriTracker()
    assert [ut.add_and_count(f"https://site.fun/metadata?mint={i}", f"d{i}", 1000 + i) for i in range(4)] == [0] * 4


def test_pruned_wallets_leave_memory():
    cg, t = CabalGraph(), 1_700_000_000
    for i in range(200):
        cg.record_launch(f"m{i}", t + i, [f"w{i}_{j}" for j in range(6)])
    late = t + 30 * 86400
    cg.record_launch("late", late, ["x", "y"])
    cg._prune(late - cg.window_sec, late)
    assert set(cg._node_deg) == {"x", "y"} and len(cg.edges) == 1


def test_router_spoofing_cannot_disguise_extreme_bundle_as_organic():
    model = Model(Path(__file__).resolve().parents[1] / "model" / "live_model.json")
    f10 = {
        "dev_supply": 0.18, "nondev_s0": 0.32, "s2_supply": 0.55, "s0_buyers": 6,
        "multi_tx": 1, "max_wal_per_tx": 3, "dev_prev_30d": 0, "dev_prev_grad": 0,
        "dev_grad_rate": 0.0, "comp_before": 0, "n_wal_10s": 14, "net_supply_10s": 0.52,
    }
    spoof_v2 = {
        "n_nondev_buyers_10s": 12, "router_entropy_10s": 0.95, "direct_share_10s": 0.0,
        "all_in_gt85_share": 0.10, "pre_balance_cv": 0.40, "contiguous_s0_run": 1,
        "jito_bundled_s0_buyers": 0, "copaid_ratio": 0.0, "dev_paid_for_others": 0,
        "shared_alt_buyers": 0, "is_repeat_cabal": False, "n_progs_10s": 5, "is_cashback_enabled": True,
    }
    res = scoring_v2.evaluate(model, f10, spoof_v2, compute_shap="always")
    assert res["organicity"] <= 48.0, f"Spoofed organicity too high: {res['organicity']}"
    assert res["quadrant"] == "LETHAL_TRAP", f"Expected LETHAL_TRAP, got {res['quadrant']}"


if __name__ == "__main__":
    test_cabal_decoy_eviction_blocked()
    test_uri_normalization_blocks_cache_busters_and_gateway_swaps()
    test_different_tokens_stay_different()
    test_pruned_wallets_leave_memory()
    test_router_spoofing_cannot_disguise_extreme_bundle_as_organic()
    print("ADVERSARIAL TESTS OK")

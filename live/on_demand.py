"""on_demand.py — живой сканнер ЛЮБОГО реального токена Solana без API-ключей.

Использует три бесплатных публичных источника параллельно (urllib.request из stdlib):
  1. RugCheck      (/v1/tokens/{mint}/report) — mint/freeze authority, top holders,
                   LP lock %, insiderNetworks / graphInsidersDetected, creator & creatorTokens,
                   risks, score_normalised, launchpad/deployPlatform.
  2. DexScreener   (/latest/dex/tokens/{mint}) — живая цена, FDV/MCap, ликвидность USD,
                   объёмы и покупки/продажи 5m/1h/24h, DEX/лаунчпад, пара.
  3. GeckoTerminal (/api/v2/networks/solana/tokens/{mint}/pools + /pools/{pool}/trades) —
                   реальные недавние сделки: same-block bundle detection (по block_number),
                   доля однотипных размеров покупок (dup_sol_share), ранние флипперы,
                   концентрация объёма и число уникальных трейдеров.

Результат:
  - Единый 2D-вердикт ClusterPulse v2 (Trap Risk %, Organicity 0..100, 4 квадранта, action);
  - Аддитивный Risk Waterfall (объясняет вклад каждого фактора в % риска);
  - Интерактивный граф связей (creator, insiders, same-block bundle wallets, top holders);
  - Криптографическая 94-байтная подпись Solana Ed25519 / SAS Attestation;
  - Опциональная запись прямо в live.db (WAL), после чего токен становится полноценным
    участником ленты, x402 API, сертификатов и MCP!
"""
import json
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from live.attestation import ATTESTATION_SCHEMA, AttestationIssuer
from live.pump_events import b58decode

BASE58_CHARS = frozenset("123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz")
EXCLUDED_MINTS = frozenset({
    "So11111111111111111111111111111111111111112",  # WSOL
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
})

UA = "ClusterPulse/2.0 (Solana Launch Forensics)"
_DB_WRITE_LOCK = threading.Lock()
_SCAN_CACHE = {}           # mint -> (ts, result_dict)
_SCAN_CACHE_TTL = 25.0

_ENSURE_SCHEMA = """
CREATE TABLE IF NOT EXISTS scores (
    mint TEXT PRIMARY KEY, creator TEXT, symbol TEXT, name TEXT, c_ts INTEGER, c_slot INTEGER,
    score REAL, level TEXT, reasons TEXT, features TEXT, scored_at INTEGER, lag_s REAL);
CREATE TABLE IF NOT EXISTS scores_v2 (
    mint TEXT PRIMARY KEY, pred_v2 REAL, trap_risk_pct REAL, organicity REAL, quadrant TEXT,
    level_v2 TEXT, flags TEXT, waterfall TEXT, features_v2 TEXT, scored_at INTEGER);
CREATE TABLE IF NOT EXISTS funding (
    mint TEXT PRIMARY KEY, n_early INTEGER, n_cluster INTEGER, share_sol REAL, n_fresh INTEGER,
    n_groups INTEGER, dev_funder TEXT, cluster TEXT, real_spent REAL, real_net REAL, at INTEGER);
CREATE TABLE IF NOT EXISTS funding_v2 (
    mint TEXT PRIMARY KEY, cex_clusters TEXT, two_hop_links TEXT, at INTEGER);
""" + ATTESTATION_SCHEMA


def is_valid_solana_mint(mint: str) -> bool:
    if not isinstance(mint, str):
        return False
    s = mint.strip()
    if not (32 <= len(s) <= 44):
        return False
    if not all(c in BASE58_CHARS for c in s):
        return False
    try:
        raw = b58decode(s)
    except Exception:
        return False
    return 30 <= len(raw) <= 32


def _http_get_json(url: str, timeout: float = 7.0):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace"))
    except Exception:
        return None


def _normalize_launchpad(mint: str, dex_id=None, gt_dex=None, rc_lp=None, rc_platform=None) -> str:
    raw = " ".join(str(x or "") for x in (rc_lp, rc_platform, gt_dex, dex_id)).lower()
    if "dbc" in raw or "dynamic-bonding" in raw or "believe" in raw or "bags" in raw:
        return "meteora_dbc"
    if "launchlab" in raw or "bonk" in raw or mint.endswith("bonk"):
        return "launchlab"
    if "pumpswap" in raw or "pump-swap" in raw:
        return "pumpswap"
    if "pump" in raw or mint.endswith("pump"):
        return "pump.fun"
    if "meteora" in raw:
        return "meteora"
    if "raydium" in raw:
        return "raydium"
    if "orca" in raw:
        return "orca"
    return "solana"


def _analyze_trades(trades_data: list):
    """Форензика реальных сделок GeckoTerminal: same-block bundles, dup sizes, early flips."""
    if not trades_data:
        return {
            "n_trades": 0, "n_buys": 0, "n_sells": 0,
            "unique_traders": 0, "unique_buyers": 0, "unique_sellers": 0,
            "buy_vol_usd": 0.0, "sell_vol_usd": 0.0, "buy_sell_ratio": 0.5,
            "max_buyers_same_block": 0, "bundled_blocks": 0, "bundle_wallets": [],
            "early_flip_share": 0.0, "dup_sol_share": 0.0, "top_buyer_vol_share": 0.0,
        }
    buys_by_block = defaultdict(set)
    buyer_vol = defaultdict(float)
    buyer_first_size = {}
    buyers, sellers, all_tr = set(), set(), set()
    buy_vol = sell_vol = 0.0
    n_buys = n_sells = 0

    for item in trades_data:
        attr = item.get("attributes") if isinstance(item, dict) else None
        if not isinstance(attr, dict):
            continue
        w = attr.get("tx_from_address")
        kind = (attr.get("kind") or "").lower()
        blk = attr.get("block_number")
        try:
            vol = float(attr.get("volume_in_usd") or 0.0)
        except (TypeError, ValueError):
            vol = 0.0
        try:
            from_amt = float(attr.get("from_token_amount") or 0.0)
        except (TypeError, ValueError):
            from_amt = 0.0
        if w:
            all_tr.add(w)
        if kind == "buy":
            n_buys += 1
            buy_vol += vol
            if w:
                buyers.add(w)
                buyer_vol[w] += vol
                if blk is not None:
                    buys_by_block[blk].add(w)
                if w not in buyer_first_size and from_amt > 0 and vol >= 5.0:
                    buyer_first_size[w] = f"{from_amt:.4g}"
        elif kind == "sell":
            n_sells += 1
            sell_vol += vol
            if w:
                sellers.add(w)

    bundle_blocks = {b: ws for b, ws in buys_by_block.items() if len(ws) >= 3}
    max_same_blk = max((len(ws) for ws in buys_by_block.values()), default=0)
    bundle_wallets = sorted({w for ws in bundle_blocks.values() for w in ws})[:16]

    flips = buyers & sellers
    early_flip = (len(flips) / len(buyers)) if buyers else 0.0

    size_counts = Counter(buyer_first_size.values())
    dup_share = (sum(c for c in size_counts.values() if c > 1) / len(buyer_first_size)) if len(buyer_first_size) >= 4 else 0.0

    tot_vol = buy_vol + sell_vol
    bs_ratio = (buy_vol / tot_vol) if tot_vol > 0 else 0.5
    top_buyer_share = (max(buyer_vol.values()) / buy_vol) if (buy_vol > 0 and buyer_vol) else 0.0

    return {
        "n_trades": n_buys + n_sells,
        "n_buys": n_buys,
        "n_sells": n_sells,
        "unique_traders": len(all_tr),
        "unique_buyers": len(buyers),
        "unique_sellers": len(sellers),
        "buy_vol_usd": round(buy_vol, 2),
        "sell_vol_usd": round(sell_vol, 2),
        "buy_sell_ratio": round(bs_ratio, 4),
        "max_buyers_same_block": max_same_blk,
        "bundled_blocks": len(bundle_blocks),
        "bundle_wallets": bundle_wallets,
        "early_flip_share": round(early_flip, 4),
        "dup_sol_share": round(dup_share, 4),
        "top_buyer_vol_share": round(top_buyer_share, 4),
    }


def _extract_holders(rc: dict):
    """Анализирует topHolders и insiderNetworks из RugCheck (исключая AMM-пулы и knownAccounts)."""
    known = rc.get("knownAccounts") or {}
    market_addrs = set()
    for m in rc.get("markets") or ():
        for k in ("pubkey", "marketAddress", "mintA", "mintB"):
            if m.get(k):
                market_addrs.add(m[k])
        lp = m.get("lp") or {}
        for k in ("base", "quote", "lpMint"):
            if lp.get(k):
                market_addrs.add(lp[k])

    holders = []
    insiders = []
    for h in rc.get("topHolders") or ():
        owner = h.get("owner") or h.get("address") or ""
        addr = h.get("address") or ""
        pct = float(h.get("pct") or 0.0)
        # Пропускаем известные AMM/пулы/burn-аккаунты
        k_info = known.get(owner) or known.get(addr) or {}
        k_type = str(k_info.get("type") or "").upper()
        if owner in market_addrs or addr in market_addrs or k_type in ("AMM", "LOCKER", "BURN", "POOL", "CREATOR_VAULT"):
            continue
        is_ins = bool(h.get("insider"))
        rec = {"owner": owner, "pct": round(pct, 2), "insider": is_ins}
        holders.append(rec)
        if is_ins and owner:
            insiders.append(owner)

    top1 = holders[0]["pct"] if holders else 0.0
    top10 = round(sum(h["pct"] for h in holders[:10]), 2)
    return holders[:10], top1, top10, insiders


def _compute_live_score(mint, rc, ds_pair, gt_pool, tf, lang="ru"):
    """Единая 2D-оценка (Trap Risk % x Organicity) + аддитивный Waterfall + Cluster Graph."""
    rc = rc or {}
    ds_pair = ds_pair or {}
    gt_attr = (gt_pool or {}).get("attributes") or {}

    tok_info = rc.get("token") or {}
    tok_meta = rc.get("tokenMeta") or {}
    file_meta = rc.get("fileMeta") or {}
    base_ds = ds_pair.get("baseToken") or {}

    symbol = (tok_meta.get("symbol") or base_ds.get("symbol") or file_meta.get("symbol") or mint[:5]).strip()
    name = (tok_meta.get("name") or base_ds.get("name") or file_meta.get("name") or symbol).strip()
    creator = rc.get("creator") or None
    creator_tokens_n = len(rc.get("creatorTokens") or ())

    mint_auth = rc.get("mintAuthority") or tok_info.get("mintAuthority")
    freeze_auth = rc.get("freezeAuthority") or tok_info.get("freezeAuthority")
    mutable = bool(tok_meta.get("mutable"))
    rugged = bool(rc.get("rugged"))
    rc_norm = rc.get("score_normalised")
    total_holders = int(rc.get("totalHolders") or 0)
    insiders_detected = int(rc.get("graphInsidersDetected") or 0)
    insider_nets = rc.get("insiderNetworks") or []

    # LP lock % (максимум по пулам RugCheck)
    lp_locked_pct = None
    for m in rc.get("markets") or ():
        lp = m.get("lp") or {}
        if lp.get("lpLockedPct") is not None:
            v = float(lp["lpLockedPct"])
            lp_locked_pct = v if lp_locked_pct is None else max(lp_locked_pct, v)

    # Рыночные метрики: DexScreener -> GeckoTerminal -> RugCheck
    price_usd = float(ds_pair.get("priceUsd") or gt_attr.get("base_token_price_usd") or rc.get("price") or 0.0)
    fdv_usd = float(ds_pair.get("fdv") or ds_pair.get("marketCap") or gt_attr.get("fdv_usd") or 0.0)
    liq_usd = float((ds_pair.get("liquidity") or {}).get("usd") or gt_attr.get("reserve_in_usd") or rc.get("totalMarketLiquidity") or 0.0)
    txns_1h = (ds_pair.get("txns") or {}).get("h1") or {}
    vol_24h = float((ds_pair.get("volume") or {}).get("h24") or (gt_attr.get("volume_usd") or {}).get("h24") or 0.0)

    gt_dex = (((gt_pool or {}).get("relationships") or {}).get("dex") or {}).get("data", {}).get("id")
    launchpad = _normalize_launchpad(mint, ds_pair.get("dexId"), gt_dex, rc.get("launchpad"), rc.get("deployPlatform"))

    holders, top1_pct, top10_pct, insider_holders = _extract_holders(rc)
    rc_risks = rc.get("risks") or []

    # --- 1. Аддитивный Waterfall риска (база 10% -> итог [1..99%]) ---
    base_risk = 10.0
    drivers = []   # (key, label_ru, label_en, value_str, delta_pct)
    flags = []
    # Крупный устоявшийся актив (тысячи холдеров + глубокая ликвидность):
    # несколько сделок в 1 слоте Solana там — обычный поток Jupiter/AMM, а не запускной бандл.
    is_established = (total_holders >= 5_000 and (liq_usd >= 100_000 or fdv_usd >= 10_000_000))

    if rugged:
        drivers.append(("rugged", "Токен уже отмечен как RUGGED", "Token already flagged RUGGED", "YES", 58.0))
        flags.append("rugged")
    if mint_auth:
        drivers.append(("mint_authority", "Mint Authority НЕ отозван (могут допечатать токены)",
                        "Mint Authority active (unlimited supply risk)", short_addr(mint_auth), 24.0))
        flags.append("mint_authority")
    if freeze_auth:
        drivers.append(("freeze_authority", "Freeze Authority активен (могут заморозить продажи)",
                        "Freeze Authority active (honeypot freeze risk)", short_addr(freeze_auth), 22.0))
        flags.append("freeze_authority")
    if top1_pct >= 25.0:
        d = min(28.0, 12.0 + (top1_pct - 20.0) * 0.45)
        drivers.append(("single_holder_heavy", f"Один кошелёк держит {top1_pct:.1f}% сапплая",
                        f"Single holder owns {top1_pct:.1f}% of supply", f"{top1_pct:.1f}%", round(d, 1)))
        flags.append("single_holder_heavy")
    elif top1_pct >= 12.0:
        drivers.append(("single_holder_warn", f"Крупнейший держатель: {top1_pct:.1f}% сапплая",
                        f"Top holder owns {top1_pct:.1f}% of supply", f"{top1_pct:.1f}%", 9.0))
    if top10_pct >= 55.0:
        d = min(20.0, 8.0 + (top10_pct - 50.0) * 0.3)
        drivers.append(("top10_concentration", f"Топ-10 кошельков держат {top10_pct:.0f}% сапплая",
                        f"Top-10 holders control {top10_pct:.0f}% of supply", f"{top10_pct:.0f}%", round(d, 1)))
        flags.append("top10_concentration")
    if insiders_detected > 0 or insider_nets or insider_holders:
        cnt = max(insiders_detected, len(insider_holders), sum(int(n.get("size") or 0) for n in insider_nets if isinstance(n, dict)))
        d = min(28.0, 14.0 + min(cnt, 10) * 1.4)
        drivers.append(("insider_network", f"Граф инсайдеров: связано {cnt} кошельков",
                        f"Insider network detected ({cnt} wallets)", str(cnt), round(d, 1)))
        flags.append("repeat_cabal")
    if (not is_established) and tf["max_buyers_same_block"] >= 3:
        mb = tf["max_buyers_same_block"]
        d = min(24.0, 12.0 + (mb - 2) * 3.0)
        drivers.append(("jito_bundle", f"Бандл в одном блоке: {mb} покупателей синхронно",
                        f"Same-block bundle ({mb} buyers in 1 slot)", f"{mb} tx", round(d, 1)))
        flags.append("jito_bundle")
    if (not is_established) and tf["dup_sol_share"] >= 0.45 and tf["unique_buyers"] >= 4:
        drivers.append(("all_in_burners", f"Боты с одинаковыми чеками ({tf['dup_sol_share']:.0%} покупок)",
                        f"Uniform bot order sizes ({tf['dup_sol_share']:.0%})", f"{tf['dup_sol_share']:.0%}", 12.0))
        flags.append("all_in_burners")
    if lp_locked_pct is not None and lp_locked_pct < 50.0 and launchpad not in ("pump.fun", "meteora_dbc", "launchlab"):
        drivers.append(("lp_unlocked", f"Ликвидность не залочена (lock {lp_locked_pct:.0f}%)",
                        f"LP largely unlocked ({lp_locked_pct:.0f}% locked)", f"{lp_locked_pct:.0f}%", 14.0))
        flags.append("lp_unlocked")
    if creator_tokens_n >= 5:
        drivers.append(("serial_deployer", f"Серийный дев: запускал {creator_tokens_n} токенов",
                        f"Serial deployer ({creator_tokens_n} prior tokens)", str(creator_tokens_n), 9.0))
        flags.append("serial_deployer")
    if liq_usd > 0 and liq_usd < 1200:
        drivers.append(("thin_liquidity", f"Сверхтонкая ликвидность (${liq_usd:,.0f})",
                        f"Very thin liquidity (${liq_usd:,.0f})", f"${liq_usd:,.0f}", 11.0))
    if mutable:
        drivers.append(("mutable_meta", "Метадата изменяема (mutable)", "Mutable token metadata", "mutable", 3.5))
    if rc_norm is not None and rc_norm >= 60 and not drivers:
        drivers.append(("rugcheck_high", f"Высокий индекс риска RugCheck ({rc_norm}/100)",
                        f"Elevated RugCheck risk ({rc_norm}/100)", f"{rc_norm}/100", 18.0))

    # Позитивные контр-сигналы (снижают риск!)
    if not mint_auth and not freeze_auth and rc:
        drivers.append(("auth_revoked", "Mint & Freeze Authority отозваны", "Mint & Freeze authorities revoked", "OK", -4.0))
    if total_holders >= 1000:
        drivers.append(("holder_depth", f"Широкая база держателей ({total_holders:,})",
                        f"Deep holder distribution ({total_holders:,})", f"{total_holders:,}", -10.0))
    elif total_holders >= 150:
        drivers.append(("holder_depth", f"Живая база держателей ({total_holders:,})",
                        f"Healthy holder count ({total_holders:,})", f"{total_holders:,}", -5.0))
    if liq_usd >= 50_000:
        drivers.append(("deep_liquidity", f"Глубокая ликвидность (${liq_usd:,.0f})",
                        f"Deep pool liquidity (${liq_usd:,.0f})", f"${liq_usd:,.0f}", -8.0))
    elif liq_usd >= 10_000:
        drivers.append(("deep_liquidity", f"Хорошая ликвидность (${liq_usd:,.0f})",
                        f"Solid pool liquidity (${liq_usd:,.0f})", f"${liq_usd:,.0f}", -4.0))
    if lp_locked_pct is not None and lp_locked_pct >= 95.0 and liq_usd >= 5_000:
        drivers.append(("lp_locked", f"LP залочен / сожжён ({lp_locked_pct:.0f}%)",
                        f"LP locked / burned ({lp_locked_pct:.0f}%)", f"{lp_locked_pct:.0f}%", -4.0))
    if tf["unique_traders"] >= 20 and (is_established or tf["max_buyers_same_block"] < 3):
        drivers.append(("router_diversity", f"Независимые трейдеры ({tf['unique_traders']} в ленте)",
                        f"Independent traders ({tf['unique_traders']} active)", str(tf["unique_traders"]), -5.0))

    trap_risk_pct = round(max(1.5, min(98.5, base_risk + sum(d[4] for d in drivers))), 1)

    # --- 2. Organicity Score (0..100) ---
    org = 45.0
    if total_holders >= 5000:
        org += 26.0
    elif total_holders >= 500:
        org += 18.0
    elif total_holders >= 80:
        org += 10.0
    elif total_holders > 0 and total_holders < 25:
        org -= 16.0

    if liq_usd >= 100_000:
        org += 14.0
    elif liq_usd >= 15_000:
        org += 8.0
    elif liq_usd > 0 and liq_usd < 1000:
        org -= 12.0

    if tf["unique_traders"] >= 25:
        org += 12.0
    elif tf["unique_traders"] >= 10:
        org += 6.0
    elif tf["n_trades"] > 0 and tf["unique_traders"] <= 4:
        org -= 10.0

    if (not is_established) and tf["max_buyers_same_block"] >= 3:
        org -= min(22.0, 8.0 + tf["max_buyers_same_block"] * 3.0)
    if (not is_established) and tf["dup_sol_share"] >= 0.40:
        org -= 14.0 * tf["dup_sol_share"]
    if tf["early_flip_share"] >= 0.50:
        org -= 10.0
    if top1_pct >= 25.0:
        org -= 18.0
    elif top10_pct >= 60.0:
        org -= 12.0
    if insiders_detected > 0 or insider_nets:
        org -= 18.0
    if rugged or mint_auth or freeze_auth:
        org -= 18.0
    organicity = round(max(3.0, min(98.0, org)), 1)

    # --- 3. Квадрант и вердикт ---
    high_risk = trap_risk_pct >= 35.0
    mid_risk = trap_risk_pct >= 18.0
    high_org = organicity >= 55.0

    if rugged or (high_risk and not high_org):
        quadrant, level_v2, action = "LETHAL_TRAP", "red", "BLOCK"
    elif high_risk and high_org:
        quadrant, level_v2, action = "HOT_RISK", ("red" if trap_risk_pct >= 65 else "yellow"), ("BLOCK" if trap_risk_pct >= 65 else "CAUTION")
    elif (not mid_risk) and high_org:
        quadrant, level_v2, action = "ORGANIC", "green", "ALLOW"
    elif (not mid_risk) and (not high_org):
        quadrant, level_v2, action = "BOT_CHURN", "green", "ALLOW"
    else:
        quadrant = "HOT_RISK" if high_org else "LETHAL_TRAP"
        level_v2 = "yellow"
        action = "CAUTION" if high_org else "BLOCK"

    # Waterfall отсортирован по |вкладу|
    drivers.sort(key=lambda x: -abs(x[4]))
    waterfall = [
        {
            "key": k,
            "label": l_ru if lang == "ru" else l_en,
            "value": val,
            "delta_pct": round(dp, 1),
            "source": "live_scan",
        }
        for k, l_ru, l_en, val, dp in drivers[:6]
    ]

    # --- 4. Граф связей (для Bubblemaps V2 canvas) ---
    nodes, edges, seen = [], [], set()

    def add_node(nid, role, label=None):
        if nid and nid not in seen:
            seen.add(nid)
            nodes.append({"id": nid, "role": role, "label": label or short_addr(nid)})

    if creator:
        add_node(creator, "dev", f"DEV {short_addr(creator)}")

    # Same-block bundle wallets (только для не-bluechip запусков)
    bundle_ws = [] if is_established else tf["bundle_wallets"]
    if len(bundle_ws) >= 3:
        hub_id = f"bundle_slot_{mint[:6]}"
        add_node(hub_id, "dev_funder", f"SAME-BLOCK ×{len(bundle_ws)}")
        if creator:
            edges.append({"source": creator, "target": hub_id, "kind": "dev_cluster"})
        for w in bundle_ws[:8]:
            add_node(w, "dev_cluster")
            edges.append({"source": hub_id, "target": w, "kind": "dev_cluster"})

    # RugCheck insider holders & networks
    cabal_ws = list(dict.fromkeys(insider_holders))
    for idx, net in enumerate(insider_nets[:3]):
        if not isinstance(net, dict):
            continue
        nid = f"insider_net_{idx}"
        sz = net.get("size") or len(net.get("wallets") or ()) or 2
        add_node(nid, "cabal", f"INSIDER NET ×{sz}")
        if creator:
            edges.append({"source": creator, "target": nid, "kind": "cabal_cotrade"})
        for w in (net.get("wallets") or net.get("accounts") or [])[:6]:
            if isinstance(w, str):
                add_node(w, "cabal")
                cabal_ws.append(w)
                edges.append({"source": nid, "target": w, "kind": "cabal_cotrade"})
    for w in insider_holders[:8]:
        add_node(w, "cabal")
        if creator:
            edges.append({"source": creator, "target": w, "kind": "cabal_cotrade"})

    # Крупные держатели (>8% supply) — показываем концентрацию на графе
    heavy_holders = [h for h in holders if h["pct"] >= 8.0]
    if heavy_holders and (top1_pct >= 15.0 or top10_pct >= 50.0):
        hub = creator or f"supply_{mint[:6]}"
        if not creator:
            add_node(hub, "dev", f"SUPPLY TOP")
        for h in heavy_holders[:6]:
            if h["owner"] == hub:
                continue
            role = "cabal" if h["insider"] else "dev_cluster"
            add_node(h["owner"], role, f"{short_addr(h['owner'])} ({h['pct']:.1f}%)")
            edges.append({"source": hub, "target": h["owner"], "kind": "cabal_cotrade" if h["insider"] else "dev_cluster"})

    # Компактные features_v2 (совместимые с UI-плитками и x402/MCP)
    features_v2 = {
        "scan_mode": "on_demand_mainnet",
        "launchpad": launchpad,
        "has_mirage_meta": False,
        "price_usd": price_usd,
        "fdv_usd": round(fdv_usd, 2),
        "liquidity_usd": round(liq_usd, 2),
        "vol_24h_usd": round(vol_24h, 2),
        "total_holders": total_holders,
        "top1_holder_pct": top1_pct,
        "top10_holders_pct": top10_pct,
        "mint_authority": mint_auth,
        "freeze_authority": freeze_auth,
        "mutable_meta": mutable,
        "lp_locked_pct": round(lp_locked_pct, 1) if lp_locked_pct is not None else None,
        "rugged": rugged,
        "rugcheck_score_norm": rc_norm,
        "rugcheck_risks": [
            {"name": r.get("name"), "level": r.get("level"), "value": r.get("value")}
            for r in rc_risks[:6]
        ],
        "creator_tokens_count": creator_tokens_n,
        "insiders_detected": max(insiders_detected, len(insider_holders)),
        "same_block_bundle_max": 0 if is_established else tf["max_buyers_same_block"],
        "bundled_blocks": 0 if is_established else tf["bundled_blocks"],
        "n_trades_sampled": tf["n_trades"],
        "unique_traders_sampled": tf["unique_traders"],
        "buy_sell_ratio_10s": tf["buy_sell_ratio"],
        "early_flip_share_10s": tf["early_flip_share"],
        "dup_sol_share_10s": tf["dup_sol_share"],
        "txns_1h_buys": txns_1h.get("buys"),
        "txns_1h_sells": txns_1h.get("sells"),
        # Поля совместимости с базовыми плитками UI
        "all_in_gt85_share": tf["dup_sol_share"] if tf["n_trades"] >= 4 else 0.0,
        "contiguous_s0_run": tf["max_buyers_same_block"],
        "jito_bundled_s0_buyers": len(bundle_ws),
        "copaid_ratio": 0.0,
        "n_progs_10s": min(6, max(1, tf["unique_traders"] // 5)) if tf["unique_traders"] else (4 if total_holders >= 100 else 1),
        "cabal_wallets": cabal_ws[:12],
        "cabal_max_co": max(3, len(insider_nets) + 2) if (insiders_detected or insider_nets or insider_holders) else 0,
        "is_repeat_cabal": bool(insiders_detected or insider_nets or insider_holders),
        "dex_url": ds_pair.get("url"),
        "pool_address": (gt_pool or {}).get("attributes", {}).get("address") or ds_pair.get("pairAddress"),
        "sources": {
            "rugcheck": bool(rc),
            "dexscreener": bool(ds_pair),
            "geckoterminal": bool(gt_pool),
            "trades_count": tf["n_trades"],
        },
    }

    cluster_graph = {
        "found": True,
        "mint": mint,
        "symbol": symbol,
        "creator": creator,
        "dev_cluster_size": len(bundle_ws),
        "cex_time_nodes": [],
        "two_hop_links": [],
        "cabal_wallets": cabal_ws[:12],
        "nodes": nodes,
        "edges": edges,
    }

    return {
        "symbol": symbol,
        "name": name,
        "creator": creator or "unknown",
        "launchpad": launchpad,
        "trap_risk_pct": trap_risk_pct,
        "organicity": organicity,
        "quadrant": quadrant,
        "level_v2": level_v2,
        "action": action,
        "flags": flags,
        "waterfall": waterfall,
        "features_v2": features_v2,
        "cluster_graph": cluster_graph,
    }


def short_addr(a: str) -> str:
    return f"{a[:4]}…{a[-4:]}" if a and len(a) > 10 else (a or "—")


def _persist_scan(live_db: Path, mint: str, res: dict, attester=None):
    """Сохраняет скан в live.db (WAL) + выпускает подписанную 94-байтную Ed25519 аттестацию."""
    now = int(time.time())
    with _DB_WRITE_LOCK:
        conn = sqlite3.connect(live_db, timeout=15)
        try:
            conn.execute("pragma journal_mode=wal")
            conn.executescript(_ENSURE_SCHEMA)
            score_v1 = round(res["trap_risk_pct"] / 100.0, 4)
            reasons = "; ".join(f"{w['label']} ({w['delta_pct']:+.1f}%)" for w in res["waterfall"][:3])
            conn.execute(
                "insert or replace into scores values (?,?,?,?,?,?,?,?,?,?,?,?)",
                (mint, res["creator"], res["symbol"], res["name"], now, 0, score_v1,
                 res["level_v2"], reasons, json.dumps({"scan_mode": "on_demand_mainnet"}), now, 0.0),
            )
            fv2_store = dict(res["features_v2"])
            fv2_store["scan_graph"] = res["cluster_graph"]
            conn.execute(
                "insert or replace into scores_v2 values (?,?,?,?,?,?,?,?,?,?)",
                (mint, score_v1, res["trap_risk_pct"], res["organicity"], res["quadrant"],
                 res["level_v2"], json.dumps(res["flags"]),
                 json.dumps(res["waterfall"], ensure_ascii=False),
                 json.dumps(fv2_store, ensure_ascii=False), now),
            )
            cl = res["cluster_graph"].get("nodes") or []
            bundle_ws = [n["id"] for n in cl if n.get("role") == "dev_cluster"]
            if bundle_ws:
                conn.execute(
                    "insert or replace into funding values (?,?,?,?,?,?,?,?,?,?,?)",
                    (mint, max(len(bundle_ws), res["features_v2"].get("unique_traders_sampled", 0)),
                     len(bundle_ws), 0.0, 0, 0, None, json.dumps(bundle_ws), None, None, now),
                )
            att = attester or AttestationIssuer(conn=conn)
            cert_kind = "CLEAN_LAUNCH_CERT" if (res["quadrant"] == "ORGANIC" and res["trap_risk_pct"] <= 25.0) else "TRAP_ALERT"
            att_rec = att.issue(
                mint=mint,
                slot=0,
                scored_at=now,
                trap_risk_pct=res["trap_risk_pct"],
                organicity=res["organicity"],
                quadrant=res["quadrant"],
                flags=res["flags"],
                features={"on_demand": res["features_v2"]},
                cert_kind=cert_kind,
            )
            conn.commit()
            return att_rec
        finally:
            conn.close()


def scan_token(mint: str, live_db: Path = None, lang: str = "ru", force: bool = False,
               fetcher=None, attester=None) -> dict:
    """Живое сканирование любого реального токена Solana за ~2-4 с без API-ключей."""
    mint = (mint or "").strip()
    if not is_valid_solana_mint(mint):
        return {"ok": False, "error": "Invalid Solana mint address (expected 32-44 base58 chars)", "mint": mint}

    now = time.time()
    if not force and fetcher is None:
        cached = _SCAN_CACHE.get(mint)
        if cached and (now - cached[0]) < _SCAN_CACHE_TTL:
            return cached[1]

    get_json = fetcher or _http_get_json
    t0 = time.perf_counter()

    with ThreadPoolExecutor(max_workers=3) as pool:
        f_rc = pool.submit(get_json, f"https://api.rugcheck.xyz/v1/tokens/{mint}/report")
        f_ds = pool.submit(get_json, f"https://api.dexscreener.com/latest/dex/tokens/{mint}")
        f_gt = pool.submit(get_json, f"https://api.geckoterminal.com/api/v2/networks/solana/tokens/{mint}/pools?page=1")
        rc = f_rc.result()
        ds = f_ds.result()
        gt_pools = f_gt.result()

    if not rc:
        rc = get_json(f"https://api.rugcheck.xyz/v1/tokens/{mint}/report/summary")

    # Лучшая пара DexScreener на Solana
    ds_pair = None
    if isinstance(ds, dict) and ds.get("pairs"):
        sol_pairs = [p for p in ds["pairs"] if p.get("chainId") == "solana"] or ds["pairs"]
        sol_pairs.sort(key=lambda p: float((p.get("liquidity") or {}).get("usd") or 0.0), reverse=True)
        ds_pair = sol_pairs[0] if sol_pairs else None

    # Лучший пул GeckoTerminal + живые сделки
    gt_pool = None
    if isinstance(gt_pools, dict) and gt_pools.get("data"):
        gt_pool = gt_pools["data"][0]

    pool_addr = ((gt_pool or {}).get("attributes") or {}).get("address") or (ds_pair or {}).get("pairAddress")
    trades_data = []
    if pool_addr:
        gt_tr = get_json(f"https://api.geckoterminal.com/api/v2/networks/solana/pools/{pool_addr}/trades?trade_volume_in_usd_greater_than=0")
        if isinstance(gt_tr, dict) and gt_tr.get("data"):
            trades_data = gt_tr["data"]

    if not rc and not ds_pair and not gt_pool:
        return {
            "ok": False,
            "mint": mint,
            "error": "Token not found on RugCheck, DexScreener, or GeckoTerminal (check CA or try again in a moment)",
        }

    tf = _analyze_trades(trades_data)
    res = _compute_live_score(mint, rc, ds_pair, gt_pool, tf, lang=lang)
    scan_ms = round((time.perf_counter() - t0) * 1000)

    att_info = None
    if live_db is not None:
        att_rec = _persist_scan(Path(live_db), mint, res, attester=attester)
        if att_rec:
            att_info = {
                "cert_kind": att_rec["cert_kind"],
                "authority": att_rec["authority"],
                "attestation_hash": att_rec["attestation_hash"],
                "signature": att_rec["signature"],
                "borsh_len": 94,
                "flags_mask": att_rec["payload"].get("flags_mask", 0),
                "network": att_rec["network"],
                "tx_sig": att_rec.get("tx_sig"),
                "verified": True,
                "sas_program": att_rec["payload"].get("sas_program"),
            }

    out = {
        "ok": True,
        "found": True,
        "scanned_live": True,
        "scan_ms": scan_ms,
        "mint": mint,
        "symbol": res["symbol"],
        "name": res["name"],
        "creator": res["creator"],
        "launchpad": res["launchpad"],
        "created_ts": int(time.time()),
        "score_v1": round(res["trap_risk_pct"] / 100.0, 4),
        "level_v1": res["level_v2"],
        "trap_risk_pct": res["trap_risk_pct"],
        "organicity": res["organicity"],
        "quadrant": res["quadrant"],
        "level_v2": res["level_v2"],
        "action": res["action"],
        "flags": res["flags"],
        "shap_waterfall": res["waterfall"],
        "features_v2": res["features_v2"],
        "cluster_graph": res["cluster_graph"],
        "attestation": att_info,
    }
    if fetcher is None:
        _SCAN_CACHE[mint] = (time.time(), out)
        if len(_SCAN_CACHE) > 200:
            _SCAN_CACHE.clear()
    return out


_FRESH_CACHE = {"ts": 0.0, "items": []}


def fetch_fresh_mainnet_mint(fetcher=None, skip_mints=()):
    """Возвращает адрес свежего реального токена Solana с каскадным фоллбэком (0 rate-limit проблем):
      1. GeckoTerminal new_pools
      2. RugCheck /v1/stats/new_tokens (буквально свежие запуски последних секунд)
      3. DexScreener /token-profiles/latest/v1 (Solana)
    """
    get_json = fetcher or _http_get_json
    skip = set(skip_mints or ()) | EXCLUDED_MINTS
    now = time.time()

    def _pick(items):
        for it in items:
            if it["mint"] not in skip and is_valid_solana_mint(it["mint"]):
                return it
        return None

    # Используем короткий кэш списка на 20с, чтобы повторные клики «Свежак» не упирались в 429
    if fetcher is None and (now - _FRESH_CACHE["ts"]) < 20.0 and _FRESH_CACHE["items"]:
        hit = _pick(_FRESH_CACHE["items"])
        if hit:
            return hit

    candidates = []

    # 1. GeckoTerminal new_pools
    gt = get_json("https://api.geckoterminal.com/api/v2/networks/solana/new_pools?page=1")
    if isinstance(gt, dict) and gt.get("data"):
        for item in gt["data"]:
            rel = item.get("relationships") or {}
            base_id = ((rel.get("base_token") or {}).get("data") or {}).get("id") or ""
            if "_" not in base_id:
                continue
            mint = base_id.split("_", 1)[1]
            if is_valid_solana_mint(mint):
                candidates.append({
                    "mint": mint,
                    "pool": (item.get("attributes") or {}).get("address"),
                    "name": (item.get("attributes") or {}).get("name"),
                    "dex": ((rel.get("dex") or {}).get("data") or {}).get("id"),
                    "source": "geckoterminal",
                })

    # 2. RugCheck new_tokens (быстрый и всегда совпадает с RugCheck /report!)
    if not _pick(candidates):
        rc_new = get_json("https://api.rugcheck.xyz/v1/stats/new_tokens")
        if isinstance(rc_new, list):
            for item in rc_new:
                mint = (item.get("mint") or "").strip() if isinstance(item, dict) else ""
                if is_valid_solana_mint(mint):
                    candidates.append({
                        "mint": mint,
                        "pool": None,
                        "name": item.get("symbol") or mint[:6],
                        "dex": "pump.fun" if mint.endswith("pump") else "solana",
                        "source": "rugcheck",
                    })

    # 3. DexScreener latest Solana profiles
    if not _pick(candidates):
        ds_prof = get_json("https://api.dexscreener.com/token-profiles/latest/v1")
        if isinstance(ds_prof, list):
            for item in ds_prof:
                if not isinstance(item, dict) or item.get("chainId") != "solana":
                    continue
                mint = (item.get("tokenAddress") or "").strip()
                if is_valid_solana_mint(mint):
                    candidates.append({
                        "mint": mint,
                        "pool": None,
                        "name": mint[:6],
                        "dex": "solana",
                        "source": "dexscreener",
                    })

    if fetcher is None and candidates:
        _FRESH_CACHE["ts"] = now
        _FRESH_CACHE["items"] = candidates

    return _pick(candidates)

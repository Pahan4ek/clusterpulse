"""launchpads.py — декодеры мульти-лаунчпадов Solana для ClusterPulse v2 (0 доп. RPC).

Поддерживаемые протоколы (помимо pump.fun и PumpSwap):
  1. Meteora Dynamic Bonding Curve (DBC) — dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN
     Официальный IDL: MeteoraAg/dynamic-bonding-curve (scripts/idl/release_0.1.6.json)
     - EvtInitializePool  [228, 50, 246, 85, 203, 66, 134, 37]
     - EvtSwap            [27, 60, 21, 213, 138, 170, 187, 147]
     - EvtSwap2           [189, 66, 51, 168, 38, 80, 117, 153]
     - EvtCurveComplete   [229, 231, 86, 84, 156, 134, 75, 24]
     + разбор InitializePoolParameters (name, symbol, uri) из верхней инструкции
       initialize_virtual_pool_with_spl_token / initialize_virtual_pool_with_token2022.

  2. Raydium LaunchLab / Bonk.fun (raydium_launchpad) — LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj
     Официальный IDL: raydium-io/raydium-idl (raydium_launchpad/raydium_launchpad.json)
     - PoolCreateEvent    [151, 215, 226, 9, 118, 161, 115, 174]
     - TradeEvent         [189, 219, 127, 211, 78, 230, 97, 238]
     + извлечение base_mint (аккаунт #6) и quote_mint (аккаунт #7) из верхней инструкции
       initialize / initialize_v2 / initialize_with_token_2022.

Все события нормализуются в единый формат ClusterPulse (create / trade / complete) с полем
`launchpad`: "meteora_dbc" | "launchlab", чтобы вся 2D-аналитика, CabalGraph, TreeSHAP и
Ed25519/SAS-аттестации работали одинаково на всех лаунчпадах Solana.
"""
import struct
import time
from collections import deque

from live.pump_events import EVENT_IX_TAG, SOL_QUOTE, _R, b58decode

METEORA_DBC_PROGRAM = "dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN"
LAUNCHLAB_PROGRAM = "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj"

# --- Meteora DBC discriminators (official release_0.1.6.json) ---
DBC_DISC_INIT_POOL = bytes([228, 50, 246, 85, 203, 66, 134, 37])
DBC_DISC_SWAP = bytes([27, 60, 21, 213, 138, 170, 187, 147])
DBC_DISC_SWAP2 = bytes([189, 66, 51, 168, 38, 80, 117, 153])
DBC_DISC_CURVE_COMPLETE = bytes([229, 231, 86, 84, 156, 134, 75, 24])

DBC_IX_INIT_SPL = bytes([140, 85, 215, 176, 102, 54, 104, 79])
DBC_IX_INIT_T22 = bytes([169, 118, 51, 78, 145, 110, 220, 155])

# --- Raydium LaunchLab / Bonk.fun discriminators (official raydium_launchpad.json) ---
LL_DISC_POOL_CREATE = bytes([151, 215, 226, 9, 118, 161, 115, 174])
LL_DISC_TRADE = bytes([189, 219, 127, 211, 78, 230, 97, 238])

LL_IX_INIT_DISCS = frozenset({
    bytes([175, 175, 109, 31, 13, 152, 155, 237]),  # initialize
    bytes([67, 153, 175, 39, 218, 16, 38, 32]),     # initialize_v2
    bytes([37, 190, 126, 222, 44, 154, 171, 17]),   # initialize_with_token_2022
})

LAUNCHPAD_PROGRAMS = frozenset({METEORA_DBC_PROGRAM, LAUNCHLAB_PROGRAM})


def _u8(r):
    return r.take(1)[0]


def _u128(r):
    lo, hi = struct.unpack_from("<QQ", r.take(16))
    return lo | (hi << 64)


# ==============================================================================
# Meteora Dynamic Bonding Curve (DBC)
# ==============================================================================
def decode_dbc_init_params(ix_data: bytes):
    """Извлекает (name, symbol, uri) из инструкции initialize_virtual_pool_with_*."""
    if not ix_data or len(ix_data) < 12:
        return None
    if ix_data[:8] not in (DBC_IX_INIT_SPL, DBC_IX_INIT_T22):
        return None
    try:
        r = _R(ix_data, 8)
        return {"name": r.string(), "symbol": r.string(), "uri": r.string()}
    except (EOFError, UnicodeDecodeError, struct.error):
        return None


def decode_dbc_event(raw: bytes, init_meta=None, fallback_ts=None):
    """Байты emit_cpi события Meteora DBC (после EVENT_IX_TAG) -> нормализованный dict или None."""
    if len(raw) < 8:
        return None
    disc = raw[:8]
    r = _R(raw, 8)
    try:
        if disc == DBC_DISC_INIT_POOL:
            pool = r.pk()
            config = r.pk()
            creator = r.pk()
            base_mint = r.pk()
            pool_type = _u8(r)
            activation_point = r.u64()
            meta = init_meta or {}
            sym = (meta.get("symbol") or "").strip() or f"DBC-{base_mint[:4]}"
            name = (meta.get("name") or "").strip() or sym
            ts = int(activation_point) if 1_600_000_000 <= activation_point <= 2_500_000_000 else int(fallback_ts or time.time())
            return {
                "kind": "create",
                "launchpad": "meteora_dbc",
                "pool": pool,
                "config": config,
                "mint": base_mint,
                "creator": creator,
                "user": creator,
                "symbol": sym,
                "name": name,
                "uri": meta.get("uri", ""),
                "pool_type": pool_type,
                "timestamp": ts,
                "quote_mint": SOL_QUOTE,
                "is_mayhem_mode": False,
                "is_cashback_enabled": False,
            }

        if disc == DBC_DISC_SWAP:
            pool = r.pk()
            config = r.pk()
            trade_dir = _u8(r)               # 0 = BaseToQuote (sell), 1 = QuoteToBase (buy)
            _has_ref = r.boolean()
            _param_in = r.u64()
            _param_min_out = r.u64()
            actual_in = r.u64()
            output_amt = r.u64()
            _next_sqrt = _u128(r)
            _trading_fee = r.u64()
            _protocol_fee = r.u64()
            _referral_fee = r.u64()
            amount_in = r.u64()
            cur_ts = r.u64()
            is_buy = (trade_dir == 1)
            sol_amt = (actual_in or amount_in) if is_buy else output_amt
            tok_amt = output_amt if is_buy else (actual_in or amount_in)
            return {
                "kind": "trade",
                "launchpad": "meteora_dbc",
                "pool": pool,
                "config": config,
                "is_buy": is_buy,
                "sol_amount": sol_amt,
                "token_amount": tok_amt,
                "timestamp": int(cur_ts) if cur_ts else int(fallback_ts or time.time()),
                "virtual_sol_reserves": 0,
                "virtual_token_reserves": 0,
            }

        if disc == DBC_DISC_SWAP2:
            pool = r.pk()
            config = r.pk()
            trade_dir = _u8(r)               # 0 = BaseToQuote (sell), 1 = QuoteToBase (buy)
            _has_ref = r.boolean()
            _amount_0 = r.u64()
            _amount_1 = r.u64()
            _swap_mode = _u8(r)
            incl_in = r.u64()
            _excl_in = r.u64()
            _amt_left = r.u64()
            output_amt = r.u64()
            _next_sqrt = _u128(r)
            _trading_fee = r.u64()
            _protocol_fee = r.u64()
            _referral_fee = r.u64()
            quote_reserve = r.u64()
            _mig_thresh = r.u64()
            cur_ts = r.u64()
            is_buy = (trade_dir == 1)
            sol_amt = incl_in if is_buy else output_amt
            tok_amt = output_amt if is_buy else incl_in
            return {
                "kind": "trade",
                "launchpad": "meteora_dbc",
                "pool": pool,
                "config": config,
                "is_buy": is_buy,
                "sol_amount": sol_amt,
                "token_amount": tok_amt,
                "timestamp": int(cur_ts) if cur_ts else int(fallback_ts or time.time()),
                "virtual_sol_reserves": quote_reserve,
                "virtual_token_reserves": 0,
            }

        if disc == DBC_DISC_CURVE_COMPLETE:
            pool = r.pk()
            config = r.pk()
            base_res = r.u64()
            quote_res = r.u64()
            return {
                "kind": "complete",
                "launchpad": "meteora_dbc",
                "pool": pool,
                "config": config,
                "base_reserve": base_res,
                "quote_reserve": quote_res,
                "timestamp": int(fallback_ts or time.time()),
            }
    except (EOFError, KeyError, struct.error, UnicodeDecodeError):
        return None
    return None


# ==============================================================================
# Raydium LaunchLab / Bonk.fun (raydium_launchpad)
# ==============================================================================
def decode_launchlab_event(raw: bytes, base_mint=None, quote_mint=None, fallback_ts=None):
    """Байты emit_cpi события Raydium LaunchLab (после EVENT_IX_TAG) -> нормализованный dict или None."""
    if len(raw) < 8:
        return None
    disc = raw[:8]
    r = _R(raw, 8)
    try:
        if disc == LL_DISC_POOL_CREATE:
            pool_state = r.pk()
            creator = r.pk()
            config = r.pk()
            # MintParams: decimals(u8), name(str), symbol(str), uri(str)
            decimals = _u8(r)
            name = r.string()
            symbol = r.string()
            uri = r.string()
            # CurveParams enum: 0=Constant(u64,u64,u64,u8), 1=Fixed(u64,u64,u8), 2=Linear(u64,u64,u8)
            curve_tag = _u8(r)
            supply = r.u64()
            if curve_tag == 0:
                _total_base_sell = r.u64()
            _total_quote_fund_raising = r.u64()
            _migrate_type = _u8(r)
            # VestingParams: total_locked_amount(u64), cliff_period(u64), unlock_period(u64)
            vesting_locked = r.u64()
            _cliff = r.u64()
            _unlock = r.u64()
            # AmmCreatorFeeOn (optional enum u8)
            amm_fee_on = _u8(r) if r.i < len(r.b) else 0
            mint = base_mint or pool_state
            return {
                "kind": "create",
                "launchpad": "launchlab",
                "pool": pool_state,
                "config": config,
                "mint": mint,
                "creator": creator,
                "user": creator,
                "decimals": decimals,
                "symbol": (symbol or "").strip() or f"LL-{mint[:4]}",
                "name": (name or "").strip() or symbol or mint[:8],
                "uri": uri,
                "supply": supply,
                "vesting_locked": vesting_locked,
                "amm_fee_on": amm_fee_on,
                "timestamp": int(fallback_ts) if fallback_ts is not None else int(time.time()),
                "ts_synthetic": fallback_ts is None,
                "quote_mint": quote_mint or SOL_QUOTE,
                "is_mayhem_mode": False,
                "is_cashback_enabled": False,
            }

        if disc == LL_DISC_TRADE:
            pool_state = r.pk()
            _total_base_sell = r.u64()
            virtual_base = r.u64()
            virtual_quote = r.u64()
            _real_base_before = r.u64()
            _real_quote_before = r.u64()
            _real_base_after = r.u64()
            _real_quote_after = r.u64()
            amount_in = r.u64()
            amount_out = r.u64()
            _protocol_fee = r.u64()
            _platform_fee = r.u64()
            _creator_fee = r.u64()
            _share_fee = r.u64()
            trade_dir = _u8(r)     # TradeDirection: 0 = Buy, 1 = Sell
            pool_status = _u8(r)   # PoolStatus: 0 = Fund, 1 = Migrate, 2 = Trade
            _exact_in = r.boolean() if r.i < len(r.b) else True
            is_buy = (trade_dir == 0)
            sol_amt = amount_in if is_buy else amount_out
            tok_amt = amount_out if is_buy else amount_in
            return {
                "kind": "trade",
                "launchpad": "launchlab",
                "pool": pool_state,
                "is_buy": is_buy,
                "sol_amount": sol_amt,
                "token_amount": tok_amt,
                "virtual_sol_reserves": virtual_quote,
                "virtual_token_reserves": virtual_base,
                "pool_status": pool_status,
                "completed": pool_status in (1, 2),
                "timestamp": int(fallback_ts) if fallback_ts is not None else int(time.time()),
                "ts_synthetic": fallback_ts is None,
            }
    except (EOFError, KeyError, struct.error, UnicodeDecodeError):
        return None
    return None


def decode_launchpad_event(program: str, raw: bytes, top_data=b"", top_accounts=(), fallback_ts=None):
    """Единая точка декодирования для Mirage parse_rich()."""
    if program == METEORA_DBC_PROGRAM:
        init_meta = decode_dbc_init_params(top_data) if top_data else None
        return decode_dbc_event(raw, init_meta=init_meta, fallback_ts=fallback_ts)
    if program == LAUNCHLAB_PROGRAM:
        base_mint = quote_mint = None
        if top_data and top_data[:8] in LL_IX_INIT_DISCS and len(top_accounts) >= 8:
            base_mint = top_accounts[6]
            quote_mint = top_accounts[7]
        return decode_launchlab_event(raw, base_mint=base_mint, quote_mint=quote_mint, fallback_ts=fallback_ts)
    return None


def decode_launchpad_ix(program: str, data_b58: str, **kw):
    """Декодирование base58 данных внутренней инструкции emit_cpi."""
    try:
        raw = b58decode(data_b58)
    except KeyError:
        return None
    if raw[:8] != EVENT_IX_TAG:
        return None
    return decode_launchpad_event(program, raw[8:], **kw)


class LaunchpadPoolRegistry:
    """Связывает pool -> (mint, launchpad, creator) для Meteora DBC и Raydium LaunchLab.

    В обоих протоколах события сделок (EvtSwap / TradeEvent) содержат адрес пула (`pool`),
    но не содержат `mint` и `user` (трейдера). Реестр мгновенно маппит pool -> mint,
    а трейдера берёт из tx_meta (`signers[-1]` / `fee_payer`).
    """

    def __init__(self, max_pools=50_000):
        self.max_pools = max_pools
        self.pools = {}          # pool_addr -> {"mint": ..., "launchpad": ..., "creator": ...}
        self._order = deque()

    def register(self, pool: str, mint: str, launchpad: str, creator: str):
        if not pool or not mint:
            return
        if pool not in self.pools:
            self._order.append(pool)
        self.pools[pool] = {"mint": mint, "launchpad": launchpad, "creator": creator}
        while len(self._order) > self.max_pools:
            old = self._order.popleft()
            self.pools.pop(old, None)

    def resolve(self, ev: dict, tx_meta: dict = None):
        """Превращает декодированное событие лаунчпада в список событий для Scorer.dispatch()."""
        kind = ev.get("kind")
        pool = ev.get("pool")
        if kind == "create":
            self.register(pool, ev["mint"], ev.get("launchpad", "unknown"), ev.get("creator", ""))
            return [ev]

        info = self.pools.get(pool)
        if not info:
            return []

        if kind == "trade":
            signers = (tx_meta or {}).get("signers") or ()
            fee_payer = (tx_meta or {}).get("fee_payer")
            # Если газ оплатил спонсор (2 подписанта), трейдер обычно второй подписант; иначе fee_payer
            trader = signers[-1] if len(signers) >= 2 else (signers[0] if signers else fee_payer)
            if not trader:
                return []
            out_ev = dict(ev)
            out_ev["mint"] = info["mint"]
            out_ev["user"] = trader
            out_ev["launchpad"] = info["launchpad"]
            res = [out_ev]
            if ev.get("completed"):
                res.append({
                    "kind": "complete",
                    "mint": info["mint"],
                    "launchpad": info["launchpad"],
                    "timestamp": out_ev["timestamp"],
                })
            return res

        if kind == "complete":
            out_ev = dict(ev)
            out_ev["mint"] = info["mint"]
            out_ev["launchpad"] = info["launchpad"]
            return [out_ev]

        return []

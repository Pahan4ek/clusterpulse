"""pumpswap.py — декодер событий PumpSwap AMM и детектор Fake Graduation / LP Drain.

Официальная программа PumpSwap (pump_amm.json из pump-fun/pump-public-docs):
  PUMPSWAP_PROGRAM = pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA

Схема атаки Fake Graduation (curve-skipping):
  Скамер НЕ проходит bonding curve на pump.fun (нет CompleteEvent), а вручную создаёт
  пул на PumpSwap и заливает ~85 SOL, чтобы имитировать «выпускницу» в сканерах и терминалах.
  Поскольку пул создан вручную, LP-токены остаются под контролем создателя — через 1-5 минут
  он вызывает Withdraw и выносит ликвидность.

Мы ловим оба события прямо из того же потока Mirage (0 доп. RPC):
  1. CreatePoolEvent с SOL-котировкой (>= FAKE_GRAD_MIN_SOL) без легитимного CompleteEvent -> FAKE_GRADUATION_TRAP
  2. WithdrawEvent, выносящий >= LP_DRAIN_SHARE от пула -> AMM_LP_DRAIN
"""
import struct
from collections import deque

from live.pump_events import EVENT_IX_TAG, _R, b58decode, b58encode

PUMPSWAP_PROGRAM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
WSOL_MINT = "So11111111111111111111111111111111111111112"

# Anchor discriminators из официального pump_amm.json (sha256("event:<Name>")[..8])
DISC_CREATE_POOL = bytes([177, 49, 12, 210, 160, 118, 167, 116])
DISC_WITHDRAW = bytes([22, 9, 133, 26, 160, 44, 71, 192])

FAKE_GRAD_MIN_SOL = 25.0       # ниже — тестовые/микро пулы; фейк-грады обычно ~60-100 SOL
FAKE_GRAD_MIMIC_LO = 60.0      # классический диапазон имитации выпускницы pump.fun (~85 SOL)
FAKE_GRAD_MIMIC_HI = 120.0
LP_DRAIN_SHARE = 0.50          # вывод >= 50% LP/резервов за одну транзакцию


def _u16(r):
    return struct.unpack_from("<H", r.take(2))[0]


def _u8(r):
    return r.take(1)[0]


def _create_pool(r):
    ev = {
        "kind": "create_pool",
        "timestamp": r.i64(),
        "index": _u16(r),
        "creator": r.pk(),
        "base_mint": r.pk(),
        "quote_mint": r.pk(),
        "base_mint_decimals": _u8(r),
        "quote_mint_decimals": _u8(r),
        "base_amount_in": r.u64(),
        "quote_amount_in": r.u64(),
        "pool_base_amount": r.u64(),
        "pool_quote_amount": r.u64(),
        "minimum_liquidity": r.u64(),
        "initial_liquidity": r.u64(),
        "lp_token_amount_out": r.u64(),
        "pool_bump": _u8(r),
        "pool": r.pk(),
        "lp_mint": r.pk(),
        "user_base_token_account": r.pk(),
        "user_quote_token_account": r.pk(),
    }
    # необязательный хвост (добавлен в новых версиях pump_amm)
    try:
        ev["coin_creator"] = r.pk()
        ev["is_mayhem_mode"] = r.boolean()
        ev["creator_fee_bps"] = r.u64()
        ev["can_edit_creator_fee"] = r.boolean()
        ev["is_holder_reward"] = r.boolean()
    except EOFError:
        pass
    return ev


def _withdraw(r):
    return {
        "kind": "withdraw",
        "timestamp": r.i64(),
        "lp_token_amount_in": r.u64(),
        "min_base_amount_out": r.u64(),
        "min_quote_amount_out": r.u64(),
        "user_base_token_reserves": r.u64(),
        "user_quote_token_reserves": r.u64(),
        "pool_base_token_reserves": r.u64(),
        "pool_quote_token_reserves": r.u64(),
        "base_amount_out": r.u64(),
        "quote_amount_out": r.u64(),
        "lp_mint_supply": r.u64(),
        "pool": r.pk(),
        "user": r.pk(),
        "user_base_token_account": r.pk(),
        "user_quote_token_account": r.pk(),
        "user_pool_token_account": r.pk(),
    }


_BY_DISC = {
    DISC_CREATE_POOL: _create_pool,
    DISC_WITHDRAW: _withdraw,
}


def decode_pumpswap_event(raw: bytes):
    """Байты события PumpSwap (8-байтный дискриминатор + Borsh-поля) -> dict или None."""
    fn = _BY_DISC.get(raw[:8])
    if not fn:
        return None
    try:
        return fn(_R(raw, 8))
    except (EOFError, KeyError, struct.error):
        return None


def decode_pumpswap_ix(data_b58: str):
    """Данные внутренней инструкции emit_cpi (base58) -> событие PumpSwap или None."""
    try:
        raw = b58decode(data_b58)
    except KeyError:
        return None
    if raw[:8] != EVENT_IX_TAG:
        return None
    return decode_pumpswap_event(raw[8:])


class FakeGradDetector:
    """Отслеживает пулы PumpSwap: ловит Fake Graduation (обход кривой) и быстрый вынос LP."""

    def __init__(self, min_sol=FAKE_GRAD_MIN_SOL, max_tracked=20_000):
        self.min_sol = min_sol
        self.max_tracked = max_tracked
        self.pools = {}           # pool_addr -> {mint, creator, quote_sol, ts, is_fake, graduated}
        self._order = deque()
        self.recent_graduated = set()  # минты с реальным CompleteEvent в этой сессии

    def mark_legit_graduation(self, mint):
        self.recent_graduated.add(mint)
        if len(self.recent_graduated) > 100_000:
            self.recent_graduated.clear()

    def on_create_pool(self, ev, slot, sig, is_graduated_fn=None):
        """Проверяет новый пул PumpSwap. Возвращает alert-dict если это подозрительный обход кривой, иначе None."""
        # определяем, какая сторона — SOL (WSOL)
        base, quote = ev["base_mint"], ev["quote_mint"]
        if quote == WSOL_MINT:
            mint = base
            quote_sol = ev["pool_quote_amount"] / 1e9
        elif base == WSOL_MINT:
            mint = quote
            quote_sol = ev["pool_base_amount"] / 1e9
        else:
            return None

        legit = (mint in self.recent_graduated) or bool(is_graduated_fn and is_graduated_fn(mint))
        # реальная миграция pump.fun происходит через канонический пул и всегда сопровождается CompleteEvent
        # если LP-токены > 0 выданы юзеру (lp_token_amount_out > 0) и CompleteEvent не было — LP у создателя!
        lp_out = ev.get("lp_token_amount_out", 0)
        mimics_grad = FAKE_GRAD_MIMIC_LO <= quote_sol <= FAKE_GRAD_MIMIC_HI
        is_fake = (not legit) and (quote_sol >= self.min_sol) and (lp_out > 0)

        rec = {
            "pool": ev["pool"],
            "mint": mint,
            "creator": ev["creator"],
            "coin_creator": ev.get("coin_creator"),
            "quote_sol": round(quote_sol, 3),
            "lp_out": lp_out,
            "ts": ev["timestamp"],
            "slot": slot,
            "sig": sig,
            "legit_grad": legit,
            "mimics_grad": mimics_grad,
            "is_fake": is_fake,
            "can_edit_fee": bool(ev.get("can_edit_creator_fee")),
            "drained": False,
        }
        self.pools[ev["pool"]] = rec
        self._order.append(ev["pool"])
        while len(self._order) > self.max_tracked:
            old = self._order.popleft()
            self.pools.pop(old, None)

        if is_fake:
            severity = "critical" if mimics_grad else "high"
            reason = (
                f"manual PumpSwap pool seeded with {quote_sol:.1f} SOL without pump.fun CompleteEvent "
                f"({'mimics ~85 SOL graduation' if mimics_grad else 'curve-skip pool'}) — creator holds LP"
            )
            return {
                "kind": "FAKE_GRADUATION_TRAP",
                "severity": severity,
                "reason": reason,
                **rec,
            }
        return None

    def on_withdraw(self, ev, slot, sig):
        """Фиксирует вынос ликвидности с PumpSwap пула (LP Drain)."""
        pool = ev["pool"]
        rec = self.pools.get(pool)
        lp_in = ev.get("lp_token_amount_in", 0)
        lp_sup = ev.get("lp_mint_supply", 0)
        quote_out = ev.get("quote_amount_out", 0) / 1e9
        pool_quote = ev.get("pool_quote_token_reserves", 0) / 1e9
        lp_share = (lp_in / lp_sup) if lp_sup > 0 else 0.0
        quote_share = (quote_out / (pool_quote + quote_out)) if (pool_quote + quote_out) > 0 else 0.0
        drain_share = max(lp_share, quote_share)

        if drain_share < LP_DRAIN_SHARE or quote_out < 5.0:
            return None

        age_s = (ev["timestamp"] - rec["ts"]) if rec else None
        if rec:
            rec["drained"] = True
        return {
            "kind": "AMM_LP_DRAIN",
            "severity": "critical",
            "pool": pool,
            "mint": rec["mint"] if rec else None,
            "user": ev["user"],
            "quote_out_sol": round(quote_out, 3),
            "drain_share": round(drain_share, 3),
            "age_s": age_s,
            "was_fake_grad": bool(rec and rec["is_fake"]),
            "ts": ev["timestamp"],
            "slot": slot,
            "sig": sig,
            "reason": (
                f"LP drained {drain_share:.0%} ({quote_out:.1f} SOL removed)"
                + (f" {age_s:.0f} s after pool creation" if age_s is not None else "")
            ),
        }

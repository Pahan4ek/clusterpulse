"""mirage.py — поток транзакций pump (+ PumpSwap) через Solami Mirage (Yellowstone geyser поверх WebSocket).

Зачем: в logsSubscribe длинные логи обрезаются ("Log truncated"), и такие транзакции
приходится добирать getTransaction-ом — это секунды задержки и RPC-кредиты. Mirage
отдаёт транзакцию целиком (SubscribeUpdate из yellowstone-grpc-proto): события pump
лежат во внутренних инструкциях emit_cpi и не обрезаются, добор не нужен.

v2: parse_rich() дополнительно извлекает бесплатную форензику из того же бинарного кадра
(0 доп. RPC, 0 мс задержки):
  - tx_index           индекс транзакции внутри слота (SubscribeUpdateTransactionInfo.index = field 5)
  - fee_payer / signers  плательщик комиссий (keys[0]) и подписанты (MessageHeader.num_required_signatures)
  - cu_limit / cu_price  настройки ComputeBudget (отпечаток одного бота/скрипта)
  - jito_tip_lamports  перевод на один из 8 официальных Jito tip-аккаунтов (по post - pre балансам)
  - alt_tables         публичные ключи Address Lookup Tables (Message.address_table_lookups = field 6)
  - pre_balances       SOL-балансы аккаунтов ДО транзакции (TransactionStatusMeta.pre_balances = field 3)
  - pumpswap_events    события CreatePoolEvent / WithdrawEvent программы PumpSwap

Обратная совместимость: parse(frame) по-прежнему возвращает ровно 5-кортеж
("tx", slot, signature, failed, [(event, outer_program)]).
"""
import os
import struct

from live.launchpads import (LAUNCHLAB_PROGRAM, LAUNCHPAD_PROGRAMS,
                             METEORA_DBC_PROGRAM, decode_launchpad_event)
from live.pump_events import EVENT_IX_TAG, PUMP_PROGRAM, b58encode, decode_event
from live.pumpswap import PUMPSWAP_PROGRAM, decode_pumpswap_event

API = "https://api.solami.dev"
STREAM = "wss://ws.solami.dev/mirage/stream/{id}?api_key={key}"
WS = "wss://ws.solami.dev/ws/sol?api_key={key}"
RPC = "https://rpc.solami.dev/sol?api_key={key}"
LABEL = "clusterpulse-pump"
FILTER = {"account_include": [PUMP_PROGRAM], "vote": False, "failed": False, "commitment": "confirmed"}
FILTER_V2 = {"account_include": [PUMP_PROGRAM, PUMPSWAP_PROGRAM], "vote": False, "failed": False, "commitment": "confirmed"}
FILTER_MULTI = {
    "account_include": [PUMP_PROGRAM, PUMPSWAP_PROGRAM, METEORA_DBC_PROGRAM, LAUNCHLAB_PROGRAM],
    "vote": False, "failed": False, "commitment": "confirmed",
}

COMPUTE_BUDGET_PROGRAM = "ComputeBudget111111111111111111111111111111"
JITO_TIP_ACCOUNTS = frozenset({
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
    "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
})


# ---------- protobuf wire format ----------
def _varint(b, i):
    r = s = 0
    while True:
        c = b[i]
        i += 1
        r |= (c & 0x7F) << s
        if c < 0x80:
            return r, i
        s += 7


def _packed_varints(b):
    out, i, n = [], 0, len(b)
    while i < n:
        v, i = _varint(b, i)
        out.append(v)
    return out


def fields(b):
    """bytes protobuf-сообщения -> (номер поля, тип, значение). Значение: int для varint, bytes иначе."""
    i, n = 0, len(b)
    while i < n:
        key, i = _varint(b, i)
        f, wt = key >> 3, key & 7
        if wt == 0:
            v, i = _varint(b, i)
        elif wt == 2:
            ln, i = _varint(b, i)
            v = b[i:i + ln]
            i += ln
        elif wt == 1:
            v = b[i:i + 8]
            i += 8
        elif wt == 5:
            v = b[i:i + 4]
            i += 4
        else:
            raise ValueError(f"protobuf: тип {wt} не поддерживается")
        yield f, wt, v


def _first(b, num):
    for f, _, v in fields(b):
        if f == num:
            return v
    return None


def _parse_compute_budget(data):
    """Разбор ComputeBudget инструкции: (cu_limit, cu_price)."""
    if not data:
        return None, None
    tag = data[0]
    if tag == 2 and len(data) >= 5:        # SetComputeUnitLimit(u32)
        return struct.unpack_from("<I", data, 1)[0], None
    if tag == 3 and len(data) >= 9:        # SetComputeUnitPrice(u64)
        return None, struct.unpack_from("<Q", data, 1)[0]
    return None, None


# ---------- SubscribeUpdate -> события + 0-RPC телеметрия ----------
def parse_rich(frame):
    """
    Кадр Mirage (bytes SubscribeUpdate) ->
      ("tx", slot, signature, failed, [(event, outer_program)], tx_meta)
      ("ping",) / ("other",)
    tx_meta содержит бесплатную форензику кадра (tx_index, fee_payer, signers,
    cu_limit, cu_price, jito_tip_lamports, jito_tip_account, alt_tables,
    pre_balances, post_balances, pumpswap_events).
    """
    upd = None
    for f, wt, v in fields(frame):
        if f == 4 and wt == 2:                 # SubscribeUpdate.transaction
            upd = v
            break
        if f in (6, 9):                        # ping / pong
            return ("ping",)
    if upd is None:
        return ("other",)
    info, slot = None, 0
    for f, wt, v in fields(upd):               # SubscribeUpdateTransaction
        if f == 1:
            info = v
        elif f == 2:
            slot = v
    if info is None:
        return ("other",)
    sig, tx, meta, tx_index = b"", None, None, None
    for f, wt, v in fields(info):              # SubscribeUpdateTransactionInfo
        if f == 1:
            sig = v
        elif f == 3:
            tx = v
        elif f == 4:
            meta = v
        elif f == 5 and wt == 0:               # index в блоке (geyser.proto field 5)
            tx_index = v
    signature = b58encode(sig) if sig else ""
    empty_meta = {
        "tx_index": tx_index, "fee_payer": None, "signers": (),
        "cu_limit": None, "cu_price": None,
        "jito_tip_lamports": 0, "jito_tip_account": None,
        "alt_tables": (), "pre_balances": {}, "post_balances": {},
        "pumpswap_events": [], "launchpad_events": [],
    }
    if meta is None or tx is None:
        return ("tx", slot, signature, False, [], empty_meta)

    failed = False
    inner = []                                 # (index верхней инструкции, [(prog_idx, data)])
    loaded_w, loaded_r = [], []
    pre_bals, post_bals = [], []
    for f, wt, v in fields(meta):              # TransactionStatusMeta
        if f == 1 and wt == 2 and len(v):      # err: TransactionError{bytes err}
            failed = True
        elif f == 3:                           # pre_balances (packed или unpacked repeated uint64)
            if wt == 2:
                pre_bals.extend(_packed_varints(v))
            elif wt == 0:
                pre_bals.append(v)
        elif f == 4:                           # post_balances
            if wt == 2:
                post_bals.extend(_packed_varints(v))
            elif wt == 0:
                post_bals.append(v)
        elif f == 5:
            idx, ixs = 0, []
            for g, _, w in fields(v):          # InnerInstructions
                if g == 1:
                    idx = w
                elif g == 2:
                    pidx, data = 0, b""
                    for h, _, x in fields(w):  # InnerInstruction
                        if h == 1:
                            pidx = x
                        elif h == 3:
                            data = x
                    if data[:8] == EVENT_IX_TAG:   # события emit_cpi (pump и pumpswap)
                        ixs.append((pidx, data))
            if ixs:
                inner.append((idx, ixs))
        elif f == 12:
            loaded_w.append(v)
        elif f == 13:
            loaded_r.append(v)
    if failed or not inner:
        return ("tx", slot, signature, failed, [], empty_meta)

    msg = _first(tx, 2)                        # Transaction.message
    keys, top, top_accs, top_data, alt_tables = [], [], [], [], []
    num_req_sigs = 1
    for f, wt, v in fields(msg or b""):        # Message
        if f == 1 and wt == 2:                 # MessageHeader
            nrs = _first(v, 1)
            if isinstance(nrs, int) and nrs > 0:
                num_req_sigs = nrs
        elif f == 2:
            keys.append(v)
        elif f == 4:                           # CompiledInstruction
            pidx, accs, cdata = 0, b"", b""
            for g, gwt, gv in fields(v):
                if g == 1 and gwt == 0:
                    pidx = gv
                elif g == 2 and gwt == 2:
                    accs = gv
                elif g == 3 and gwt == 2:
                    cdata = gv
            top.append(pidx)
            top_accs.append(accs)
            top_data.append(cdata)
        elif f == 6 and wt == 2:               # address_table_lookups (solana-storage.proto field 6)
            ak = _first(v, 1)
            if ak:
                alt_tables.append(b58encode(ak))
    keys += loaded_w + loaded_r                # порядок индексов в v0-транзакции
    pump = PUMP_PROGRAM
    pswap = PUMPSWAP_PROGRAM
    names = {}

    def name(i):
        s = names.get(i)
        if s is None and 0 <= i < len(keys):
            s = names[i] = b58encode(keys[i])
        return s

    # --- 0-RPC форензика транзакции ---
    fee_payer = name(0) if keys else None
    signers = tuple(name(i) for i in range(min(num_req_sigs, len(keys))))

    cu_limit = cu_price = None
    for pidx, cdata in zip(top, top_data):
        if name(pidx) == COMPUTE_BUDGET_PROGRAM:
            lim, prc = _parse_compute_budget(cdata)
            if lim is not None:
                cu_limit = lim
            if prc is not None:
                cu_price = prc

    # Jito tip: любой из 8 tip-аккаунтов получил положительную дельту баланса
    jito_tip_lamports = 0
    jito_tip_account = None
    pre_map = {}
    post_map = {}
    if pre_bals and post_bals:
        n_b = min(len(keys), len(pre_bals), len(post_bals))
        for i in range(n_b):
            addr = name(i)
            pre_v, post_v = pre_bals[i], post_bals[i]
            pre_map[addr] = pre_v
            post_map[addr] = post_v
            if addr in JITO_TIP_ACCOUNTS and post_v > pre_v:
                delta = post_v - pre_v
                if delta > jito_tip_lamports:
                    jito_tip_lamports = delta
                    jito_tip_account = addr
    elif pre_bals:
        for i in range(min(len(keys), len(pre_bals))):
            pre_map[name(i)] = pre_bals[i]

    out = []
    pswap_out = []
    lp_out = []
    for idx, ixs in inner:
        outer = name(top[idx]) if idx < len(top) else None
        td = top_data[idx] if idx < len(top_data) else b""
        ta_raw = top_accs[idx] if idx < len(top_accs) else b""
        ta = tuple(name(b) for b in ta_raw) if ta_raw else ()
        for pidx, data in ixs:
            prog = name(pidx)
            if prog == pump:
                ev = decode_event(bytes(data[8:]))
                if ev:
                    out.append((ev, outer))
            elif prog == pswap:
                pev = decode_pumpswap_event(bytes(data[8:]))
                if pev:
                    pswap_out.append((pev, outer))
            elif prog in LAUNCHPAD_PROGRAMS:
                lev = decode_launchpad_event(prog, bytes(data[8:]), top_data=td, top_accounts=ta)
                if lev:
                    lp_out.append((lev, outer))

    tx_meta = {
        "tx_index": tx_index,
        "fee_payer": fee_payer,
        "signers": signers,
        "cu_limit": cu_limit,
        "cu_price": cu_price,
        "jito_tip_lamports": jito_tip_lamports,
        "jito_tip_account": jito_tip_account,
        "alt_tables": tuple(alt_tables),
        "pre_balances": pre_map,
        "post_balances": post_map,
        "pumpswap_events": pswap_out,
        "launchpad_events": lp_out,
    }
    return ("tx", slot, signature, False, out, tx_meta)


def parse(frame):
    """Обратно-совместимый разбор кадра Mirage -> 5-кортеж ("tx", slot, sig, failed, events)."""
    res = parse_rich(frame)
    if res[0] != "tx":
        return res
    return res[:5]


# ---------- подписка ----------
def _post(path, key, body):
    import requests
    r = None
    for kw in ({"params": {"api_key": key}}, {"headers": {"Authorization": f"Bearer {key}"}}):
        r = requests.post(f"{API}{path}", json=body, timeout=20, **kw)
        if r.status_code not in (401, 403):
            return r
    return r


def _items(j):
    if isinstance(j, list):
        return j
    if isinstance(j, dict):
        for k in ("data", "subscriptions", "items", "result"):
            if isinstance(j.get(k), list):
                return j[k]
    return []


def ensure_subscription(key, include_pumpswap=None, include_multi=None):
    """id сохранённой подписки на программу pump (+ опционально PumpSwap + Meteora DBC / LaunchLab)."""
    sid = os.environ.get("SOLAMI_MIRAGE_ID")
    if sid:
        return sid
    if include_pumpswap is None:
        include_pumpswap = os.environ.get("PUMPSWAP_TRACK", "1") != "0"
    if include_multi is None:
        include_multi = os.environ.get("MULTI_LAUNCHPAD", "1") != "0"
    if include_multi:
        label, flt = "clusterpulse-multi-v2", FILTER_MULTI
    elif include_pumpswap:
        label, flt = "clusterpulse-pump-v2", FILTER_V2
    else:
        label, flt = LABEL, FILTER
    r = _post("/mirage/list", key, {})
    if r is not None and r.ok:
        for s in _items(r.json()):
            if s.get("label") in (label, LABEL):
                if s.get("enabled") is False:
                    _post("/mirage/update", key, {"id": s["id"], "enabled": True})
                return s["id"]
    r = _post("/mirage/create", key, {"label": label, "filter": flt})
    if r is not None and r.ok:
        j = r.json()
        s = j if isinstance(j, dict) and "id" in j else (j.get("data") if isinstance(j, dict) else None) or {}
        if s.get("id"):
            if s.get("enabled") is False:
                _post("/mirage/update", key, {"id": s["id"], "enabled": True})
            return s["id"]
    code = r.status_code if r is not None else "?"
    text = (r.text[:300] if r is not None else "").replace(key, "<key>")
    raise RuntimeError(f"Mirage: не удалось создать подписку ({code}: {text}). "
                       f"Создай её в дашборде Solami (фильтр: account_include = [{PUMP_PROGRAM}], "
                       f"commitment confirmed) и впиши SOLAMI_MIRAGE_ID в .env")


def stream_url(key, sid):
    return STREAM.format(id=sid, key=key)

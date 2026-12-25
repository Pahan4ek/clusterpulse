"""state.py — состояние запусков и признаки (v1 + бесплатная 0-RPC форензика Mirage v2).

Каждое определение v1 повторяет retro/census.sql и retro/hidden.sql, иначе
модель, обученная на Dune, получит на вход не те числа:

  rs  = слот сделки - слот создания
  rt  = timestamp сделки - timestamp создания (секунды, из самих событий)
  tok = token_amount / 1e6; доля сапплая = tok / 1e9
  «дев» = CreateEvent.creator

Признаки 10 секунд (v1 модель — 100% обратная совместимость):
  dev_supply      купил дев в слоте 0, доля сапплая
  nondev_s0       купили в слоте 0 все, кроме дева
  s2_supply       все покупки в слотах 0-2
  s0_buyers       сколько разных не-девов купили в слоте 0
  multi_tx        транзакций в слотах 0-5, где торговало >1 кошелька (None, если ни одной)
  max_wal_per_tx  максимум кошельков в такой транзакции (None, если ни одной)
  n_wal_10s       разных кошельков со сделками за 10 с
  net_supply_10s  (купили - продали) за 10 с, доля сапплая
  dev_prev_30d / dev_prev_grad / dev_grad_rate — история дева (None, если истории нет)
  comp_before     запусков с тем же тикером от других девов за 30 мин до
  mayhem          режим mayhem

Признаки v2 (0 доп. RPC прямо из Mirage + rolling CabalGraph):
  all_in_median / all_in_gt85_share / pre_balance_cv   — отпечаток бёрнеров из pre_balances
  copaid_ratio / max_buyers_per_feepayer / dev_paid_for_others — общий Fee Payer
  contiguous_s0_run / jito_bundled_s0_buyers / jito_tip_sol    — точный Jito-бандл по tx_index
  same_cu_share / shared_alt_buyers                    — одинаковый ComputeBudget и общие ALT
  router_entropy_10s / direct_share_10s / n_progs_10s  — энтропия терминалов (органика!)
  buy_sell_ratio_10s / early_flip_share_10s / dup_sol_share_10s — микроструктура 10 с
  is_cashback_enabled / creator_neq_user / uri_reused  — поля CreateEvent
  cabal_wallets / cabal_share / cabal_max_co / is_repeat_cabal — память 7-дневного CabalGraph
"""
import math
import statistics
from collections import Counter, defaultdict, deque

from .launchpads import LAUNCHLAB_PROGRAM, METEORA_DBC_PROGRAM
from .pump_events import PUMP_PROGRAM

DIRECT_PROGRAMS = frozenset({PUMP_PROGRAM, METEORA_DBC_PROGRAM, LAUNCHLAB_PROGRAM})
SUPPLY = 1e9


class Launch:
    __slots__ = (
        "mint", "creator", "create_user", "symbol", "name", "uri", "token_program", "launchpad",
        "is_cashback", "slot", "ts", "mayhem", "seen_at",
        "trades", "tx_meta_10s", "scored", "stage2_done", "wallets", "last_ts", "grad_ts",
        "peak_mc", "n_tr", "features", "features_v2_data", "score", "v2_assessment",
        "gap", "create_sig", "create_tx_index", "create_fee_payer", "level", "alerted", "funding",
    )

    def __init__(self, ev, slot, seen_at, create_meta=None):
        self.mint = ev["mint"]
        self.creator = ev["creator"]
        self.create_user = ev.get("user", ev["creator"])
        self.symbol = ev["symbol"]
        self.name = ev["name"]
        self.uri = ev.get("uri", "")
        self.token_program = ev.get("token_program")
        self.launchpad = ev.get("launchpad") or "pump.fun"
        self.is_cashback = bool(ev.get("is_cashback_enabled"))
        self.slot = slot
        self.ts = ev["timestamp"]
        self.mayhem = 1.0 if ev.get("is_mayhem_mode") else 0.0
        self.seen_at = seen_at
        self.trades = []            # первые 5 минут: (rs, rt, sig, user, is_buy, sol, tok, outer)
        self.tx_meta_10s = []       # 0-RPC телеметрия сделок за первые 10 с (очищается после score)
        self.scored = False
        self.stage2_done = False
        # для исходов: кошелёк -> [first_rs, first_rt, spent, received]
        self.wallets = {}
        self.last_ts = self.ts
        self.grad_ts = None
        self.peak_mc = 0.0
        self.n_tr = 0
        self.features = None
        self.features_v2_data = None
        self.score = None
        self.v2_assessment = None
        self.gap = False            # запуск пересёк обрыв WebSocket — сделки неполные
        self.create_sig = None      # подпись транзакции создания (для поиска пополнителя дева)
        self.create_tx_index = create_meta.get("tx_index") if create_meta else None
        self.create_fee_payer = create_meta.get("fee_payer") if create_meta else None
        self.level = None
        self.alerted = False        # красный алерт ушёл в Telegram
        self.funding = None         # итог live/funding.analyse по ранним покупателям

    def add_trade(self, ev, slot, sig, outer, tx_meta=None):
        rs = slot - self.slot
        rt = ev["timestamp"] - self.ts
        sol = ev["sol_amount"] / 1e9
        tok = ev["token_amount"] / 1e6
        user, is_buy = ev["user"], ev["is_buy"]
        if rt <= 300:
            self.trades.append((rs, rt, sig, user, is_buy, sol, tok, outer))
        if rt <= 10 and tx_meta:
            pre_lam = (tx_meta.get("pre_balances") or {}).get(user)
            self.tx_meta_10s.append({
                "rs": rs,
                "rt": rt,
                "sig": sig,
                "user": user,
                "is_buy": is_buy,
                "sol": sol,
                "outer": outer,
                "tx_index": tx_meta.get("tx_index"),
                "fee_payer": tx_meta.get("fee_payer"),
                "cu_limit": tx_meta.get("cu_limit"),
                "cu_price": tx_meta.get("cu_price"),
                "jito_tip": tx_meta.get("jito_tip_lamports", 0),
                "alt_tables": tx_meta.get("alt_tables") or (),
                "pre_sol": (pre_lam / 1e9) if pre_lam is not None else None,
            })
        w = self.wallets.get(user)
        new = w is None
        if new:
            w = self.wallets[user] = [rs, rt, 0.0, 0.0]
        if is_buy:
            w[2] += sol
        else:
            w[3] += sol
        self.n_tr += 1
        self.last_ts = max(self.last_ts, ev["timestamp"])
        vs, vt = ev["virtual_sol_reserves"], ev["virtual_token_reserves"]
        if vt:
            self.peak_mc = max(self.peak_mc, vs / vt * 1e6)  # капитализация в SOL, как mc в census
        return new                  # новый кошелёк в этом запуске — для счётчика ботов

    # ---------- признаки v1 (100% идентичны retro/census.sql) ----------
    def features_10s(self, devdb, comp_before):
        cr = self.creator
        s0_buy_users, s0_sup, dev_sup, s2_sup, net10 = set(), 0.0, 0.0, 0.0, 0.0
        wal10 = set()
        tx_users = defaultdict(set)
        for rs, rt, sig, user, is_buy, sol, tok, outer in self.trades:
            if is_buy and rs == 0:
                s0_sup += tok
                if user == cr:
                    dev_sup += tok
                else:
                    s0_buy_users.add(user)
            if is_buy and rs <= 2:
                s2_sup += tok
            if rt <= 10:
                net10 += tok if is_buy else -tok
                wal10.add(user)
            if rs <= 5:
                tx_users[sig].add(user)
        multi = [len(u) for u in tx_users.values() if len(u) > 1]
        n30, g30 = devdb.history(cr, self.ts)
        f = {
            "dev_supply": dev_sup / SUPPLY,
            "nondev_s0": max(s0_sup - dev_sup, 0.0) / SUPPLY,
            "s2_supply": s2_sup / SUPPLY,
            "s0_buyers": float(len(s0_buy_users)),
            "multi_tx": float(len(multi)) if multi else None,
            "max_wal_per_tx": float(max(multi)) if multi else None,
            "dev_prev_30d": float(n30) if n30 else None,
            "dev_prev_grad": float(g30) if n30 else None,
            "dev_grad_rate": (g30 / n30) if n30 else None,
            "comp_before": float(comp_before),
            "mayhem": self.mayhem,
            "n_wal_10s": float(len(wal10)),
            "net_supply_10s": net10 / SUPPLY,
        }
        self.features = f
        return f

    # ---------- признаки v2 (0-RPC телеметрия Mirage + CabalGraph + Organicity) ----------
    def early_nondev_buyers(self, max_rs=10, max_rt=10):
        """Уникальные не-дев покупатели в раннем окне (для CabalGraph и WalletOrganicityCache)."""
        out, seen = [], set()
        for rs, rt, sig, user, is_buy, sol, tok, outer in self.trades:
            if is_buy and user != self.creator and rs <= max_rs and rt <= max_rt and user not in seen:
                seen.add(user)
                out.append(user)
        return out

    def features_v2(self, cabal_info=None, wallet_cache=None, uri_reused=0):
        """Бесплатная 0-RPC форензика первых 10 секунд (работает и в Mirage, и в logsSubscribe)."""
        cr = self.creator
        buys_10 = [(rs, rt, sig, u, sol, tok, outer) for rs, rt, sig, u, is_buy, sol, tok, outer in self.trades
                   if is_buy and rt <= 10]
        sells_10 = [(rs, rt, sig, u, sol, tok, outer) for rs, rt, sig, u, is_buy, sol, tok, outer in self.trades
                    if (not is_buy) and rt <= 10]
        nondev_buys = [b for b in buys_10 if b[3] != cr]
        nondev_buyers = {b[3] for b in nondev_buys}
        nondev_sellers = {s[3] for s in sells_10 if s[3] != cr}
        early_flips = nondev_buyers & nondev_sellers

        # 1. Энтропия роутеров (outer_program) прямо на 10с — ключевой контр-сигнал органики!
        first_outer = {}
        first_sol = {}
        for rs, rt, sig, u, sol, tok, outer in nondev_buys:
            if u not in first_outer:
                first_outer[u] = outer or "unknown"
                first_sol[u] = sol
        n_nb = len(first_outer)
        if n_nb:
            prog_counts = Counter(first_outer.values())
            direct_10s = sum(c for p, c in prog_counts.items() if p in DIRECT_PROGRAMS) / n_nb
            n_progs_10s = len(prog_counts)
            # нормализованная энтропия Шеннона (0 = все через 1 программу; 1 = ровное распределение по >=4 роутерам)
            ent = -sum((c / n_nb) * math.log2(c / n_nb) for c in prog_counts.values())
            router_entropy_10s = min(1.0, ent / 2.0)  # log2(4) = 2.0 -> 4+ роутера = 1.0
            sol_buckets = Counter(round(v, 3) for v in first_sol.values())
            dup_sol_share = sum(c for c in sol_buckets.values() if c > 1) / n_nb
        else:
            direct_10s = None
            n_progs_10s = 0
            router_entropy_10s = 0.0
            dup_sol_share = 0.0

        buy_vol = sum(b[4] for b in buys_10)
        sell_vol = sum(s[4] for s in sells_10)
        buy_sell_ratio = buy_vol / (buy_vol + sell_vol) if (buy_vol + sell_vol) > 0 else 1.0

        # 2. 0-RPC телеметрия Mirage (pre_balances, Fee Payer, tx_index / Jito, ComputeBudget, ALT)
        all_in_ratios = []
        pre_sols = []
        copaid_buyers = set()
        fp_to_buyers = defaultdict(set)
        dev_paid_for_others = 0
        cu_sigs = Counter()
        alt_to_buyers = defaultdict(set)
        jito_s0_buyers = set()
        jito_tip_sol = 0.0
        s0_tx_indices = set()
        seen_meta_buyer = set()

        for tm in self.tx_meta_10s:
            u = tm["user"]
            if not tm["is_buy"] or u == cr:
                continue
            fp = tm["fee_payer"]
            if fp:
                fp_to_buyers[fp].add(u)
                if fp != u:
                    copaid_buyers.add(u)
                    if fp == cr or (self.create_fee_payer and fp == self.create_fee_payer):
                        dev_paid_for_others += 1
            if tm["rs"] == 0:
                if tm["tx_index"] is not None:
                    s0_tx_indices.add(tm["tx_index"])
                if tm["jito_tip"] > 0:
                    jito_s0_buyers.add(u)
                    jito_tip_sol += tm["jito_tip"] / 1e9
            if tm["cu_price"] is not None or tm["cu_limit"] is not None:
                cu_sigs[(tm["cu_limit"], tm["cu_price"])] += 1
            for alt in tm["alt_tables"]:
                alt_to_buyers[alt].add(u)
            if u not in seen_meta_buyer:
                seen_meta_buyer.add(u)
                ps = tm["pre_sol"]
                if ps is not None and ps > 0.02 and tm["sol"] > 0:
                    # pre_sol включает купленный SOL + ренту/комиссии
                    all_in_ratios.append(min(1.0, tm["sol"] / ps))
                    pre_sols.append(ps)

        # Подряд идущие tx_index сразу после CreateEvent в слоте 0 (атомарный Jito-бандл!)
        contiguous_s0_run = 0
        if self.create_tx_index is not None and s0_tx_indices:
            cur = self.create_tx_index
            # покупки в самой транзакции создания + подряд в idx+1, idx+2, ...
            if cur in s0_tx_indices:
                contiguous_s0_run += 1
            nxt = cur + 1
            while nxt in s0_tx_indices:
                contiguous_s0_run += 1
                nxt += 1

        all_in_median = round(statistics.median(all_in_ratios), 4) if all_in_ratios else None
        all_in_gt85 = (sum(1 for r in all_in_ratios if r >= 0.85) / len(all_in_ratios)) if all_in_ratios else None
        pre_bal_cv = None
        if len(pre_sols) >= 3:
            mean_ps = statistics.mean(pre_sols)
            if mean_ps > 0:
                pre_bal_cv = round(statistics.pstdev(pre_sols) / mean_ps, 4)

        n_meta_buyers = len(seen_meta_buyer)
        copaid_ratio = (len(copaid_buyers) / n_meta_buyers) if n_meta_buyers else None
        max_buyers_fp = max((len(ws) for ws in fp_to_buyers.values()), default=0)
        same_cu_share = (cu_sigs.most_common(1)[0][1] / sum(cu_sigs.values())) if sum(cu_sigs.values()) >= 3 else None
        shared_alt_buyers = max((len(ws) for ws in alt_to_buyers.values()), default=0)

        # 3. CabalGraph + WalletOrganicityCache
        cab = cabal_info or {}
        org_tr_share, known_snipe_share, known_n = (0.0, 0.0, 0)
        if wallet_cache is not None and nondev_buyers:
            org_tr_share, known_snipe_share, known_n = wallet_cache.score_buyers(nondev_buyers)

        v2 = {
            "launchpad": self.launchpad,
            "has_mirage_meta": n_meta_buyers > 0,
            "n_nondev_buyers_10s": n_nb,
            "all_in_median": all_in_median,
            "all_in_gt85_share": round(all_in_gt85, 4) if all_in_gt85 is not None else None,
            "pre_balance_cv": pre_bal_cv,
            "copaid_ratio": round(copaid_ratio, 4) if copaid_ratio is not None else None,
            "max_buyers_per_feepayer": max_buyers_fp,
            "dev_paid_for_others": dev_paid_for_others,
            "contiguous_s0_run": contiguous_s0_run,
            "jito_bundled_s0_buyers": len(jito_s0_buyers),
            "jito_tip_sol": round(jito_tip_sol, 5),
            "same_cu_share": round(same_cu_share, 4) if same_cu_share is not None else None,
            "shared_alt_buyers": shared_alt_buyers,
            "router_entropy_10s": round(router_entropy_10s, 4),
            "direct_share_10s": round(direct_10s, 4) if direct_10s is not None else None,
            "n_progs_10s": n_progs_10s,
            "buy_sell_ratio_10s": round(buy_sell_ratio, 4),
            "early_flip_share_10s": round(len(early_flips) / n_nb, 4) if n_nb else 0.0,
            "dup_sol_share_10s": round(dup_sol_share, 4),
            "is_cashback_enabled": self.is_cashback,
            "creator_neq_user": self.creator != self.create_user,
            "uri_reused": int(uri_reused),
            "cabal_wallets": cab.get("cabal_wallets", []),
            "cabal_pairs": cab.get("cabal_pairs", 0),
            "cabal_max_co": cab.get("max_co_launches", 0),
            "cabal_share": cab.get("cabal_share", 0.0),
            "is_repeat_cabal": bool(cab.get("is_repeat_cabal", False)),
            "organic_trader_share": org_tr_share,
            "known_sniper_share": known_snipe_share,
            "known_wallets_10s": known_n,
        }
        self.features_v2_data = v2
        self.tx_meta_10s = []  # освобождаем память после расчёта на 10с
        return v2

    def features_5m(self):
        first = {}
        for rs, rt, sig, user, is_buy, sol, tok, outer in self.trades:
            if user == self.creator or not is_buy:
                continue
            if user not in first:
                first[user] = (rs, rt, outer)
        org = [(rs, outer) for rs, rt, outer in first.values() if rs > 0 and rt <= 300]
        if not org:
            return {"org_buyers_5m": 0, "direct_share": None, "top_prog_share": None, "n_progs": 0}
        progs = defaultdict(int)
        for _, outer in org:
            progs[outer] += 1
        return {
            "org_buyers_5m": len(org),
            "direct_share": sum(c for p, c in progs.items() if p in DIRECT_PROGRAMS) / len(org),
            "top_prog_share": max(progs.values()) / len(org),
            "n_progs": len(progs),
        }

    def outcome(self, is_bot=None):
        """Как census: «поздняя розница» = не дев, не бот, первая сделка после 5-го слота."""
        rest_n = rest_spent = rest_net = l5_spent = l5_net = dev_net = 0.0
        for u, (frs, frt, spent, recv) in self.wallets.items():
            net = recv - spent
            if u == self.creator:
                dev_net += net
                continue
            if is_bot and is_bot(u):
                continue
            if frs > 5:
                rest_n += 1; rest_spent += spent; rest_net += net
            if frt > 300:
                l5_spent += spent; l5_net += net
        return {"rest_n": rest_n, "rest_spent": rest_spent, "rest_net": rest_net,
                "l5_spent": l5_spent, "l5_net": l5_net, "dev_net": dev_net,
                "n_tr": self.n_tr, "n_wal": len(self.wallets), "peak_mc": self.peak_mc,
                "graduated": self.grad_ts is not None,
                "t_grad": (self.grad_ts - self.ts) if self.grad_ts else None,
                "last_ts": self.last_ts}


class TickerWindow:
    """Запуски за последние 30 минут по тикеру — для comp_before."""

    def __init__(self, span=1800):
        self.span = span
        self.q = deque()                       # (ts, sym, creator)
        self.by_sym = defaultdict(list)

    def add_and_count(self, symbol, creator, ts):
        while self.q and self.q[0][0] < ts - self.span:
            t, s, c = self.q.popleft()
            lst = self.by_sym.get(s)
            if lst:
                lst.pop(0)
                if not lst:
                    del self.by_sym[s]
        sym = (symbol or "").strip().lower()
        n = sum(1 for t, c in self.by_sym.get(sym, ()) if c != creator and t < ts)
        self.q.append((ts, sym, creator))
        self.by_sym[sym].append((ts, creator))
        return n

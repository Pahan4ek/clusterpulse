"""funding.py — кто пополнил ранних покупателей: отделяем кошельки дева от живых людей.

Для каждого раннего покупателя берём последнюю входящую SOL-транзакцию (>= 0.01 SOL)
перед его первой покупкой — это «пополнитель». Дальше:
  кластер дева  = кошельки, которых пополнил дев, пополнитель дева или другой кошелёк кластера;
  группа        = пополнитель (не биржа и не хаб) общий у 3+ покупателей, но с девом не связан;
  CEX Time Node = 3+ покупателя вывели похожие суммы SOL (±15%) с одной биржи в узком окне (10 мин) — 0 доп. RPC;
  2-hop транзит = проверка второго хопа для свежих прокладок (Master -> Transit -> Buyer);
  свежий        = у кошелька до покупки не больше 2 транзакций.
Биржи — dune_out/cex_solana.csv.gz; хаб — адрес с 1000+ транзакций за последние сутки.

Нужен RPC: RPC_URL, иначе Solami (SOLAMI_API_KEY), иначе Helius. Запросов на лаунч: ~4-8 на кошелёк.
"""
import csv
import gzip
import os
import statistics
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from live import mirage

ROOT = Path(__file__).resolve().parent.parent
MIN_FUND_LAMPORTS = 10_000_000          # 0.01 SOL
PRIOR_SIGS = 10                         # сколько транзакций до покупки смотрим
MAX_TX_PER_WALLET = 6                   # из них разбираем не больше
GROUP_MIN = 3
CEX_WINDOW_SEC = 600                    # 10-минутное окно для CEX Time Nodes
CEX_AMOUNT_TOL = 0.15                   # ±15% по сумме вывода SOL
MAX_TWO_HOP = 6                         # максимум транзитных прокладок на 2-й хоп


def rpc_url():
    u = os.environ.get("RPC_URL")
    if u:
        return u
    k = os.environ.get("SOLAMI_API_KEY")
    if k:
        return mirage.RPC.format(key=k)
    k = os.environ.get("HELIUS_API_KEY")
    return f"https://mainnet.helius-rpc.com/?api-key={k}" if k else None


class RPC:
    """JSON-RPC с общим ограничением запросов в секунду (потокобезопасно)."""

    def __init__(self, url=None, rps=None):
        import requests
        self.url = url or rpc_url()
        if not self.url:
            raise RuntimeError("нет RPC: задай SOLAMI_API_KEY, HELIUS_API_KEY или RPC_URL")
        self.s = requests.Session()
        self.lock = threading.Lock()
        rps = rps or float(os.environ.get("FUNDING_RPS", 40))
        self.min_dt, self.last = 1.0 / rps, 0.0
        self.calls = self.errors = 0
        self.last_err = None                 # для диагностики: последняя ошибка RPC (без ключа)

    def call(self, method, params, tries=3):
        for i in range(tries):
            with self.lock:
                dt = self.last + self.min_dt - time.time()
                if dt > 0:
                    time.sleep(dt)
                self.last = time.time()
            try:
                r = self.s.post(self.url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                                timeout=20)
                self.calls += 1
                if r.status_code == 429:
                    self.last_err = "HTTP 429"
                    time.sleep(1 + i)
                    continue
                j = r.json()
                if "error" in j:
                    self.errors += 1
                    self.last_err = f"{method}: {str(j['error'])[:200]}"
                    time.sleep(0.3 * (i + 1))
                    continue
                return j.get("result")
            except Exception as e:
                self.errors += 1
                self.last_err = f"{method}: {type(e).__name__}: {str(e).split('api_key=')[0].split('api-key=')[0][:150]}"
                time.sleep(0.5 * (i + 1))
        return None

    def sigs(self, addr, before=None, limit=1000):
        p = {"limit": limit}
        if before:
            p["before"] = before
        return self.call("getSignaturesForAddress", [addr, p]) or []

    def tx(self, sig):
        return self.call("getTransaction", [sig, {"encoding": "jsonParsed", "commitment": "confirmed",
                                                  "maxSupportedTransactionVersion": 0}])


def load_cex():
    p = ROOT / "dune_out" / "cex_solana.csv.gz"
    try:
        with gzip.open(p, "rt", encoding="utf-8") as fh:
            return {r["addr"]: r["cex_name"] for r in csv.DictReader(fh)}
    except OSError:
        return {}


def sol_in(tx, wallet):
    """Входящие SOL на wallet в транзакции (jsonParsed): [(источник, лампорты)]."""
    out = []
    if not tx or (tx.get("meta") or {}).get("err") is not None:
        return out
    ixs = list(tx["transaction"]["message"].get("instructions") or [])
    for g in tx["meta"].get("innerInstructions") or ():
        ixs += g.get("instructions") or []
    for ix in ixs:
        p = ix.get("parsed")
        if ix.get("program") != "system" or not isinstance(p, dict):
            continue
        info, t = p.get("info") or {}, p.get("type")
        if t in ("transfer", "transferWithSeed") and info.get("destination") == wallet:
            out.append((info.get("source"), int(info.get("lamports") or 0)))
        elif t in ("createAccount", "createAccountWithSeed") and info.get("newAccount") == wallet:
            out.append((info.get("source"), int(info.get("lamports") or 0)))
    return out


def funder_of(rpc, wallet, before_sig=None):
    """Последний пополнитель кошелька до транзакции before_sig."""
    sigs = rpc.sigs(wallet, before=before_sig, limit=PRIOR_SIGS)
    info = {"funder": None, "lamports": 0, "fund_ts": None, "n_prior": len(sigs)}
    for s in [s for s in sigs if not s.get("err")][:MAX_TX_PER_WALLET]:        # новые сначала
        ins = [(a, l) for a, l in sol_in(rpc.tx(s["signature"]), wallet)
               if a and a != wallet and l >= MIN_FUND_LAMPORTS]
        if ins:
            a, l = max(ins, key=lambda x: x[1])
            info.update(funder=a, lamports=l, fund_ts=s.get("blockTime"))
            break
    return info


def is_hub(rpc, addr):
    s = rpc.sigs(addr, limit=1000)
    return len(s) >= 1000 and (s[0].get("blockTime") or 0) - (s[-1].get("blockTime") or 0) < 86400


def detect_cex_time_nodes(infos, cex, window_sec=CEX_WINDOW_SEC, amount_tol=CEX_AMOUNT_TOL, min_wallets=GROUP_MIN):
    """Bubblemaps-style CEX Time Nodes (0 доп. RPC):
    режем биржи по временным окнам (10 мин) + близости суммы вывода SOL (±15%).
    Если >= 3 ранних покупателя вывели похожие суммы с одной биржи в одном окне — это CEX-кластер.
    """
    if not cex:
        return []
    by_ex = defaultdict(list)
    for w, info in infos.items():
        f = info.get("funder")
        ts = info.get("fund_ts")
        lam = info.get("lamports") or 0
        if f in cex and ts is not None and lam >= MIN_FUND_LAMPORTS:
            ex_name = str(cex[f]).strip()
            ex_group = ex_name.split()[0] if ex_name else f
            by_ex[ex_group].append((int(ts), lam, w, ex_name))

    candidates = []
    for ex_group, items in by_ex.items():
        if len(items) < min_wallets:
            continue
        items.sort(key=lambda x: x[0])
        n = len(items)
        for i in range(n):
            t0 = items[i][0]
            win = [x for x in items[i:] if x[0] - t0 <= window_sec]
            if len(win) < min_wallets:
                continue
            # группируем по близости суммы вывода SOL внутри временного окна
            win_by_amt = sorted(win, key=lambda x: x[1])
            for j in range(len(win_by_amt)):
                base_lam = win_by_amt[j][1]
                lo, hi = base_lam * (1.0 - amount_tol), base_lam * (1.0 + amount_tol)
                grp = [x for x in win_by_amt if lo <= x[1] <= hi]
                if len(grp) >= min_wallets:
                    ws = frozenset(x[2] for x in grp)
                    if len(ws) >= min_wallets:
                        candidates.append({
                            "cex": ex_group,
                            "wallets": sorted(ws),
                            "wallet_set": ws,
                            "window_start": min(x[0] for x in grp),
                            "window_end": max(x[0] for x in grp),
                            "median_sol": round(statistics.median(x[1] for x in grp) / 1e9, 3),
                        })

    # жадно выбираем непересекающиеся (или крупнейшие) CEX Time Nodes
    candidates.sort(key=lambda c: (-len(c["wallets"]), c["window_end"] - c["window_start"]))
    chosen, used = [], set()
    for c in candidates:
        rem = c["wallet_set"] - used
        if len(rem) < min_wallets:
            continue
        used |= rem
        chosen.append({
            "cex": c["cex"],
            "wallets": sorted(rem),
            "window_start": c["window_start"],
            "window_end": c["window_end"],
            "span_sec": c["window_end"] - c["window_start"],
            "median_sol": c["median_sol"],
        })
    return chosen


def analyse(rpc, dev, buyers, dev_before_sig=None, cex=None, workers=8, two_hop=True):
    """
    dev — кошелёк-создатель; buyers — {кошелёк: (подпись первой покупки, SOL в первые минуты)}.
    -> {"infos", "dev_info", "cluster", "groups", "fresh", "hubs", "share_sol", "n",
        "group_wallets", "cex_clusters", "cex_cluster_wallets", "two_hop_links"}
    """
    cex = load_cex() if cex is None else cex
    wallets = [w for w in buyers if w != dev]

    def fo(w):
        return funder_of(rpc, w, dev_before_sig if w == dev else buyers[w][0])

    with ThreadPoolExecutor(workers) as ex:
        res = list(ex.map(fo, wallets + [dev]))
    infos = dict(zip(wallets, res[:-1]))
    dev_info = res[-1]
    funders = Counter(i["funder"] for i in infos.values() if i["funder"])
    hubs = {f for f in funders if f in cex}
    cand = [f for f, n in funders.items() if n >= 2 and f not in hubs and f != dev and f not in buyers]
    if dev_info["funder"] and dev_info["funder"] not in cex:
        cand.append(dev_info["funder"])
    with ThreadPoolExecutor(workers) as ex:
        for f, hub in zip(cand, ex.map(lambda f: is_hub(rpc, f), cand)):
            if hub:
                hubs.add(f)
    if dev_info["funder"] in cex:
        hubs.add(dev_info["funder"])
    seeds = {dev}
    if dev_info["funder"] and dev_info["funder"] not in hubs:
        seeds.add(dev_info["funder"])
    cluster = set()
    changed = True
    while changed:                                   # кластер растёт, пока находятся связи
        changed = False
        for w, i in infos.items():
            if w not in cluster and i["funder"] and i["funder"] not in hubs and (
                    i["funder"] in seeds or i["funder"] in cluster):
                cluster.add(w)
                changed = True
        for w in list(cluster):                      # кошелёк кластера пополнил своего пополнителя
            f = infos[w]["funder"]
            if f in infos and f not in cluster and f not in hubs:
                cluster.add(f)
                changed = True
    # общий пополнитель кластера (не дев): тоже часть кластера
    groups = []
    for f, n in funders.items():
        if f in hubs or f in seeds or n < GROUP_MIN:
            continue
        ws = {w for w, i in infos.items() if i["funder"] == f}
        if ws & cluster:
            cluster |= ws
        else:
            groups.append({"funder": f, "wallets": sorted(ws)})

    # --- v2: CEX Time Nodes (0 доп. RPC) ---
    cex_clusters = detect_cex_time_nodes(infos, cex)
    cex_cluster_wallets = set().union(*[set(c["wallets"]) for c in cex_clusters]) if cex_clusters else set()

    # --- v2: ограниченный 2-й хоп (Master -> Transit -> Buyer) для топ-покупателей ---
    two_hop_links = []
    if two_hop:
        grouped_ws = set().union(*[set(g["wallets"]) for g in groups]) if groups else set()
        # берём до MAX_TWO_HOP уникальных пополнителей крупнейших несвязанных покупателей
        ranked = sorted(
            (w for w in wallets if w not in cluster and w not in grouped_ws),
            key=lambda w: -buyers[w][1],
        )
        hop1_to_ws = defaultdict(set)
        hop1_order = []
        for w in ranked:
            f = infos[w].get("funder")
            if f and f not in hubs and f not in seeds and f not in buyers and f not in cex:
                if f not in hop1_to_ws:
                    if len(hop1_order) >= MAX_TWO_HOP:
                        continue
                    hop1_order.append(f)
                hop1_to_ws[f].add(w)
        if hop1_order:
            with ThreadPoolExecutor(min(workers, len(hop1_order))) as ex:
                hop2_res = list(ex.map(lambda f: funder_of(rpc, f), hop1_order))
            hop2_parents = defaultdict(set)
            for f, h2 in zip(hop1_order, hop2_res):
                p = h2.get("funder")
                if not p or p == f or p in hubs or p in cex:
                    continue
                if h2.get("n_prior", 99) > 5:       # пропускаем старые активные транзитные адреса
                    continue
                if p in seeds or p in cluster:
                    for w in hop1_to_ws[f]:
                        cluster.add(w)
                        two_hop_links.append({"wallet": w, "transit": f, "root": p, "kind": "dev_2hop"})
                else:
                    hop2_parents[p] |= hop1_to_ws[f]
            for root, ws in hop2_parents.items():
                if len(ws) >= GROUP_MIN:
                    groups.append({"funder": root, "wallets": sorted(ws), "hops": 2})
                    for w in sorted(ws):
                        two_hop_links.append({"wallet": w, "transit": infos[w]["funder"], "root": root, "kind": "group_2hop"})

    total = sum(buyers[w][1] for w in wallets) or 1e-9
    group_wallets = set().union(*[set(g["wallets"]) for g in groups]) if groups else set()
    return {
        "n": len(wallets),
        "infos": infos,
        "dev_info": dev_info,
        "cluster": cluster,
        "groups": groups,
        "fresh": sum(1 for i in infos.values() if i["n_prior"] <= 2),
        "hubs": sorted(hubs),
        "share_sol": sum(buyers[w][1] for w in cluster) / total,
        "group_wallets": group_wallets,
        "cex_clusters": cex_clusters,
        "cex_cluster_wallets": cex_cluster_wallets,
        "two_hop_links": two_hop_links,
    }

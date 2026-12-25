"""cabal.py — скользящий 7-дневный Cabal Co-Trading Graph + кэш органичности кошельков + URI-трекер.

Работает полностью в памяти (+ лёгкая персистентность в SQLite WAL), 0 RPC, O(1) на T+10s:
  1. CabalGraph: запоминает пары не-бот кошельков, которые ВМЕСТЕ заходили в ранние слоты (rs <= 10)
     на разных запусках. Даже если кабал пополняет 4 кошелька с 4 разных бирж и делает 0 переводов
     друг другу, на 2-3-м совместном запуске граф мгновенно их связывает.
  2. WalletOrganicityCache: копит PnL/винрейт кошельков по закрытым запускам прямо из потока Mirage
     (аналог Smart Money / Organic Score без внешних API).
  3. UriTracker: ловит повторное использование одного и того же IPFS metadata URI за последние 24 ч
     (шаблонные скам-фермы и копикэты).
"""
from collections import defaultdict, deque
import re
from urllib.parse import urlsplit

_IPFS_CID_RE = re.compile(r"(?:ipfs://(?:ipfs/)?|/ipfs/)([A-Za-z0-9]{20,})([^?#]*)", re.I)
_AR_TX_RE = re.compile(r"(?:ar://|arweave\.net/)([A-Za-z0-9_-]{32,})([^?#]*)", re.I)


def normalize_uri(uri):
    """Один и тот же файл -> один ключ, какой бы шлюз ни стоял.

    У IPFS/Arweave адрес задаёт хеш и путь, поэтому query там только мусор. У обычного сайта query может
    быть адресом (`/metadata?mint=...`), его не трогаем: иначе разные токены слились бы в один шаблон.
    """
    u = (uri or "").strip()
    if not u:
        return ""
    m = _IPFS_CID_RE.search(u)
    if m:
        return f"ipfs:{m.group(1)}{m.group(2).rstrip('/')}"
    m = _AR_TX_RE.search(u)
    if m:
        return f"ar:{m.group(1)}{m.group(2).rstrip('/')}"
    try:
        p = urlsplit(u)
    except ValueError:      # адрес пишет создатель токена: "http://[x" не должен ронять сканер
        return u
    if p.scheme and p.netloc:
        return f"{p.scheme.lower()}://{p.netloc.lower()}{p.path.rstrip('/')}" + (f"?{p.query}" if p.query else "")
    return u.split("#", 1)[0].rstrip("/")

CABAL_WINDOW_SEC = 7 * 86400
CABAL_MAX_WALLETS_PER_LAUNCH = 25      # защита от O(n^2) на аномально массовых слотах
CABAL_MAX_EDGES = 250_000
URI_WINDOW_SEC = 24 * 3600
WALLET_CACHE_MAX = 200_000

CABAL_SCHEMA = """
CREATE TABLE IF NOT EXISTS cabal_edges (
    w1 TEXT NOT NULL,
    w2 TEXT NOT NULL,
    co_count INTEGER NOT NULL,
    last_ts INTEGER NOT NULL,
    last_mint TEXT,
    PRIMARY KEY (w1, w2)
);
CREATE INDEX IF NOT EXISTS idx_cabal_last_ts ON cabal_edges(last_ts);
"""


def _pair(a, b):
    return (a, b) if a < b else (b, a)


class CabalGraph:
    """7-дневный граф совместных ранних покупок (co-trading) без переводов между кошельками."""

    def __init__(self, conn=None, window_sec=CABAL_WINDOW_SEC):
        self.conn = conn
        self.window_sec = window_sec
        self.edges = {}          # (w1, w2) -> [count, last_ts, last_mint]
        self._node_deg = defaultdict(int)
        self._last_prune = 0
        if conn is not None:
            conn.executescript(CABAL_SCHEMA)
            self._load_recent()

    def _load_recent(self):
        if self.conn is None:
            return
        rows = self.conn.execute(
            "select w1, w2, co_count, last_ts, last_mint from cabal_edges order by last_ts desc limit ?",
            (CABAL_MAX_EDGES,),
        ).fetchall()
        for w1, w2, cnt, ts, mint in rows:
            self.edges[(w1, w2)] = [cnt, ts, mint]
            self._node_deg[w1] += 1
            self._node_deg[w2] += 1

    def _select_wallets(self, early_wallets, prioritize_known=False):
        """Deduplicate preserving caller order (NOT Base58 lexicographic) so '111...' decoys cannot evict 'z...' cabal wallets."""
        seen = set()
        ordered = []
        for w in early_wallets:
            if w and w not in seen:
                seen.add(w)
                ordered.append(w)
        if len(ordered) <= CABAL_MAX_WALLETS_PER_LAUNCH:
            return sorted(ordered)
        if prioritize_known:
            known = [w for w in ordered if self._node_deg.get(w, 0) > 0]
            rest = [w for w in ordered if self._node_deg.get(w, 0) == 0]
            picked = (known + rest)[:CABAL_MAX_WALLETS_PER_LAUNCH]
        else:
            picked = ordered[:CABAL_MAX_WALLETS_PER_LAUNCH]
        return sorted(picked)

    def check_launch(self, early_wallets, now_ts, min_co_launches=2):
        """Проверка нового запуска на T+10s ДО записи его рёбер. O(k^2), k <= 25 (< 0.1 мс, 0 RPC).
        min_co_launches=2 означает: пара уже встречалась вместе минимум на 2 ПРОШЛЫХ запусках
        (т.е. текущий запуск — 3-й совместный!).
        """
        ws = self._select_wallets(early_wallets, prioritize_known=True)
        if len(ws) < 2:
            return {
                "cabal_wallets": [],
                "cabal_pairs": 0,
                "max_co_launches": 0,
                "cabal_share": 0.0,
                "is_repeat_cabal": False,
                "edges": [],
            }
        cutoff = now_ts - self.window_sec
        hit_wallets = set()
        hit_edges = []
        max_co = 0
        for i in range(len(ws)):
            a = ws[i]
            for j in range(i + 1, len(ws)):
                b = ws[j]
                rec = self.edges.get((a, b))
                if rec and rec[1] >= cutoff and rec[0] >= min_co_launches:
                    cnt = rec[0] + 1      # включая текущий запуск!
                    hit_wallets.add(a)
                    hit_wallets.add(b)
                    hit_edges.append({"w1": a, "w2": b, "co_launches": cnt, "prev_mint": rec[2]})
                    if cnt > max_co:
                        max_co = cnt
        share = len(hit_wallets) / len(ws)
        # считаем устойчивым кабалом: >= 3 кошелька в связке ИЛИ пара с >= 3 совместными запусками
        is_cabal = (len(hit_wallets) >= 3) or (max_co >= 3 and len(hit_edges) >= 1)
        return {
            "cabal_wallets": sorted(hit_wallets),
            "cabal_pairs": len(hit_edges),
            "max_co_launches": max_co,
            "cabal_share": round(share, 4),
            "is_repeat_cabal": is_cabal,
            "edges": hit_edges[:30],
        }

    def record_launch(self, mint, ts, early_wallets, is_bot=None):
        """Записывает совместные ранние входы (не-ботов) в 7-дневный граф."""
        filtered = [w for w in early_wallets if not (is_bot and is_bot(w))]
        ws = self._select_wallets(filtered, prioritize_known=True)
        if len(ws) < 2:
            return
        cutoff = ts - self.window_sec
        batch = []
        for i in range(len(ws)):
            a = ws[i]
            for j in range(i + 1, len(ws)):
                key = (a, ws[j])
                rec = self.edges.get(key)
                if rec and rec[1] >= cutoff:
                    if rec[2] == mint:
                        continue
                    rec[0] += 1
                    rec[1] = ts
                    rec[2] = mint
                else:
                    if key not in self.edges:
                        self._node_deg[a] += 1
                        self._node_deg[ws[j]] += 1
                    rec = self.edges[key] = [1, ts, mint]
                if self.conn is not None and rec[0] >= 2:      # в SQLite пишем только повторы (экономим диск)
                    batch.append((key[0], key[1], rec[0], int(ts), mint))
        if batch and self.conn is not None:
            self.conn.executemany(
                "insert or replace into cabal_edges(w1, w2, co_count, last_ts, last_mint) values (?,?,?,?,?)",
                batch,
            )
        if len(self.edges) > CABAL_MAX_EDGES or (ts - self._last_prune > 3600):
            self._prune(cutoff, ts)

    def _drop_edge(self, key):
        del self.edges[key]
        for w in key:
            self._node_deg[w] -= 1
            if self._node_deg[w] <= 0:
                del self._node_deg[w]      # иначе за недели копятся миллионы кошельков с нулём

    def _prune(self, cutoff, now_ts):
        self._last_prune = now_ts
        stale = [k for k, v in self.edges.items() if v[1] < cutoff]
        for k in stale:
            self._drop_edge(k)
        if len(self.edges) > CABAL_MAX_EDGES:
            # оставляем самые свежие и частые рёбра
            drop = sorted(self.edges.items(), key=lambda kv: (kv[1][0], kv[1][1]))[:len(self.edges) - CABAL_MAX_EDGES]
            for k, _ in drop:
                self._drop_edge(k)
        if self.conn is not None:
            self.conn.execute("delete from cabal_edges where last_ts < ?", (int(cutoff),))


class WalletOrganicityCache:
    """Локальный профиль кошельков из закрытых запусков Mirage (0 внешних API).

    Отделяет:
      - organic_traders: торговали на >= 3 запусках, не были в кластерах девов, имеют реалистичный PnL;
      - known_cabal_snipers: ранее были в red-кластере дева или стабильно выходили в плюс на ловушках.
    """

    def __init__(self, max_wallets=WALLET_CACHE_MAX):
        self.max_wallets = max_wallets
        # wallet -> [n_launches, n_wins, sol_in, sol_net, red_cluster_hits]
        self.stats = {}

    def record_outcome(self, wallets_dict, creator, cluster_wallets=(), is_bot=None):
        """wallets_dict: {addr: [first_rs, first_rt, spent, received]}."""
        cl = set(cluster_wallets or ())
        for u, (frs, frt, spent, recv) in wallets_dict.items():
            if u == creator or (is_bot and is_bot(u)) or spent < 0.01:
                continue
            st = self.stats.get(u)
            if st is None:
                if len(self.stats) >= self.max_wallets:
                    continue
                st = self.stats[u] = [0, 0, 0.0, 0.0, 0]
            st[0] += 1
            net = recv - spent
            if net > 0:
                st[1] += 1
            st[2] += spent
            st[3] += net
            if u in cl:
                st[4] += 1

    def score_buyers(self, buyers):
        """Для набора ранних покупателей нового токена: (organic_share, known_sniper_share, known_count)."""
        ws = list(set(buyers))
        if not ws:
            return 0.0, 0.0, 0
        org = snipe = known = 0
        for u in ws:
            st = self.stats.get(u)
            if not st or st[0] < 2:
                continue
            known += 1
            n, wins, sol_in, sol_net, cl_hits = st
            if cl_hits >= 1:
                snipe += 1
            elif n >= 3 and cl_hits == 0:
                org += 1
        return round(org / len(ws), 4), round(snipe / len(ws), 4), known


class UriTracker:
    """Отслеживает повторное использование одного metadata URI за последние 24 ч (шаблонные скам-фермы)."""

    def __init__(self, span=URI_WINDOW_SEC):
        self.span = span
        self.q = deque()             # (ts, uri_norm, creator)
        self.by_uri = defaultdict(list)

    def add_and_count(self, uri, creator, ts):
        u = normalize_uri(uri)
        while self.q and self.q[0][0] < ts - self.span:
            _, old_u, _ = self.q.popleft()
            lst = self.by_uri.get(old_u)
            if lst:
                lst.pop(0)
                if not lst:
                    del self.by_uri[old_u]
        if not u:
            return 0
        prev = len(self.by_uri.get(u, ()))
        self.q.append((ts, u, creator))
        self.by_uri[u].append((ts, creator))
        return prev

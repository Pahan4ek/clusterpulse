# -*- coding: utf-8 -*-
"""
live_scorer.py — живой скорер ClusterPulse

Поток: WebSocket logsSubscribe на программу pump (commitment confirmed).
Из логов каждой транзакции достаём события CreateEvent / TradeEvent /
CompleteEvent. Это бесплатно по RPC-кредитам: ни одного getTransaction
на запуск. Внешняя программа (прямой вызов pump или роутер терминала)
берётся из того же лога.

Через DECIDE_AFTER секунд после создания запуска считаем признаки первых
10 секунд (ровно как в retro/census.sql), прогоняем модель
model/live_model.json и пишем результат в live.db. Красный уровень —
в консоль и, если заданы TG_BOT_TOKEN и TG_CHAT_ID, в Telegram.
Через 5 минут — второй этап: сколько ранних покупателей и через какие
программы зашли. Когда запуск затих — пишем исход (для своей разметки).

Подготовка (один раз):
    python -m live.devdb --seed        # история девов из dune_out/census_*

Запуск:
    python live_scorer.py                      # живой поток
    python live_scorer.py --record raw.jsonl   # и писать сырые сообщения (первые 20k, см. --record-max)
    python live_scorer.py --replay raw.jsonl   # прогнать записанное, без сети

Источник данных (--source, по умолчанию auto):
    mirage — Solami Mirage: Yellowstone geyser поверх WebSocket, транзакции целиком,
             события pump из внутренних инструкций, без добора getTransaction.
             Нужен SOLAMI_API_KEY (MirageStream + MirageManage) или SOLAMI_MIRAGE_ID.
    ws     — logsSubscribe: WS_URL из .env, иначе Solami (SOLAMI_API_KEY), иначе Helius.
    auto   — mirage, если есть SOLAMI_API_KEY, иначе ws.
    python live_scorer.py --source mirage --record raw_mirage.jsonl   # писать кадры Mirage (base64)
"""
import argparse
import asyncio
import json
import os
import queue
import sqlite3
import sys
import threading
import time
from collections import deque
from pathlib import Path

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

try:
    from dotenv import load_dotenv
    load_dotenv(ROOT / ".env")
except ImportError:
    pass

from live import funding as fundmod
from live import mirage
from live import scoring_v2
from live.attestation import ATTESTATION_SCHEMA, AttestationIssuer
from live.cabal import CabalGraph, UriTracker, WalletOrganicityCache
from live.devdb import DevDB
from live.launchpads import LaunchpadPoolRegistry
from live.model import Model
from live.pump_events import PUMP_PROGRAM, SOL_QUOTE, events_from_logs, events_from_tx
from live.pumpswap import FakeGradDetector
from live.state import Launch, TickerWindow

DECIDE_AFTER = float(os.environ.get("DECIDE_AFTER", 12))     # с после создания: 10 с окна + запас на confirmed
STAGE2_AFTER = 305
EVICT_SILENT = 3600          # запуск без сделок час -> пишем исход, выкидываем из памяти
EVICT_AGE = 86400
PENDING_TTL = 15             # сделки по минту, чьё создание ещё не пришло
MIN_WALLETS_ALERT = int(os.environ.get("MIN_WALLETS_ALERT", 3))
LIVE_DB = ROOT / "live.db"
MODEL_PATH = ROOT / os.environ.get("MODEL_PATH", "model/live_model.json")
ALERT_LANG = os.environ.get("ALERT_LANG", "en")   # язык алертов в Telegram: en | ru
DEV_DB = ROOT / "devdb.sqlite"

SCHEMA = """
CREATE TABLE IF NOT EXISTS scores (
    mint TEXT PRIMARY KEY, creator TEXT, symbol TEXT, name TEXT, c_ts INTEGER, c_slot INTEGER,
    score REAL, level TEXT, reasons TEXT, features TEXT, scored_at INTEGER, lag_s REAL);
CREATE TABLE IF NOT EXISTS scores_v2 (
    mint TEXT PRIMARY KEY, pred_v2 REAL, trap_risk_pct REAL, organicity REAL, quadrant TEXT,
    level_v2 TEXT, flags TEXT, waterfall TEXT, features_v2 TEXT, scored_at INTEGER);
CREATE TABLE IF NOT EXISTS stage2 (
    mint TEXT PRIMARY KEY, org_buyers_5m INTEGER, direct_share REAL, top_prog_share REAL,
    n_progs INTEGER, flag TEXT, at INTEGER);
CREATE TABLE IF NOT EXISTS funding (
    mint TEXT PRIMARY KEY, n_early INTEGER, n_cluster INTEGER, share_sol REAL, n_fresh INTEGER,
    n_groups INTEGER, dev_funder TEXT, cluster TEXT, real_spent REAL, real_net REAL, at INTEGER);
CREATE TABLE IF NOT EXISTS funding_v2 (
    mint TEXT PRIMARY KEY, cex_clusters TEXT, two_hop_links TEXT, at INTEGER);
CREATE TABLE IF NOT EXISTS fake_graduations (
    pool TEXT PRIMARY KEY, mint TEXT, kind TEXT, severity TEXT, creator TEXT,
    quote_sol REAL, drain_share REAL, reason TEXT, slot INTEGER, sig TEXT, ts INTEGER, at INTEGER);
CREATE TABLE IF NOT EXISTS outcomes (
    mint TEXT PRIMARY KEY, graduated INTEGER, t_grad INTEGER, last_ts INTEGER, n_tr INTEGER,
    n_wal INTEGER, peak_mc REAL, rest_n INTEGER, rest_spent REAL, rest_net REAL,
    l5_spent REAL, l5_net REAL, dev_net REAL, closed TEXT, at INTEGER);
"""

REASON_TEXT = {
    "dev_supply": lambda v: f"дев выкупил {v:.0%} сапплая в первом блоке",
    "nondev_s0": lambda v: f"другие кошельки выкупили {v:.0%} в первом блоке",
    "s2_supply": lambda v: f"{v:.0%} сапплая выкуплено за первые 3 слота",
    "s0_buyers": lambda v: f"{v:.0f} покупателей в первом блоке, кроме дева",
    "multi_tx": lambda v: f"{v:.0f} транзакций с несколькими кошельками на старте",
    "max_wal_per_tx": lambda v: f"до {v:.0f} кошельков в одной транзакции",
    "dev_prev_30d": lambda v: f"у дева {v:.0f} запусков за 30 дней",
    "dev_prev_grad": lambda v: f"у дева {v:.0f} выходов на AMM за 30 дней",
    "dev_grad_rate": lambda v: f"доля выходов на AMM у дева {v:.1%}",
    "comp_before": lambda v: f"{v:.0f} запусков с этим тикером за 30 мин",
    "mayhem": lambda v: "режим mayhem",
    "n_wal_10s": lambda v: f"{v:.0f} кошельков за 10 с",
    "net_supply_10s": lambda v: f"за 10 с чистыми выкуплено {v:.0%}",
}


REASON_TEXT_EN = {
    "dev_supply": lambda v: f"dev bought {v:.0%} of supply in the first block" if v >= 0.005
                            else "dev bought nothing in the first block",
    "nondev_s0": lambda v: f"other wallets bought {v:.0%} of supply in the first block" if v >= 0.005
                           else "no other wallets in the first block",
    "s2_supply": lambda v: f"{v:.0%} of supply bought in the first 3 slots" if v >= 0.005
                           else "almost nobody bought in the first 3 slots",
    "s0_buyers": lambda v: f"{v:.0f} non-dev buyers in the first block",
    "multi_tx": lambda v: f"{v:.0f} multi-wallet transactions at launch",
    "max_wal_per_tx": lambda v: f"up to {v:.0f} wallets in one transaction",
    "dev_prev_30d": lambda v: f"dev launched {v:.0f} tokens in 30 days",
    "dev_prev_grad": lambda v: f"dev had {v:.0f} graduations in 30 days",
    "dev_grad_rate": lambda v: f"dev graduation rate {v:.1%}",
    "comp_before": lambda v: f"{v:.0f} launches with this ticker in 30 min",
    "mayhem": lambda v: "mayhem mode",
    "n_wal_10s": lambda v: f"{v:.0f} wallets in 10 s",
    "net_supply_10s": lambda v: f"{v:.0%} net supply bought in 10 s" if v > 0 else "net selling in the first 10 s",
}


NA_TEXT = {   # признак не определён (None): что это значит для человека
    "en": {"dev_prev_30d": "fresh dev: no launches in the last 30 days",
           "dev_prev_grad": "fresh dev: no launches in the last 30 days",
           "dev_grad_rate": "fresh dev: no launches in the last 30 days",
           "multi_tx": "no multi-wallet transactions at launch",
           "max_wal_per_tx": "no multi-wallet transactions at launch"},
    "ru": {"dev_prev_30d": "новый дев: ни одного запуска за 30 дней",
           "dev_prev_grad": "новый дев: ни одного запуска за 30 дней",
           "dev_grad_rate": "новый дев: ни одного запуска за 30 дней",
           "multi_tx": "нет транзакций с несколькими кошельками на старте",
           "max_wal_per_tx": "нет транзакций с несколькими кошельками на старте"},
}


def reason_text(k, v, lang="en"):
    if v is None:
        return NA_TEXT[lang].get(k, f"{k}: no data")
    return (REASON_TEXT_EN if lang == "en" else REASON_TEXT)[k](v)


def _hide(text):
    """Ключи в URL не должны попадать в лог."""
    for k in ("api-key=", "api_key="):
        text = text.split(k)[0]
    return text


def solami_key():
    return os.environ.get("SOLAMI_API_KEY") or None


def ws_url():
    u = os.environ.get("WS_URL")
    if u:
        return u
    if solami_key():
        return mirage.WS.format(key=solami_key())
    key = os.environ.get("HELIUS_API_KEY")
    if not key:
        sys.exit("[FATAL] нет ни WS_URL, ни SOLAMI_API_KEY, ни HELIUS_API_KEY в .env")
    return f"wss://mainnet.helius-rpc.com/?api-key={key}"


def rpc_url():
    u = os.environ.get("RPC_URL")
    if u:
        return u
    if solami_key():
        return mirage.RPC.format(key=solami_key())
    key = os.environ.get("HELIUS_API_KEY")
    return f"https://mainnet.helius-rpc.com/?api-key={key}" if key else None


def get_tx(url, sig):
    """getTransaction с парой повторов: confirmed-транзакция появляется в RPC не мгновенно."""
    import requests
    body = {"jsonrpc": "2.0", "id": 1, "method": "getTransaction",
            "params": [sig, {"encoding": "jsonParsed", "commitment": "confirmed",
                             "maxSupportedTransactionVersion": 0}]}
    for delay in (0, 0.5, 1.5):
        time.sleep(delay)
        try:
            res = requests.post(url, json=body, timeout=10).json().get("result")
        except Exception:
            res = None
        if res:
            return res
    return None


class Telegram:
    """Отправка в фоновом потоке: сеть не должна тормозить приём WebSocket."""

    def __init__(self):
        self.token = os.environ.get("TG_BOT_TOKEN")
        self.chat = os.environ.get("TG_CHAT_ID")
        self.on = bool(self.token and self.chat)
        self.q = queue.Queue(maxsize=200)
        self.sent = {}                 # mint -> message_id алерта: на него отвечаем исходом
        if self.on:
            threading.Thread(target=self._loop, daemon=True).start()

    def check(self):
        """Бот видит канал и может в нём писать? Ничего не постит."""
        if not self.on:
            return
        import requests
        api = f"https://api.telegram.org/bot{self.token}"
        try:
            ch = requests.get(f"{api}/getChat", params={"chat_id": self.chat}, timeout=10).json()
            if not ch.get("ok"):
                print(f"[TG] ERR: {ch.get('description')} — check TG_CHAT_ID and that the bot is in the channel")
                return
            me = requests.get(f"{api}/getChatMember", params={"chat_id": self.chat,
                              "user_id": self.token.split(":")[0]}, timeout=10).json()
            st = (me.get("result") or {}).get("status")
            ok = st in ("administrator", "creator")
            print(f"[TG] {'OK' if ok else 'ERR'}: channel '{ch['result'].get('title')}', bot status: {st}"
                  + ("" if ok else " — make the bot an admin with 'Post messages'"))
        except Exception as e:
            print(f"[TG] check failed: {type(e).__name__}: {str(e).split('/bot')[0]}")

    def send(self, text, mint=None, reply_to=None):
        """text — HTML. mint: запомнить message_id под этим минтом; reply_to: ответить на алерт этого минта."""
        if not self.on or (reply_to and reply_to not in self.sent):
            return
        try:
            self.q.put_nowait((text, mint, reply_to))
        except queue.Full:
            print("    [TG] очередь переполнена, алерт пропущен")

    def _loop(self):
        import requests
        url = f"https://api.telegram.org/bot{self.token}/sendMessage"
        while True:
            text, mint, reply_to = self.q.get()
            body = {"chat_id": self.chat, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
            if reply_to:
                body["reply_parameters"] = {"message_id": self.sent[reply_to], "allow_sending_without_reply": True}
            for _ in range(3):
                try:
                    r = requests.post(url, json=body, timeout=10)
                    if r.status_code == 429:           # лимит Telegram: ждём, сколько сказали
                        time.sleep(r.json().get("parameters", {}).get("retry_after", 5))
                        continue
                    j = r.json()
                    if not j.get("ok"):
                        print(f"    [TG] ERR {r.status_code}: {j.get('description')}")
                    elif mint:
                        self.sent[mint] = j["result"]["message_id"]
                    break
                except Exception as e:
                    print(f"    [TG] не отправилось: {str(e).split('/bot')[0]}")
                    time.sleep(2)


class Scorer:
    def __init__(self, replay=False, live_db=LIVE_DB, dev_db=DEV_DB):
        self.replay = replay
        self.model = Model(MODEL_PATH)
        self.devdb = DevDB(dev_db)
        if not self.devdb.conn.execute("select 1 from launches limit 1").fetchone():
            print("[!] dev history is empty — run: python -m live.devdb --seed")
        self.db = sqlite3.connect(live_db, timeout=30)
        self.db.execute("pragma journal_mode=wal")
        self.db.executescript(SCHEMA)
        self.tickers = TickerWindow()
        self.uris = UriTracker()
        self.uri_reused = {}
        self.cabal = CabalGraph(self.db)
        self.wallet_cache = WalletOrganicityCache()
        self.fake_grad = FakeGradDetector()
        self.lp_registry = LaunchpadPoolRegistry()
        self.attester = AttestationIssuer(
            conn=self.db,
            key_path=None if replay else (ROOT / ".attestation_key.json"),
        )
        self.wal_launches = {}       # кошелёк -> в скольких запусках торговал (для отсева ботов)
        self.launches = {}
        self.comp = {}
        self.pending = {}            # mint -> [(t, ev, slot, sig, outer)]
        self.skip = set()            # минты, которые не трогаем (mayhem)
        self.refetch = deque()       # (sig, slot) транзакций с обрезанными логами
        self.can_refetch = not replay and bool(rpc_url())
        self.tg = Telegram()
        # проверка пополнений ранних покупателей у красных алертов: в фоне, через RPC
        self.fund_pool = self.fund_rpc = None
        self.fund_done = queue.Queue()
        self.funder_seen = {}        # пополнитель -> [(символ, сколько ранних покупателей пополнил, ts)]
        if not replay and os.environ.get("FUNDING", "1") != "0" and fundmod.rpc_url():
            from concurrent.futures import ThreadPoolExecutor
            self.fund_rpc = fundmod.RPC()
            self.fund_pool = ThreadPoolExecutor(2)
            self.cex = fundmod.load_cex()
        self.clock = 0.0             # в режиме replay — время последнего события
        self.started = time.time()
        self.source = "replay" if replay else "?"
        self.st = dict(msgs=0, failed_tx=0, creates=0, creates_other_quote=0, trades=0,
                       trades_unknown=0, completes=0, scored=0, red=0, yellow=0, stage2=0, closed=0)

    def now(self):
        return self.clock if self.replay else time.time()

    # ---------- входящие ----------
    def on_frame(self, frame):
        """Кадр Solami Mirage (bytes SubscribeUpdate): транзакция целиком + 0-RPC телеметрия v2."""
        u = mirage.parse_rich(frame)
        if u[0] != "tx":
            return
        _, slot, sig, failed, events, tx_meta = u
        self.st["msgs"] += 1
        if failed:
            self.st["failed_tx"] += 1
            return
        self.dispatch(events, slot, sig, tx_meta=tx_meta)
        lp_reg = getattr(self, "lp_registry", None)
        if lp_reg is not None and tx_meta.get("launchpad_events"):
            lp_dispatched = []
            for lev, outer in tx_meta["launchpad_events"]:
                for norm_ev in lp_reg.resolve(lev, tx_meta=tx_meta):
                    if self.replay and norm_ev.get("ts_synthetic") and self.clock > 0:
                        norm_ev["timestamp"] = int(self.clock)
                    lp_dispatched.append((norm_ev, outer))
            if lp_dispatched:
                self.dispatch(lp_dispatched, slot, sig, tx_meta=tx_meta)
        for pev, _ in tx_meta.get("pumpswap_events") or ():
            self.on_pumpswap_event(pev, slot, sig)

    def on_message(self, raw):
        if isinstance(raw, (bytes, bytearray)):
            self.on_frame(raw)
            return
        if raw.startswith('{"m":'):              # записанный кадр Mirage (--record в режиме mirage)
            import base64
            self.on_frame(base64.b64decode(json.loads(raw)["m"]))
            return
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            self.st["bad_json"] = self.st.get("bad_json", 0) + 1      # обрезанная строка записи и т.п.
            return
        if "result" in msg and "id" in msg:
            print(f"[OK] подписка logsSubscribe #{msg['result']}")
            return
        if msg.get("method") != "logsNotification":
            if "error" in msg:
                print(f"[WS ERR] {msg['error']}")
            return
        self.st["msgs"] += 1
        res = msg["params"]["result"]
        slot = res["context"]["slot"]
        val = res["value"]
        if val.get("err") is not None:
            self.st["failed_tx"] += 1
            return
        sig = val["signature"]
        logs = val.get("logs") or []
        if "Log truncated" in logs and self.can_refetch:     # строка бывает и не последней
            # хвост лога обрезан: события в нём неполные. Берём всю транзакцию через RPC
            self.st["truncated"] = self.st.get("truncated", 0) + 1
            self.refetch.append((sig, slot))
            return
        self.dispatch(events_from_logs(logs), slot, sig)

    def dispatch(self, events, slot, sig, tx_meta=None):
        for ev, outer in events:
            if self.replay:
                self.clock = max(self.clock, float(ev["timestamp"]))
            k = ev["kind"]
            if k == "create":
                self.on_create(ev, slot, sig, create_meta=tx_meta)
            elif k == "trade":
                self.on_trade(ev, slot, sig, outer, tx_meta=tx_meta)
            elif k == "complete":
                self.on_complete(ev)

    def on_pumpswap_event(self, ev, slot, sig):
        """Обработка событий PumpSwap AMM: Fake Graduation (обход кривой) и быстрый вынос LP."""
        fg = getattr(self, "fake_grad", None)
        if fg is None:
            return
        if self.replay:
            self.clock = max(self.clock, float(ev.get("timestamp") or 0))
        kind = ev.get("kind")
        alert = None
        if kind == "create_pool":
            alert = fg.on_create_pool(ev, slot, sig, is_graduated_fn=self.devdb.is_graduated)
        elif kind == "withdraw":
            alert = fg.on_withdraw(ev, slot, sig)
        if not alert:
            return
        self.st["fake_grads"] = self.st.get("fake_grads", 0) + 1
        try:
            self.db.execute(
                "insert or replace into fake_graduations values (?,?,?,?,?,?,?,?,?,?,?,?)",
                (alert["pool"], alert.get("mint"), alert["kind"], alert["severity"],
                 alert.get("creator") or alert.get("user"),
                 alert.get("quote_sol") or alert.get("quote_out_sol") or 0.0,
                 alert.get("drain_share") or 0.0, alert["reason"], slot, sig,
                 int(alert["ts"]), int(self.now())),
            )
        except sqlite3.OperationalError:
            pass
        attester = getattr(self, "attester", None)
        if attester is not None and alert.get("mint"):
            attester.issue(
                mint=alert["mint"],
                slot=slot,
                scored_at=int(alert["ts"]),
                trap_risk_pct=95.0,
                organicity=5.0,
                quadrant="LETHAL_TRAP",
                flags=[alert["kind"].lower()],
                features=alert,
                cert_kind="FAKE_GRAD_ALERT",
            )
        print(f"[{time.strftime('%H:%M:%S')}] 🚨 {alert['kind']} | {(alert.get('mint') or alert['pool'])[:12]}… | {alert['reason']}")
        if self.tg.on:
            from html import escape as e
            m = alert.get("mint") or alert["pool"]
            self.tg.send(
                f"🚨 <b>{e(alert['kind'])}</b> ({e(alert['severity'])})\n"
                f"├ {e(alert['reason'])}\n"
                f"└ <code>{e(m)}</code>"
            )

    def on_create(self, ev, slot, sig=None, create_meta=None):
        mint = ev["mint"]
        if mint in self.launches:
            return
        # история дева и соседи по тикеру в census.sql считаются по ВСЕМ котировкам (cr_all) —
        # поэтому пишем их до фильтра. История считается строго раньше ts, добавлять можно сразу
        self.devdb.add_launch(ev["creator"], mint, ev["timestamp"])
        comp = self.tickers.add_and_count(ev["symbol"], ev["creator"], ev["timestamp"])
        uris = getattr(self, "uris", None)
        uri_cnt = uris.add_and_count(ev.get("uri"), ev["creator"], ev["timestamp"]) if uris else 0
        if ev.get("quote_mint", SOL_QUOTE) != SOL_QUOTE:
            self.st["creates_other_quote"] += 1       # модель училась только на котировке в SOL
            return
        if ev.get("is_mayhem_mode"):
            # mayhem — торгует агент pump.fun, а не люди: не оцениваем, не алертим, сделки не храним
            self.st["mayhem_skipped"] = self.st.get("mayhem_skipped", 0) + 1
            self.skip.add(mint)
            self.pending.pop(mint, None)
            return
        self.st["creates"] += 1
        L = Launch(ev, slot, self.now(), create_meta=create_meta)
        L.create_sig = sig
        self.launches[mint] = L
        self.comp[mint] = comp
        if hasattr(self, "uri_reused"):
            self.uri_reused[mint] = uri_cnt
        for item in self.pending.pop(mint, ()):
            _, tev, tslot, tsig, touter = item[:5]
            tmeta = item[5] if len(item) > 5 else None
            self._add(L, tev, tslot, tsig, touter, tx_meta=tmeta)

    def on_trade(self, ev, slot, sig, outer, tx_meta=None):
        if ev["mint"] in self.skip:
            return
        self.st["trades"] += 1
        L = self.launches.get(ev["mint"])
        if L is not None:
            self._add(L, ev, slot, sig, outer, tx_meta=tx_meta)
            return
        self.st["trades_unknown"] += 1
        lst = self.pending.get(ev["mint"])
        if lst is not None or len(self.pending) < 50_000:
            self.pending.setdefault(ev["mint"], []).append((self.now(), ev, slot, sig, outer, tx_meta))

    def _add(self, L, ev, slot, sig, outer, tx_meta=None):
        if L.add_trade(ev, slot, sig, outer, tx_meta=tx_meta):
            self.wal_launches[ev["user"]] = self.wal_launches.get(ev["user"], 0) + 1

    def is_bot(self, u):
        """Как bots в census.sql: торгует в >= 1% запусков (агент Mayhem, объёмные боты)."""
        return self.wal_launches.get(u, 0) >= max(30, 0.01 * self.st["creates"])

    def on_complete(self, ev):
        self.st["completes"] += 1
        self.devdb.mark_graduated(ev["mint"], ev["timestamp"])
        fg = getattr(self, "fake_grad", None)
        if fg is not None:
            fg.mark_legit_graduation(ev["mint"])
        L = self.launches.get(ev["mint"])
        if L is not None:
            L.grad_ts = ev["timestamp"]

    def mark_gap(self):
        """Обрыв WebSocket: у запусков в памяти потеряны сделки — не алертим по ним."""
        now = self.now()
        for L in self.launches.values():
            if now - L.seen_at < STAGE2_AFTER:   # окна 10 с и 5 мин задеты обрывом
                L.gap = True
        self.pending.clear()

    # ---------- таймеры ----------
    def tick(self):
        now = self.now()
        for mint, L in list(self.launches.items()):
            age = now - L.seen_at
            if not L.scored and age >= DECIDE_AFTER:
                self.score(L)
            if not L.stage2_done and age >= STAGE2_AFTER:
                self.stage2(L)
            silent = now - L.last_ts
            if L.scored and L.stage2_done and (silent > EVICT_SILENT or now - L.ts > EVICT_AGE):
                self.close(L, "silent" if silent > EVICT_SILENT else "age")
        for mint in [m for m, v in self.pending.items() if now - v[0][0] > PENDING_TTL]:
            del self.pending[mint]
        self.drain_funding()
        self.db.commit()
        self.devdb.commit()

    # ---------- пополнения ранних покупателей ----------
    def _fund_job(self, mint, dev, buyers, create_sig):
        try:
            r = fundmod.analyse(self.fund_rpc, dev, buyers, dev_before_sig=create_sig, cex=self.cex)
            self.fund_done.put((mint, r, None))
        except Exception as e:
            self.fund_done.put((mint, None, f"{type(e).__name__}: {_hide(str(e))[:200]}"))

    def drain_funding(self):
        q = getattr(self, "fund_done", None)
        while q is not None and not q.empty():
            mint, r, err = q.get_nowait()
            if err:
                print(f"    [FUND] {mint[:8]}…: {err}")
                continue
            L = self.launches.get(mint)
            cl = sorted(r["cluster"])
            self.db.execute("insert or replace into funding values (?,?,?,?,?,?,?,?,?,?,?)",
                            (mint, r["n"], len(cl), r["share_sol"], r["fresh"], len(r["groups"]),
                             r["dev_info"]["funder"], json.dumps(cl), None, None, int(self.now())))
            try:
                self.db.execute("insert or replace into funding_v2 values (?,?,?,?)",
                                (mint, json.dumps(r.get("cex_clusters", [])),
                                 json.dumps(r.get("two_hop_links", [])), int(self.now())))
            except sqlite3.OperationalError:
                pass
            cex_n = len(r.get("cex_clusters", []))
            hop2_n = len(r.get("two_hop_links", []))
            print(f"[{time.strftime('%H:%M:%S')}] 🔎 {(L.symbol if L else mint[:8])[:12]:12s} dev cluster "
                  f"{len(cl)}/{r['n']} early buyers ({r['share_sol']:.0%} of early SOL), fresh {r['fresh']}, "
                  f"other groups {len(r['groups'])}, CEX Time Nodes {cex_n}, 2-hop {hop2_n} | rpc {self.fund_rpc.calls:,}")
            if L is not None:
                L.funding = r
            self.tg.send(self.funding_text(r, self.funding_context(L, r)), reply_to=mint)

    def funding_context(self, L, r):
        """Связи с другими запусками: пополнитель дева сам запускал токены; тот же пополнитель у других запусков."""
        out = []
        now = self.now()
        di = r["dev_info"]
        f = di.get("funder")
        if f and L is not None:
            n30, _ = self.devdb.history(f, L.ts)
            if n30:
                cid = self.devdb._cid(f, create=False)
                row = self.devdb.conn.execute("select mint from launches where creator_id=? and ts<? and mint is not null "
                                              "order by ts desc limit 1", (cid, L.ts)).fetchone()
                sym = self.db.execute("select symbol from scores where mint=?", (row[0],)).fetchone() if row else None
                age = f"{(L.ts - di['fund_ts']) / 60:.0f} min" if di.get("fund_ts") else "shortly"
                out.append(f"the dev wallet was funded {age} before launch by a wallet that launched {n30} "
                           f"token{'s' if n30 != 1 else ''} in 30 days" + (f" (last: ${sym[0]})" if sym else ""))
        groups = [(g["funder"], len(g["wallets"])) for g in r["groups"]]
        for g, n in groups:
            seen = self.funder_seen.get(g, [])
            if seen:
                sym, k, ts = seen[-1]
                out.append(f"the same funder {g[:4]}…{g[-4:]} fed {k} early buyers of ${sym} {(now - ts) / 60:.0f} min ago"
                           + (f" and {len(seen) - 1} more launches" if len(seen) > 1 else ""))
        for g, n in groups:
            self.funder_seen.setdefault(g, []).append((L.symbol if L else "?", n, now))
        if len(self.funder_seen) > 50_000:
            self.funder_seen.clear()
        return out

    @staticmethod
    def funding_text(r, extra=()):
        n, c = r["n"], len(r["cluster"])
        rows = []
        if c:
            rows.append(f"{c} of {n} early buyers are the dev's wallets (funded by the dev or the dev's funder) — "
                        f"{r['share_sol']:.0%} of early buy volume")
        else:
            rows.append(f"no funding links to the dev among {n} early buyers")
        for g in r["groups"][:2]:
            hop_lbl = " (2-hop)" if g.get("hops") == 2 else ""
            rows.append(f"{len(g['wallets'])} {'more' if c else f'of {n} early buyers'} share one funder{hop_lbl} "
                        f"{g['funder'][:4]}…{g['funder'][-4:]}")
        for cc in r.get("cex_clusters", [])[:2]:
            rows.append(f"CEX Time Node ({cc['cex']}): {len(cc['wallets'])} buyers withdrew ~{cc['median_sol']:.2f} SOL "
                        f"within {cc.get('span_sec', 0)} s")
        rows += list(extra)
        rows.append(f"{r['fresh']} of {n} were fresh wallets (≤2 transactions before buying)")
        return "↳ <b>5-min funding check</b>\n" + "\n".join(f"├ {x}" for x in rows[:-1]) + f"\n└ {rows[-1]}"

    def score(self, L):
        f = L.features_10s(self.devdb, self.comp.get(L.mint, 0))
        p = self.model.predict(f)
        lvl = self.model.level(p)
        reasons, seen = [], set()
        for k, v, r in self.model.reasons(f):   # разные признаки могут давать одну фразу ("fresh dev") — оставляем первую
            t = reason_text(k, v)
            if t not in seen:
                seen.add(t)
                reasons.append((k, v, r))
        if ALERT_LANG == "ru":
            txt = "; ".join(f"{reason_text(k, v, 'ru')} (ловушек в такой группе {r:.0%})" for k, v, r in reasons)
        else:
            txt = "; ".join(f"{reason_text(k, v)} ({r:.0%} traps)" for k, v, r in reasons)
        L.scored, L.score, L.level = True, p, lvl
        # --- ClusterPulse v2: 0-RPC Mirage + Cabal Co-Trading + 2D Score + TreeSHAP ---
        early_nondev = L.early_nondev_buyers(max_rs=10, max_rt=10)
        cabal = getattr(self, "cabal", None)
        cabal_info = cabal.check_launch(early_nondev, L.ts) if cabal is not None else None
        if cabal is not None and not L.gap:
            cabal.record_launch(L.mint, L.ts, early_nondev, is_bot=self.is_bot)
        uri_cnt = getattr(self, "uri_reused", {}).get(L.mint, 0)
        v2_feats = L.features_v2(cabal_info=cabal_info, wallet_cache=getattr(self, "wallet_cache", None), uri_reused=uri_cnt)
        v2 = scoring_v2.evaluate(self.model, f, v2_feats, lang=ALERT_LANG)
        L.v2_assessment = v2

        if L.gap:
            lvl = "gap"                # окно 10 с пересекло обрыв: признаки неполные
        lag = self.now() - L.seen_at
        self.db.execute("insert or replace into scores values (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (L.mint, L.creator, L.symbol, L.name, L.ts, L.slot, p, lvl, txt,
                         json.dumps(f), int(self.now()), lag))
        try:
            self.db.execute("insert or replace into scores_v2 values (?,?,?,?,?,?,?,?,?,?)",
                            (L.mint, v2["pred_v2"], v2["trap_risk_pct"], v2["organicity"], v2["quadrant"],
                             "gap" if L.gap else v2["level_v2"], json.dumps(v2["flags"]),
                             json.dumps(v2["waterfall"], ensure_ascii=False),
                             json.dumps(v2_feats, ensure_ascii=False), int(self.now())))
        except sqlite3.OperationalError:
            pass
        attester = getattr(self, "attester", None)
        if attester is not None and not L.gap:
            attester.issue(
                mint=L.mint,
                slot=L.slot,
                scored_at=int(self.now()),
                trap_risk_pct=v2["trap_risk_pct"],
                organicity=v2["organicity"],
                quadrant=v2["quadrant"],
                flags=v2["flags"],
                features={"v1": f, "v2": v2_feats},
            )
        self.st["scored"] += 1
        if lvl == "yellow":
            self.st["yellow"] += 1
        if lvl == "red":
            self.st["red"] += 1
            active = (f["n_wal_10s"] or 0) >= MIN_WALLETS_ALERT
            line = (f"[{time.strftime('%H:%M:%S')}] 🔴 {L.symbol[:12]:12s} v1={p:.2f} v2={v2['trap_risk_pct']:.0f}% "
                    f"org={v2['organicity']:.0f} [{v2['quadrant']}] | {L.mint} | {txt or 'combination of signals'}")
            print(line)
            if active:
                self.tg.send(self.alert_text(L, p, reasons, v2=v2), mint=L.mint)
                L.alerted = self.tg.on

    def alert_text(self, L, p, reasons, v2=None):
        from html import escape as e
        base = self.model.meta["base_rate"]
        m = L.mint
        links = (f'<a href="https://pump.fun/coin/{m}">pump.fun</a> · <a href="https://gmgn.ai/sol/token/{m}">gmgn</a>'
                 f' · <code>{m[:4]}…{m[-4:]}</code>')
        v2_lines = []
        if v2:
            v2_lines.append(f"├ 2D: <b>{e(v2['quadrant'])}</b> · trap {v2['trap_risk_pct']:.0f}% · organicity {v2['organicity']:.0f}/100")
            for wf in v2.get("waterfall", [])[:3]:
                sign = "+" if wf["delta_pct"] >= 0 else ""
                v2_lines.append(f"├ SHAP {sign}{wf['delta_pct']:.1f}%: {e(str(wf['label']))}")
        if ALERT_LANG == "ru":
            txt = "\n".join(v2_lines) if v2_lines else "\n".join(
                f"├ {e(reason_text(k, v, 'ru'))} (ловушек в такой группе {r:.0%})" for k, v, r in reasons
            )
            return f"🔴 <b>${e(L.symbol)}</b> — риск {(v2['pred_v2'] if v2 else p):.0%} (база {base:.0%})\n{txt or '├ комбинация признаков'}\n└ {links}"
        txt = "\n".join(v2_lines) if v2_lines else "\n".join(
            f"├ {e(reason_text(k, v))} — {r:.0%} of such launches were traps" for k, v, r in reasons
        )
        return (f"🔴 <b>${e(L.symbol)}</b> — trap risk {(v2['pred_v2'] if v2 else p):.0%} (market base {base:.0%})\n"
                f"{txt or '├ combination of signals'}\n"
                f"├ scored {self.now() - L.seen_at:.0f} s after creation · {e(self.source)}\n"
                f"└ {links}")

    def outcome_text(self, L, o, o_real=None):
        """Ответ на алерт, когда запуск затих: что на самом деле стало с деньгами розницы.
        o_real — то же без кошельков кластера дева (если проверка пополнений успела); вердикт — по нему."""
        def money(x, label):
            sp, net = x["rest_spent"], x["rest_net"]
            if sp < 1:
                return f"{label} put only {sp:.2f} SOL"
            return f"{label} put {sp:.1f} SOL, took out {sp + net:.1f} ({net / sp:+.0%})"
        hrs = max((o["last_ts"] - L.ts) / 3600, 0)
        head = (f"↳ <b>outcome</b> (last trade {hrs:.1f} h after launch): {money(o, 'retail')} · "
                f"{'graduated' if o['graduated'] else 'never graduated'} · dev {o['dev_net']:+.1f} SOL")
        v = o
        if o_real is not None:
            head += "\n├ " + money(o_real, "real buyers outside the dev's cluster")
            if o_real["rest_spent"] >= 1:
                v = o_real
        sp, net = v["rest_spent"], v["rest_net"]
        if sp < 1:
            verdict = "⚪ too little retail money to judge"
        elif o["graduated"]:
            verdict = "🟢 graduated to AMM: not a trap by our definition"
        elif net / sp < -0.5:
            verdict = "✅ trap: the alert was right"
        else:
            verdict = "⚪ not a trap: retail lost less than half"
        return f"{head}\n{verdict}"

    def stage2(self, L):
        s = L.features_5m()
        flag = None
        if s["org_buyers_5m"] >= 5 and (s["direct_share"] or 0) >= 0.99 and not L.gap:
            flag = "all_direct"        # все ранние мимо терминалов: сайт pump.fun или свои скрипты
        L.stage2_done = True
        if getattr(self, "fund_pool", None) and L.alerted and not L.gap:
            buyers = {}
            for rs, rt, sig, user, is_buy, sol, tok, outer in L.trades:
                if not is_buy or user == L.creator or self.is_bot(user):
                    continue
                if user not in buyers:
                    if len(buyers) >= 40:
                        continue
                    buyers[user] = [sig, 0.0]
                buyers[user][1] += sol
            if buyers:
                self.fund_pool.submit(self._fund_job, L.mint, L.creator,
                                      {w: tuple(v) for w, v in buyers.items()}, L.create_sig)
        L.trades = []                  # первые 5 минут больше не нужны
        self.db.execute("insert or replace into stage2 values (?,?,?,?,?,?,?)",
                        (L.mint, s["org_buyers_5m"], s["direct_share"], s["top_prog_share"],
                         s["n_progs"], flag, int(self.now())))
        self.st["stage2"] += 1
        if flag:
            print(f"[{time.strftime('%H:%M:%S')}] 🟠 {L.symbol[:12]:12s} all {s['org_buyers_5m']} early "
                  f"buyers called pump directly (no terminal) | {L.mint}")

    def close(self, L, why):
        o = L.outcome(self.is_bot)
        o_real = None
        linked = set()
        if L.funding:
            linked = (L.funding["cluster"] | L.funding["group_wallets"]
                      | L.funding.get("cex_cluster_wallets", set()))
            # кто продавал, ничего не купив на кривой, получил токены переводом — тоже свои
            o_real = L.outcome(lambda u: self.is_bot(u) or u in linked or L.wallets[u][2] < 0.001)
            self.db.execute("update funding set real_spent=?, real_net=? where mint=?",
                            (o_real["rest_spent"], o_real["rest_net"], L.mint))
        wc = getattr(self, "wallet_cache", None)
        if wc is not None and not L.gap:
            wc.record_outcome(L.wallets, L.creator, cluster_wallets=linked, is_bot=self.is_bot)
        if why in ("silent", "age") and not L.gap:
            self.tg.send(self.outcome_text(L, o, o_real), reply_to=L.mint)
        self.db.execute("insert or replace into outcomes values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (L.mint, int(o["graduated"]), o["t_grad"], o["last_ts"], o["n_tr"], o["n_wal"],
                         o["peak_mc"], o["rest_n"], o["rest_spent"], o["rest_net"], o["l5_spent"],
                         o["l5_net"], o["dev_net"], "gap" if L.gap else why, int(self.now())))
        del self.launches[L.mint]
        self.comp.pop(L.mint, None)
        if hasattr(self, "uri_reused"):
            self.uri_reused.pop(L.mint, None)
        self.st["closed"] += 1

    def flush_all(self, close=False):
        for L in list(self.launches.values()):
            if not L.scored and self.now() - L.seen_at >= DECIDE_AFTER:
                self.score(L)
            if close and L.scored:
                self.close(L, "shutdown")      # иначе в разметку попадают только умершие за сессию
        self.db.commit()
        self.devdb.commit()

    def report(self):
        s = self.st
        up = (time.time() - self.started) / 60
        extra = "".join(f" | {k} {s[k]:,}" for k in ("mayhem_skipped", "truncated", "refetch_failed", "errors") if s.get(k))
        print(f"[{time.strftime('%H:%M:%S')}] {up:5.1f} min | tx {s['msgs']:,} | launches {s['creates']:,} "
              f"| trades {s['trades']:,} | graduated {s['completes']} | scored {s['scored']:,} "
              f"(🔴 {s['red']}, 🟡 {s['yellow']}) | in memory {len(self.launches):,}{extra}")
        if s["msgs"] > 200 and s["creates"] == 0 and s["trades"] == 0:
            print("  [!] сообщения идут, но событий pump не разобрано. Скорее всего, событий нет в логах "
                  "(только внутренние инструкции) — пришли мне пару строк из --record")


async def refetch_worker(sc):
    url = rpc_url()
    while True:
        if not sc.refetch:
            await asyncio.sleep(0.2)
            continue
        sig, slot = sc.refetch.popleft()
        tx = await asyncio.to_thread(get_tx, url, sig)
        if tx is None:
            sc.st["refetch_failed"] = sc.st.get("refetch_failed", 0) + 1
            continue
        try:
            sc.dispatch(events_from_tx(tx), slot, sig)
        except Exception as e:
            print(f"[ERR] refetch {sig[:12]}: {type(e).__name__}: {e}")


async def run_live(sc, record, record_max):
    import websockets
    url = ws_url()
    worker = asyncio.create_task(refetch_worker(sc)) if sc.can_refetch else None  # noqa: F841 держим ссылку
    sub = {"jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
           "params": [{"mentions": [PUMP_PROGRAM]}, {"commitment": "confirmed"}]}
    rec = open(record, "a", encoding="utf-8") if record else None
    written = 0
    last_tick = last_rep = 0.0
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=16 * 2**20) as ws:
                await ws.send(json.dumps(sub))
                print(f"[..] connected to {url.split('?')[0]} (logsSubscribe)")
                while True:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                        if rec:
                            rec.write(raw if isinstance(raw, str) else raw.decode())
                            rec.write("\n")
                            written += 1
                            if written >= record_max:      # поток pump — десятки ГБ в сутки
                                rec.close(); rec = None
                                print(f"[..] записал {written:,} сообщений в {record}, запись остановлена")
                        try:
                            sc.on_message(raw)
                        except Exception as e:           # одно битое сообщение не должно рвать поток
                            sc.st["errors"] = sc.st.get("errors", 0) + 1
                            if sc.st["errors"] <= 20:
                                print(f"[ERR] сообщение пропущено: {type(e).__name__}: {e}")
                    except asyncio.TimeoutError:
                        pass
                    t = time.time()
                    if t - last_tick >= 1:
                        try:
                            sc.tick()
                        except Exception as e:
                            print(f"[ERR] tick: {type(e).__name__}: {e}")
                        last_tick = t
                    if t - last_rep >= 60:
                        sc.report(); last_rep = t
        except (KeyboardInterrupt, asyncio.CancelledError):
            raise
        except Exception as e:
            print(f"[WS] {type(e).__name__}: {_hide(str(e))} — reconnecting in 5 s")
            sc.mark_gap()
            await asyncio.sleep(5)


async def run_mirage(sc, sid, record, record_max, give_up=None):
    """Solami Mirage: бинарные кадры SubscribeUpdate по сохранённой подписке на программу pump."""
    import base64
    import websockets
    url = mirage.stream_url(solami_key(), sid)
    rec = open(record, "a", encoding="utf-8") if record else None
    written = 0
    last_tick = last_rep = 0.0
    backoff, rejects = 2, 0
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=64 * 2**20) as ws:
                print(f"[..] connected to Solami Mirage, subscription {sid[:8]}… (full transactions, no refetch)")
                backoff, rejects = 2, 0
                while True:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                        if isinstance(raw, str):         # служебное текстовое сообщение
                            print(f"[MIRAGE] {_hide(raw)[:300]}")
                        else:
                            if rec:
                                rec.write(json.dumps({"m": base64.b64encode(raw).decode()}))
                                rec.write("\n")
                                written += 1
                                if written >= record_max:
                                    rec.close(); rec = None
                                    print(f"[..] записал {written:,} кадров в {record}, запись остановлена")
                            try:
                                sc.on_frame(raw)
                            except Exception as e:
                                sc.st["errors"] = sc.st.get("errors", 0) + 1
                                if sc.st["errors"] <= 20:
                                    print(f"[ERR] кадр пропущен: {type(e).__name__}: {e}")
                    except asyncio.TimeoutError:
                        pass
                    t = time.time()
                    if t - last_tick >= 1:
                        try:
                            sc.tick()
                        except Exception as e:
                            print(f"[ERR] tick: {type(e).__name__}: {e}")
                        last_tick = t
                    if t - last_rep >= 60:
                        sc.report(); last_rep = t
        except (KeyboardInterrupt, asyncio.CancelledError):
            raise
        except Exception as e:
            code = getattr(e, "code", None) or getattr(getattr(e, "rcvd", None), "code", None)
            hint = {4029: "(concurrent stream limit)", 4002: "(bandwidth and balance exhausted)",
                    1001: "(Solami node restart)"}.get(code, "")
            print(f"[MIRAGE] {type(e).__name__}: {_hide(str(e))[:200]} {hint} — reconnecting in {backoff} s")
            sc.mark_gap()
            # сдаёмся, только когда Solami отказывает (кончился пробный Pro, ключ отозван),
            # а не когда пропал интернет: тогда Helius недоступен точно так же
            status = getattr(e, "status_code", None) or getattr(getattr(e, "response", None), "status_code", None)
            if status in (401, 402, 403) or code == 4002:
                rejects += 1
            if give_up and rejects >= give_up:
                print(f"[MIRAGE] Solami rejected {rejects} connects in a row — switching to logsSubscribe")
                return
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


def run_replay(sc, path):
    last = 0.0
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            sc.on_message(line)
            if sc.clock - last >= 1:
                sc.tick(); last = sc.clock
    sc.clock += STAGE2_AFTER + 1
    sc.tick()
    sc.flush_all()
    sc.report()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--record", help="дописывать сырые сообщения WebSocket в файл")
    ap.add_argument("--record-max", type=int, default=20000, help="сколько сообщений записать")
    ap.add_argument("--replay", help="прогнать записанный файл без сети")
    ap.add_argument("--source", choices=["auto", "mirage", "ws"], default=os.environ.get("SOURCE", "auto"),
                    help="mirage — Solami Mirage; ws — logsSubscribe; auto — mirage при SOLAMI_API_KEY")
    ap.add_argument("--web-port", type=int, default=int(os.environ.get("WEB_PORT", 0)),
                    help="запустить Live Forensics Web UI + MCP + x402 API на указанном порту (0 = выкл)")
    a = ap.parse_args()
    src_kind = a.source
    if src_kind == "auto":
        src_kind = "mirage" if solami_key() else "ws"
    if src_kind == "mirage" and not solami_key():
        sys.exit("[FATAL] --source mirage: нет SOLAMI_API_KEY в .env")
    sid = None
    if src_kind == "mirage" and not a.replay:
        try:
            sid = mirage.ensure_subscription(solami_key())
        except Exception as e:
            if a.source != "auto":
                sys.exit(f"[FATAL] {_hide(str(e))}")
            print(f"[!] {_hide(str(e))}\n[!] Mirage unavailable — using logsSubscribe")
            src_kind = "ws"
    if a.replay:
        # replay не трогает боевые базы: история девов — снимком, оценки — в replay/live.db
        rdir = Path(os.environ.get("REPLAY_DIR", ROOT / "replay"))
        rdir.mkdir(exist_ok=True)
        for suf in ("", "-wal", "-shm"):
            (rdir / f"live.db{suf}").unlink(missing_ok=True)
        src, dst = sqlite3.connect(DEV_DB), sqlite3.connect(rdir / "devdb.sqlite")
        src.backup(dst); dst.close(); src.close()
        sc = Scorer(replay=True, live_db=rdir / "live.db", dev_db=rdir / "devdb.sqlite")
    else:
        sc = Scorer()
        if src_kind == "mirage":
            sc.source = "Solami Mirage"
            sc.can_refetch = False         # транзакции приходят целиком
        else:
            sc.source = "Solami WS" if ("solami" in ws_url()) else "WebSocket"
    m = sc.model.meta
    if not a.replay:
        sc.tg.check()
    if a.web_port and not a.replay:
        from live import api_server
        api_server.start_server(port=a.web_port, live_db=LIVE_DB, dev_db=DEV_DB, background=True)
        print(f"[WEB] ClusterPulse v2 Forensics UI + MCP + x402: http://127.0.0.1:{a.web_port}")
    print("=" * 72)
    print("  ClusterPulse — live pump.fun launch risk scorer")
    print(f"  model: census {m['trained_on']}, held-out week AUC {m['holdout']['auc']:.3f}")
    print(f"  🔴 from {sc.model.red:.2f} (held-out trap rate {m['precision_at']['p98']:.0%}), "
          f"🟡 from {sc.model.yellow:.2f} ({m['precision_at']['p90']:.0%}); base {m['holdout']['base']:.0%}")
    print(f"  decision {DECIDE_AFTER:.0f} s after creation | Telegram: {'on' if sc.tg.on else 'off'} "
          f"({ALERT_LANG}) | source: {sc.source}")
    print("=" * 72)
    if sys.platform == "win32":
        # закрытие окна консоли приходит как SIGBREAK: успеваем записать исходы, как по Ctrl+C
        import signal

        def _on_close(*_):
            raise KeyboardInterrupt
        signal.signal(signal.SIGBREAK, _on_close)
    try:
        if a.replay:
            run_replay(sc, a.replay)
        elif src_kind == "mirage":
            asyncio.run(run_mirage(sc, sid, a.record, a.record_max, give_up=3 if a.source == "auto" else None))
            if a.source == "auto":
                if os.environ.get("HELIUS_API_KEY") and not os.environ.get("WS_URL"):
                    os.environ["SOLAMI_API_KEY"] = ""      # Solami не отвечает: logsSubscribe через Helius
                sc.source, sc.can_refetch = "WebSocket (fallback)", bool(rpc_url())
                asyncio.run(run_live(sc, a.record, a.record_max))
        else:
            asyncio.run(run_live(sc, a.record, a.record_max))
    except KeyboardInterrupt:
        sc.flush_all(close=not a.replay)
        print("\n[STOP] stopped, everything is saved in live.db")


if __name__ == "__main__":
    main()

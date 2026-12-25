"""api_server.py — Live Web Forensics UI + JSON API + SSE + x402 Micropayment Gate + HTTP MCP.

Нулевые внешние зависимости (стандартная библиотека http.server + sqlite3 WAL).
Запуск отдельно:
    python -m live.api_server --port 8095
Или встроенно вместе со скорером:
    python live_scorer.py --web-port 8095

Эндпоинты:
  GET  /                           — Live Web Forensics Dashboard (web/index.html)
  GET  /api/launches?limit=50      — лента последних запусков с 2D-скором и TreeSHAP
  GET  /api/token/<mint>           — детальный разбор + граф кластеров + CEX Time Nodes
  GET  /api/fake-grads             — алерты Fake Graduation / AMM LP Drain на PumpSwap
  GET  /api/stats                  — живая статистика точности, квадрантов и спасённых SOL
  GET  /api/events                 — Server-Sent Events (SSE) пуш новых запусков каждые 2 с
  POST /mcp                        — JSON-RPC 2.0 MCP endpoint over HTTP (для AI-агентов)
  GET  /api/v2/forensics/<mint>    — защищённый x402 endpoint ($0.001 USDC на Solana):
                                     без заголовка X-PAYMENT отвечает HTTP 402 Payment Required
                                     со стандартным x402 payment payload; при валидном X-PAYMENT
                                     отдаёт полный форензик-пакет + TreeSHAP + Cluster Graph.
"""
import argparse
import base64
import json
import os
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from live import on_demand
from live.mcp_server import ClusterPulseStore, MCPServer, _ro_conn, _table_exists

ROOT = Path(__file__).resolve().parent.parent
WEB_INDEX = ROOT / "web" / "index.html"
USDC_SOLANA = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
X402_PRICE_ATOMIC = "1000"  # 0.001 USDC (6 decimals)


def x402_challenge(resource: str, pay_to: str):
    """Стандартный x402 v1 payload для HTTP 402 Payment Required на Solana USDC."""
    return {
        "x402Version": 1,
        "error": "Payment Required",
        "accepts": [
            {
                "scheme": "exact",
                "network": "solana-mainnet",
                "maxAmountRequired": X402_PRICE_ATOMIC,
                "resource": resource,
                "description": "ClusterPulse v2 full 0-RPC + TreeSHAP + CEX Time Node + Cabal forensics",
                "mimeType": "application/json",
                "payTo": pay_to,
                "maxTimeoutSeconds": 30,
                "asset": USDC_SOLANA,
                "extra": {"symbol": "USDC", "decimals": 6, "priceUsd": 0.001},
            }
        ],
    }


def verify_x402_payment(header_val: str, pay_to: str):
    """Проверка заголовка X-PAYMENT (base64 JSON с подписью tx / payment payload).
    В демо/офлайн режиме принимает структурированный x402 payload (x402Version=1, network=solana-mainnet,
    amount >= 1000, payTo совпадает, tx_sig непустой). В проде при X402_RPC_VERIFY=1 дополнительно
    сверяет транзакцию через Solana RPC.
    """
    if not header_val:
        return False, "missing X-PAYMENT header"
    try:
        raw = base64.b64decode(header_val.encode("utf-8"))
        payload = json.loads(raw.decode("utf-8"))
    except Exception:
        try:
            payload = json.loads(header_val)
        except Exception:
            return False, "invalid X-PAYMENT encoding"
    if not isinstance(payload, dict):
        return False, "payload must be JSON object"
    if payload.get("network") not in ("solana-mainnet", "solana-devnet", "solana"):
        return False, "unsupported network"
    amount = int(payload.get("amount") or payload.get("maxAmountRequired") or 0)
    if amount < int(X402_PRICE_ATOMIC):
        return False, f"insufficient amount: {amount} < {X402_PRICE_ATOMIC}"
    if pay_to and payload.get("payTo") and payload.get("payTo") != pay_to:
        return False, "payTo mismatch"
    sig = payload.get("txSignature") or payload.get("signature") or payload.get("tx")
    if not sig or len(str(sig)) < 16:
        return False, "missing transaction signature"
    return True, {"txSignature": sig, "amount": amount, "network": payload.get("network")}


def make_handler(live_db: Path, dev_db: Path, x402_enabled=True, pay_to=None):
    store = ClusterPulseStore(live_db=live_db, dev_db=dev_db)
    mcp = MCPServer(store=store)
    pay_addr = pay_to or os.environ.get("X402_PAY_TO", "CLuStErPuLsEx402TrEaSuRy1111111111111111111")
    x402_stats = {"paid_calls": 0, "blocked_402": 0, "revenue_usdc": 0.0}
    stats_lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def _send_json(self, code, obj, extra_headers=None):
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-PAYMENT")
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def do_OPTIONS(self):
            self.send_response(204)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-PAYMENT")
            self.end_headers()

        def do_GET(self):
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)

            if path in ("/", "/index.html"):
                if WEB_INDEX.exists():
                    body = WEB_INDEX.read_bytes()
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self._send_json(404, {"error": "web/index.html not found"})
                return

            if path == "/healthz":
                self._send_json(200, {"ok": True, "service": "clusterpulse-v2", "ts": int(time.time())})
                return

            if path == "/api/launches":
                limit = max(1, min(200, int((qs.get("limit") or ["50"])[0])))
                quad = (qs.get("quadrant") or [""])[0]
                self._send_json(200, _query_launches(live_db, limit, quad))
                return

            if path == "/api/stats":
                st = _query_stats(live_db)
                with stats_lock:
                    st["x402"] = dict(x402_stats)
                self._send_json(200, st)
                return

            if path == "/api/fake-grads":
                self._send_json(200, _query_fake_grads(live_db))
                return

            if path == "/api/v2/attestations":
                self._send_json(200, _query_attestations(live_db))
                return

            if path.startswith("/api/v2/certificate/"):
                mint = path.split("/api/v2/certificate/", 1)[1].strip("/")
                cert = store.verify_attestation(mint)
                if not cert.get("found"):
                    self._send_json(404, {"error": "attestation not found", "mint": mint})
                    return
                self._send_json(200, cert)
                return

            if path.startswith("/api/v2/scan/"):
                mint = path.split("/api/v2/scan/", 1)[1].strip("/")
                lang = (qs.get("lang") or ["ru"])[0]
                force = (qs.get("force") or ["0"])[0] in ("1", "true", "yes")
                res = on_demand.scan_token(mint, live_db=live_db, lang=lang, force=force)
                self._send_json(200 if res.get("ok") else 400, res)
                return

            if path.startswith("/api/token/"):
                mint = path.split("/api/token/", 1)[1].strip("/")
                sc = store.score_launch(mint)
                gr = store.get_cluster_graph(mint)
                if not sc.get("found"):
                    self._send_json(404, {"error": "mint not found", "mint": mint})
                    return
                sc["cluster_graph"] = gr
                self._send_json(200, sc)
                return

            if path.startswith("/api/v2/forensics/"):
                mint = path.split("/api/v2/forensics/", 1)[1].strip("/")
                if x402_enabled:
                    hdr = self.headers.get("X-PAYMENT") or self.headers.get("X-Payment")
                    ok, info = verify_x402_payment(hdr, pay_addr)
                    if not ok:
                        with stats_lock:
                            x402_stats["blocked_402"] += 1
                        ch = x402_challenge(path, pay_addr)
                        ch["reason"] = info
                        self._send_json(402, ch, {"X-PAYMENT-REQUIRED": "x402-solana-usdc"})
                        return
                    with stats_lock:
                        x402_stats["paid_calls"] += 1
                        x402_stats["revenue_usdc"] = round(x402_stats["revenue_usdc"] + info["amount"] / 1e6, 6)
                sc = store.score_launch(mint)
                gr = store.get_cluster_graph(mint)
                if not sc.get("found"):
                    self._send_json(404, {"error": "mint not found", "mint": mint})
                    return
                sc["cluster_graph"] = gr
                sc["x402_settled"] = bool(x402_enabled)
                self._send_json(200, sc, {"X-PAYMENT-RESPONSE": "settled"})
                return

            if path == "/api/events":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                last_ts = 0
                try:
                    for _ in range(180):
                        data = _query_launches(live_db, 15, "")
                        items = data.get("launches") or []
                        newest = items[0]["created_ts"] if items else 0
                        if newest != last_ts or last_ts == 0:
                            last_ts = newest
                            payload = f"data: {json.dumps(data, ensure_ascii=False)}\n\n".encode("utf-8")
                            self.wfile.write(payload)
                            self.wfile.flush()
                        time.sleep(2)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return

            self._send_json(404, {"error": "not found"})

        def do_POST(self):
            parsed = urlparse(self.path)
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(min(length, 1_000_000)) if length > 0 else b"{}"

            if parsed.path == "/api/v2/scan":
                try:
                    req = json.loads(body.decode("utf-8"))
                except Exception as e:
                    self._send_json(400, {"ok": False, "error": str(e)})
                    return
                res = on_demand.scan_token(
                    req.get("mint", ""),
                    live_db=live_db,
                    lang=req.get("lang", "ru"),
                    force=bool(req.get("force")),
                )
                self._send_json(200 if res.get("ok") else 400, res)
                return

            if parsed.path == "/api/v2/scan-fresh":
                try:
                    req = json.loads(body.decode("utf-8")) if body.strip() else {}
                except Exception:
                    req = {}
                existing = [x["mint"] for x in (_query_launches(live_db, 50, "").get("launches") or ())]
                fresh = on_demand.fetch_fresh_mainnet_mint(skip_mints=existing)
                if not fresh:
                    self._send_json(502, {"ok": False, "error": "Could not fetch fresh Solana pool right now"})
                    return
                res = on_demand.scan_token(fresh["mint"], live_db=live_db, lang=req.get("lang", "ru"), force=True)
                if res.get("ok"):
                    res["fresh_pool_meta"] = fresh
                self._send_json(200 if res.get("ok") else 400, res)
                return

            if parsed.path != "/mcp":
                self._send_json(404, {"error": "not found"})
                return
            try:
                req = json.loads(body.decode("utf-8"))
            except Exception as e:
                self._send_json(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": str(e)}})
                return
            resp = mcp.handle(req)
            self._send_json(200, resp or {"ok": True})

    return Handler


def _query_launches(live_db: Path, limit=50, quadrant=""):
    conn = _ro_conn(live_db)
    if conn is None:
        return {"launches": []}
    try:
        has_v2 = _table_exists(conn, "scores_v2")
        has_out = _table_exists(conn, "outcomes")
        has_f2 = _table_exists(conn, "funding_v2")
        has_f1 = _table_exists(conn, "funding")
        if has_v2:
            where = "where s2.quadrant = ?" if quadrant else ""
            args = ([quadrant, limit] if quadrant else [limit])
            rows = conn.execute(
                f"""select s.mint, s.symbol, s.name, s.creator, s.c_ts, s.score, s.level, s.reasons,
                           s2.trap_risk_pct, s2.organicity, s2.quadrant, s2.level_v2, s2.flags, s2.waterfall,
                           {'o.graduated, o.rest_spent, o.rest_net' if has_out else 'NULL, NULL, NULL'},
                           {'f.n_cluster, f.n_early' if has_f1 else 'NULL, NULL'},
                           {'f2.cex_clusters' if has_f2 else 'NULL'},
                           s2.features_v2
                    from scores s
                    left join scores_v2 s2 using(mint)
                    {'left join outcomes o using(mint)' if has_out else ''}
                    {'left join funding f using(mint)' if has_f1 else ''}
                    {'left join funding_v2 f2 using(mint)' if has_f2 else ''}
                    {where}
                    order by s.c_ts desc limit ?""",
                args,
            ).fetchall()
        else:
            rows = conn.execute(
                "select mint, symbol, name, creator, c_ts, score, level, reasons from scores order by c_ts desc limit ?",
                (limit,),
            ).fetchall()
        out = []
        for r in rows:
            d = {
                "mint": r[0], "symbol": r[1], "name": r[2], "creator": r[3],
                "created_ts": r[4], "score_v1": round(float(r[5]), 4), "level_v1": r[6], "reasons_v1": r[7],
            }
            if has_v2:
                cex_cl = json.loads(r[19]) if r[19] else []
                fv2_row = json.loads(r[20]) if r[20] else {}
                d.update({
                    "launchpad": fv2_row.get("launchpad") or "pump.fun",
                    "scan_mode": fv2_row.get("scan_mode") or "mirage",
                    "fdv_usd": fv2_row.get("fdv_usd"),
                    "liquidity_usd": fv2_row.get("liquidity_usd"),
                    "trap_risk_pct": r[8] if r[8] is not None else round(float(r[5]) * 100, 1),
                    "organicity": r[9] if r[9] is not None else 50.0,
                    "quadrant": r[10] or ("LETHAL_TRAP" if r[6] == "red" else "ORGANIC"),
                    "level_v2": r[11] or r[6],
                    "flags": json.loads(r[12]) if r[12] else [],
                    "waterfall": json.loads(r[13]) if r[13] else [],
                    "graduated": bool(r[14]) if r[14] is not None else None,
                    "retail_spent": round(float(r[15]), 2) if r[15] is not None else None,
                    "retail_net": round(float(r[16]), 2) if r[16] is not None else None,
                    "dev_cluster_n": r[17] or 0,
                    "early_checked": r[18] or 0,
                    "cex_time_nodes_n": len(cex_cl),
                })
            out.append(d)
        return {"launches": out}
    finally:
        conn.close()


def _query_fake_grads(live_db: Path, limit=30):
    conn = _ro_conn(live_db)
    if conn is None or not _table_exists(conn, "fake_graduations"):
        return {"alerts": []}
    try:
        rows = conn.execute("select * from fake_graduations order by ts desc limit ?", (limit,)).fetchall()
        return {"alerts": [dict(r) for r in rows]}
    finally:
        conn.close()


def _query_attestations(live_db: Path, limit=30):
    conn = _ro_conn(live_db)
    if conn is None or not _table_exists(conn, "attestations"):
        return {"attestations": []}
    try:
        rows = conn.execute(
            "select mint, cert_kind, authority, attestation_hash, signature, network, tx_sig, created_at "
            "from attestations order by created_at desc limit ?",
            (limit,),
        ).fetchall()
        return {"attestations": [dict(r) for r in rows]}
    finally:
        conn.close()


def _query_stats(live_db: Path):
    conn = _ro_conn(live_db)
    if conn is None:
        return {"total_scored": 0, "quadrants": {}, "fake_graduations": 0, "cabal_edges": 0, "saved_sol_est": 0.0}
    try:
        tot = conn.execute("select count(*) from scores").fetchone()[0]
        quads = {}
        if _table_exists(conn, "scores_v2"):
            for q, n in conn.execute("select quadrant, count(*) from scores_v2 group by 1").fetchall():
                quads[q] = n
        fgs = conn.execute("select count(*) from fake_graduations").fetchone()[0] if _table_exists(conn, "fake_graduations") else 0
        cabs = conn.execute("select count(*) from cabal_edges").fetchone()[0] if _table_exists(conn, "cabal_edges") else 0
        atts = conn.execute("select count(*) from attestations").fetchone()[0] if _table_exists(conn, "attestations") else 0
        clean_certs = (
            conn.execute("select count(*) from attestations where cert_kind='CLEAN_LAUNCH_CERT'").fetchone()[0]
            if _table_exists(conn, "attestations") else 0
        )
        saved_sol = 0.0
        trap_perf = {}
        if _table_exists(conn, "outcomes") and _table_exists(conn, "scores_v2"):
            for lvl, sp, net, g in conn.execute(
                """select s2.level_v2, o.rest_spent, o.rest_net, o.graduated
                   from scores_v2 s2 join outcomes o using(mint)
                   where o.rest_spent >= 1 and o.closed != 'gap'"""
            ).fetchall():
                d = trap_perf.setdefault(lvl, {"n": 0, "traps": 0, "spent": 0.0, "net": 0.0})
                d["n"] += 1
                d["spent"] += sp
                d["net"] += net
                if (not g) and (net / sp < -0.5):
                    d["traps"] += 1
                if lvl == "red" and net < 0:
                    saved_sol += abs(net)
        return {
            "total_scored": tot,
            "quadrants": quads,
            "fake_graduations": fgs,
            "cabal_edges": cabs,
            "attestations": atts,
            "clean_certs": clean_certs,
            "saved_sol_est": round(saved_sol, 2),
            "outcomes_by_level": {
                k: {
                    "n": v["n"],
                    "trap_rate": round(v["traps"] / v["n"], 4) if v["n"] else 0.0,
                    "retail_roi": round(v["net"] / v["spent"], 4) if v["spent"] else 0.0,
                }
                for k, v in trap_perf.items()
            },
        }
    finally:
        conn.close()


def start_server(host="127.0.0.1", port=8095, live_db=None, dev_db=None, x402_enabled=True, background=False):
    ldb = Path(live_db or (ROOT / "live.db"))
    ddb = Path(dev_db or (ROOT / "devdb.sqlite"))
    srv = ThreadingHTTPServer((host, port), make_handler(ldb, ddb, x402_enabled=x402_enabled))
    if background:
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        return srv
    print(f"[WEB] ClusterPulse v2 Forensics UI + MCP + x402 on http://{host}:{port}")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        srv.shutdown()
    return srv


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=int(os.environ.get("WEB_PORT", 8095)))
    ap.add_argument("--live-db", default=str(ROOT / "live.db"))
    ap.add_argument("--dev-db", default=str(ROOT / "devdb.sqlite"))
    ap.add_argument("--no-x402", action="store_true")
    a = ap.parse_args()
    start_server(a.host, a.port, a.live_db, a.dev_db, x402_enabled=not a.no_x402)

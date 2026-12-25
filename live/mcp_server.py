"""mcp_server.py — ClusterPulse v2 Model Context Protocol (MCP) Server (JSON-RPC 2.0 over stdio).

Позволяет автономным AI-агентам (Claude, Cursor, торговым ботам) в 1 вызов проверять:
  1. score_launch(mint)              — 2D-скор (Trap Risk x Organicity), квадрант, TreeSHAP-водопад, 0-RPC флаги
  2. get_cluster_graph(mint)         — граф связей: кластер дева, CEX Time Nodes, 2-hop транзит, Cabal co-trading
  3. check_deployer_lineage(wallet)  — 30-дневная история дева, градации и последние запуски из devdb.sqlite
  4. get_clean_launches(...)         — лента свежих органических запусков (низкий Trap Risk, высокая Organicity)

Работает полностью на стандартной библиотеке Python, читает live.db и devdb.sqlite в режиме
read-only WAL (не блокирует работающий live_scorer.py).

Запуск (stdio transport для MCP-клиентов):
    python -m live.mcp_server
"""
import json
import sqlite3
import sys
from pathlib import Path

from live import on_demand
from live.attestation import verify_attestation_record

ROOT = Path(__file__).resolve().parent.parent
LIVE_DB = ROOT / "live.db"
DEV_DB = ROOT / "devdb.sqlite"

SERVER_INFO = {
    "name": "clusterpulse-v2",
    "version": "2.0.0",
}
PROTOCOL_VERSION = "2024-11-05"

TOOLS = [
    {
        "name": "score_launch",
        "description": (
            "Get ClusterPulse v2 2D risk verdict (Trap Risk %, Organicity 0-100, 4-quadrant classification, "
            "TreeSHAP feature attribution waterfall, 0-RPC Mirage flags, and Fake Graduation status) for a Solana mint."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "mint": {"type": "string", "description": "Solana token mint address (base58)."}
            },
            "required": ["mint"],
        },
    },
    {
        "name": "get_cluster_graph",
        "description": (
            "Get wallet cluster forensics for a Solana token mint: dev funding cluster, shared-funder groups, "
            "CEX Time Nodes (exchange withdrawal time clusters), 2-hop transit links, and 7-day repeat Cabal co-trading edges."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "mint": {"type": "string", "description": "Solana token mint address (base58)."}
            },
            "required": ["mint"],
        },
    },
    {
        "name": "check_deployer_lineage",
        "description": (
            "Inspect a Solana deployer wallet's 30-day launch history, graduation rate, and recent token launches "
            "from ClusterPulse devdb.sqlite."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "wallet": {"type": "string", "description": "Deployer wallet address (base58)."},
                "limit": {"type": "integer", "description": "Max recent launches to return (default 10).", "default": 10},
            },
            "required": ["wallet"],
        },
    },
    {
        "name": "get_clean_launches",
        "description": (
            "Fetch recent high-organicity, low-trap-risk Solana launches scored by ClusterPulse v2 "
            "for safe monitoring or autonomous trading filters."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "min_organicity": {"type": "number", "default": 55.0},
                "max_trap_risk": {"type": "number", "default": 30.0},
                "limit": {"type": "integer", "default": 10},
            },
        },
    },
    {
        "name": "verify_attestation",
        "description": (
            "Fetch and cryptographically verify ClusterPulse v2 Ed25519 / SAS-compatible attestation "
            "(94-byte Borsh payload, Clean Launch Certificate or Trap Alert) for a Solana token mint."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "mint": {"type": "string", "description": "Solana token mint address (base58)."}
            },
            "required": ["mint"],
        },
    },
    {
        "name": "scan_any_token",
        "description": (
            "On-demand live Solana mainnet scanner (zero API keys): scans ANY Solana token mint via "
            "RugCheck + DexScreener + GeckoTerminal trades, computes ClusterPulse v2 2D risk score, "
            "additive risk waterfall, cluster graph, and signs a 94-byte Ed25519 SAS attestation."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "mint": {"type": "string", "description": "Any Solana SPL token mint address (base58)."},
                "lang": {"type": "string", "enum": ["en", "ru"], "default": "en"},
            },
            "required": ["mint"],
        },
    },
]


def _ro_conn(path: Path):
    if not path.exists():
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def _table_exists(conn, name):
    r = conn.execute("select 1 from sqlite_master where type='table' and name=?", (name,)).fetchone()
    return r is not None


class ClusterPulseStore:
    """Чтение данных ClusterPulse v2 для MCP и HTTP API (без зависимостей)."""

    def __init__(self, live_db=LIVE_DB, dev_db=DEV_DB):
        self.live_db = Path(live_db)
        self.dev_db = Path(dev_db)

    def score_launch(self, mint: str):
        conn = _ro_conn(self.live_db)
        if conn is None:
            return {"found": False, "mint": mint, "error": "live.db not found"}
        try:
            s1 = conn.execute("select * from scores where mint=?", (mint,)).fetchone()
            s2 = conn.execute("select * from scores_v2 where mint=?", (mint,)).fetchone() if _table_exists(conn, "scores_v2") else None
            fg = conn.execute("select * from fake_graduations where mint=? order by ts desc limit 1", (mint,)).fetchone() if _table_exists(conn, "fake_graduations") else None
            out = conn.execute("select * from outcomes where mint=?", (mint,)).fetchone() if _table_exists(conn, "outcomes") else None
            if not s1 and not fg:
                return {"found": False, "mint": mint}

            res = {"found": True, "mint": mint}
            if s1:
                res.update({
                    "symbol": s1["symbol"],
                    "name": s1["name"],
                    "creator": s1["creator"],
                    "created_ts": s1["c_ts"],
                    "slot": s1["c_slot"],
                    "score_v1": round(float(s1["score"]), 4),
                    "level_v1": s1["level"],
                    "reasons_v1": s1["reasons"],
                    "features_10s": json.loads(s1["features"]) if s1["features"] else {},
                })
            if s2:
                fv2_obj = json.loads(s2["features_v2"]) if s2["features_v2"] else {}
                res.update({
                    "launchpad": fv2_obj.get("launchpad") or "pump.fun",
                    "scan_mode": fv2_obj.get("scan_mode") or "mirage",
                    "trap_risk_pct": s2["trap_risk_pct"],
                    "organicity": s2["organicity"],
                    "quadrant": s2["quadrant"],
                    "level_v2": s2["level_v2"],
                    "flags": json.loads(s2["flags"]) if s2["flags"] else [],
                    "shap_waterfall": json.loads(s2["waterfall"]) if s2["waterfall"] else [],
                    "features_v2": {k: v for k, v in fv2_obj.items() if k != "scan_graph"},
                })
                # чёткая рекомендация для торгового агента
                if fg and fg["kind"] == "FAKE_GRADUATION_TRAP":
                    res["action"] = "BLOCK"
                elif s2["quadrant"] == "LETHAL_TRAP" or s2["level_v2"] == "red":
                    res["action"] = "BLOCK"
                elif s2["quadrant"] == "HOT_RISK" or s2["level_v2"] == "yellow":
                    res["action"] = "CAUTION"
                else:
                    res["action"] = "ALLOW"
            elif fg:
                res.update({
                    "trap_risk_pct": 95.0,
                    "organicity": 5.0,
                    "quadrant": "LETHAL_TRAP",
                    "level_v2": "red",
                    "action": "BLOCK",
                    "flags": [fg["kind"].lower()],
                })
            if fg:
                res["pumpswap_alert"] = dict(fg)
            if _table_exists(conn, "attestations"):
                att = conn.execute("select * from attestations where mint=?", (mint,)).fetchone()
                if att:
                    ad = dict(att)
                    ad["payload"] = json.loads(ad["payload_json"])
                    ver = verify_attestation_record(ad)
                    res["attestation"] = {
                        "cert_kind": ad["cert_kind"],
                        "authority": ad["authority"],
                        "attestation_hash": ad["attestation_hash"],
                        "signature": ad["signature"],
                        "borsh_len": ver.get("borsh_len", 94),
                        "flags_mask": ad["payload"].get("flags_mask", 0),
                        "network": ad["network"],
                        "tx_sig": ad["tx_sig"],
                        "verified": ver.get("verified", False),
                        "sas_program": ad["payload"].get("sas_program"),
                    }
            if out:
                res["outcome"] = dict(out)
            return res
        finally:
            conn.close()

    def get_cluster_graph(self, mint: str):
        conn = _ro_conn(self.live_db)
        if conn is None:
            return {"found": False, "mint": mint, "error": "live.db not found"}
        try:
            s1 = conn.execute("select mint, symbol, creator from scores where mint=?", (mint,)).fetchone()
            s2 = conn.execute("select features_v2 from scores_v2 where mint=?", (mint,)).fetchone() if _table_exists(conn, "scores_v2") else None
            f1 = conn.execute("select * from funding where mint=?", (mint,)).fetchone() if _table_exists(conn, "funding") else None
            f2 = conn.execute("select * from funding_v2 where mint=?", (mint,)).fetchone() if _table_exists(conn, "funding_v2") else None
            if not s1 and not f1:
                return {"found": False, "mint": mint}

            if s2 and s2["features_v2"]:
                fv2_pre = json.loads(s2["features_v2"])
                if fv2_pre.get("scan_graph"):
                    return fv2_pre["scan_graph"]

            creator = s1["creator"] if s1 else None
            nodes, edges = [], []
            seen_nodes = set()

            def add_node(nid, role, label=None):
                if nid and nid not in seen_nodes:
                    seen_nodes.add(nid)
                    nodes.append({"id": nid, "role": role, "label": label or f"{nid[:4]}…{nid[-4:]}"})

            if creator:
                add_node(creator, "dev", f"DEV {creator[:4]}…{creator[-4:]}")

            dev_cluster = json.loads(f1["cluster"]) if (f1 and f1["cluster"]) else []
            dev_funder = f1["dev_funder"] if f1 else None
            if dev_funder:
                add_node(dev_funder, "dev_funder", f"FUNDER {dev_funder[:4]}…{dev_funder[-4:]}")
                if creator:
                    edges.append({"source": dev_funder, "target": creator, "kind": "funded_dev"})
            for w in dev_cluster:
                add_node(w, "dev_cluster")
                edges.append({"source": creator or dev_funder or "dev", "target": w, "kind": "dev_cluster"})

            cex_clusters = json.loads(f2["cex_clusters"]) if (f2 and f2["cex_clusters"]) else []
            for idx, cc in enumerate(cex_clusters):
                cid = f"cex_time_{cc['cex']}_{idx}"
                add_node(cid, "cex_time_node", f"{cc['cex']} ({cc['median_sol']} SOL, {cc.get('span_sec', 0)}s)")
                for w in cc["wallets"]:
                    add_node(w, "cex_buyer")
                    edges.append({"source": cid, "target": w, "kind": "cex_time_node"})

            two_hop = json.loads(f2["two_hop_links"]) if (f2 and f2["two_hop_links"]) else []
            for lk in two_hop:
                add_node(lk["root"], "hop2_root")
                add_node(lk["transit"], "transit_burner")
                add_node(lk["wallet"], "dev_cluster")
                edges.append({"source": lk["root"], "target": lk["transit"], "kind": "hop2_fund"})
                edges.append({"source": lk["transit"], "target": lk["wallet"], "kind": "hop1_fund"})

            cabal_wallets = []
            if s2 and s2["features_v2"]:
                fv2 = json.loads(s2["features_v2"])
                cabal_wallets = fv2.get("cabal_wallets") or []
                for w in cabal_wallets:
                    add_node(w, "cabal")
                if len(cabal_wallets) >= 2 and _table_exists(conn, "cabal_edges"):
                    qs = ",".join("?" for _ in cabal_wallets)
                    crows = conn.execute(
                        f"select w1, w2, co_count from cabal_edges where w1 in ({qs}) and w2 in ({qs})",
                        cabal_wallets + cabal_wallets,
                    ).fetchall()
                    for r in crows:
                        edges.append({"source": r["w1"], "target": r["w2"], "kind": "cabal_cotrade", "weight": r["co_count"]})

            return {
                "found": True,
                "mint": mint,
                "symbol": s1["symbol"] if s1 else None,
                "creator": creator,
                "dev_cluster_size": len(dev_cluster),
                "cex_time_nodes": cex_clusters,
                "two_hop_links": two_hop,
                "cabal_wallets": cabal_wallets,
                "nodes": nodes,
                "edges": edges,
            }
        finally:
            conn.close()

    def check_deployer_lineage(self, wallet: str, limit: int = 10):
        conn = _ro_conn(self.dev_db)
        if conn is None:
            return {"found": False, "wallet": wallet, "error": "devdb.sqlite not found"}
        try:
            row = conn.execute("select id from creators where addr=?", (wallet,)).fetchone()
            if not row:
                return {"found": False, "wallet": wallet, "launches_30d": 0, "graduations_30d": 0, "recent": []}
            cid = row["id"]
            tot, grads, last_ts = conn.execute(
                "select count(*), sum(case when grad_ts is not null then 1 else 0 end), max(ts) from launches where creator_id=?",
                (cid,),
            ).fetchone()
            recent = conn.execute(
                "select mint, ts, grad_ts from launches where creator_id=? order by ts desc limit ?",
                (cid, max(1, min(50, int(limit)))),
            ).fetchall()
            return {
                "found": True,
                "wallet": wallet,
                "total_launches": tot or 0,
                "total_graduations": grads or 0,
                "grad_rate": round((grads or 0) / tot, 4) if tot else 0.0,
                "last_launch_ts": last_ts,
                "recent": [{"mint": r["mint"], "ts": r["ts"], "graduated": r["grad_ts"] is not None} for r in recent],
            }
        finally:
            conn.close()

    def get_clean_launches(self, min_organicity: float = 55.0, max_trap_risk: float = 30.0, limit: int = 10):
        conn = _ro_conn(self.live_db)
        if conn is None:
            return {"launches": [], "error": "live.db not found"}
        try:
            if not _table_exists(conn, "scores_v2"):
                return {"launches": []}
            rows = conn.execute(
                """select s.mint, s.symbol, s.name, s.c_ts, s2.trap_risk_pct, s2.organicity,
                          s2.quadrant, s2.level_v2, s2.flags
                   from scores s join scores_v2 s2 using(mint)
                   where s.level != 'gap' and s2.organicity >= ? and s2.trap_risk_pct <= ?
                   order by s.c_ts desc limit ?""",
                (float(min_organicity), float(max_trap_risk), max(1, min(100, int(limit)))),
            ).fetchall()
            return {
                "launches": [
                    {
                        "mint": r["mint"],
                        "symbol": r["symbol"],
                        "name": r["name"],
                        "created_ts": r["c_ts"],
                        "trap_risk_pct": r["trap_risk_pct"],
                        "organicity": r["organicity"],
                        "quadrant": r["quadrant"],
                        "flags": json.loads(r["flags"]) if r["flags"] else [],
                    }
                    for r in rows
                ]
            }
        finally:
            conn.close()

    def scan_any_token(self, mint: str, lang: str = "en", force: bool = False, fetcher=None):
        return on_demand.scan_token(mint, live_db=self.live_db, lang=lang, force=force, fetcher=fetcher)

    def verify_attestation(self, mint: str):
        conn = _ro_conn(self.live_db)
        if conn is None:
            return {"found": False, "mint": mint, "error": "live.db not found"}
        try:
            if not _table_exists(conn, "attestations"):
                return {"found": False, "mint": mint}
            row = conn.execute("select * from attestations where mint=?", (mint,)).fetchone()
            if not row:
                return {"found": False, "mint": mint}
            ad = dict(row)
            ver = verify_attestation_record(ad)
            return {
                "found": True,
                "mint": mint,
                "cert_kind": ad["cert_kind"],
                "authority": ad["authority"],
                "attestation_hash": ad["attestation_hash"],
                "signature": ad["signature"],
                "borsh_hex": ad["borsh_hex"],
                "network": ad["network"],
                "tx_sig": ad["tx_sig"],
                "created_at": ad["created_at"],
                "verification": ver,
            }
        finally:
            conn.close()


class MCPServer:
    """Минимальный spec-compliant MCP JSON-RPC 2.0 обработчик."""

    def __init__(self, store=None):
        self.store = store or ClusterPulseStore()

    def handle(self, req: dict):
        rid = req.get("id")
        method = req.get("method")
        params = req.get("params") or {}

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": rid,
                "result": {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": SERVER_INFO,
                },
            }
        if method == "notifications/initialized":
            return None
        if method == "ping":
            return {"jsonrpc": "2.0", "id": rid, "result": {}}
        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": rid, "result": {"tools": TOOLS}}
        if method == "tools/call":
            name = params.get("name")
            args = params.get("arguments") or {}
            try:
                if name == "score_launch":
                    data = self.store.score_launch(args["mint"])
                elif name == "get_cluster_graph":
                    data = self.store.get_cluster_graph(args["mint"])
                elif name == "check_deployer_lineage":
                    data = self.store.check_deployer_lineage(args["wallet"], args.get("limit", 10))
                elif name == "get_clean_launches":
                    data = self.store.get_clean_launches(
                        args.get("min_organicity", 55.0),
                        args.get("max_trap_risk", 30.0),
                        args.get("limit", 10),
                    )
                elif name == "verify_attestation":
                    data = self.store.verify_attestation(args["mint"])
                elif name == "scan_any_token":
                    data = self.store.scan_any_token(args["mint"], args.get("lang", "en"))
                else:
                    return {
                        "jsonrpc": "2.0",
                        "id": rid,
                        "error": {"code": -32601, "message": f"Unknown tool: {name}"},
                    }
                return {
                    "jsonrpc": "2.0",
                    "id": rid,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False)}],
                        "isError": False,
                    },
                }
            except Exception as e:
                return {
                    "jsonrpc": "2.0",
                    "id": rid,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps({"error": f"{type(e).__name__}: {e}"})}],
                        "isError": True,
                    },
                }
        return {
            "jsonrpc": "2.0",
            "id": rid,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    def run_stdio(self):
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except json.JSONDecodeError as e:
                resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": str(e)}}
            else:
                resp = self.handle(req)
            if resp is not None:
                sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
                sys.stdout.flush()


if __name__ == "__main__":
    MCPServer().run_stdio()

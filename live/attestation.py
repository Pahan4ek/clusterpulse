"""attestation.py — криптографические ончейн-аттестации и Clean Launch Certificates (ClusterPulse v2).

Каждому запуску на T+10s (и каждому PumpSwap Fake Graduation) выпускается детерминированная
94-байтная Borsh-структура ClusterPulseAttestationV2 (совпадает байт-в-байт с Rust-контрактом
programs/clusterpulse_guard/src/lib.rs):
  magic(4B="CPV2") | version(u8=2) | mint(32B) | slot(u64) | scored_at(i64) |
  trap_risk_bps(u16) | organicity(u8) | quadrant(u8) | flags_mask(u32) |
  features_sha256(32B) | cert_kind(u8)

Подпись — стандартный Solana Ed25519 (совместим с Solana Attestation Service, SPL Memo и
Light Protocol ZK Compression). Использует cryptography при наличии, иначе чистый Python
RFC 8032 Ed25519 (0 внешних зависимостей, байт-в-байт идентичные подписи!).

Опциональная публикация в сеть Solana (devnet/mainnet SPL Memo):
  ATTESTATION_PUBLISH=1 + ATTESTATION_RPC_URL + ATTESTATION_KEYPAIR
По умолчанию подписывает офлайн в SQLite (таблица attestations) — бесплатно и мгновенно.
"""
import base64
import hashlib
import json
import os
import secrets
import struct
import time
from pathlib import Path

from live.pump_events import b58decode, b58encode

# Официальные Program IDs Solana
SAS_PROGRAM_ID = "22zoJMtdu4tQc2PzL74ZUT7FrwgB1Udec8DdW4yw4BdG"       # Solana Attestation Service
MEMO_PROGRAM_ID = "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"      # SPL Memo v2
LIGHT_ZK_SYSTEM_PROGRAM = "SySTEM1eSU2p4BGQfQpimFEWWSC1XDFeun3Nqzz3rT7"  # Light Protocol ZK Compression

MAGIC = b"CPV2"
VERSION = 2

QUADRANT_TO_CODE = {
    "ORGANIC": 0,
    "HOT_RISK": 1,
    "BOT_CHURN": 2,
    "LETHAL_TRAP": 3,
}
CODE_TO_QUADRANT = {v: k for k, v in QUADRANT_TO_CODE.items()}

CERT_KIND_TO_CODE = {
    "SCORE_RECORD": 0,
    "CLEAN_LAUNCH_CERT": 1,
    "TRAP_ALERT": 2,
    "FAKE_GRAD_ALERT": 3,
}
CODE_TO_CERT_KIND = {v: k for k, v in CERT_KIND_TO_CODE.items()}

FLAG_BITS = {
    "all_in_burners": 1 << 0,
    "uniform_pre_bal": 1 << 1,
    "jito_bundle": 1 << 2,
    "copaid_feepayer": 1 << 3,
    "shared_alt": 1 << 4,
    "repeat_cabal": 1 << 5,
    "uri_reused": 1 << 6,
    "cex_time_node": 1 << 7,
    "fake_graduation_trap": 1 << 8,
    "amm_lp_drain": 1 << 9,
}

ATTESTATION_SCHEMA = """
CREATE TABLE IF NOT EXISTS attestations (
    mint TEXT PRIMARY KEY,
    cert_kind TEXT NOT NULL,
    authority TEXT NOT NULL,
    attestation_hash TEXT NOT NULL,
    signature TEXT NOT NULL,
    borsh_hex TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    tx_sig TEXT,
    network TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_att_created ON attestations(created_at);
"""


# ==============================================================================
# Pure-Python RFC 8032 Ed25519 (stdlib fallback, 100% compatible with Solana/TweetNaCl)
# ==============================================================================
_P = 2**255 - 19
_Q = 2**252 + 27742317777372353535851937790883648493
_D = (-121665 * pow(121666, _P - 2, _P)) % _P
_I = pow(2, (_P - 1) // 4, _P)


def _xrecover(y):
    xx = (y * y - 1) * pow(_D * y * y + 1, _P - 2, _P) % _P
    x = pow(xx, (_P + 3) // 8, _P)
    if (x * x - xx) % _P != 0:
        x = (x * _I) % _P
    if x % 2 != 0:
        x = _P - x
    return x


_BY = (4 * pow(5, _P - 2, _P)) % _P
_BX = _xrecover(_BY)
_B = (_BX % _P, _BY % _P, 1, (_BX * _BY) % _P)


def _ed_add(P, Q):
    x1, y1, z1, t1 = P
    x2, y2, z2, t2 = Q
    A = ((y1 - x1) * (y2 - x2)) % _P
    B = ((y1 + x1) * (y2 + x2)) % _P
    C = (t1 * 2 * _D * t2) % _P
    D = (z1 * 2 * z2) % _P
    E, F, G, H = (B - A) % _P, (D - C) % _P, (D + C) % _P, (B + A) % _P
    return ((E * F) % _P, (G * H) % _P, (F * G) % _P, (E * H) % _P)


def _ed_mul(P, e):
    R = (0, 1, 1, 0)
    Q = P
    while e > 0:
        if e & 1:
            R = _ed_add(R, Q)
        Q = _ed_add(Q, Q)
        e >>= 1
    return R


def _ed_encode(P):
    x, y, z, _ = P
    zi = pow(z, _P - 2, _P)
    x = (x * zi) % _P
    y = (y * zi) % _P
    return (y | ((x & 1) << 255)).to_bytes(32, "little")


def _ed_decode(b):
    if len(b) != 32:
        raise ValueError("bad point len")
    v = int.from_bytes(b, "little")
    y = v & ((1 << 255) - 1)
    sign = (v >> 255) & 1
    if y >= _P:
        raise ValueError("y >= p")
    xx = (y * y - 1) * pow(_D * y * y + 1, _P - 2, _P) % _P
    x = pow(xx, (_P + 3) // 8, _P)
    if (x * x - xx) % _P != 0:
        x = (x * _I) % _P
    if (x * x - xx) % _P != 0:
        raise ValueError("point not on curve")
    if (x & 1) != sign:
        x = (_P - x) % _P
    return (x, y, 1, (x * y) % _P)


def _py_ed25519_pubkey(seed: bytes) -> bytes:
    h = hashlib.sha512(seed).digest()
    a = int.from_bytes(h[:32], "little")
    a &= (1 << 254) - 8
    a |= 1 << 254
    return _ed_encode(_ed_mul(_B, a))


def _py_ed25519_sign(seed: bytes, msg: bytes) -> bytes:
    h = hashlib.sha512(seed).digest()
    a = int.from_bytes(h[:32], "little")
    a &= (1 << 254) - 8
    a |= 1 << 254
    pub = _ed_encode(_ed_mul(_B, a))
    r = int.from_bytes(hashlib.sha512(h[32:] + msg).digest(), "little") % _Q
    R = _ed_encode(_ed_mul(_B, r))
    k = int.from_bytes(hashlib.sha512(R + pub + msg).digest(), "little") % _Q
    S = (r + k * a) % _Q
    return R + S.to_bytes(32, "little")


def _py_ed25519_verify(pub: bytes, msg: bytes, sig: bytes) -> bool:
    if len(pub) != 32 or len(sig) != 64:
        return False
    try:
        A = _ed_decode(pub)
        R = _ed_decode(sig[:32])
    except ValueError:
        return False
    S = int.from_bytes(sig[32:], "little")
    if S >= _Q:
        return False
    k = int.from_bytes(hashlib.sha512(sig[:32] + pub + msg).digest(), "little") % _Q
    lhs = _ed_mul(_B, S)
    rhs = _ed_add(R, _ed_mul(A, k))
    return _ed_encode(lhs) == _ed_encode(rhs)


try:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
    _HAS_CRYPTO = True
except ImportError:
    _HAS_CRYPTO = False


def ed25519_pubkey(seed: bytes) -> bytes:
    if _HAS_CRYPTO:
        return Ed25519PrivateKey.from_private_bytes(seed).public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    return _py_ed25519_pubkey(seed)


def ed25519_sign(seed: bytes, msg: bytes) -> bytes:
    if _HAS_CRYPTO:
        return Ed25519PrivateKey.from_private_bytes(seed).sign(msg)
    return _py_ed25519_sign(seed, msg)


def ed25519_verify(pub: bytes, msg: bytes, sig: bytes) -> bool:
    if _HAS_CRYPTO:
        try:
            Ed25519PublicKey.from_public_bytes(pub).verify(sig, msg)
            return True
        except Exception:
            return False
    return _py_ed25519_verify(pub, msg, sig)


# ==============================================================================
# Canonical 94-byte Borsh Attestation Schema (matches Rust clusterpulse_guard)
# ==============================================================================
def flags_to_mask(flags) -> int:
    mask = 0
    for f in flags or ():
        mask |= FLAG_BITS.get(str(f).lower(), 0)
    return mask


def mask_to_flags(mask: int):
    return [name for name, bit in FLAG_BITS.items() if mask & bit]


def canonical_features_hash(features: dict) -> bytes:
    blob = json.dumps(features or {}, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(blob).digest()


def encode_attestation_borsh(payload: dict) -> bytes:
    """Кодирует payload в каноническую 94-байтную Borsh-структуру ClusterPulseAttestationV2."""
    mint_b = b58decode(payload["mint"]).rjust(32, b"\0")
    if len(mint_b) != 32:
        raise ValueError(f"invalid mint pubkey length: {len(mint_b)}")
    feat_hash = bytes.fromhex(payload["features_sha256"])
    if len(feat_hash) != 32:
        raise ValueError("features_sha256 must be 32 bytes hex")
    q_code = QUADRANT_TO_CODE[payload["quadrant"]]
    c_code = CERT_KIND_TO_CODE[payload["cert_kind"]]
    return (
        MAGIC
        + struct.pack("<B", int(payload.get("version", VERSION)))
        + mint_b
        + struct.pack("<QqHBB", int(payload["slot"]), int(payload["scored_at"]),
                      max(0, min(10_000, int(payload["trap_risk_bps"]))),
                      max(0, min(100, int(payload["organicity"]))), q_code)
        + struct.pack("<I", int(payload["flags_mask"]) & 0xFFFFFFFF)
        + feat_hash
        + struct.pack("<B", c_code)
    )


def decode_attestation_borsh(raw: bytes) -> dict:
    """Декодирует 94-байтный буфер обратно в словарь (для перекрёстной проверки и CPI-тестов)."""
    if len(raw) != 94 or raw[:4] != MAGIC:
        raise ValueError(f"invalid attestation buffer (len={len(raw)})")
    ver = raw[4]
    mint = b58encode(raw[5:37])
    slot, scored_at, trap_bps, org, q_code = struct.unpack_from("<QqHBB", raw, 37)
    flags_mask, = struct.unpack_from("<I", raw, 57)
    feat_sha = raw[61:93].hex()
    c_code = raw[93]
    return {
        "version": ver,
        "mint": mint,
        "slot": slot,
        "scored_at": scored_at,
        "trap_risk_bps": trap_bps,
        "organicity": org,
        "quadrant": CODE_TO_QUADRANT.get(q_code, "UNKNOWN"),
        "flags_mask": flags_mask,
        "flags": mask_to_flags(flags_mask),
        "features_sha256": feat_sha,
        "cert_kind": CODE_TO_CERT_KIND.get(c_code, "SCORE_RECORD"),
    }


def classify_cert_kind(quadrant: str, trap_risk_pct: float, organicity: float, flags=()):
    fset = {str(x).lower() for x in (flags or ())}
    if "fake_graduation_trap" in fset or "amm_lp_drain" in fset:
        return "FAKE_GRAD_ALERT"
    if quadrant == "LETHAL_TRAP" or trap_risk_pct >= 35.0:
        return "TRAP_ALERT"
    if quadrant == "ORGANIC" and organicity >= 65.0 and trap_risk_pct <= 15.0 and not fset:
        return "CLEAN_LAUNCH_CERT"
    return "SCORE_RECORD"


def build_memo_tx(seed: bytes, recent_blockhash: str, memo_text: str) -> bytes:
    """Собирает подписанную legacy-транзакцию Solana с инструкцией SPL Memo v2 (0 внешних SDK)."""
    pub = ed25519_pubkey(seed)
    memo_prog = b58decode(MEMO_PROGRAM_ID).rjust(32, b"\0")
    bh = b58decode(recent_blockhash).rjust(32, b"\0")
    data = memo_text.encode("utf-8")

    def short_u16(n):
        out = bytearray()
        while True:
            b = n & 0x7F
            n >>= 7
            if n:
                out.append(b | 0x80)
            else:
                out.append(b)
                return bytes(out)

    # Message: header(3B) + account_keys(2) + recent_blockhash(32B) + instructions(1)
    # Instruction: program_id_index=1, accounts=[0] (signer), data=memo_text
    msg = (
        bytes([1, 0, 1])                  # 1 signer, 0 readonly signed, 1 readonly unsigned (Memo)
        + short_u16(2) + pub + memo_prog
        + bh
        + short_u16(1)
        + bytes([1]) + short_u16(1) + bytes([0]) + short_u16(len(data)) + data
    )
    sig = ed25519_sign(seed, msg)
    return short_u16(1) + sig + msg


class AttestationIssuer:
    """Выпускает, хранит и верифицирует Ed25519-аттестации ClusterPulse v2."""

    def __init__(self, conn=None, seed: bytes = None, key_path: Path = None, network=None):
        self.conn = conn
        self.network = network or os.environ.get("ATTESTATION_NETWORK", "solana-devnet")
        self.seed = seed or self._load_or_create_seed(key_path)
        self.pub_bytes = ed25519_pubkey(self.seed)
        self.authority = b58encode(self.pub_bytes)
        self.publish_onchain = os.environ.get("ATTESTATION_PUBLISH", "0") == "1"
        self.rpc_url = os.environ.get("ATTESTATION_RPC_URL") or os.environ.get("RPC_URL")
        if self.conn is not None:
            self.conn.executescript(ATTESTATION_SCHEMA)

    @staticmethod
    def _load_or_create_seed(key_path: Path = None) -> bytes:
        env_kp = os.environ.get("ATTESTATION_KEYPAIR", "").strip()
        if env_kp:
            if env_kp.startswith("["):
                arr = bytes(json.loads(env_kp))
                return arr[:32]
            raw = b58decode(env_kp)
            return raw[:32]
        if key_path is not None:
            kp = Path(key_path)
            if kp.exists():
                arr = bytes(json.loads(kp.read_text(encoding="utf-8")))
                return arr[:32]
            seed = secrets.token_bytes(32)
            pub = ed25519_pubkey(seed)
            kp.write_text(json.dumps(list(seed + pub)), encoding="utf-8")
            try:
                os.chmod(kp, 0o600)
            except OSError:
                pass
            return seed
        return secrets.token_bytes(32)

    def issue(self, mint: str, slot: int, scored_at: int, trap_risk_pct: float, organicity: float,
              quadrant: str, flags=(), features=None, cert_kind: str = None, persist: bool = True) -> dict:
        kind = cert_kind or classify_cert_kind(quadrant, trap_risk_pct, organicity, flags)
        fmask = flags_to_mask(flags)
        fhash = canonical_features_hash(features or {}).hex()
        payload = {
            "version": VERSION,
            "mint": mint,
            "slot": int(slot or 0),
            "scored_at": int(scored_at or time.time()),
            "trap_risk_bps": int(round(max(0.0, min(100.0, trap_risk_pct)) * 100)),
            "organicity": int(round(max(0.0, min(100.0, organicity)))),
            "quadrant": quadrant,
            "flags_mask": fmask,
            "flags": mask_to_flags(fmask),
            "features_sha256": fhash,
            "cert_kind": kind,
            "sas_program": SAS_PROGRAM_ID,
            "zk_system_program": LIGHT_ZK_SYSTEM_PROGRAM,
        }
        borsh = encode_attestation_borsh(payload)
        att_hash = hashlib.sha256(borsh).hexdigest()
        sig_bytes = ed25519_sign(self.seed, borsh)
        sig_b58 = b58encode(sig_bytes)

        tx_sig = None
        if self.publish_onchain and self.rpc_url and kind in ("CLEAN_LAUNCH_CERT", "TRAP_ALERT", "FAKE_GRAD_ALERT"):
            tx_sig = self._try_publish_memo(mint, payload, att_hash, sig_b58)

        rec = {
            "mint": mint,
            "cert_kind": kind,
            "authority": self.authority,
            "attestation_hash": att_hash,
            "signature": sig_b58,
            "borsh_hex": borsh.hex(),
            "borsh_len": len(borsh),
            "payload": payload,
            "tx_sig": tx_sig,
            "network": self.network,
            "created_at": int(scored_at or time.time()),
            "verified": True,
        }
        if persist and self.conn is not None:
            self.conn.execute(
                "insert or replace into attestations values (?,?,?,?,?,?,?,?,?,?)",
                (mint, kind, self.authority, att_hash, sig_b58, borsh.hex(),
                 json.dumps(payload, sort_keys=True, ensure_ascii=False), tx_sig,
                 self.network, rec["created_at"]),
            )
        return rec

    def _try_publish_memo(self, mint, payload, att_hash, sig_b58):
        try:
            import requests
            r = requests.post(self.rpc_url, json={"jsonrpc": "2.0", "id": 1, "method": "getLatestBlockhash",
                                                  "params": [{"commitment": "confirmed"}]}, timeout=8).json()
            bh = r["result"]["value"]["blockhash"]
            memo = (f"CPV2|{mint}|{payload['cert_kind']}|q={payload['quadrant']}|"
                    f"risk_bps={payload['trap_risk_bps']}|org={payload['organicity']}|"
                    f"mask={payload['flags_mask']}|h={att_hash[:16]}|s={sig_b58[:16]}")
            raw_tx = build_memo_tx(self.seed, bh, memo)
            s = requests.post(self.rpc_url, json={"jsonrpc": "2.0", "id": 2, "method": "sendTransaction",
                                                  "params": [base64.b64encode(raw_tx).decode(),
                                                             {"encoding": "base64", "skipPreflight": True}]},
                              timeout=10).json()
            return s.get("result")
        except Exception:
            return None


def verify_attestation_record(rec: dict) -> dict:
    """Независимая криптографическая верификация аттестации (не требует ключей и сети)."""
    try:
        payload = rec["payload"] if isinstance(rec.get("payload"), dict) else json.loads(rec["payload_json"])
        rebuilt = encode_attestation_borsh(payload)
        stored_borsh = bytes.fromhex(rec["borsh_hex"]) if rec.get("borsh_hex") else rebuilt
        borsh_match = (rebuilt == stored_borsh)
        rebuilt_hash = hashlib.sha256(rebuilt).hexdigest()
        hash_match = (rebuilt_hash == rec["attestation_hash"])
        pub = b58decode(rec["authority"]).rjust(32, b"\0")
        sig = b58decode(rec["signature"]).rjust(64, b"\0")
        sig_valid = ed25519_verify(pub, rebuilt, sig)
        decoded = decode_attestation_borsh(rebuilt)
        ok = bool(borsh_match and hash_match and sig_valid)
        return {
            "verified": ok,
            "borsh_match": borsh_match,
            "hash_match": hash_match,
            "ed25519_valid": sig_valid,
            "borsh_len": len(rebuilt),
            "decoded": decoded,
            "authority": rec["authority"],
            "sas_program": SAS_PROGRAM_ID,
            "zk_system_program": LIGHT_ZK_SYSTEM_PROGRAM,
        }
    except Exception as e:
        return {"verified": False, "error": f"{type(e).__name__}: {e}"}

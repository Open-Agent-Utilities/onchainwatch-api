"""OnChain Watch — Crypto market monitoring & alerting API.
Cloned from DropRadar/MIG skeleton. Data: CoinGecko free, DefiLlama free, Eth gas APIs.
"""
from __future__ import annotations

import asyncio, hashlib, json, os, re, secrets, socket, sqlite3, sys, threading, time
import urllib.error, urllib.parse, urllib.request
import math
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.openapi.docs import get_redoc_html
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response, HTMLResponse, JSONResponse, RedirectResponse, PlainTextResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

app = FastAPI(title="OnChain Watch API", version="1.0.0", docs_url=None, redoc_url=None)


async def redoc_html(request: Request) -> HTMLResponse:
    root_path = request.scope.get("root_path", "").rstrip("/")
    page = get_redoc_html(openapi_url=f"{root_path}{app.openapi_url}", title=f"{app.title} - ReDoc")
    beacon = b'''<script defer src="https://static.cloudflareinsights.com/beacon.min.js" data-cf-beacon='{"token": "7665b940240d4d0dae7bf84b2adc0bd1"}'></script>'''
    return HTMLResponse(page.body.replace(b"</head>", beacon + b"\n</head>", 1))


app.add_route("/redoc", redoc_html, include_in_schema=False)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET","POST"], allow_headers=["*"])


# ---- branding ----
import sys as _sb
_RUNTIME = Path(__file__).resolve().parents[2] / "_shared"
if not _RUNTIME.is_dir():
    _RUNTIME = Path(__file__).resolve().parent / "_runtime"
_sb.path.insert(0, str(_RUNTIME))
from branding import mount_brand_routes
import quota_admission, stripe_checkout
from gateway_guard import require_admin
mount_brand_routes(app, 'onchainwatch')

BASE_DIR = Path(__file__).resolve().parents[1]
DB_PATH = os.environ.get("OCW_DB_PATH", str(BASE_DIR / "data" / "onchainwatch.db"))
ADMIN_USER = "ocwadmin"; ADMIN_PASS = os.environ.get("OCW_ADMIN_PASS", "")
UA = {"User-Agent": "Mozilla/5.0 (compatible; OnChainWatch/1.0; +https://digital-asset-mart.org)"}

INGEST_TOKEN_FILE = BASE_DIR / "data" / "ingest_token.txt"
INGEST_TOKEN_FILE.parent.mkdir(parents=True, exist_ok=True)
if not INGEST_TOKEN_FILE.exists():
    INGEST_TOKEN_FILE.write_text("ocw-" + secrets.token_urlsafe(16))
_INGEST_TOKEN = INGEST_TOKEN_FILE.read_text().strip()

TIERS = {"free": {"monthly_quota": 50, "max_symbols": 5},
         "trader": {"monthly_quota": 1000, "max_symbols": 12},
         "desk": {"monthly_quota": 5000, "max_symbols": 50}}
TIER_PRICES_EUR = {"trader": 29, "desk": 99}

CG_BASE = "https://api.coingecko.com/api/v3"
DL_BASE = "https://api.llama.fi"
DL_SC_BASE = "https://stablecoins.llama.fi"

_cache: dict[str, tuple[float, object]] = {}
_cache_lock = asyncio.Lock()

async def cached(key: str, ttl_sec: int, factory):
    hit = _cache.get(key); now = time.monotonic()
    if hit and (now - hit[0]) < ttl_sec: return hit[1]
    async with _cache_lock:
        hit = _cache.get(key)
        if hit and (now - hit[0]) < ttl_sec: return hit[1]
        result = factory()
        if hasattr(result, '__await__'):
            val = await result
        elif callable(result):
            val = await asyncio.get_running_loop().run_in_executor(None, result)
        else:
            val = result  # factory already computed the value synchronously
        _cache[key] = (time.monotonic(), val)
        return val

def http_get(url, timeout=20):
    return urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout).read()


def _cg_get(path: str, params: dict = {}, *, parse_float=float) -> object:
    qs = urllib.parse.urlencode(params) if params else ""
    url = CG_BASE + path + (("?" + qs) if qs else "")
    raw = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=25).read()
    return json.loads(raw, parse_float=parse_float)

def _dl_get(path: str) -> object:
    raw = urllib.request.urlopen(urllib.request.Request(DL_BASE + path, headers=UA), timeout=25).read()
    return json.loads(raw)

# Force IPv4 for outbound sockets (this VPS has flaky IPv6-only resolution)
import socket as _sock_mod
_orig_gai = _sock_mod.getaddrinfo
def _ipv4_only(host, port, family=0, type=0, proto=0, flags=0):
    return _orig_gai(host, port, _sock_mod.AF_INET, type, proto, flags)
_sock_mod.getaddrinfo = _ipv4_only


# ---- data adapters ---------------------------------------------------------
def cg_prices(ids: list[str], vs: str = "usd") -> list[dict]:
    j = _cg_get("/simple/price", {"ids": ",".join(ids), "vs_currencies": vs,
        "include_24hr_change": "true", "include_market_cap": "true"})
    return [{"id": k, "price": v.get(vs), "change_24h": v.get(f"{vs}_24h_change"),
             "market_cap": v.get(f"{vs}_market_cap")} for k, v in j.items()]


async def cached_prices(ids, currency):
    coin_ids = sorted(set(ids))
    key = f"cg:prices:{currency}:{','.join(coin_ids)}"
    return await cached(key, 300, lambda: asyncio.to_thread(cg_prices, coin_ids, currency))
def cg_global() -> dict:
    j = _cg_get("/global")
    d = j.get("data", {})
    return {"total_market_cap_usd": d.get("total_market_cap", {}).get("usd"),
            "btc_dominance_pct": d.get("market_cap_percentage", {}).get("btc"),
            "eth_dominance_pct": d.get("market_cap_percentage", {}).get("eth"),
            "active_cryptocurrencies": d.get("active_cryptocurrencies"),
            "total_volume_usd": d.get("total_volume", {}).get("usd")}

def dl_protocols(protocol: str = "") -> list[dict]:
    j = _dl_get("/protocols")
    if protocol:
        return [p for p in j if protocol.lower() in p.get("name", "").lower()]
    return sorted(j, key=lambda p: p.get("tvl", 0) or 0, reverse=True)[:30]

def dl_protocol_tvl(protocol: str) -> dict:
    try:
        j = _dl_get(f"/protocol/{protocol}")
        tvl = j.get("tvl", [])
        latest = tvl[-1] if tvl else {}
        chain_tvls = j.get("chainTvls", {})
        return {"name": j.get("name"), "symbol": j.get("symbol"),
                "current_tvl_usd": latest.get("totalLiquidityUSD"),
                "chains": list(chain_tvls.keys())[:8],
                "category": j.get("category"),
                "tvl_history_points": len(tvl)}
    except Exception as e:
        return {"error": str(e)[:120]}

def dl_stablecoins() -> list[dict]:
    j = json.loads(http_get(DL_SC_BASE + "/stablecoins?includePrices=false"))
    coins = j.get("peggedAssets", [])
    out = []
    for c in coins[:20]:
        cir = c.get("circulating", {}).get("peggedUSD", 0)
        out.append({"name": c.get("name"), "symbol": c.get("symbol"),
                    "circulating_usd": cir, "price_source": c.get("priceSource")})
    return sorted(out, key=lambda x: x["circulating_usd"], reverse=True)

def dl_chains() -> list[dict]:
    j = _dl_get("/chains")
    return sorted(j, key=lambda c: c.get("tvl", 0) or 0, reverse=True)[:20]

def eth_gas() -> dict:
    """Post-EIP1559 gas via PublicNode RPC: baseFee from latest block + typical priority tips."""
    RPC = "https://ethereum-rpc.publicnode.com"
    def rpc(method, params):
        payload = json.dumps({"jsonrpc": "2.0", "method": method, "params": params, "id": 1}).encode()
        req = urllib.request.Request(RPC, data=payload, headers={"Content-Type": "application/json"})
        return json.loads(urllib.request.urlopen(req, timeout=20).read())["result"]
    blk = rpc("eth_blockNumber", [])
    b = rpc("eth_getBlockByNumber", [blk, False])
    base_gwei = int(b["baseFeePerGas"], 16) / 1e9
    tip_fast = max(base_gwei * 0.30, 0.5)
    return {"base_fee_gwei": round(base_gwei, 3),
            "slow_gwei": round(base_gwei * 1.0, 3),
            "standard_gwei": round(base_gwei + max(base_gwei * 0.10, 0.1), 3),
            "fast_gwei": round(base_gwei + tip_fast, 3),
            "next_base_fee_est_gwei": round(base_gwei * 1.025, 3),
            "block": int(blk, 16)}


from _shared_mirror import peg_math, scheduled_watch, watch_status


def _quote_time(value, checked):
    if type(value) is not int:
        return None, "source_time_missing"
    try:
        observed = datetime.fromtimestamp(value, timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None, "source_time_invalid"
    age = checked - observed
    if age.total_seconds() < 0:
        return None, "source_time_invalid"
    if age > watch_status.FRESHNESS:
        return None, "stale_quote"
    return observed.isoformat(timespec="microseconds"), None


def _depeg_coverage(stables, missing):
    return {"expected_count": len(stables) + len(missing), "observed_count": len(stables),
            "missing_coin_ids": list(missing), "missing_reasons": missing,
            "status": "unavailable" if not stables else "partial" if missing else "complete"}


def depeg_status(stable_ids: list[str] | None = None) -> dict:
    """Live peg observations for the requested USD stablecoins."""
    from http.client import HTTPException as HTTPClientError
    ids = list(dict.fromkeys(stable_ids or ["tether", "usd-coin", "dai", "frax", "ethena-usde", "first-digital-usd", "paypal-usd"]))
    names = {"tether": "USDT", "usd-coin": "USDC", "dai": "DAI", "frax": "FRAX",
             "ethena-usde": "USDe", "first-digital-usd": "FDUSD", "paypal-usd": "PYUSD"}
    try:
        raw = _cg_get("/simple/price", {"ids": ",".join(ids), "vs_currencies": "usd",
                      "include_last_updated_at": "true"}, parse_float=peg_math.Decimal)
    except (OSError, ValueError, HTTPClientError):
        raw = {}
    if not isinstance(raw, dict):
        raw = {}
    checked = datetime.now(timezone.utc)
    stables = []
    missing = {}
    for cid in ids:
        entry = raw.get(cid)
        price = entry.get("usd") if isinstance(entry, dict) else None
        if type(price) not in (int, float, peg_math.Decimal) or not math.isfinite(price) or price <= 0:
            missing[cid] = "quote_unavailable"
            continue
        observed, reason = _quote_time(entry.get("last_updated_at"), checked)
        if observed is None:
            missing[cid] = reason
            continue
        deviation = peg_math.deviation(price)
        healthy = abs(deviation) < peg_math.SNAPSHOT_THRESHOLD
        stables.append({"symbol": names.get(cid, cid), "coin_id": cid, "price": float(price), "price_decimal": str(price),
                        "deviation_pct": float(deviation), "observed_at": observed,
                        "direction": "above_peg" if deviation > 0 else "below_peg" if deviation < 0 else "at_peg",
                        "healthy": healthy, "snapshot_threshold_pct": float(peg_math.SNAPSHOT_THRESHOLD),
                        "snapshot_state": "within_band" if healthy else "outside_band"})
    stamp = checked.isoformat(timespec="microseconds")
    return {"assessed_at": stamp, "checked_at": stamp,
            "snapshot_threshold_pct": float(peg_math.SNAPSHOT_THRESHOLD),
            "stables": sorted(stables, key=lambda stable: -abs(stable["deviation_pct"])),
            "unhealthy_count": sum(1 for stable in stables if not stable["healthy"]) if stables else None,
            "coverage": _depeg_coverage(stables, missing)}


def current_depeg_sample(live, *, now=None):
    """Remove prices that became stale while the sample was cached."""
    now = now or datetime.now(timezone.utc)
    stables, expired = [], {}
    for stable in live["stables"]:
        observed = watch_status._timestamp(stable["observed_at"])
        if observed is not None and 0 <= (now - observed).total_seconds() <= watch_status.FRESHNESS.total_seconds():
            stables.append(stable)
        else:
            expired[stable["coin_id"]] = "stale_quote"
    if not expired:
        return live
    return {**live, "assessed_at": now.isoformat(timespec="microseconds"), "stables": stables,
            "unhealthy_count": sum(1 for stable in stables if not stable["healthy"]) if stables else None,
            "coverage": _depeg_coverage(stables, {**live["coverage"]["missing_reasons"], **expired})}


# ---- DB / metering --------------------------------------------------------



def _conn():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=30); c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL"); return c
_LOCK = threading.Lock()

conn = _conn  # alias


conn = _conn  # compat alias (self-serve IP guard)

def migrate():
    with closing(_conn()) as c, c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS api_keys(key_hash TEXT PRIMARY KEY, prefix TEXT, tier TEXT,
            created_utc TEXT, active INT DEFAULT 1, label TEXT DEFAULT '', email TEXT DEFAULT '');
        CREATE TABLE IF NOT EXISTS usage_month(month TEXT, key_hash TEXT, calls INT DEFAULT 0,
            PRIMARY KEY(month, key_hash));
        CREATE TABLE IF NOT EXISTS watches(id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT,
            symbol TEXT, condition_op TEXT, threshold REAL, created_utc TEXT, active INT DEFAULT 1,
            last_triggered_utc TEXT DEFAULT '');
        CREATE TABLE IF NOT EXISTS depeg_watches(id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT,
            symbol TEXT, max_dev_pct REAL DEFAULT 1.0, created_utc TEXT, active INT DEFAULT 1);
        CREATE TABLE IF NOT EXISTS depeg_alerts(id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT,
            symbol TEXT, price REAL, dev_pct REAL, direction TEXT, created_utc TEXT);
        CREATE TABLE IF NOT EXISTS invoices(id INTEGER PRIMARY KEY AUTOINCREMENT, created_utc TEXT,
            source TEXT, external_id TEXT, tier TEXT, email TEXT, payload_json TEXT DEFAULT '{}');
        """)
        c.isolation_level = None
        c.execute("BEGIN IMMEDIATE")
        # Existing email-only rows have no verified owner. Keep them unassigned.
        columns = {
            "watches": {"owner_key_hash": "TEXT"},
            "depeg_watches": {"owner_key_hash": "TEXT", "last_assessed_at": "TEXT", "last_source_observed_at": "TEXT",
                              "in_breach": "INTEGER NOT NULL DEFAULT 0",
                              "coverage_missing": "INTEGER NOT NULL DEFAULT 0", "public_ref": "TEXT"},
            "depeg_alerts": {"owner_key_hash": "TEXT", "watch_id": "INTEGER", "assessed_at": "TEXT",
                             "event_owner_key_hash": "TEXT", "event_ref": "TEXT", "event_type": "TEXT",
                             "threshold_pct": "REAL", "source_observed_at": "TEXT"},
        }
        for table, additions in columns.items():
            present = {row["name"] for row in c.execute(f"PRAGMA table_info({table})")}
            for name, definition in additions.items():
                if name not in present:
                    c.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")
        c.execute("CREATE INDEX IF NOT EXISTS watches_owner ON watches(owner_key_hash, email, active)")
        c.execute("CREATE INDEX IF NOT EXISTS depeg_watches_owner ON depeg_watches(owner_key_hash, email, active)")
        c.execute("CREATE UNIQUE INDEX IF NOT EXISTS depeg_watch_ref ON depeg_watches(public_ref) WHERE public_ref IS NOT NULL")
        c.execute("CREATE INDEX IF NOT EXISTS depeg_alerts_owner ON depeg_alerts(owner_key_hash, id)")
        c.execute("CREATE INDEX IF NOT EXISTS depeg_events_owner ON depeg_alerts(event_owner_key_hash, id)")
        c.execute("CREATE UNIQUE INDEX IF NOT EXISTS depeg_events_ref ON depeg_alerts(event_ref) WHERE event_ref IS NOT NULL")
        c.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS depeg_coverage_observation
            ON depeg_alerts(watch_id, assessed_at, event_type)
            WHERE event_type IN ('coverage_missing', 'coverage_restored')
        """)
        # Older code can still write openings after a rollback. Backfill only rows it owned.
        # A threshold belongs to an immutable watch; re-registering with another threshold creates a new watch.
        c.create_function("depeg_event_ref", 0, lambda: secrets.token_hex(16))
        c.execute("""
            UPDATE depeg_alerts SET event_owner_key_hash=owner_key_hash, event_ref=depeg_event_ref(),
                event_type='depeg_opened', threshold_pct=(
                    SELECT max_dev_pct FROM depeg_watches
                    WHERE id=depeg_alerts.watch_id AND owner_key_hash=depeg_alerts.owner_key_hash
                )
            WHERE owner_key_hash IS NOT NULL AND owner_key_hash <> '' AND event_ref IS NULL
        """)
        quota_admission.initialize(c)
        stripe_checkout.initialize(c)
migrate()

from verified_free_keys import VerifiedFreeKeys
_verified_keys = VerifiedFreeKeys(DB_PATH, "ocw_", legacy_adoption_enabled=True)
_verified_keys.initialize()
with closing(conn()) as _schedule_db, _schedule_db:
    scheduled_watch.migrate(_schedule_db)

def _h(x): return hashlib.sha256(x.encode()).hexdigest()
def _month():
    n = datetime.now(timezone.utc); return f"{n.year:04d}-{n.month:02d}"

def issue_key(tier, label="", email=""):
    raw = "ocw_" + secrets.token_urlsafe(24)
    with _LOCK, closing(_conn()) as c, c:
        c.execute("INSERT OR REPLACE INTO api_keys VALUES(?,?,?,?,1,?,?)",
                  (_h(raw), raw[:6], tier, datetime.now(timezone.utc).isoformat(timespec="seconds"), label, email))
    return raw

def lookup_key(raw):
    return _verified_keys.lookup(raw)


def usage(kh):
    with closing(_conn()) as c:
        row = c.execute("SELECT calls FROM usage_month WHERE month=? AND key_hash=?", (_month(), kh)).fetchone()
        return row["calls"] if row else 0

def incr(kh, n=1):
    with _LOCK, closing(_conn()) as c, c:
        c.execute("INSERT INTO usage_month VALUES(?,?,?) ON CONFLICT(month,key_hash) DO UPDATE SET calls=calls+?",
                  (_month(), kh, n, n))

def remaining(tier, kh):
    return max(0, TIERS[tier]["monthly_quota"] - usage(kh))

def record_inv(source, ext, tier, email, payload={}):
    with _conn() as c:
        c.execute("INSERT INTO invoices(created_utc,source,external_id,tier,email,payload_json) VALUES(?,?,?,?,?,?)",
                  (datetime.now(timezone.utc).isoformat(timespec="seconds"), source, ext, tier, email, json.dumps(payload)))

def invoice_seen(ext):
    return _conn().execute("SELECT 1 FROM invoices WHERE external_id=?", (ext,)).fetchone() is not None

def accepted_key(authorization):
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(401, detail={"error": "missing_api_key", **_KEY_SIGNUP_HELP})
    row = lookup_key(authorization.partition(" ")[2].strip())
    if row is None: raise HTTPException(401, detail={"error": "invalid_api_key"})
    if not row["active"]: raise HTTPException(403, detail={"error": "key_disabled"})
    return row


async def auth_dep(request: Request, authorization: str | None = Header(default=None)):
    row = accepted_key(authorization)
    hold = quota_admission.admit(conn, row["key_hash"], TIERS[row["tier"]]["monthly_quota"])
    if hold is None:
        raise HTTPException(429, detail={"error": "quota_exceeded",
            "upgrade": "https://digital-asset-mart.org/#pricing"})
    request.state.quota_hold = hold
    return row, hold.prior_remaining

@app.middleware("http")
async def meter_mw(request, call_next):
    return await quota_admission.metered(request, call_next, conn, "ocw_key", tier_header="X-OCW-Tier")

def ok(data, **meta): return {"ok": True, "data": data, "meta": meta or {}}

def _selfserve_ip_guard(request, conn_):
    """Rate-limit free key minting: 5/day per IP.Best-effort; IP from CF/XFF headers."""
    ip = (request.headers.get("x-forwarded-for", request.headers.get("cf-connecting-ip", ""))
          .split(",")[0].strip() or (request.client.host if request.client else "unknown"))
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    conn_.execute("""CREATE TABLE IF NOT EXISTS key_ips(day TEXT, ip TEXT, n INT DEFAULT 0,
                     PRIMARY KEY(day, ip))""")
    row = conn_.execute("SELECT n FROM key_ips WHERE day=? AND ip=?", (day, ip)).fetchone()
    if row and row["n"] >= 5:
        raise HTTPException(429, detail={"error": "too_many_free_keys_from_ip",
            "retry": "tomorrow", "note": "paid tiers unaffected"})
    conn_.execute("""INSERT INTO key_ips(day,ip,n) VALUES(?,?,1)
                     ON CONFLICT(day,ip) DO UPDATE SET n=n+1""", (day, ip))
    conn_.commit()

# ---- endpoints ------------------------------------------------------------
@app.get("/health")
def health(): return ok({"status":"up","service":"OnChain Watch","version":"1.0.0"})

@app.get("/v1/markets/prices")
async def market_prices(request: Request, ids: str = "bitcoin,ethereum,solana",
                        vs: str = "usd", authpair: tuple = Depends(auth_dep)):
    row, rem = authpair
    request.state.ocw_key = row
    coin_ids = list(dict.fromkeys(part.strip().lower() for part in ids.split(",") if part.strip()))
    currency = vs.strip().lower()
    if not coin_ids or not all(re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,99}", coin) for coin in coin_ids):
        raise HTTPException(422, detail={"error": "invalid_coin_ids"})
    if not re.fullmatch(r"[a-z0-9]{2,12}", currency):
        raise HTTPException(422, detail={"error": "invalid_currency"})
    maximum = TIERS[row["tier"]]["max_symbols"]
    if len(coin_ids) > maximum:
        raise HTTPException(422, detail={"error": "too_many_coin_ids", "max_symbols": maximum})
    data = await cached_prices(coin_ids, currency)
    return ok({"prices": data, "currency": currency, "source": "CoinGecko"})


@app.get("/v1/markets/global")
async def market_global(request: Request, authpair: tuple = Depends(auth_dep)):
    row, rem = authpair; request.state.ocw_key = row
    data = await cached("cg:global", 300, lambda: asyncio.to_thread(cg_global))
    return ok(data, source="CoinGecko global")

@app.get("/v1/defi/protocols")
async def defi_protocols(request: Request, protocol: str = "", authpair: tuple = Depends(auth_dep)):
    row, rem = authpair; request.state.ocw_key = row
    data = await cached("dl:protocols:" + protocol, 900, lambda: asyncio.to_thread(dl_protocols, protocol))
    return ok({"protocols": data[:20 if row["tier"] == "free" else 50], "source": "DefiLlama"})

@app.get("/v1/defi/tvl")
async def defi_tvl(request: Request, protocol: str = "curve", authpair: tuple = Depends(auth_dep)):
    row, rem = authpair; request.state.ocw_key = row
    data = await cached(f"dl:tvl:{protocol}", 900, lambda: asyncio.to_thread(dl_protocol_tvl, protocol))
    return ok(data, source="DefiLlama")

@app.get("/v1/defi/stablecoins")
async def stablecoins(request: Request, authpair: tuple = Depends(auth_dep)):
    row, rem = authpair; request.state.ocw_key = row
    data = await cached("dl:stablecoins", 1800, lambda: asyncio.to_thread(dl_stablecoins))
    # depeg detection: show biggest stablecoins, flag any < $0.99 or > $1.01
    depegs = [s for s in data if s["symbol"] in ("USDC","DAI","Tether","USDT","FRAX","TrueUSD") ]
    return ok({"stablecoins": data[:20], "major_focus": depegs,
               "note": "Depeg alerts when Circulating price deviates — monitor via watchlists"})

@app.get("/v1/onchain/gas")
async def gas(request: Request, chain: str = "ethereum", authpair: tuple = Depends(auth_dep)):
    row, rem = authpair; request.state.ocw_key = row
    if chain != "ethereum":
        raise HTTPException(400, detail={"error": "unsupported_chain", "supported": ["ethereum"]})
    data = await cached("ethgas", 120, lambda: asyncio.to_thread(eth_gas))
    return ok(data, source="EthGasStation")

@app.post("/v1/watches")
async def add_watch(request: Request, authpair: tuple = Depends(auth_dep)):
    row, rem = authpair; request.state.ocw_key = row
    body = await request.json()
    email = (body.get("email") or "").strip().lower()
    symbol = (body.get("symbol") or "").strip().lower()
    cond = body.get("condition", "below")
    try:
        threshold = float(body.get("threshold", 0))
    except (TypeError, ValueError, OverflowError):
        threshold = math.nan
    if not email or not symbol or not math.isfinite(threshold) or threshold <= 0:
        raise HTTPException(400, detail={"error": "need email + symbol + threshold"})
    if cond not in ("below", "above"): raise HTTPException(400, detail={"error": "cond must be below|above"})
    with closing(conn()) as c, c:
        c.execute("""INSERT INTO watches(email,symbol,condition_op,threshold,created_utc,owner_key_hash)
                     VALUES(?,?,?,?,datetime('now'),?)""",
                  (email, symbol, cond, threshold, row["key_hash"]))
    return ok({"watch_added": True, "email": email, "symbol": symbol, "condition": cond, "threshold": threshold})

@app.get("/v1/watches/check")
async def check_watches(request: Request, email: str = "", authpair: tuple = Depends(auth_dep)):
    row, rem = authpair; request.state.ocw_key = row
    if not email: raise HTTPException(400, detail={"error": "need ?email="})
    em_lower = email.strip().lower()
    with closing(conn()) as c:
        watches = c.execute(
            "SELECT symbol,condition_op,threshold FROM watches WHERE owner_key_hash=? AND email=? AND active=1",
            (row["key_hash"], em_lower),
        ).fetchall()
    if not watches: return ok({"watches": [], "message": "no active watches for this email"})
    symbols = sorted({w["symbol"] for w in watches})
    prices = []
    for offset in range(0, len(symbols), 50):
        prices.extend(await cached_prices(symbols[offset:offset + 50], "usd"))
    price_map = {p["id"]: p["price"] for p in prices if p.get("price")}
    triggered = []
    for w in watches:
        px = price_map.get(w["symbol"])
        if px is None: continue
        hit = (px <= w["threshold"] if w["condition_op"] == "below" else px >= w["threshold"])
        triggered.append({"symbol": w["symbol"], "current_price": px, "threshold": w["threshold"],
                          "condition": w["condition_op"], "triggered": hit})
    return ok({"email": em_lower, "watches_checked": len(triggered),
               "triggered": [t for t in triggered if t["triggered"]],
               "all_watches": triggered})

from verified_signup_routes import signup_router
app.include_router(signup_router(_verified_keys, "onchainwatch"))

@app.post("/checkout/{tier}")
async def checkout(tier: str):
    import httpx as _hx
    amt = TIER_PRICES_EUR.get(tier)
    if not amt: raise HTTPException(404, detail={"error": "unknown_tier", "valid": list(TIER_PRICES_EUR)})
    sk = os.environ.get("STRIPE_SECRET_KEY", "")
    names = {"trader": "OnChain Watch Trader", "desk": "OnChain Watch Desk"}
    desc = {"trader": "1,000 calls/mo, 12 symbols per request, watchlists",
            "desk": "5,000 calls/mo, up to 50 symbols per request, DefiLlama protocol data"}
    form = {"mode": "subscription",
        "success_url": "https://digital-asset-mart.org/thanks?session_id={CHECKOUT_SESSION_ID}",
        "cancel_url": "https://digital-asset-mart.org/#pricing",
        "client_reference_id": tier,
        "metadata[oa_product]": "onchainwatch",
        "line_items[0][quantity]": "1",
        "line_items[0][price_data][currency]": "eur",
        "line_items[0][price_data][unit_amount]": str(amt*100),
        "line_items[0][price_data][recurring][interval]": "month",
        "line_items[0][price_data][product_data][name]": names[tier],
        "line_items[0][price_data][product_data][description]": desc[tier]}
    async with _hx.AsyncClient(timeout=30) as cli:
        r = await cli.post("https://api.stripe.com/v1/checkout/sessions", data=form,
                           headers={"Authorization": f"Bearer {sk}"})
    if r.status_code >= 400: raise HTTPException(502, detail={"error": "stripe_error", "body": r.text[:200]})
    ss = r.json()
    return {"ok": True, "data": {"checkout_url": ss["url"], "session_id": ss["id"], "tier": tier, "price_eur": amt}}

@app.get("/pay/{tier}", include_in_schema=False)
async def pay_redirect(tier: str):
    j = await checkout(tier)
    return RedirectResponse(j["data"]["checkout_url"], status_code=303)

_CHECKOUT_AMOUNTS = {tier: euros * 100 for tier, euros in TIER_PRICES_EUR.items()}

@app.get("/thanks", response_class=HTMLResponse)
async def thanks(session_id: str = ""):
    return await stripe_checkout.thank_you(conn, "onchainwatch", _CHECKOUT_AMOUNTS, "ocw_",
        "email", session_id, os.environ.get("STRIPE_SECRET_KEY", ""),
        '<p>If you already saved your key, keep using it. Contact support@market-insight-global.com for order assistance.</p>')

@app.post("/webhooks/stripe")
async def stripe_webhook(request: Request):
    event = await stripe_checkout.read_event(request, os.environ.get("OCW_STRIPE_WEBHOOK_SECRET", ""))
    return await asyncio.to_thread(stripe_checkout.webhook_reply, event, conn, "onchainwatch", _CHECKOUT_AMOUNTS)

@app.get("/admin/stats", include_in_schema=False)
async def admin_stats(creds: HTTPBasicCredentials | None = Depends(HTTPBasic(auto_error=False))):
    require_admin(creds, ADMIN_USER, ADMIN_PASS)
    with conn() as c:
        return ok({"paid": c.execute("SELECT COUNT(*) c FROM invoices WHERE source='stripe'").fetchone()["c"],
                   "active_keys": c.execute("SELECT COUNT(*) c FROM api_keys WHERE active=1").fetchone()["c"],
                   "active_watches": c.execute("SELECT COUNT(*) c FROM watches WHERE active=1").fetchone()["c"]})


# ---- DepegGuard (stablecoin depeg alerts) ---------------------------------
@app.get("/v1/depegs/live")
async def depegs_live(request: Request, authpair: tuple = Depends(auth_dep)):
    row, rem = authpair; request.state.ocw_key = row
    data = await cached("depegs:live", 300, lambda: asyncio.to_thread(depeg_status))
    return ok(current_depeg_sample(data), source="CoinGecko")

def parse_depeg_threshold(value) -> float:
    message = "max_deviation_pct must be a nonnegative finite number"
    if isinstance(value, bool):
        raise ValueError(message)
    try:
        threshold = float(value)
    except (TypeError, ValueError, OverflowError) as err:
        raise ValueError(message) from err
    if not math.isfinite(threshold) or threshold < 0:
        raise ValueError(message)
    return threshold


@app.post("/v1/depegs/watches")
async def depegs_watch_add(request: Request, authpair: tuple = Depends(auth_dep)):
    row, rem = authpair; request.state.ocw_key = row
    try:
        body = await request.json()
    except ValueError:
        raise HTTPException(400, detail={"error": "invalid_json"})
    if not isinstance(body, dict):
        raise HTTPException(400, detail={"error": "need email + symbol"})
    email = body.get("email")
    symbol = body.get("symbol")
    if not isinstance(email, str) or not email.strip() or not isinstance(symbol, str) or not symbol.strip():
        raise HTTPException(400, detail={"error": "need email + symbol"})
    email = email.strip().lower()
    symbol = symbol.strip().upper()
    try:
        max_dev = parse_depeg_threshold(body.get("max_deviation_pct", peg_math.NEW_WATCH_THRESHOLD))
    except ValueError as err:
        raise HTTPException(400, detail={"error": str(err)}) from err
    names = ("USDT", "USDC", "DAI", "FRAX", "USDE", "FDUSD", "PYUSD")
    if symbol not in names:
        raise HTTPException(400, detail={"error": "unknown_symbol", "valid": list(names)})
    watch_id, created = await asyncio.to_thread(_register_depeg_watch_outcome, row["key_hash"], email, symbol, max_dev)
    return ok({"depeg_watch_added": created, "watch_id": watch_id, "email": email,
               "registration_status": "created" if created else "existing",
               "email_role": "watch_filter", "symbol": symbol, "max_deviation_pct": max_dev})


def register_depeg_watch(owner_key_hash: str, email: str, symbol: str, threshold: float) -> int | str:
    watch_id, _ = _register_depeg_watch_outcome(owner_key_hash, email, symbol, threshold)
    return watch_id


def _register_depeg_watch_outcome(owner_key_hash: str, email: str, symbol: str, threshold: float) -> tuple[int | str, bool]:
    with closing(conn()) as c, c:
        c.execute("BEGIN IMMEDIATE")
        existing = c.execute(
            """SELECT id,public_ref FROM depeg_watches WHERE owner_key_hash=? AND email=? AND symbol=?
               AND max_dev_pct=? AND active=1 ORDER BY id LIMIT 1""",
            (owner_key_hash, email, symbol, threshold),
        ).fetchone()
        if existing:
            return existing["public_ref"] or existing["id"], False
        reference = secrets.token_hex(16)
        c.execute(
            """INSERT INTO depeg_watches(email,symbol,max_dev_pct,created_utc,owner_key_hash,public_ref)
               VALUES(?,?,?,datetime('now'),?,?)""",
            (email, symbol, threshold, owner_key_hash, reference),
        )
        return reference, True


def record_depeg_event(c, watch, event_type, observed_at, current=None):
    # Keep the legacy history owner and email only on opening alerts, including on rollback.
    opening = event_type == "depeg_opened"
    quote = current or {}
    c.execute(
        """INSERT INTO depeg_alerts(email,symbol,price,dev_pct,direction,created_utc,
                                    owner_key_hash,watch_id,assessed_at,event_owner_key_hash,
                                    event_ref,event_type,threshold_pct,source_observed_at)
           VALUES(?,?,?,?,?,datetime('now'),?,?,?,?,?,?,?,?)""",
        (watch["email"] if opening else None, watch["symbol"], quote.get("price"),
         quote.get("deviation_pct"), quote.get("direction"),
         watch["owner_key_hash"] if opening else None, watch["id"], observed_at,
         watch["owner_key_hash"], secrets.token_hex(16), event_type, watch["max_dev_pct"], quote.get("observed_at")),
    )


def evaluate_depeg_watches(owner_key_hash: str, email: str | None, live: dict) -> dict:
    observed_at = live["assessed_at"]
    prices = {stable["symbol"].upper(): stable for stable in live["stables"]}
    email_filter = "" if email is None else " AND email=?"
    scope = (owner_key_hash,) if email is None else (owner_key_hash, email)
    triggered_new = []
    watch_decisions = []
    with closing(conn()) as c, c:
        # Serialize updating the observation and recording its crossing.
        c.execute("BEGIN IMMEDIATE")
        watches = c.execute(
            "SELECT * FROM depeg_watches WHERE owner_key_hash=? AND active=1" + email_filter + " ORDER BY id", scope,
        ).fetchall()
        for watch in watches:
            current = prices.get(watch["symbol"])
            source_observed_at = current["observed_at"] if current is not None else None
            previous_source = watch["last_source_observed_at"]
            repeated = previous_source is not None and source_observed_at == previous_source
            out_of_order = source_observed_at is not None and previous_source is not None and source_observed_at < previous_source
            if current is None or out_of_order:
                in_breach = None
            elif repeated:
                in_breach = bool(watch["in_breach"])
            else:
                in_breach = peg_math.breaches(current.get("price_decimal", current["price"]), watch["max_dev_pct"])
            newer_check = not watch["last_assessed_at"] or observed_at > watch["last_assessed_at"]
            applied = newer_check and not out_of_order and (not repeated or bool(watch["coverage_missing"]))
            state = "unknown" if in_breach is None else "breached" if in_breach else "within_band"
            watch_decisions.append({"watch_id": watch["public_ref"] or watch["id"], "symbol": watch["symbol"],
                                    "state": state, "threshold_pct": watch["max_dev_pct"],
                                    "observation_applied": applied, "source_observed_at": source_observed_at})
            if not applied:
                continue
            # This flag tracks the last recorded coverage event. Older code never writes
            # coverage events, so the recorded interval stays open until a valid new observation.
            if current is None:
                if not watch["coverage_missing"]:
                    record_depeg_event(c, watch, "coverage_missing", observed_at)
                c.execute("UPDATE depeg_watches SET last_assessed_at=?, coverage_missing=1 WHERE id=?",
                          (observed_at, watch["id"]))
                continue
            if watch["coverage_missing"]:
                record_depeg_event(c, watch, "coverage_restored", observed_at, current)
            c.execute("UPDATE depeg_watches SET last_assessed_at=?, last_source_observed_at=?, in_breach=?, coverage_missing=0 WHERE id=?",
                      (observed_at, source_observed_at, in_breach, watch["id"]))
            if in_breach and not watch["in_breach"]:
                record_depeg_event(c, watch, "depeg_opened", observed_at, current)
                triggered_new.append({"symbol": watch["symbol"], "price": current["price"],
                                      "deviation_pct": current["deviation_pct"], "direction": current["direction"],
                                      "watch_id": watch["public_ref"] or watch["id"], "threshold_pct": watch["max_dev_pct"]})
            elif not in_breach and watch["in_breach"]:
                record_depeg_event(c, watch, "depeg_recovered", observed_at, current)
        history = [dict(record) for record in c.execute(
            """SELECT symbol,price,dev_pct,direction,created_utc,assessed_at FROM depeg_alerts WHERE owner_key_hash=?"""
            + email_filter + " ORDER BY id DESC LIMIT 25", scope,
        )]
    return {"email": email, "watches_evaluated": len(watches), "triggered_now": triggered_new,
            "watch_decisions": watch_decisions,
            "history": history, "live": live["stables"], "unhealthy_count": live["unhealthy_count"],
            "coverage": live["coverage"], "assessed_at": observed_at, "checked_at": live.get("checked_at", observed_at),
            "snapshot_threshold_pct": float(peg_math.SNAPSHOT_THRESHOLD), "evaluation_mode": "caller_poll",
            "external_delivery": scheduled_watch.delivery_capability()}


DEPEG_EVALUATE_DESCRIPTION = (
    "Evaluate this key's stablecoin watches once and record any breach or quote-coverage transitions."
)


@app.get("/v1/depegs/feed")
async def depegs_feed(request: Request, email: str | None = None, authpair: tuple = Depends(auth_dep)):
    row, rem = authpair; request.state.ocw_key = row
    email = email.strip().lower() if email is not None else None
    live = await cached("depegs:live", 300, lambda: asyncio.to_thread(depeg_status))
    result = await asyncio.to_thread(evaluate_depeg_watches, row["key_hash"], email, current_depeg_sample(live))
    return ok(result)


DEPEG_EVENTS_DESCRIPTION = "Replay this key's recorded stablecoin watch events in order after an optional cursor."
DEPEG_CURSOR_PATTERN = r"^[0-9a-f]{32}$"
DEPEG_EVENTS_DEFAULT, DEPEG_EVENTS_MAX = 25, 100


def read_depeg_events(owner_key_hash: str, cursor: str | None, limit: int) -> dict:
    position = 0
    with closing(conn()) as c:
        if cursor is not None:
            if not re.fullmatch(DEPEG_CURSOR_PATTERN, cursor):
                raise ValueError("invalid_cursor")
            anchor = c.execute(
                "SELECT id FROM depeg_alerts WHERE event_owner_key_hash=? AND event_ref=?",
                (owner_key_hash, cursor),
            ).fetchone()
            if anchor is None:
                raise ValueError("invalid_cursor")
            position = anchor["id"]
        rows = c.execute(
            """SELECT a.event_ref,a.event_type,coalesce(w.public_ref,w.id) AS watch_id,
                      a.symbol,a.threshold_pct,a.price,a.dev_pct AS deviation_pct,a.direction,
                      a.source_observed_at AS observed_at,a.assessed_at,
                      strftime('%Y-%m-%dT%H:%M:%SZ', a.created_utc) AS recorded_at
               FROM depeg_alerts a LEFT JOIN depeg_watches w ON w.id=a.watch_id AND w.owner_key_hash=a.event_owner_key_hash
               WHERE a.event_owner_key_hash=? AND a.id>? ORDER BY a.id LIMIT ?""",
            (owner_key_hash, position, limit + 1),
        ).fetchall()
    events = [dict(row) for row in rows[:limit]]
    return {"events": events, "has_more": len(rows) > limit,
            "next_cursor": events[-1]["event_ref"] if events else cursor}


@app.get("/v1/depegs/events", description=DEPEG_EVENTS_DESCRIPTION)
async def depegs_events(
    request: Request,
    cursor: str | None = None,
    limit: int = Query(DEPEG_EVENTS_DEFAULT, ge=1, le=DEPEG_EVENTS_MAX),
    authpair: tuple = Depends(auth_dep),
):
    row, _ = authpair
    try:
        page = await asyncio.to_thread(read_depeg_events, row["key_hash"], cursor, limit)
    except ValueError as error:
        raise HTTPException(400, detail={"error": str(error)}) from None
    request.state.ocw_key = row
    return ok(page)


@app.api_route("/bundle", methods=["GET", "HEAD"], response_class=HTMLResponse, include_in_schema=False)
def bundle_page():
    return HTMLResponse((STATIC / "bundle.html").read_text(), headers={"X-Robots-Tag": "noindex"})


# ---- landing pages --------------------------------------------------------
STATIC = BASE_DIR / "static"

@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def home(): return (STATIC / "ocw_home.html").read_text()

@app.get("/docs", response_class=HTMLResponse)
def docs(): return (STATIC / "ocw_docs.html").read_text()



# ---- MCP streamable-HTTP transport (/mcp and /v1/mcp) ----
import sys as _sys
_sys.path.insert(0, str(_RUNTIME))
from mcp_transport import build_mcp_router, _proxy, email_signup_help, format_tool_path
from _shared_mirror import monthly_quota


_MCP_PORT = 8805
_MCP_NAME, _MCP_VER, _MCP_DESC = ('onchain-watch', '1.10.3', 'Crypto prices, Ethereum gas, and owner-scoped stablecoin watches with scheduled checks and opt-in email.')


_MCP_TOOL_TABLE = [
    {"name": "ocw_depeg_schedule", "description": scheduled_watch.DESCRIPTION, "method": "POST",
     "path": "/v1/depegs/watches/schedule", "schema": scheduled_watch.SCHEMA, "body": True},
    {"name": "ocw_depeg_watch_status", "description": watch_status.DESCRIPTION, "method": "POST",
     "path": "/v1/depegs/watches/status", "schema": watch_status.SCHEMA, "body": True},
    {"name": 'ocw_prices', "description": 'Crypto prices + 24h change', "method": 'GET', "path": '/v1/markets/prices?ids={ids}',
     "schema": {'type': 'object', 'properties': {'ids': {'type': 'string', 'default': 'bitcoin,ethereum'}}}, "body": None},
    {"name": 'ocw_depeg_live', "description": 'Live stablecoin peg health (7 majors)', "method": 'GET', "path": '/v1/depegs/live',
     "schema": {'type': 'object'}, "body": None},
    {"name": 'ocw_gas', "description": 'Ethereum gas fees', "method": 'GET', "path": '/v1/onchain/gas',
     "schema": {'type': 'object'}, "body": None},
    {"name": 'ocw_depeg_watch', "description": 'Register a depeg watch', "method": 'POST', "path": '/v1/depegs/watches',
     "schema": {'type': 'object', 'properties': {'email': {'type': 'string'}, 'symbol': {'type': 'string'}, 'max_deviation_pct': {'type': 'number', 'default': peg_math.NEW_WATCH_THRESHOLD}}, 'required': ['email', 'symbol']}, "body": {'email': '{email}', 'symbol': '{symbol}', 'max_deviation_pct': '{max_deviation_pct}'}},
    {"name": "ocw_depeg_evaluate", "description": DEPEG_EVALUATE_DESCRIPTION, "method": "GET",
     "path": "/v1/depegs/feed", "body": None,
     "schema": {"type": "object", "additionalProperties": False, "properties": {
         "email": {"type": "string", "minLength": 1, "description": "Optional filter for a watch's registration email."},
     }}},
    {"name": "ocw_depeg_events", "description": DEPEG_EVENTS_DESCRIPTION, "method": "GET",
     "path": "/v1/depegs/events", "body": None,
     "schema": {"type": "object", "additionalProperties": False, "properties": {
         "cursor": {"type": "string", "pattern": DEPEG_CURSOR_PATTERN},
         "limit": {"type": "integer", "minimum": 1, "maximum": DEPEG_EVENTS_MAX, "default": DEPEG_EVENTS_DEFAULT},
     }}},
]

def _mcp_handler(tool, args, caller_key):
    props = (tool.get("schema") or {}).get("properties", {})
    filled = {k: v for k, v in args.items()}
    for k, spec_ in props.items():
        if k not in filled and isinstance(spec_, dict) and "default" in spec_:
            filled[k] = spec_["default"]
    path = format_tool_path(tool["path"], filled)
    payload = None
    if tool["name"] == "ocw_depeg_evaluate":
        if filled.keys() - props.keys():
            raise ValueError("Unexpected watch evaluation argument")
        if "email" in filled:
            email = filled["email"]
            if not isinstance(email, str) or not email.strip():
                raise ValueError("Email filter must be a nonempty string")
            path += "?" + urllib.parse.urlencode({"email": email})
    if tool["name"] == "ocw_depeg_events":
        if filled.keys() - props.keys():
            raise ValueError("Unexpected replay argument")
        limit = filled["limit"]
        if type(limit) is not int or not 1 <= limit <= DEPEG_EVENTS_MAX:
            raise ValueError("Invalid limit")
        path += "?" + urllib.parse.urlencode(filled)
    if tool["body"] is True:
        # Typed REST bodies apply their own defaults and distinguish omitted fields.
        payload = args
    elif tool["method"] == "POST" and tool["body"]:
        email = filled.get("email")
        symbol = filled.get("symbol")
        threshold = filled.get("max_deviation_pct")
        if not isinstance(email, str) or not email.strip() or not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("email and symbol are required")
        if type(threshold) not in (int, float):
            raise ValueError("max_deviation_pct must be a number")
        payload = {"email": email, "symbol": symbol.strip(), "max_deviation_pct": parse_depeg_threshold(threshold)}
    out = _proxy(f"http://127.0.0.1:{_MCP_PORT}", path, token=caller_key, payload=payload,
                 capture_errors=tool["name"] == "ocw_depeg_schedule")
    return out.get("data", out) if isinstance(out, dict) else out





_build_tools = [{"name": t["name"], "description": t["description"], "inputSchema": t["schema"],
                 "caller_bound": True, "handler": (lambda arguments, caller_key, t=t: _mcp_handler(t, arguments, caller_key))} for t in _MCP_TOOL_TABLE]
_build_tools.append({
    "name": "ocw_quota_status", "description": monthly_quota.DESCRIPTION, "inputSchema": monthly_quota.SCHEMA,
    "caller_bound": True,
    "handler": lambda arguments, caller_key: monthly_quota.receipt(
        arguments, caller_key, _verified_keys, TIERS,
    ),
})
_MCP_MANIFEST = json.loads((BASE_DIR / "sdks" / "mcp_manifest.json").read_text())
_KEY_SIGNUP_HELP = email_signup_help(_MCP_MANIFEST["server"]["auth"]["free_key_signup"])
app.include_router(build_mcp_router(
    _MCP_NAME, _MCP_VER, _MCP_DESC, _MCP_PORT, _build_tools,
    manifest=_MCP_MANIFEST, signup_help=_KEY_SIGNUP_HELP,
))



# ---- ownership proof files (Grok/Glama, static per Atlas) ----
_GLAMA_JSON = '{"$schema":"https://glama.ai/mcp/schemas/connector.json","claim":"glama_claim_Q6AAcY25nPulVnvCOiu3KagUTXl2RU4E"}'
_REGISTRY_AUTH = 'v=MCPv1; k=ed25519; p=bLRuVSU3eVa3D7B2atEDEzf3yDbuxbsfdbTu9ecMDKc='

@app.get("/.well-known/glama.json", include_in_schema=False)
def _glama_json():
    return Response(content=_GLAMA_JSON, media_type="application/json")

@app.get("/.well-known/mcp-registry-auth", include_in_schema=False)
def _registry_auth():
    return Response(content=_REGISTRY_AUTH + "\n", media_type="text/plain")
# ---- SEO: sitemap.xml + robots.txt (shared module) ----
import sys as _sse
_sse.path.insert(0, str(_RUNTIME))
from seo import mount_seo_routes as _msr, audit_pages as _audp
_SEO_INFO = _msr(app, 'onchainwatch')


@app.post("/v1/depegs/watches/status", description=watch_status.DESCRIPTION)
async def depeg_watch_status(request: Request, body: watch_status.Request, authpair: tuple = Depends(auth_dep)):
    row, _ = authpair
    result = await asyncio.to_thread(watch_status.read, conn, row, body.watch_id, body.event_limit)
    if result is None:
        raise HTTPException(404, detail="Watch not found.")
    request.state.ocw_key = row
    return ok(result)


@app.post("/v1/depegs/watches/schedule", description=scheduled_watch.DESCRIPTION)
async def depeg_watch_schedule(request: Request, body: scheduled_watch.Request, authorization: str | None = Header(default=None)):
    opt_out = (body.enabled is False or body.email_alerts is False) and body.enabled is not True and body.email_alerts is not True
    if opt_out:
        row = accepted_key(authorization)
    else:
        row, _ = await auth_dep(request, authorization)
    try:
        result = await asyncio.to_thread(scheduled_watch.operate, conn, row, body, replay=not opt_out)
    except ValueError as error:
        code = str(error)
        if code == "schedule_unsupported":
            raise HTTPException(422, detail={"error": code, "symbols": ["USDC", "USDT"], "threshold_pct": 0.5,
                                             "next_action": "use_manual_evaluation_or_register_eligible_watch"}) from None
        if code == "schedule_unavailable":
            raise HTTPException(503, detail={"error": code, "next_action": "use_manual_evaluation"}) from None
        raise HTTPException(400, detail={"error": code}) from None
    if result is None:
        raise HTTPException(404, detail="Watch not found.")
    if not opt_out:
        request.state.ocw_key = row
    return ok(result)

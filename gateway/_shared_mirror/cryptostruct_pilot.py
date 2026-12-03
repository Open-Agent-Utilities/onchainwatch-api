"""Private fixed-band watch canary. Its database is independent of the gateway."""

import csv
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from http.client import HTTPException
import json
from math import ceil
import os
from pathlib import Path
import re
import sqlite3
import sys
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


CADENCE = 900
LOW, HIGH = Decimal("0.995"), Decimal("1.005")
INSTRUMENTS = {"USDC": 16170, "USDT": 16384}
ORIGIN = "https://cryptostruct.com"
MAX_BODY = 1_000_000


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class RateLimited(Exception):
    pass


def utc_now():
    return datetime.now(timezone.utc)


def retry_epoch(header, now):
    if header and re.fullmatch(r"[0-9]{1,15}", header):
        return ceil(now.timestamp()) + int(header)
    if header:
        try:
            return max(ceil(now.timestamp()), ceil(parsedate_to_datetime(header).timestamp()))
        except (ValueError, TypeError, OverflowError, OSError):
            pass
    return ceil(now.timestamp()) + CADENCE


def classify(body, symbol, observed):
    lines = iter(body.decode("utf-8-sig").splitlines())
    tag = next(lines, "")
    if not tag.startswith("# Source: CryptoStruct ") or (
            f" kraken_spot {symbol}USD: {ORIGIN}/shop?i={INSTRUMENTS[symbol]}&" not in tag):
        return {"state": "unknown", "coverage": "missing"}
    rows = csv.DictReader(lines, strict=True)
    if not {"time", "close", "trades"} <= set(rows.fieldnames or []):
        return {"state": "unknown", "coverage": "missing"}
    latest = None
    previous_minute = None
    for row in rows:
        stamp = row["time"] or ""
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:00Z", stamp):
            raise ValueError("Invalid minute timestamp")
        minute = datetime.fromisoformat(stamp[:-1] + "+00:00")
        if previous_minute is not None and minute <= previous_minute:
            raise ValueError("Minute bars are duplicated or out of order")
        previous_minute = minute
        # Bound both start- and end-labelled bars conservatively.
        age = (observed - minute).total_seconds()
        if not 60 <= age <= 240 or not row["trades"] or int(row["trades"]) <= 0:
            continue
        close = Decimal(row["close"])
        if not close.is_finite() or not 0 < close <= 10:
            raise ValueError("Invalid close for a traded minute")
        latest = (close, ceil(age + 60))
    if latest is None:
        return {"state": "unknown", "coverage": "missing"}
    state = "depeg" if latest[0] <= LOW or latest[0] >= HIGH else "within_band"
    return {"state": state, "coverage": "observed", "maximum_trade_age_seconds": latest[1]}


def fetch_signal(symbol):
    url = f"{ORIGIN}/api/analyze/instrument-last-24h-minutes/{INSTRUMENTS[symbol]}?format=csv"
    opener = build_opener(ProxyHandler({}), _NoRedirect())
    try:
        with opener.open(Request(url, headers={"Accept": "text/csv"}), timeout=8) as response:
            if response.headers.get_content_type() != "text/csv" or response.geturl() != url:
                raise ValueError("Unexpected market data response")
            payload = response.read(MAX_BODY + 1)
        if len(payload) > MAX_BODY:
            raise ValueError("Market data response exceeds cap")
        return classify(payload, symbol, utc_now())
    except HTTPError as error:
        with error:
            if error.code == 429:
                raise RateLimited(retry_epoch(error.headers.get("Retry-After"), utc_now())) from None
        return {"state": "unknown", "coverage": "missing"}
    except (OSError, ValueError, TypeError, csv.Error, InvalidOperation, HTTPException):
        return {"state": "unknown", "coverage": "missing"}


def run(path, *, clock=utc_now, fetch=fetch_signal):
    now = clock().timestamp()
    slot = int(now) // CADENCE
    with closing(sqlite3.connect(path)) as db:
        with db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS cycles(slot INTEGER PRIMARY KEY)")
            db.execute("CREATE TABLE IF NOT EXISTS source_backoff(id INTEGER PRIMARY KEY CHECK(id=1), retry_epoch INTEGER)")
            db.execute("""CREATE TABLE IF NOT EXISTS signals(
                slot INTEGER, symbol TEXT, observed_at TEXT, coverage TEXT, state TEXT,
                PRIMARY KEY(slot,symbol))""")
            backoff = db.execute("SELECT retry_epoch FROM source_backoff WHERE id=1").fetchone()
            if backoff and backoff[0] > now:
                return {"status": "source_backoff", "provider_calls": 0}
            if not db.execute("INSERT OR IGNORE INTO cycles VALUES(?)", (slot,)).rowcount:
                receipts = db.execute("SELECT count(*) FROM signals WHERE slot=?", (slot,)).fetchone()[0]
                status = "already_claimed" if receipts == len(INSTRUMENTS) else "claimed_without_receipt"
                return {"status": status, "provider_calls": 0}

        results = []
        provider_calls = 0
        retry = None
        for symbol in INSTRUMENTS:
            signal = {"state": "unknown", "coverage": "missing"}
            if retry is None:
                provider_calls += 1
                try:
                    signal = fetch(symbol)
                except RateLimited as error:
                    retry = error.args[0]
                    with db:
                        db.execute("INSERT OR REPLACE INTO source_backoff VALUES(1,?)", (retry,))
            results.append({"symbol": symbol, "observed_at": clock().isoformat(timespec="seconds"), **signal})
        with db:
            db.executemany("INSERT INTO signals VALUES(?,?,?,?,?)",
                           ((slot, item["symbol"], item["observed_at"], item["coverage"], item["state"])
                            for item in results))
        return {"status": "rate_limited" if retry is not None else "evaluated",
                "provider_calls": provider_calls, "signals": results}


if __name__ == "__main__":
    os.umask(0o077)
    path, = sys.argv[1:]
    print(json.dumps(run(Path(path))))

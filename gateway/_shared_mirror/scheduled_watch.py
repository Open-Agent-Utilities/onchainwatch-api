"""Owner-controlled fixed-band scheduling and bounded email dispatch."""

from contextlib import closing
from datetime import datetime, timezone
import os
from pathlib import Path
from secrets import token_hex
import sqlite3
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StrictBool

from . import cryptostruct_pilot as source
from .cloudflare_alert_sender import create_sender, valid_recipient


DESCRIPTION = "Configure or replay an owned 0.5% USDC or USDT scheduled watch, or read one event's current email status."
MAX_SCHEDULES = 250
MAX_EMAIL_ATTEMPTS = 10
MAX_EMAIL_AGE = 3600
MAIL_CLAIM_TIMEOUT = 300
TRANSITIONS = {"depeg_opened", "depeg_recovered"}


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid")
    watch_id: Annotated[int, Field(strict=True, ge=1, le=2**63 - 1)] | Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]
    enabled: StrictBool | None = None
    email_alerts: StrictBool | None = None
    cursor: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")
    event_ref: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$",
                                  description="Read one scheduled event by reference. Send only watch_id and event_ref.")
    limit: int = Field(default=10, strict=True, ge=1, le=25)


SCHEMA = Request.model_json_schema(mode="validation")


def configured():
    return os.environ.get("OCW_SCHEDULE_ENABLED") == "1"


def mail_configured():
    return configured() and os.environ.get("OCW_ALERTS_ENABLED") == "1"


def delivery_capability():
    return {"configured": mail_configured(), "mode": "scheduled", "manual_evaluation_sends_email": False}


def stamp(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="seconds")


def migrate(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS ocw_scheduled_watch (
        watch_id INTEGER PRIMARY KEY, owner TEXT NOT NULL, symbol TEXT NOT NULL, enabled INTEGER NOT NULL,
        email_alerts INTEGER NOT NULL, revision INTEGER NOT NULL, observed_epoch INTEGER,
        coverage TEXT, known_state TEXT);
    CREATE UNIQUE INDEX IF NOT EXISTS ocw_one_symbol_schedule
        ON ocw_scheduled_watch(owner,symbol) WHERE enabled=1;
    CREATE TABLE IF NOT EXISTS ocw_scheduled_event (
        id INTEGER PRIMARY KEY, ref TEXT NOT NULL UNIQUE, watch_id INTEGER NOT NULL, revision INTEGER NOT NULL,
        symbol TEXT NOT NULL, event_type TEXT NOT NULL, epoch INTEGER NOT NULL, coverage TEXT NOT NULL,
        delivery TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, retry_epoch INTEGER NOT NULL DEFAULT 0,
        synthetic INTEGER NOT NULL DEFAULT 0, provider_message_id TEXT);
    CREATE INDEX IF NOT EXISTS ocw_scheduled_event_watch ON ocw_scheduled_event(watch_id,id);
    CREATE INDEX IF NOT EXISTS ocw_scheduled_event_delivery ON ocw_scheduled_event(delivery,retry_epoch,id);
    CREATE TABLE IF NOT EXISTS ocw_schedule_runtime (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1), claimed_slot INTEGER NOT NULL, retry_epoch INTEGER NOT NULL);
    INSERT OR IGNORE INTO ocw_schedule_runtime VALUES (1,-1,0);
    CREATE TABLE IF NOT EXISTS ocw_email_budget (utc_day INTEGER PRIMARY KEY, attempts INTEGER NOT NULL);
    """)


_ACTIVE_WATCHES = """FROM ocw_scheduled_watch s JOIN depeg_watches w ON w.id=s.watch_id
    JOIN api_keys k ON k.key_hash=s.owner
    WHERE s.enabled=1 AND w.active=1 AND w.owner_key_hash=s.owner AND k.active=1"""


def summary(schedule, now):
    observed = schedule["observed_epoch"] if schedule else None
    coverage = schedule["coverage"] if observed is not None else "never_evaluated"
    if observed is not None and (now < observed or now - observed > 2 * source.CADENCE):
        coverage = "stale"
    enabled = bool(schedule and schedule["enabled"])
    runner_configured = configured()
    return {"available": True, "enabled": enabled, "runner_configured": runner_configured,
            "cadence_seconds": source.CADENCE, "threshold_pct": 0.5,
            "last_cycle_utc": stamp(observed) if observed is not None else None,
            "coverage_at_last_cycle": schedule["coverage"] if schedule else None,
            "coverage": coverage,
            "state": schedule["known_state"] if enabled and runner_configured and coverage == "observed" else "unknown",
            "email_alerts": bool(schedule and schedule["email_alerts"]), "email_configured": mail_configured()}


def _update(db, row, schedule, body):
    enabled = bool(schedule and schedule["enabled"])
    email = bool(schedule and schedule["email_alerts"])
    now_enabled = enabled if body.enabled is None else body.enabled
    now_email = (email if body.email_alerts is None else body.email_alerts) and now_enabled
    if body.email_alerts and not now_enabled:
        raise ValueError("enable_schedule_before_email")
    if body.enabled and (row["symbol"] not in source.INSTRUMENTS or row["max_dev_pct"] != 0.5):
        raise ValueError("schedule_unsupported")
    if body.enabled and not configured():
        raise ValueError("schedule_unavailable")
    if body.email_alerts and (not mail_configured() or not valid_recipient(row["verified_email"])):
        raise ValueError("email_requires_verified_account")
    if (enabled, email) == (now_enabled, now_email):
        return schedule
    if now_enabled and not enabled:
        if db.execute("SELECT count(*) " + _ACTIVE_WATCHES).fetchone()[0] >= MAX_SCHEDULES:
            raise ValueError("schedule_capacity_reached")
        obsolete = db.execute("""UPDATE ocw_scheduled_watch AS s SET enabled=0,email_alerts=0,revision=revision+1
            WHERE owner=? AND symbol=? AND enabled=1 AND NOT EXISTS (
                SELECT 1 FROM depeg_watches w WHERE w.id=s.watch_id AND w.active=1 AND w.owner_key_hash=s.owner)
            RETURNING watch_id""", (row["owner_key_hash"], row["symbol"])).fetchall()
        for (watch_id,) in obsolete:
            _cancel(db, watch_id)
        if db.execute("SELECT 1 FROM ocw_scheduled_watch WHERE owner=? AND symbol=? AND enabled=1",
                      (row["owner_key_hash"], row["symbol"])).fetchone():
            raise ValueError("another_watch_scheduled_for_symbol")
    # Changes to email consent invalidate in-flight enrollment snapshots but preserve a covered baseline.
    observed, coverage, known = (None, None, None)
    if enabled and now_enabled:
        observed, coverage, known = schedule["observed_epoch"], schedule["coverage"], schedule["known_state"]
    db.execute("""INSERT INTO ocw_scheduled_watch VALUES(?,?,?,?,?,1,?,?,?) ON CONFLICT(watch_id)
        DO UPDATE SET enabled=excluded.enabled,email_alerts=excluded.email_alerts,revision=revision+1,
        observed_epoch=excluded.observed_epoch,coverage=excluded.coverage,known_state=excluded.known_state""",
               (row["id"], row["owner_key_hash"], row["symbol"], now_enabled, now_email, observed, coverage, known))
    _cancel(db, row["id"])
    return db.execute("SELECT * FROM ocw_scheduled_watch WHERE watch_id=?", (row["id"],)).fetchone()


def _cancel(db, watch_id):
    db.execute("UPDATE ocw_scheduled_event SET delivery='cancelled' WHERE watch_id=? AND delivery IN ('pending','retryable')",
               (watch_id,))


def _event(item):
    return {"event_ref": item["ref"], "symbol": item["symbol"], "state": item["event_type"],
            "observed_at": stamp(item["epoch"]), "coverage": item["coverage"], "delivery": item["delivery"],
            **({"synthetic": True} if item["synthetic"] else {})}


def operate(connect, auth, body, *, now=None, replay=True):
    now = int(source.utc_now().timestamp()) if now is None else now
    modify = body.enabled is not None or body.email_alerts is not None
    if modify and body.cursor is not None:
        raise ValueError("replay_cursor_requires_read")
    if body.event_ref and body.model_fields_set - {"watch_id", "event_ref"}:
        raise ValueError("event_ref_requires_read")
    selector = "w.id=? AND w.public_ref IS NULL" if type(body.watch_id) is int else "w.public_ref=?"
    with closing(connect()) as db, db:
        db.execute("BEGIN IMMEDIATE" if modify else "BEGIN")
        row = db.execute(f"""SELECT w.*, a.email AS verified_email FROM depeg_watches w
            JOIN api_keys k ON k.key_hash=w.owner_key_hash
            LEFT JOIN verified_free_accounts a ON a.principal_hash=k.key_hash
            WHERE {selector} AND k.key_hash=? AND coalesce(a.credential_hash,k.key_hash)=?
            AND w.active=1 AND k.active=1""", (body.watch_id, auth["key_hash"], auth["credential_hash"])).fetchone()
        if row is None:
            return None
        schedule = db.execute("SELECT * FROM ocw_scheduled_watch WHERE watch_id=?", (row["id"],)).fetchone()
        if body.event_ref:
            event = db.execute("""SELECT ref,symbol,event_type,epoch,coverage,delivery,synthetic,attempts
                FROM ocw_scheduled_event WHERE watch_id=? AND ref=?""", (row["id"], body.event_ref)).fetchone()
            if event is None:
                return None
            return {"watch_id": row["public_ref"] or row["id"], "symbol": row["symbol"],
                    "event": {**_event(event), "attempts": event["attempts"],
                              "unsent_expires_utc": stamp(event["epoch"] + MAX_EMAIL_AGE)}}
        if modify:
            schedule = _update(db, row, schedule, body)
        if not replay:
            return {"watch_id": row["public_ref"] or row["id"],
                    "enabled": bool(schedule and schedule["enabled"]),
                    "email_alerts": bool(schedule and schedule["email_alerts"])}
        position = 0
        if body.cursor:
            anchor = db.execute("SELECT id FROM ocw_scheduled_event WHERE watch_id=? AND ref=?",
                                (row["id"], body.cursor)).fetchone()
            if anchor is None:
                raise ValueError("invalid_schedule_cursor")
            position = anchor[0]
        rows = db.execute("""SELECT ref,symbol,event_type,epoch,coverage,delivery,synthetic FROM ocw_scheduled_event
                          WHERE watch_id=? AND id>? ORDER BY id LIMIT ?""", (row["id"], position, body.limit + 1)).fetchall()
    events = [_event(item) for item in rows[:body.limit]]
    return {"watch_id": row["public_ref"] or row["id"], "symbol": row["symbol"], "schedule": summary(schedule, now),
            "events": events, "has_more": len(rows) > body.limit,
            "next_cursor": events[-1]["event_ref"] if events else body.cursor}


def record(db, schedule, state, epoch, *, synthetic=False):
    observed = state in {"depeg", "within_band"}
    coverage = "observed" if observed else "missing"
    known = schedule["known_state"]
    event = None
    if observed and known and known != state:
        event = "depeg_opened" if state == "depeg" else "depeg_recovered"
    elif coverage != schedule["coverage"] and (not observed or schedule["coverage"] == "missing"):
        event = "coverage_restored" if observed else "coverage_missing"
    if not synthetic:
        db.execute("UPDATE ocw_scheduled_watch SET observed_epoch=?,coverage=?,known_state=? WHERE watch_id=?",
                   (epoch, coverage, state if observed else known, schedule["watch_id"]))
    if event:
        ref = token_hex(16)
        delivery = "pending" if event in TRANSITIONS and schedule["email_alerts"] and mail_configured() else "not_requested"
        db.execute("""INSERT INTO ocw_scheduled_event(ref,watch_id,revision,symbol,event_type,epoch,coverage,delivery,synthetic)
                      VALUES(?,?,?,?,?,?,?,?,?)""", (ref, schedule["watch_id"], schedule["revision"], schedule["symbol"],
                                                      event, epoch, "synthetic" if synthetic else coverage, delivery, synthetic))
        return ref


def evaluate(connect, *, fetch=source.fetch_signal, clock=source.utc_now):
    if not configured():
        return {"status": "disabled", "provider_calls": 0}
    now = int(clock().timestamp())
    slot = now // source.CADENCE
    with closing(connect()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        last, retry = db.execute("SELECT claimed_slot,retry_epoch FROM ocw_schedule_runtime WHERE singleton=1").fetchone()
        if last >= slot:
            return {"status": "already_claimed", "provider_calls": 0}
        targets = {row["watch_id"]: (row["revision"], row["symbol"])
                   for row in db.execute("SELECT s.watch_id,s.revision,s.symbol " + _ACTIVE_WATCHES)}
        if not targets:
            return {"status": "idle", "provider_calls": 0}
        db.execute("UPDATE ocw_schedule_runtime SET claimed_slot=? WHERE singleton=1", (slot,))

    readings = {}
    calls = 0
    for symbol in sorted({entry[1] for entry in targets.values()}):
        if now < retry:
            break
        calls += 1
        before_fetch = int(clock().timestamp())
        try:
            signal = fetch(symbol)
            readings[symbol] = signal, before_fetch
        except source.RateLimited as error:
            with closing(connect()) as db, db:
                db.execute("UPDATE ocw_schedule_runtime SET retry_epoch=max(retry_epoch,?) WHERE singleton=1", (error.args[0],))
            break

    applied = 0
    with closing(connect()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        checked = int(clock().timestamp())
        if (checked // source.CADENCE != slot
                or db.execute("SELECT claimed_slot FROM ocw_schedule_runtime WHERE singleton=1").fetchone()[0] != slot):
            return {"status": "superseded", "provider_calls": calls}
        for schedule in db.execute("SELECT s.* " + _ACTIVE_WATCHES).fetchall():
            if targets.get(schedule["watch_id"]) != (schedule["revision"], schedule["symbol"]):
                continue
            signal, observed = readings.get(schedule["symbol"], ({"state": "unknown"}, checked))
            state = signal["state"] if 0 <= checked - observed <= 300 - signal.get("maximum_trade_age_seconds", 300) else "unknown"
            record(db, schedule, state, observed)
            applied += 1
    return {"status": "evaluated", "provider_calls": calls, "watches": applied}


def _sender():
    location = os.environ.get("CREDENTIALS_DIRECTORY")
    account = os.environ.get("OCW_CLOUDFLARE_ACCOUNT")
    if not mail_configured() or not location or not account:
        return None
    try:
        token = (Path(location) / "oa-email-sending").read_text().strip()
        return create_sender(account, token)
    except (OSError, ValueError):
        return None


def dispatch(connect, send, *, clock=source.utc_now, only=None):
    if not mail_configured():
        return []
    now = int(clock().timestamp())
    with closing(connect()) as db, db:
        db.execute("""UPDATE ocw_scheduled_event SET delivery='delivery_unknown'
            WHERE delivery='sending' AND retry_epoch<=? AND (? IS NULL OR ref=?)""", (now, only, only))
        db.execute("""UPDATE ocw_scheduled_event SET delivery='expired'
            WHERE delivery IN ('pending','retryable') AND epoch<=? AND (? IS NULL OR ref=?)""",
                   (now - MAX_EMAIL_AGE, only, only))
        if send is None:
            return []
        pending = db.execute("""SELECT ref FROM ocw_scheduled_event WHERE delivery IN ('pending','retryable') AND retry_epoch<=?
                            AND (? IS NULL OR ref=?) ORDER BY id LIMIT ?""", (now, only, only, MAX_EMAIL_ATTEMPTS)).fetchall()
    statuses = []
    for (ref,) in pending:
        now = int(clock().timestamp())
        with closing(connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            event = db.execute("SELECT * FROM ocw_scheduled_event WHERE ref=?", (ref,)).fetchone()
            if event is None or event["delivery"] not in {"pending", "retryable"} or event["retry_epoch"] > now:
                continue
            if event["epoch"] <= now - MAX_EMAIL_AGE:
                db.execute("UPDATE ocw_scheduled_event SET delivery='expired' WHERE ref=?", (ref,))
                continue
            recipient = db.execute("""SELECT a.email FROM ocw_scheduled_watch s JOIN depeg_watches w ON w.id=s.watch_id
                JOIN api_keys k ON k.key_hash=s.owner JOIN verified_free_accounts a ON a.principal_hash=s.owner
                WHERE s.watch_id=? AND s.revision=? AND s.enabled=1 AND s.email_alerts=1
                AND w.active=1 AND w.owner_key_hash=s.owner AND k.active=1""", (event["watch_id"], event["revision"])).fetchone()
            if recipient is None or not valid_recipient(recipient[0]):
                db.execute("UPDATE ocw_scheduled_event SET delivery='cancelled' WHERE ref=?", (ref,))
                continue
            reserved = db.execute("""INSERT INTO ocw_email_budget VALUES(?,1) ON CONFLICT(utc_day)
                DO UPDATE SET attempts=attempts+1 WHERE attempts<?""", (now // 86400, MAX_EMAIL_ATTEMPTS))
            if not reserved.rowcount:
                break
            db.execute("UPDATE ocw_scheduled_event SET delivery='sending',attempts=attempts+1,retry_epoch=? WHERE ref=?",
                       (now + MAIL_CLAIM_TIMEOUT, ref))
        receipt = send(recipient[0], event["event_type"], event["symbol"], synthetic=bool(event["synthetic"]))
        status = "failed" if receipt.status == "retryable" and event["attempts"] >= 2 else receipt.status
        with closing(connect()) as db, db:
            db.execute("UPDATE ocw_scheduled_event SET delivery=?,retry_epoch=?,provider_message_id=? WHERE ref=? AND delivery='sending'",
                       (status, now + 60, receipt.message_id, ref))
        statuses.append({"event_ref": ref, "delivery": status})
    return statuses


def run(path):
    def connect():
        db = sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True, timeout=8)
        db.row_factory = sqlite3.Row
        return db

    result = evaluate(connect)
    sender = _sender()
    result["email_status"] = ("disabled" if not mail_configured() else
                              "unavailable" if sender is None else "configured")
    result["email_attempts"] = len(dispatch(connect, sender))
    return result

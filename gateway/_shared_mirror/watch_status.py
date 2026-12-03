"""One owner-scoped summary of a stablecoin watch's stored evidence."""
from contextlib import closing
from datetime import datetime, timedelta, timezone

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

from . import scheduled_watch

DESCRIPTION = "Read one owned depeg watch, its stored coverage and recent transition references."
FRESHNESS = timedelta(minutes=30)
EVENT_LIMIT = 25


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid")
    watch_id: Annotated[int, Field(strict=True, ge=1, le=2**63 - 1)] | Annotated[
        str, Field(pattern=r"^[a-f0-9]{32}$")]
    event_limit: int = Field(default=10, strict=True, ge=1, le=EVENT_LIMIT)


SCHEMA = Request.model_json_schema(mode="validation")


def _timestamp(value):
    if not isinstance(value, str) or not value:
        return None
    try:
        date = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return date.astimezone(timezone.utc) if date.tzinfo is not None else None
    except (ValueError, OverflowError):
        return None


def read(connect, auth, watch_id, event_limit, *, now=None):
    now = now or datetime.now(timezone.utc)
    owner = auth["key_hash"]
    with closing(connect()) as db, db:
        db.execute("BEGIN")
        selector = "w.id=? AND w.public_ref IS NULL" if type(watch_id) is int else "w.public_ref=?"
        watch = db.execute(f"""SELECT w.id, w.public_ref, w.symbol, w.max_dev_pct, w.last_assessed_at,
                w.coverage_missing, w.in_breach, w.last_source_observed_at
            FROM depeg_watches w JOIN api_keys k ON k.key_hash=w.owner_key_hash
            LEFT JOIN verified_free_accounts a ON a.principal_hash=k.key_hash
            WHERE {selector} AND w.owner_key_hash=? AND coalesce(a.credential_hash,k.key_hash)=?
            AND w.active=1 AND k.active=1""", (watch_id, owner, auth["credential_hash"])).fetchone()
        if watch is None:
            return None
        internal_id = watch["id"]
        settings = db.execute("SELECT * FROM ocw_scheduled_watch WHERE watch_id=?", (internal_id,)).fetchone()
        schedule = scheduled_watch.summary(settings, int(now.timestamp()))
        previously_covered = None
        if watch["coverage_missing"] and not watch["in_breach"]:
            previously_covered = db.execute("""SELECT 1 FROM depeg_alerts
                WHERE event_owner_key_hash=? AND watch_id=? AND event_ref IS NOT NULL
                  AND event_type IN ('coverage_restored', 'depeg_recovered') LIMIT 1""", (owner, internal_id)).fetchone()
        rows = db.execute("""SELECT event_ref,event_type,assessed_at,source_observed_at
            FROM depeg_alerts WHERE event_owner_key_hash=? AND watch_id=? AND event_ref IS NOT NULL
            ORDER BY id DESC LIMIT ?""", (owner, internal_id, event_limit + 1)).fetchall()

    checked = _timestamp(watch["last_assessed_at"])
    observed = _timestamp(watch["last_source_observed_at"])
    last_known = "breached" if watch["in_breach"] else "within_threshold"
    if checked is None:
        coverage = "never_evaluated" if not watch["last_assessed_at"] else "invalid_observation_time"
        last_known = None
    elif checked > now or (observed is not None and observed > checked):
        coverage, last_known = "invalid_observation_time", None
    elif watch["coverage_missing"]:
        coverage = "missing"
        # A first failed check also leaves this flag false. Require some covered evidence.
        if not watch["in_breach"] and previously_covered is None:
            last_known = None
    elif observed is None:
        coverage = "source_time_unknown"
    else:
        coverage = "stale" if now - observed > FRESHNESS else "observed"
    current = last_known if coverage == "observed" else "unknown"
    manual = {"source": "caller_poll", "coverage": coverage,
              "observed_at": observed.isoformat() if observed else None,
              "checked_at": checked.isoformat() if checked else None,
              "freshness_limit_seconds": int(FRESHNESS.total_seconds())}
    manual_evidence = {**manual, "current_threshold_state": current,
                       "last_known_threshold_state": last_known}
    latest = manual
    mode = "caller_poll"
    if schedule["enabled"]:
        mode = "scheduled"
        latest = {"source": mode, "coverage": schedule["coverage"], "observed_at": schedule["last_cycle_utc"],
                  "freshness_limit_seconds": 2 * schedule["cadence_seconds"]}
        states = {"depeg": "breached", "within_band": "within_threshold"}
        last_known = states.get(settings["known_state"])
        current = states.get(schedule["state"], "unknown") if schedule["runner_configured"] else "unknown"
    events = [{"event_ref": row["event_ref"], "event_type": row["event_type"], "observed_at": row["source_observed_at"], "assessed_at":row["assessed_at"]}
              for row in rows[:event_limit]]
    return {"receipt_version": 1, "watch_id": watch["public_ref"] or internal_id, "symbol": watch["symbol"],
            "threshold_pct": watch["max_dev_pct"], "read_utc": now.isoformat(timespec="seconds"),
            "current_threshold_state": current, "last_known_threshold_state": last_known,
            "latest_evaluation": latest, "latest_manual_evaluation": manual_evidence,
            "schedule": schedule, "evaluation_mode": mode,
            "external_delivery": {**scheduled_watch.delivery_capability(), "enabled": schedule["email_alerts"]},
            "recent_events": events, "has_more_events": len(rows) > event_limit,
            "latest_replay_cursor": events[0]["event_ref"] if events else None}

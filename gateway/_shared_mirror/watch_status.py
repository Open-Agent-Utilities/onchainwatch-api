"""One owner-scoped summary of a stablecoin watch's stored evidence."""
from contextlib import closing
from datetime import datetime, timedelta, timezone

from pydantic import BaseModel, ConfigDict, Field

DESCRIPTION = "Read one owned depeg watch, its stored coverage and recent transition references."
FRESHNESS = timedelta(minutes=30)
EVENT_LIMIT = 25


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid")
    watch_id: int = Field(strict=True, ge=1, le=2**63 - 1)
    event_limit: int = Field(default=10, strict=True, ge=1, le=EVENT_LIMIT)


SCHEMA = Request.model_json_schema(mode="validation")


def _timestamp(value):
    if not value:
        return None
    try:
        date = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return date.astimezone(timezone.utc) if date.tzinfo is not None else None
    except (ValueError, OverflowError):
        return None


def read(connect, owner, watch_id, event_limit, *, now=None):
    now = now or datetime.now(timezone.utc)
    with closing(connect()) as db, db:
        db.execute("BEGIN")
        watch = db.execute("""SELECT w.id, w.symbol, w.max_dev_pct, w.last_assessed_at,
                w.coverage_missing, w.in_breach
            FROM depeg_watches w JOIN api_keys k ON k.key_hash=w.owner_key_hash
            WHERE w.id=? AND w.owner_key_hash=? AND w.active=1 AND k.active=1""", (watch_id, owner)).fetchone()
        if watch is None:
            return None
        schedule_available = db.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='depeg_schedule'"
        ).fetchone() is not None
        schedule = {"available": schedule_available, "enabled": False, "runner_configured": False,
                    "cadence_seconds": None, "last_cycle_utc": None, "coverage_at_last_cycle": None}
        if schedule_available:
            from . import auto_depeg

            settings = db.execute(
                "SELECT enabled,last_cycle_utc,coverage FROM depeg_schedule WHERE watch_id=?", (watch_id,),
            ).fetchone()
            schedule.update(runner_configured=bool(auto_depeg.provider_key()),
                            cadence_seconds=auto_depeg.CADENCE_SECONDS)
            if settings:
                schedule.update(enabled=bool(settings["enabled"]), last_cycle_utc=settings["last_cycle_utc"],
                                coverage_at_last_cycle=settings["coverage"])
        previously_covered = None
        if watch["coverage_missing"] and not watch["in_breach"]:
            previously_covered = db.execute("""SELECT 1 FROM depeg_alerts
                WHERE event_owner_key_hash=? AND watch_id=? AND event_ref IS NOT NULL
                  AND event_type IN ('coverage_restored', 'depeg_recovered') LIMIT 1""", (owner, watch_id)).fetchone()
        rows = db.execute("""SELECT event_ref,event_type,assessed_at
            FROM depeg_alerts WHERE event_owner_key_hash=? AND watch_id=? AND event_ref IS NOT NULL
            ORDER BY id DESC LIMIT ?""", (owner, watch_id, event_limit + 1)).fetchall()

    assessed = _timestamp(watch["last_assessed_at"])
    last_known = "breached" if watch["in_breach"] else "within_threshold"
    if assessed is None:
        coverage = "never_evaluated" if not watch["last_assessed_at"] else "invalid_observation_time"
        last_known = None
    elif assessed > now:
        coverage, last_known = "invalid_observation_time", None
    elif watch["coverage_missing"]:
        coverage = "missing"
        # A first failed check also leaves this flag false. Require some covered evidence.
        if not watch["in_breach"] and previously_covered is None:
            last_known = None
    else:
        coverage = "stale" if now - assessed > FRESHNESS else "observed"
    current = last_known if coverage == "observed" else "unknown"
    events = [{"event_ref": row["event_ref"], "event_type": row["event_type"], "observed_at": row["assessed_at"]}
              for row in rows[:event_limit]]
    return {"receipt_version": 1, "watch_id": watch["id"], "symbol": watch["symbol"],
            "threshold_pct": watch["max_dev_pct"], "read_utc": now.isoformat(timespec="seconds"),
            "current_threshold_state": current, "last_known_threshold_state": last_known,
            "latest_evaluation": {"coverage": coverage, "observed_at": assessed.isoformat() if assessed else None,
                                  "freshness_limit_seconds": int(FRESHNESS.total_seconds())},
            "schedule": schedule,
            "recent_events": events, "has_more_events": len(rows) > event_limit,
            "latest_replay_cursor": events[0]["event_ref"] if events else None}

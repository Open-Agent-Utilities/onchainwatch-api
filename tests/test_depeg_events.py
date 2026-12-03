from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from fastapi.testclient import TestClient

with TemporaryDirectory() as startup:
    with patch.dict("os.environ", {"OCW_DB_PATH": str(Path(startup) / "startup.db")}):
        import main as ocw


SAMPLE_START = datetime.now(timezone.utc) - timedelta(minutes=1)


def sample(second, price):
    when = (SAMPLE_START + timedelta(seconds=second)).isoformat(timespec="microseconds")
    coverage = {"status": "unavailable" if price is None else "partial"}
    stables = [] if price is None else [{
        "symbol": "USDC", "coin_id": "usd-coin", "price": price, "observed_at": when,
        "deviation_pct": round((price - 1) * 100, 3),
        "direction": "below_peg" if price < 1 else "above_peg" if price > 1 else "at_peg",
    }]
    return {"assessed_at": when, "stables": stables, "unhealthy_count": None, "coverage": coverage}


class ReplayTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        database = patch.object(ocw, "DB_PATH", str(Path(tmp.name) / "events.db"))
        database.start()
        self.addCleanup(database.stop)
        ocw.migrate()
        keys = ocw.VerifiedFreeKeys(ocw.DB_PATH, "ocw_", legacy_adoption_enabled=True)
        keys.initialize()
        with closing(ocw.conn()) as db, db:
            ocw.scheduled_watch.migrate(db)
        patcher = patch.object(ocw, "_verified_keys", keys)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.watch = ocw.register_depeg_watch("owner-a", "watch@example.invalid", "USDC", 1.0)

    def evaluate(self, second, price):
        return ocw.evaluate_depeg_watches("owner-a", None, sample(second, price))

    def test_repeated_provider_timestamp_cannot_flip_a_watch(self):
        key = ocw.issue_key("free")
        owner = ocw._h(key)
        watch = ocw.register_depeg_watch(owner, "price@example.invalid", "USDC", 1.0)
        observed = sample(1, .98)
        self.assertEqual(len(ocw.evaluate_depeg_watches(owner, None, observed)["triggered_now"]), 1)

        duplicate = sample(2, 1)
        duplicate["stables"][0]["observed_at"] = observed["assessed_at"]
        decision = ocw.evaluate_depeg_watches(owner, None, duplicate)["watch_decisions"][0]
        self.assertEqual(decision["state"], "breached")
        self.assertFalse(decision["observation_applied"])
        self.assertEqual(len(ocw.read_depeg_events(owner, None, 25)["events"]), 1)

        checked = SAMPLE_START + timedelta(seconds=2)
        receipt = ocw.watch_status.read(ocw.conn, ocw.lookup_key(key), watch, 10, now=checked)
        self.assertEqual(receipt["latest_manual_evaluation"]["observed_at"], observed["assessed_at"])
        self.assertEqual(receipt["current_threshold_state"], "breached")

        with closing(ocw.conn()) as db, db:
            db.execute("UPDATE depeg_watches SET last_source_observed_at=NULL WHERE public_ref=?", (watch,))
        legacy = ocw.watch_status.read(ocw.conn, ocw.lookup_key(key), watch, 10, now=checked)
        self.assertEqual(legacy["latest_manual_evaluation"]["coverage"], "source_time_unknown")
        self.assertEqual(legacy["current_threshold_state"], "unknown")

    def test_paged_resume_catchup_and_legacy_history(self):
        for second, price in [(1, .98), (1, 1), (2, .98), (3, None), (4, None),
                              (4, 1), (2, 1), (5, .98), (6, 1), (7, .98)]:
            last = self.evaluate(second, price)
        first = ocw.read_depeg_events("owner-a", None, 2)
        second = ocw.read_depeg_events("owner-a", first["next_cursor"], 2)
        third = ocw.read_depeg_events("owner-a", second["next_cursor"], 2)
        self.assertEqual((first["has_more"], second["has_more"], third["has_more"]), (True, True, False))
        events = first["events"] + second["events"] + third["events"]
        self.assertEqual([x["event_type"] for x in events], [
            "depeg_opened", "coverage_missing", "coverage_restored", "depeg_recovered", "depeg_opened",
        ])
        self.assertEqual(len({x["event_ref"] for x in events}), 5)
        self.assertEqual([x["assessed_at"] for x in events], [sample(t, None)["assessed_at"] for t in (1, 3, 5, 6, 7)])
        self.assertEqual(events[1]["price"], None)
        self.assertEqual(events[1]["deviation_pct"], None)
        self.assertTrue(all(x["recorded_at"].endswith("Z") and x["watch_id"] == self.watch for x in events))
        self.assertEqual({x["threshold_pct"] for x in events}, {1})
        self.assertEqual(len(last["history"]), 2)
        self.assertEqual(len(last["triggered_now"]), 1)
        self.assertEqual(ocw.read_depeg_events("owner-a", third["next_cursor"], 1), {
            "events": [], "has_more": False, "next_cursor": third["next_cursor"],
        })
        self.evaluate(8, 1)
        after = ocw.read_depeg_events("owner-a", third["next_cursor"], 1)
        self.assertEqual([event["event_type"] for event in after["events"]], ["depeg_recovered"])

    def test_restoration_precedes_both_possible_breach_transitions(self):
        for second, price in [(1, .98), (2, None), (3, 1), (4, None), (5, 1.02)]:
            self.evaluate(second, price)
        events = ocw.read_depeg_events("owner-a", None, 20)["events"]
        self.assertEqual([event["event_type"] for event in events], [
            "depeg_opened", "coverage_missing", "coverage_restored", "depeg_recovered",
            "coverage_missing", "coverage_restored", "depeg_opened",
        ])
        self.assertEqual(events[2]["assessed_at"], events[3]["assessed_at"])
        self.assertEqual(events[5]["assessed_at"], events[6]["assessed_at"])

    def test_transaction_rolls_back_partial_transition_and_retry_records_both(self):
        self.evaluate(1, .98)
        self.evaluate(2, None)
        record = ocw.record_depeg_event

        def fail_recovery(connection, watch, event_type, observed_at, current=None):
            if event_type == "depeg_recovered":
                raise sqlite3.OperationalError("fixture failure")
            return record(connection, watch, event_type, observed_at, current)

        with patch.object(ocw, "record_depeg_event", side_effect=fail_recovery):
            with self.assertRaises(sqlite3.OperationalError):
                self.evaluate(3, 1)
        self.assertEqual(len(ocw.read_depeg_events("owner-a", None, 20)["events"]), 2)
        self.evaluate(3, 1)
        self.assertEqual([row["event_type"] for row in ocw.read_depeg_events("owner-a", None, 20)["events"]][-2:],
                         ["coverage_restored", "depeg_recovered"])

    def test_concurrent_retries_and_same_email_key_isolation(self):
        ocw.register_depeg_watch("owner-b", "watch@example.invalid", "USDC", 1.0)
        with ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(lambda _: self.evaluate(1, .98), range(6)))
            list(executor.map(lambda _: self.evaluate(2, None), range(6)))
        events = ocw.read_depeg_events("owner-a", None, 25)["events"]
        self.assertEqual([event["event_type"] for event in events], ["depeg_opened", "coverage_missing"])
        self.assertEqual(ocw.read_depeg_events("owner-b", None, 25)["events"], [])
        other = ocw.evaluate_depeg_watches("owner-b", None, sample(3, 1.02))
        self.assertEqual(len(other["history"]), 1)
        for cursor in (events[0]["event_ref"], "0" * 32, "invalid"):
            with self.assertRaisesRegex(ValueError, "^invalid_cursor$"):
                ocw.read_depeg_events("owner-b", cursor, 25)

    def test_migration_backfills_only_owned_openings_and_is_idempotent(self):
        with closing(ocw.conn()) as c, c:
            internal_watch = c.execute("SELECT id FROM depeg_watches WHERE public_ref=?", (self.watch,)).fetchone()[0]
            c.execute("""INSERT INTO depeg_alerts(email,symbol,price,dev_pct,direction,created_utc,
                  owner_key_hash,watch_id,assessed_at) VALUES(?,?,?,?,?,?,?,?,?)""",
                      ("watch@example.invalid", "USDC", .98, -2, "below_peg", "2026-11-28 15:00:00",
                       "owner-a", internal_watch, sample(1, None)["assessed_at"]))
            c.execute("INSERT INTO depeg_alerts(email,symbol) VALUES(?,?)", ("watch@example.invalid", "USDC"))
        ocw.migrate()
        first = ocw.read_depeg_events("owner-a", None, 25)
        ocw.migrate()
        self.assertEqual(first, ocw.read_depeg_events("owner-a", None, 25))
        self.assertEqual(len(first["events"]), 1)
        event = first["events"][0]
        self.assertEqual(event["threshold_pct"], 1)
        self.assertEqual(event["recorded_at"], "2026-11-28T15:00:00Z")
        self.assertEqual(event["event_type"], "depeg_opened")
        with closing(ocw.conn()) as c:
            unowned = c.execute("SELECT event_ref,event_owner_key_hash FROM depeg_alerts WHERE owner_key_hash IS NULL").fetchone()
        self.assertEqual(tuple(unowned), (None, None))
        self.assertEqual(ocw.read_depeg_events("owner-b", None, 25)["events"], [])

    def test_rest_auth_metering_and_no_price_fetch(self):
        owner_key = ocw.issue_key("free", label="owner")
        other_key = ocw.issue_key("free", label="other")
        ocw.register_depeg_watch(ocw._h(owner_key), "watch@example.invalid", "USDC", 1)
        ocw.evaluate_depeg_watches(ocw._h(owner_key), None, sample(1, .98))
        url = "/v1/depegs/events"
        owner = {"Authorization": f"Bearer {owner_key}"}
        other = {"Authorization": f"Bearer {other_key}"}
        with TestClient(ocw.app) as client, patch.object(ocw, "depeg_status", side_effect=AssertionError):
            self.assertEqual(client.get(url).status_code, 401)
            self.assertEqual(client.get(url, headers={"Authorization": "Bearer invalid"}).status_code, 401)
            self.assertEqual(client.get(url, headers=owner, params={"limit": 101}).status_code, 422)
            page = client.get(url, headers=owner)
            self.assertEqual(page.headers["X-QuotaRemaining"], "49")
            cursor = page.json()["data"]["next_cursor"]
            for foreign in (cursor, "0" * 32, "invalid"):
                denied = client.get(url, headers=other, params={"cursor": foreign})
                self.assertEqual(denied.status_code, 400)
                self.assertEqual(denied.json(), {"detail": {"error": "invalid_cursor"}})
            final = client.get(url, headers=owner, params={"cursor": cursor})
            self.assertEqual(final.json()["data"], {"events": [], "has_more": False, "next_cursor": cursor})
            self.assertEqual(ocw.usage(ocw._h(owner_key)), 2)
            self.assertEqual(ocw.usage(ocw._h(other_key)), 0)

    def test_mcp_passes_query_and_caller_key(self):
        tool = next(t for t in ocw._MCP_TOOL_TABLE if t["name"] == "ocw_depeg_events")
        cursor = "a" * 32
        with patch.object(ocw, "_proxy", return_value={"data": {"events": []}}) as proxy:
            result = ocw._mcp_handler(tool, {"cursor": cursor}, "caller")
        self.assertEqual(result, {"events": []})
        args, kwargs = proxy.call_args
        url = urlsplit(args[1])
        self.assertEqual(url.path, "/v1/depegs/events")
        self.assertEqual(parse_qs(url.query), {"cursor": [cursor], "limit": ["25"]})
        self.assertEqual(kwargs, {"token": "caller", "payload": None, "capture_errors": False})
        for invalid in ({"limit": True}, {"limit": 0}, {"limit": 101}, {"owner": "other"}):
            with self.assertRaises(ValueError):
                ocw._mcp_handler(tool, invalid, "caller")

    def test_mcp_evaluation_forwards_only_a_valid_optional_email(self):
        tool = next(t for t in ocw._MCP_TOOL_TABLE if t["name"] == "ocw_depeg_evaluate")
        with patch.object(ocw, "_proxy", return_value={"data": {"watches_evaluated": 1}}) as proxy:
            result = ocw._mcp_handler(tool, {}, "caller")
            self.assertEqual(result, {"watches_evaluated": 1})
            proxy.assert_called_once_with("http://127.0.0.1:8805", "/v1/depegs/feed", token="caller", payload=None, capture_errors=False)
            proxy.reset_mock()
            email = "qa+lane&tag@example.invalid"
            ocw._mcp_handler(tool, {"email": email}, "caller")
            self.assertEqual(parse_qs(urlsplit(proxy.call_args.args[1]).query), {"email": [email]})
            self.assertEqual(proxy.call_args.kwargs, {"token": "caller", "payload": None, "capture_errors": False})
            proxy.reset_mock()
            for invalid in ({"email": None}, {"email": True}, {"email": " "}, {"owner": "other"}):
                with self.assertRaises(ValueError):
                    ocw._mcp_handler(tool, invalid, "caller")
            proxy.assert_not_called()

    def test_mcp_register_evaluate_replay_uses_one_key_and_observation(self):
        owner = ocw.issue_key("free", label="owner")
        other = ocw.issue_key("free", label="other")
        email = "watch+test@example.invalid"
        ocw.register_depeg_watch(ocw._h(other), email, "USDC", 1.0)
        ocw.register_depeg_watch(ocw._h(owner), "unselected@example.invalid", "USDC", 1.0)
        observed = sample(1, .98)
        with TestClient(ocw.app) as client:
            def loopback(base, path, token, payload=None, *, capture_errors=False):
                header = {"Authorization": f"Bearer {token}"}
                if payload is None:
                    response = client.get(path, headers=header)
                else:
                    response = client.post(path, headers=header, json=payload)
                response.raise_for_status()
                return response.json()

            def call(name, arguments, caller=owner):
                response = client.post("/mcp", headers={"Authorization": f"Bearer {caller}"}, json={
                    "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                    "params": {"name": name, "arguments": arguments},
                })
                response.raise_for_status()
                result = response.json()["result"]
                self.assertFalse(result["isError"], result)
                return json.loads(result["content"][0]["text"])

            with (patch.object(ocw, "_proxy", side_effect=loopback),
                  patch.object(ocw, "_cache", {}),
                  patch.object(ocw, "depeg_status", return_value=observed) as provider):
                watch = call("ocw_depeg_watch", {"email": email, "symbol": "USDC", "max_deviation_pct": 1})
                first = call("ocw_depeg_evaluate", {"email": f" {email.upper()} "})
                self.assertEqual(first["assessed_at"], observed["assessed_at"])
                self.assertEqual(first["email"], email)
                self.assertEqual(first["watches_evaluated"], 1)
                self.assertEqual(len(first["triggered_now"]), 1)
                page = call("ocw_depeg_events", {"limit": 1})
                self.assertEqual(page["events"][0]["watch_id"], watch["watch_id"])
                self.assertEqual(page["events"][0]["observed_at"], first["assessed_at"])
                self.assertEqual(page["events"][0]["event_type"], "depeg_opened")
                repeated = call("ocw_depeg_evaluate", {"email": email})
                self.assertEqual(repeated["assessed_at"], first["assessed_at"])
                self.assertEqual(repeated["triggered_now"], [])
                self.assertEqual(call("ocw_depeg_events", {"cursor": page["next_cursor"]}), {
                    "events": [], "has_more": False, "next_cursor": page["next_cursor"],
                })
                self.assertEqual(call("ocw_depeg_events", {}, caller=other)["events"], [])
                provider.assert_called_once()
        self.assertEqual(ocw.usage(ocw._h(owner)), 5)
        self.assertEqual(ocw.usage(ocw._h(other)), 1)

from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import patch

from fastapi import HTTPException

import main as gateway
from _shared_mirror import scheduled_watch


class PriceReviewTests(IsolatedAsyncioTestCase):
    async def test_price_cache_separates_currency_and_normalizes_requests(self):
        request = SimpleNamespace(state=SimpleNamespace())
        auth = ({"tier": "desk"}, 10)
        values = {"eur": 100, "usd": 120}
        def price(ids, currency):
            return [{"id": ids[0], "price": values[currency]}]
        with patch.object(gateway, "_cache", {}), patch.object(gateway, "cg_prices", side_effect=price) as fetch:
            eur = await gateway.market_prices(request, "bitcoin", " EUR ", auth)
            usd = await gateway.market_prices(request, "bitcoin", "usd", auth)
            repeated = await gateway.market_prices(request, "BITCOIN", " eUr", auth)
        self.assertEqual(eur, repeated)
        self.assertEqual(eur["data"]["prices"][0]["price"], 100)
        self.assertEqual(usd["data"]["prices"][0]["price"], 120)
        self.assertEqual(fetch.call_count, 2)

    async def test_desk_reads_50_prices_and_other_tiers_reject_oversized_input(self):
        request = SimpleNamespace(state=SimpleNamespace())
        ids = ",".join(f"asset-{i}" for i in range(50))
        with patch.object(gateway, "_cache", {}), patch.object(gateway, "cg_prices", return_value=[]) as fetch:
            await gateway.market_prices(request, ids, "usd", ({"tier": "desk"}, 100))
            self.assertEqual(len(fetch.call_args.args[0]), 50)
            for tier, maximum in (("free", 5), ("trader", 12)):
                with self.assertRaises(HTTPException) as error:
                    await gateway.market_prices(request, ids, "usd", ({"tier": tier}, 100))
                self.assertEqual(error.exception.status_code, 422)
                self.assertEqual(error.exception.detail["max_symbols"], maximum)


class ObservationReviewTests(TestCase):
    def test_manual_sample_requires_fresh_source_timestamp(self):
        now = datetime.now(timezone.utc)
        stale = int((now - timedelta(minutes=31)).timestamp())
        recent = int((now - timedelta(minutes=29)).timestamp())
        payload = {"tether": {"usd": 1.0}, "usd-coin": {"usd": 0.96, "last_updated_at": stale},
                   "dai": {"usd": 1.0, "last_updated_at": recent}}
        with patch.object(gateway, "_cg_get", return_value=payload) as fetch:
            result = gateway.depeg_status(list(payload))
        self.assertEqual(fetch.call_args.args[1]["include_last_updated_at"], "true")
        self.assertEqual([row["coin_id"] for row in result["stables"]], ["dai"])
        self.assertEqual(result["coverage"]["missing_reasons"],
                         {"tether": "source_time_missing", "usd-coin": "stale_quote"})
        self.assertLess(result["stables"][0]["observed_at"], result["checked_at"])
        expired = gateway.current_depeg_sample(result, now=now + timedelta(minutes=2))
        self.assertEqual(expired["coverage"]["missing_reasons"]["dai"], "stale_quote")
        self.assertIsNone(expired["unhealthy_count"])

    def test_email_sender_unavailability_does_not_skip_the_scheduled_check(self):
        with tempfile.TemporaryDirectory() as work:
            database = Path(work) / "fixture.db"
            with (patch.object(scheduled_watch, "evaluate", return_value={"status": "evaluated"}) as evaluate,
                  patch.object(scheduled_watch, "_sender", return_value=None),
                  patch.object(scheduled_watch, "mail_configured", return_value=True),
                  patch.object(scheduled_watch, "dispatch", return_value=[]) as dispatch):
                result = scheduled_watch.run(database)
        self.assertEqual(result, {"status": "evaluated", "email_attempts": 0, "email_status": "unavailable"})
        evaluate.assert_called_once()
        dispatch.assert_called_once_with(evaluate.call_args.args[0], None)

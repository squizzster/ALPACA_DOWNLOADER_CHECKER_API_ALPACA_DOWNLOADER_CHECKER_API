"""Offline request/cache boundary tests; no provider or production-store access."""

import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs

from lookup import (
    ORIGIN,
    ROOT,
    VERSION,
    Client,
    NoRedirect,
    active_candidates,
    atomic_json,
    batch_report,
    batch_request_for,
    cache_name,
    completed,
    export_feed,
    request_for,
    result_for,
    run_batch,
)


class Clock:
    def __init__(self):
        self.now = 1000.0

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class LookupTests(unittest.TestCase):
    def setUp(self):
        temporary = ROOT / "test_tmp"
        temporary.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=temporary)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.clock = Clock()

    def response(self, request, status=200, **extras):
        return {
            "schema_version": 1,
            "origin": ORIGIN,
            "request": request,
            "http_status": status,
            "retrieved_at": "2026-11-28T00:00:00Z",
            "headers": {},
            "body": '{"results":{"ticker":"AAPL","cik":"0000320193"}}',
            **extras,
        }

    def client(self, transport):
        return Client(self.root, transport=transport, clock=self.clock.time, sleep=self.clock.sleep)

    def test_exact_hash(self):
        self.assertEqual(cache_name("abc"), "900150983cd24fb0d6963f7d28e17f72.json")
        self.assertNotEqual(
            cache_name(request_for("BBBY", "2023-05-02")), cache_name(request_for("BBBY", "2025-09-02"))
        )

    def test_batch_hash_ignores_input_order_and_duplicates_and_has_no_date(self):
        request = batch_request_for(["MSFT", "AAPL", "DELL", "AAPL"])
        self.assertEqual(request, batch_request_for(["DELL", "AAPL", "MSFT"]))
        self.assertEqual(cache_name(request), cache_name(batch_request_for(["MSFT", "DELL", "AAPL"])))
        parameters = parse_qs(request.split("?", 1)[1])
        self.assertEqual(list(parameters), sorted(parameters))
        self.assertEqual(parameters["ticker.gte"], ["AAPL"])
        self.assertEqual(parameters["ticker.lte"], ["MSFT"])
        self.assertNotIn("date", parameters)
        self.assertNotIn("as_of", parameters)
        with self.assertRaises(ValueError):
            batch_request_for([])

    def security(self, ticker="AAPL", *, public_id="identity", status="active", tradable=True):
        return {
            "public_id": public_id,
            "coverage": {"last_session": "2026-11-27"},
            "ticker_ranges": [{"ticker": ticker, "first_session": "2026-01-01", "last_session": "2026-11-27"}],
            "asset_snapshots": [
                {"symbol": ticker, "observed_at": "2026-11-28T00:00:00Z", "status": status, "tradable": tradable}
            ],
        }

    def test_active_selection_uses_latest_status_and_separate_session_and_preserves_ties(self):
        security = self.security()
        through = "2026-11-27"
        selected = active_candidates(security, through)
        self.assertEqual(selected[0]["asset_snapshots"], security["asset_snapshots"])
        self.assertEqual(selected[0]["first_session"], "2026-01-01")
        self.assertEqual(selected[0]["last_session"], through)
        self.assertEqual(active_candidates(security, "2026-11-26"), [])
        security["asset_snapshots"].append(
            {**security["asset_snapshots"][0], "observed_at": "2026-11-29T00:00:00Z", "status": "inactive"}
        )
        self.assertEqual(active_candidates(security, through), [])
        security["asset_snapshots"][-1]["observed_at"] = "2026-11-28T01:00:00+01:00"
        self.assertEqual(active_candidates(security, through), [])
        self.assertEqual(active_candidates(self.security(tradable=False), through), [])
        security = self.security()
        security["asset_snapshots"][0]["symbol"] = "OTHER"
        self.assertEqual(active_candidates(security, through), [])

    def test_active_export_preserves_multiple_ids_sorts_and_opens_only_named_export_once(self):
        manifest = {
            "schema": "alpaca.security_metadata",
            "version": 3,
            "records_file": "securities.jsonl.gz",
            "extensions": ["asset_snapshots"],
            "identity_count": 4,
            "catalogue_generation": "accepted",
            "selection": {"kind": "all_online"},
        }
        with gzip.open(self.root / "securities.jsonl.gz", "wt") as stream:
            for security in [
                self.security("MSFT"),
                self.security("AAPL", public_id="two"),
                self.security("AA", status="inactive"),
                self.security("AAPL", public_id="one"),
            ]:
                stream.write(json.dumps(security) + "\n")
        original_open = gzip.open
        with (
            patch.object(Path, "read_text", side_effect=AssertionError("accepted manifest reopened")),
            patch("lookup.gzip.open", wraps=original_open) as opened,
        ):
            feed = export_feed(
                self.root / "manifest.json", 2, accepted_manifest=manifest, active_through="2026-11-27"
            )
        opened.assert_called_once_with(self.root / "securities.jsonl.gz", "rt", encoding="utf-8")
        self.assertEqual(feed["tickers"], ["AAPL", "MSFT"])
        self.assertEqual([s["public_id"] for s in feed["securities"]], ["one", "two", "identity"])
        self.assertEqual(feed["eligible_ticker_count"], 2)

    def batch_feed(self):
        return {
            "schema_version": 1,
            "kind": "active_batch",
            "tickers": ["AAPL", "DELL", "MSFT"],
            "request": batch_request_for(["AAPL", "DELL", "MSFT"]),
            "source_manifest": "accepted-export",
            "catalogue_generation": "accepted",
            "last_session": "2026-11-27",
            "securities": [],
        }

    def test_batch_reports_partial_coverage_extras_pagination_and_conflicting_ciks(self):
        feed = self.batch_feed()
        rows = [
            {"ticker": "AAPL", "active": True, "cik": "320193"},
            {"ticker": "MSFT", "active": True, "cik": "789019"},
            {"ticker": "MSFT", "active": True, "cik": "123456"},
            {"ticker": "EXTRA", "active": True, "cik": "1"},
        ]
        record = self.response(
            feed["request"], body=json.dumps({"results": rows, "next_url": "https://api.massive.com/next"})
        )
        report = batch_report(feed, record, False)
        self.assertEqual(report["cik_found"], 1)
        self.assertEqual(report["results"][0]["cik"], "0000320193")
        self.assertIsNone(report["results"][2]["cik"])
        self.assertEqual(report["missing_tickers"], ["DELL"])
        self.assertEqual(report["extra_tickers"], ["EXTRA"])
        self.assertTrue(report["next_page_available"])
        malformed = batch_report(feed, self.response(feed["request"], body="invalid"), False)
        self.assertTrue(malformed["completed"])
        self.assertFalse(malformed["valid_results"])
        self.assertEqual(malformed["cik_found"], 0)

    def test_batch_one_attempt_no_pagination_fanout_or_repeat_for_reordered_feed(self):
        feed = self.batch_feed()
        calls = []

        def transport(request, key):
            calls.append(request)
            if len(calls) != 1:
                self.fail("batch made another HTTP request")
            return self.response(
                request, body=json.dumps({"results": [], "next_url": "https://api.massive.com/next"})
            )

        with patch.dict("os.environ", {"MASSIVE_API_KEY": "test-secret"}):
            self.assertEqual(run_batch(feed, self.root, client=self.client(transport)), 0)
        feed["tickers"].reverse()
        with patch.dict("os.environ", {}, clear=True):
            self.assertEqual(run_batch(feed, self.root, client=self.client(transport)), 0)
        self.assertEqual(calls, [feed["request"]])

    def test_batch_transient_failure_never_retries_or_caches(self):
        feed = self.batch_feed()
        calls = []

        def transport(request, key):
            calls.append(request)
            return self.response(request, 429)

        with patch.dict("os.environ", {"MASSIVE_API_KEY": "test-secret"}):
            self.assertEqual(run_batch(feed, self.root, client=self.client(transport)), 1)
        self.assertEqual(calls, [feed["request"]])
        self.assertFalse((self.root / "http_cache" / cache_name(feed["request"])).exists())

    def test_runtime_changelog(self):
        entries = json.loads((ROOT / "change_log.json").read_text())
        self.assertEqual(len(entries), VERSION)
        self.assertTrue(all("version" not in entry and entry["modifications"] for entry in entries))

    def test_peer_interruption_preserves_installed_response(self):
        request = request_for("AAPL", "2026-11-27")

        def transport(selected, key):
            if selected == request:
                return self.response(selected)
            raise KeyboardInterrupt

        client = self.client(transport)
        client.get(request, key="test-secret")
        with self.assertRaises(KeyboardInterrupt):
            client.get(request_for("MSFT", "2026-11-27"), key="test-secret")
        restarted = self.client(lambda *a: self.fail("completed request repeated"))
        self.assertTrue(restarted.get(request)[1])

    def test_transport_failure_never_creates_completed_cache(self):
        request = request_for("AAPL", "2026-11-27")

        def transport(*args):
            raise TimeoutError

        record, _ = self.client(transport).get(request, key="test-secret", attempts=1)
        self.assertIsNone(record["http_status"])
        self.assertFalse((self.root / "http_cache" / cache_name(request)).exists())

    def test_completed_statuses(self):
        for status in [200, 204, 400, 404, 410, 422]:
            self.assertTrue(completed(status))
        for status in [301, 401, 403, 408, 425, 429, 500, 503]:
            self.assertFalse(completed(status))

    def test_200_and_404_survive_restart_without_network_or_key(self):
        for status in [200, 404]:
            request = request_for("AAPL", f"2026-11-{status % 20 + 1:02}")
            client = self.client(lambda request, key: self.response(request, status))
            first, hit = client.get(request, key="test-secret")
            self.assertFalse(hit)
            with patch.dict("os.environ", {}, clear=True):
                second, hit = self.client(lambda *a: self.fail("network repeated")).get(request)
            self.assertTrue(hit)
            self.assertEqual(first, second)

    def test_accepted_cache_is_not_reopened_within_operation(self):
        request = request_for("AAPL", "2026-11-27")
        client = self.client(lambda request, key: self.response(request))
        first, _ = client.get(request, key="test-secret")
        with patch.object(Path, "read_text", side_effect=AssertionError("cache reread")):
            second, hit = client.get(request)
        self.assertIs(first, second)
        self.assertTrue(hit)

    def test_429_backoff_and_restart_carry(self):
        calls = []
        statuses = iter([429, 200])

        def transport(request, key):
            calls.append(self.clock.time())
            return self.response(request, next(statuses), headers={"retry-after": "70"})

        client = self.client(transport)
        client.get(request_for("AAPL", "2026-11-27"), key="test-secret")
        self.assertGreaterEqual(calls[1] - calls[0], 70)
        self.assertEqual(client.rate_limits, 1)
        restarted = self.client(lambda request, key: self.response(request))
        self.assertTrue(restarted.state["limited"])
        before = self.clock.time()
        restarted.get(request_for("MSFT", "2026-11-27"), key="test-secret")
        self.assertGreaterEqual(self.clock.time() - before, 12)

    def test_transient_failure_is_not_cached(self):
        request = request_for("AAPL", "2026-11-27")
        for status in [429, 500, 503, 401, 403]:
            client = self.client(lambda request, key: self.response(request, status))
            record, _ = client.get(request, key="test-secret", attempts=1)
            self.assertEqual(record["http_status"], status)
            self.assertFalse((self.root / "http_cache" / cache_name(request)).exists())

    def test_ten_per_minute_spacing(self):
        times = []

        def transport(request, key):
            times.append(self.clock.time())
            return self.response(request)

        client = self.client(transport)
        for ticker in ["AAPL", "MSFT", "DELL"]:
            client.get(request_for(ticker, "2026-11-27"), key="test-secret")
        self.assertTrue(all(b - a >= 6 for a, b in zip(times, times[1:])))

    def test_cache_collision_or_bad_schema_stops_without_network(self):
        request = request_for("AAPL", "2026-11-27")
        atomic_json(self.root / "http_cache" / cache_name(request), self.response("GET /other"))
        with self.assertRaises(ValueError):
            self.client(lambda *a: self.fail("network on invalid cache")).get(request)

    def test_cik_requires_success_and_matching_ticker(self):
        item = {"ticker": "AAPL", "request": request_for("AAPL", "2026-11-27")}
        accepted = result_for(item, self.response(item["request"]), False)
        self.assertEqual(accepted["cik"], "0000320193")
        self.assertEqual(accepted["received_at_utc"], "2026-11-28T00:00:00Z")
        self.assertEqual(accepted["provider_matches"][0]["ticker"], "AAPL")
        self.assertIsNone(result_for({**item, "ticker": "MSFT"}, self.response(item["request"]), False)["cik"])
        self.assertEqual(
            result_for({**item, "ticker": "MSFT"}, self.response(item["request"]), False)["provider_matches"],
            [],
        )
        self.assertIsNone(result_for(item, self.response(item["request"], 404), False)["cik"])
        malformed = self.response(item["request"], body="temporarily unavailable")
        self.assertTrue(result_for(item, malformed, False)["completed"])
        self.assertIsNone(result_for(item, malformed, False)["cik"])

    def test_redirects_are_not_followed(self):
        self.assertIsNone(NoRedirect().redirect_request(None, None, 302, "", {}, "https://elsewhere.test"))

    def test_export_preserves_reused_ticker_ids_and_reads_no_upstream_store(self):
        manifest = {
            "schema": "alpaca.security_metadata",
            "version": 3,
            "records_file": "securities.jsonl.gz",
            "identity_count": 2,
            "catalogue_generation": "accepted",
            "selection": {"kind": "all_online"},
        }
        with gzip.open(self.root / "securities.jsonl.gz", "wt") as stream:
            for identity, end in [("a" * 64, "2023-05-02"), ("b" * 64, "2026-11-27")]:
                stream.write(
                    json.dumps(
                        {
                            "public_id": identity,
                            "ticker_ranges": [{"ticker": "BBBY", "first_session": end, "last_session": end}],
                        }
                    )
                    + "\n"
                )
        with patch.object(Path, "read_text", side_effect=AssertionError("manifest reread")):
            feed = export_feed(self.root / "manifest.json", 2, accepted_manifest=manifest)
        self.assertEqual(len({r["public_id"] for r in feed["requests"]}), 2)
        self.assertEqual(len({r["request"] for r in feed["requests"]}), 2)


if __name__ == "__main__":
    unittest.main()

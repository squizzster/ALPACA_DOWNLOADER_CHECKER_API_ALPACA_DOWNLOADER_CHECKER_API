"""Deterministic planning and interruption tests that forbid repeated producer work."""

import gzip
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import test_historical_plan as historical_tests
from batch_execute import Pages, State, execute, import_report, interpret_page, next_request
from historical_plan import session_windows
from lookup import ORIGIN, ROOT, atomic_json, cache_name
from meta_plan import compile_plan, digest, ensure_plan, export_selector
from test_historical_plan import SESSIONS, security

MANIFEST = {
    "schema": "alpaca.security_metadata",
    "version": 3,
    "records_file": "securities.jsonl.gz",
    "extensions": ["asset_snapshots"],
    "catalogue_generation": "generation",
    "selection": {"kind": "all_online"},
    "identity_count": 2,
}


def handoff(rows, size=400):
    plan = compile_plan(MANIFEST, SESSIONS[-1], session_windows(rows, SESSIONS), size)
    return {"plan": plan, "plan_id": digest(plan)}


def record(request, rows=(), *, following=None, status=200):
    return {
        "request": request,
        "origin": ORIGIN,
        "http_status": status,
        "retrieved_at": "2026-11-28T00:00:00Z",
        "body": json.dumps({"results": list(rows), "next_url": following}),
    }


def match(ticker, cik="123"):
    return {"ticker": ticker, "active": True, "cik": cik}


class FakeClient:
    def __init__(self, responses):
        self.responses = responses
        self.requests = []
        self.network_requests = self.cache_hits = self.rate_limits = 0

    def get(self, request):
        self.requests.append(request)
        self.network_requests += 1
        return self.responses[request], False


class MetaBatchTests(unittest.TestCase):
    def setUp(self):
        parent = ROOT / "test_tmp"
        parent.mkdir(exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=parent)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def run_plan(self, selected, responses, **kwargs):
        client = FakeClient(responses)
        summary, output = execute(
            selected,
            root=self.root,
            client_factory=lambda state: client,
            on_progress=lambda message: None,
            **kwargs,
        )
        return summary, output, client

    def export(self, rows):
        atomic_json(self.root / "manifest.json", MANIFEST)
        with gzip.open(self.root / "securities.jsonl.gz", "wt") as stream:
            for row in rows:
                stream.write(json.dumps(row) + "\n")
        return self.root / "manifest.json"

    def test_default_client_journals_attempt_and_installs_both_cache_boundaries(self):
        selected = handoff([security()])
        request = selected["plan"]["batches"][0]["request"]
        response = {**record(request, [match("ABC")]), "schema_version": 1, "headers": {}}
        with (
            patch.dict(os.environ, {"MASSIVE_API_KEY": "test-only"}),
            patch("batch_execute.fetch", return_value=response) as transport,
        ):
            summary, _ = execute(selected, root=self.root, on_progress=lambda message: None)
        transport.assert_called_once_with(request, "test-only")
        self.assertTrue(summary["complete"])
        self.assertEqual(summary["network_attempts_total"], 1)
        self.assertEqual(summary["network_requests_this_run"], 1)
        for directory in ("http_cache", "result_cache"):
            self.assertTrue((self.root / directory / cache_name(request)).exists())

    def test_export_selector_accepts_manifest_or_records(self):
        path = self.export([])
        self.assertEqual(export_selector(path), export_selector(path.parent / "securities.jsonl.gz"))
        with self.assertRaisesRegex(ValueError, "within /data/alpaca"):
            export_selector("/not-in-workspace/manifest.json")

    def test_protocol_four_accepts_unchanged_inputs_and_rejects_unknown_protocol(self):
        path = self.export([])
        atomic_json(path, {**MANIFEST, "version": 4})
        self.assertEqual(export_selector(path)[1]["version"], 4)
        atomic_json(path, {**MANIFEST, "version": 5})
        with self.assertRaisesRegex(ValueError, "completed enriched"):
            export_selector(path)

    def test_cold_export_once_warm_plan_forbids_source_and_recalculation(self):
        def exported(identity, ticker, status, last):
            return {
                "public_id": identity,
                "coverage": {"last_session": SESSIONS[last]},
                "ticker_ranges": [
                    {"ticker": ticker, "first_session": SESSIONS[0], "last_session": SESSIONS[last]}
                ],
                "asset_snapshots": [
                    {"symbol": ticker, "observed_at": "2024-07-24T00:00:00Z", "status": status, "tradable": True}
                ],
            }

        path = self.export([exported("current", "ABC", "active", 15), exported("old", "ABC", "inactive", 9)])
        calendar = self.root / "calendar.json"
        atomic_json(calendar, [{"date": day} for day in SESSIONS])
        with patch("meta_plan.gzip.open", wraps=gzip.open) as opened:
            first, saved, reused = ensure_plan(path, MANIFEST, root=self.root, calendar_path=calendar)
        self.assertFalse(reused)
        self.assertEqual(opened.call_count, 1)
        self.assertEqual([r["public_id"] for r in first["plan"]["ranges"]], ["old"])
        original_read = Path.read_text
        reads = []

        def read(path, *args, **kwargs):
            self.assertEqual(path, saved)
            reads.append(path)
            return original_read(path, *args, **kwargs)

        with (
            patch.object(Path, "read_text", read),
            patch("meta_plan.gzip.open", side_effect=AssertionError("repeated export read")),
            patch("meta_plan.compile_plan", side_effect=AssertionError("repeated plan calculation")),
        ):
            second, _, reused = ensure_plan(path, MANIFEST, root=self.root, calendar_path=calendar)
        self.assertTrue(reused)
        self.assertEqual(first, second)
        self.assertEqual(len(reads), 1)

    def test_identical_plan_for_reordered_rows_and_cache_contents(self):
        rows = [security(f"T{i:04}", identity=str(i)) for i in range(401)]
        rows.append(security("T0000", identity="second-owner"))
        first = handoff(rows)
        atomic_json(self.root / "http_cache/arbitrary.json", {"irrelevant": True})
        self.assertEqual(first, handoff(list(reversed(rows))))
        self.assertEqual([len(b["tickers"]) for b in first["plan"]["batches"]], [400, 1])
        self.assertEqual(len(first["plan"]["ranges"]), 402)

    def test_adoption_carries_completed_windows_including_reused_without_projection(self):
        old = self.root / "old"
        windows = session_windows([security("AAA"), security("BBB")], SESSIONS)
        atomic_json(
            old / "summary.json",
            {
                "schema_version": 1,
                "edge_gap_sessions": 3,
                "catalogue_generation": "generation",
                "source_selection": MANIFEST["selection"],
                "exported_identity_count": 2,
                "through": SESSIONS[-1],
                "files": {"batches": "batches.json", "reused": "reused.json"},
            },
        )
        atomic_json(old / "batches.json", {"batches": [{"securities": windows[:1]}]})
        atomic_json(old / "reused.json", {"observations": [{"security": windows[1]}]})
        with (
            patch("meta_plan.windows_from_export", side_effect=AssertionError("metadata repeated")),
            patch("meta_plan.session_windows", side_effect=AssertionError("windows repeated")),
        ):
            adopted, _, _ = ensure_plan(self.root / "manifest.json", MANIFEST, root=self.root, adopt_plan=old)
        self.assertEqual(adopted["plan"], handoff([security("AAA"), security("BBB")])["plan"])
        with self.assertRaisesRegex(ValueError, "does not apply"):
            ensure_plan(
                self.root / "manifest.json",
                {**MANIFEST, "catalogue_generation": "changed"},
                root=self.root,
                adopt_plan=old,
            )

    def test_interpreted_receipt_forbids_raw_cache_network_and_reinterpretation(self):
        request = handoff([security()])["plan"]["batches"][0]["request"]
        client = FakeClient({request: record(request, [match("ABC")])})
        first = Pages(client, self.root).get(request)
        with patch("batch_execute.interpret_page", side_effect=AssertionError("repeated parsing")):
            forbidden = Mock()
            forbidden.get.side_effect = AssertionError("raw HTTP cache read")
            pages = Pages(forbidden, self.root)
            self.assertEqual(pages.get(request), first)
            self.assertIs(pages.get(request), pages.accepted[request])
        self.assertEqual(len(client.requests), 1)

    def test_transient_auth_failures_have_no_completed_receipt(self):
        for status in (401, 403, 408, 429, 500, 503):
            request = f"GET /v3/reference/tickers?case={status}"
            client = FakeClient({request: record(request, status=status)})
            pages = Pages(client, self.root)
            self.assertEqual(pages.get(request)["http_status"], status)
            self.assertFalse((self.root / "result_cache" / cache_name(request)).exists())
            self.assertFalse(pages.accepted)
        request = "GET /v3/reference/tickers?case=404"
        pages = Pages(FakeClient({request: record(request, status=404)}), self.root)
        self.assertIsNotNone(pages.get(request)["error"])
        self.assertTrue((self.root / "result_cache" / cache_name(request)).exists())

    def test_pagination_destination_and_canonical_parameters(self):
        self.assertEqual(
            next_request(ORIGIN + "/v3/reference/tickers?limit=1000&cursor=x&apiKey=secret"),
            "GET /v3/reference/tickers?cursor=x&limit=1000",
        )
        for value in (
            "https://bad.example/v3/reference/tickers?cursor=x",
            ORIGIN + "/other?cursor=x",
            "http://api.massive.com/v3/reference/tickers?cursor=x",
            "",
            ORIGIN + "/v3/reference/tickers?cursor=",
        ):
            with self.assertRaises(ValueError):
                next_request(value)

    def test_conflicting_ciks_and_missing_ciks_remain_completed_observations(self):
        page = interpret_page(record("request", [match("A", "1"), match("A", "2"), match("B", None)]))
        self.assertEqual(
            [r["disposition"] for r in page["observations"]], ["ambiguous_cik", "matched_without_cik"]
        )
        self.assertIsNone(page["observations"][0]["cik"])

    def test_interrupted_pagination_resumes_without_repeating_first_page(self):
        selected = handoff([security("AAA"), security("BBB")])
        request = selected["plan"]["batches"][0]["request"]
        following_url = ORIGIN + "/v3/reference/tickers?cursor=second"
        following = next_request(following_url)
        responses = {request: record(request, [match("AAA")], following=following_url)}

        def interrupt(*args):
            raise KeyboardInterrupt

        summary, _, first = self.run_plan(selected, responses, after_commit=interrupt)
        self.assertTrue(summary["interrupted"])
        self.assertEqual(summary["completed_ranges"], 1)
        self.assertNotIn("ticker_not_returned", summary["counts"])
        with patch(
            "batch_execute.Pages.get",
            autospec=True,
            side_effect=lambda pages, req: interpret_page(record(req, [match("BBB")])),
        ) as get:
            summary, output, _ = self.run_plan(selected, {})
        self.assertEqual(get.call_args.args[1], following)
        self.assertTrue(summary["complete"])
        self.assertEqual(first.requests, [request])
        results = json.loads((output / "results.json").read_text())["results"]
        self.assertEqual({r["observation"]["cik"] for r in results}, {"0000000123"})
        with (
            patch("batch_execute.Client", side_effect=AssertionError("completed run created HTTP client")),
            patch("batch_execute.Pages", side_effect=AssertionError("completed run read pages")),
            patch("batch_execute.atomic_json", side_effect=AssertionError("completed output rewritten")),
        ):
            summary, _ = execute(selected, root=self.root)
        self.assertTrue(summary["completed_run_reused"])
        self.assertEqual(summary["network_requests_this_run"], 0)

    def test_extra_observations_reuse_only_eligible_ranges_and_preserve_identity(self):
        rows = [
            security("AAA", 0, 8),
            security("BBB", 0, 12),
            security("BBB", 0, 12, "other"),
            security("BBB", 8, 15, "later"),
        ]
        selected = handoff(rows, size=1)
        first = selected["plan"]["batches"][0]["request"]
        last = selected["plan"]["batches"][-1]["request"]
        summary, output, client = self.run_plan(
            selected, {first: record(first, [match("AAA"), match("BBB", "456")]), last: record(last, [])}
        )
        self.assertTrue(summary["complete"])
        self.assertEqual(client.requests, [first, last])
        self.assertEqual(summary["counts"], {"cik_found": 3, "ticker_not_returned": 1})
        results = json.loads((output / "results.json").read_text())["results"]
        self.assertEqual(len(results), 4)

    def test_completed_trial_import_preserves_plan_and_skips_report_reread(self):
        row = security()
        selected = handoff([row])
        report = historical_tests.HistoricalPlanTests().report(row)
        report["retrieved_at"] = "original"
        path = self.root / "trial.json"
        atomic_json(path, report)
        state = State(self.root / "import", selected["plan_id"])
        try:
            self.assertEqual(import_report(path, selected["plan"], state), 1)
            with patch.object(Path, "read_text", side_effect=AssertionError("completed import reread")):
                self.assertEqual(import_report(path, selected["plan"], state), 0)
        finally:
            state.close()
        summary, _, client = self.run_plan(selected, {}, imported_reports=[path])
        self.assertTrue(summary["complete"])
        self.assertEqual(summary["imported_ranges_this_run"], 1)
        self.assertEqual(client.requests, [])

    def test_receipt_survives_interruption_before_run_commit_without_http_or_parse(self):
        selected = handoff([security()])
        request = selected["plan"]["batches"][0]["request"]
        with patch.object(State, "commit", side_effect=KeyboardInterrupt):
            summary, _, client = self.run_plan(selected, {request: record(request, [match("ABC")])})
        self.assertEqual(summary["completed_ranges"], 0)
        self.assertEqual(client.requests, [request])
        with patch("batch_execute.interpret_page", side_effect=AssertionError("completed parse repeated")):
            summary, _, client = self.run_plan(selected, {})
        self.assertTrue(summary["complete"])
        self.assertEqual(client.requests, [])
        self.assertEqual(summary["interpreted_cache_hits_this_run"], 1)

    def test_output_interruption_recovers_committed_decisions_without_http(self):
        selected = handoff([security()])
        request = selected["plan"]["batches"][0]["request"]

        def publish(path, value):
            if path.name == "results.json":
                raise OSError("interrupted output")
            atomic_json(path, value)

        with (
            patch("batch_execute.atomic_json", side_effect=publish),
            self.assertRaisesRegex(OSError, "interrupted output"),
        ):
            self.run_plan(selected, {request: record(request, [match("ABC")])})
        with patch("batch_execute.Client", side_effect=AssertionError("completed requests repeated")):
            summary, _ = execute(selected, root=self.root)
        self.assertTrue(summary["complete"])
        self.assertEqual(summary["counts"], {"cik_found": 1})

    def test_http_failure_preserves_successful_peers(self):
        selected = handoff([security("AAA"), security("BBB")], size=1)
        first, second = [b["request"] for b in selected["plan"]["batches"]]
        summary, _, _ = self.run_plan(
            selected, {first: record(first, [match("AAA")]), second: record(second, status=403)}
        )
        self.assertFalse(summary["complete"])
        self.assertEqual(summary["failure"]["http_status"], 403)
        self.assertEqual(summary["completed_ranges"], 1)
        summary, _, client = self.run_plan(selected, {second: record(second, [])})
        self.assertEqual(client.requests, [second])
        self.assertTrue(summary["complete"])

    def test_pagination_cycle_stops_before_repeating_request(self):
        selected = handoff([security()])
        first = selected["plan"]["batches"][0]["request"]
        url = ORIGIN + "/v3/reference/tickers?cursor=next"
        second = next_request(url)
        summary, _, client = self.run_plan(
            selected,
            {first: record(first, [], following=url), second: record(second, [], following=ORIGIN + first[4:])},
        )
        self.assertFalse(summary["complete"])
        self.assertIn("repeated pagination", summary["failure"]["message"])
        self.assertEqual(client.requests, [first, second])


if __name__ == "__main__":
    unittest.main()

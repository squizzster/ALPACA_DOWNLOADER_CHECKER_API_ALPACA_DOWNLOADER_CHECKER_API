"""Maximum coverage, page-seeking and interruption tests using synthetic inputs."""

import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs

import super_batch
from batch_execute import State, interpret_page
from historical_plan import session_windows
from lookup import ORIGIN, ROOT, atomic_json, batch_request_for, cache_name
from meta_plan import digest, export_binding
from seek_execute import advance, comparison, dated_cursor, execute, seek_request
from super_batch import clear_response_caches
from super_plan import compile_plan, ensure_plan
from test_historical_plan import SESSIONS, security
from test_meta_batch import MANIFEST, FakeClient, match, record


def selected(rows=(), active=(), size=400):
    plan = compile_plan(MANIFEST, SESSIONS[-1], session_windows(rows, SESSIONS), active, size)
    return {"selector": {"manifest": MANIFEST}, "plan": plan, "plan_id": digest(plan)}


class SuperBatchTests(unittest.TestCase):
    def setUp(self):
        parent = ROOT / "test_tmp"
        parent.mkdir(exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=parent)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def run_plan(self, handoff, responses, **kwargs):
        client = FakeClient(responses)
        summary, output = execute(
            handoff,
            root=self.root,
            client_factory=lambda state: client,
            on_progress=lambda message: None,
            **kwargs,
        )
        return summary, output, client

    def test_each_chosen_date_maximizes_remaining_tickers_over_every_session(self):
        rows = [
            security("A", 0, 8),
            security("B", 1, 10),
            security("C", 2, 12),
            security("D", 8, 15),
            security("A", 0, 8, "other-owner"),
            security("E", 0, 1),
        ]
        handoff = selected(rows)
        self.assertEqual(handoff, selected(list(reversed(rows))))
        pending = {row["range_id"]: row for row in handoff["plan"]["ranges"]}
        for cohort in handoff["plan"]["batches"]:
            counts = {
                day: len(
                    {
                        row["ticker"]
                        for row in pending.values()
                        if row["eligible_first_session"] <= day <= row["eligible_last_session"]
                    }
                )
                for day in SESSIONS
            }
            self.assertEqual(len(cohort["tickers"]), max(counts.values()))
            self.assertEqual(counts[cohort["query_date"]], max(counts.values()))
            for key in cohort["range_ids"]:
                pending.pop(key)
        self.assertFalse(pending)
        self.assertEqual(handoff["plan"]["batches"][0]["tickers"], ["A", "B", "C"])

    def test_current_metadata_date_is_explicit_and_400_lots_share_one_response(self):
        active = [{"public_id": str(i), "ticker": f"T{i:04}"} for i in range(401)]
        handoff = selected(active=active)
        cohort = handoff["plan"]["batches"][0]
        self.assertEqual([len(lot) for lot in cohort["job_lots"]], [400, 1])
        self.assertEqual(parse_qs(cohort["request"].split("?", 1)[1])["date"], [SESSIONS[-1]])
        request = cohort["request"]
        summary, _, client = self.run_plan(
            handoff, {request: record(request, [match(row["ticker"]) for row in active])}
        )
        self.assertTrue(summary["complete"])
        self.assertEqual(summary["completed_ranges"], 401)
        self.assertEqual(summary["version"], 2)
        self.assertEqual(summary["metadata_export"]["catalogue_generation"], MANIFEST["catalogue_generation"])
        self.assertEqual(client.requests, [request])

    def test_shared_ticker_owners_remain_separate(self):
        handoff = selected([security("A", identity="one"), security("A", identity="two")])
        request = handoff["plan"]["batches"][0]["request"]
        summary, output, client = self.run_plan(handoff, {request: record(request, [match("A")])})
        self.assertEqual(summary["completed_ranges"], 2)
        self.assertEqual(len(client.requests), 1)
        results = json.loads((output / "results.json").read_text())["results"]
        self.assertEqual({r["range"]["public_id"] for r in results}, {"one", "two"})

    def test_gap_seek_resolves_prefix_absence_without_fetching_irrelevant_cursor(self):
        handoff = selected([security(ticker) for ticker in ("A", "B", "Z")])
        cohort = handoff["plan"]["batches"][0]
        first = cohort["request"]
        second = batch_request_for(["Z"], session=cohort["query_date"])
        summary, output, client = self.run_plan(
            handoff,
            {
                first: record(
                    first, [match("A"), match("C")], following=ORIGIN + "/v3/reference/tickers?cursor=unneeded"
                ),
                second: record(second, [match("Z")]),
            },
        )
        self.assertTrue(summary["complete"])
        self.assertEqual(client.requests, [first, second])
        self.assertEqual(summary["counts"], {"cik_found": 2, "ticker_not_returned": 1})
        rows = json.loads((output / "results.json").read_text())["results"]
        self.assertEqual(
            next(r["observation"]["disposition"] for r in rows if r["range"]["ticker"] == "B"),
            "ticker_not_returned",
        )

    def test_split_boundary_resume_keeps_ambiguity_and_never_repeats_first_fragment(self):
        handoff = selected([security(ticker) for ticker in ("A", "B", "Z")])
        cohort = handoff["plan"]["batches"][0]
        first = cohort["request"]
        cursor_url = ORIGIN + "/v3/reference/tickers?cursor=boundary"
        second = dated_cursor("GET /v3/reference/tickers?cursor=boundary", cohort["query_date"])
        third = batch_request_for(["Z"], session=cohort["query_date"])

        def interrupt(*args):
            raise KeyboardInterrupt

        summary, _, client = self.run_plan(
            handoff,
            {
                first: record(first, [match("A"), match("B", "1")], following=cursor_url),
            },
            after_commit=interrupt,
        )
        self.assertEqual(summary["completed_ranges"], 1)
        self.assertTrue(summary["interrupted"])
        summary, output, client = self.run_plan(
            handoff,
            {
                second: record(
                    second,
                    [match("B", "2"), match("C")],
                    following=ORIGIN + "/v3/reference/tickers?cursor=irrelevant",
                ),
                third: record(third, [match("Z")]),
            },
        )
        self.assertTrue(summary["complete"])
        self.assertEqual(client.requests, [second, third])
        rows = json.loads((output / "results.json").read_text())["results"]
        boundary = next(r["observation"] for r in rows if r["range"]["ticker"] == "B")
        self.assertEqual(boundary["cik_candidates"], ["0000000001", "0000000002"])
        self.assertEqual(boundary["disposition"], "ambiguous_cik")
        self.assertEqual(boundary["requests"], [first, second])
        with (
            patch("seek_execute.Client", side_effect=AssertionError("completed run reopened HTTP")),
            patch("seek_execute.atomic_json", side_effect=AssertionError("completed output rewritten")),
        ):
            repeated, _ = execute(handoff, root=self.root)
        self.assertTrue(repeated["completed_run_reused"])
        self.assertEqual(repeated["counts"], summary["counts"])

    def test_closing_page_is_retained_when_boundary_has_no_additional_rows(self):
        handoff = selected([security("A")])
        cohort = handoff["plan"]["batches"][0]
        first = cohort["request"]
        second = dated_cursor("GET /v3/reference/tickers?cursor=end", cohort["query_date"])
        summary, output, _ = self.run_plan(
            handoff,
            {
                first: record(first, [match("A")], following=ORIGIN + "/v3/reference/tickers?cursor=end"),
                second: record(second, []),
            },
        )
        self.assertTrue(summary["complete"])
        observation = json.loads((output / "results.json").read_text())["results"][0]["observation"]
        self.assertEqual(observation["requests"], [first, second])
        self.assertEqual(observation["completion_request"], second)
        self.assertEqual(observation["cache_files"], [cache_name(first), cache_name(second)])

    def test_empty_nonterminal_page_does_not_establish_absence(self):
        handoff = selected([security("A")])
        cohort = handoff["plan"]["batches"][0]
        request, context = seek_request(handoff["plan"]["ranges"], cohort["query_date"])
        page = interpret_page(record(request, [], following=ORIGIN + "/v3/reference/tickers?cursor=next"))
        pending = {r["range_id"]: r for r in handoff["plan"]["ranges"]}
        additions, following, carried = advance(cohort, pending, page, context)
        self.assertFalse(additions)
        self.assertIn("date=" + cohort["query_date"], following)
        self.assertIsNone(carried["boundary"])

    def test_order_and_bounds_fail_before_wrong_absence_is_published(self):
        handoff = selected([security("B"), security("Y")])
        cohort = handoff["plan"]["batches"][0]
        request, context = seek_request(handoff["plan"]["ranges"], cohort["query_date"])
        pending = {r["range_id"]: r for r in handoff["plan"]["ranges"]}
        for rows in ([match("Y"), match("B")], [match("A")], [match("Z")]):
            with self.assertRaises(ValueError):
                advance(cohort, pending, interpret_page(record(request, rows)), context)
        with self.assertRaisesRegex(ValueError, "conflicts"):
            dated_cursor("GET /v3/reference/tickers?cursor=x&date=2020-01-01", cohort["query_date"])

    def test_post_commit_interrupt_restores_completed_values_from_owning_transaction(self):
        state = State(self.root / "state", "plan")

        class InterruptedSet(set):
            def update(self, values):
                super().update(values)
                raise KeyboardInterrupt

        try:
            state.done = InterruptedSet()
            with self.assertRaises(KeyboardInterrupt):
                state.commit(
                    [("range", {"disposition": "cik_found"})],
                    batch_id="cohort",
                    request="request",
                    following="next",
                    continuation={"boundary": "accepted"},
                )
            self.assertEqual(state.done, {"range"})
            self.assertEqual(state.counts, {"cik_found": 1})
            self.assertEqual(state.progress["cohort"]["next_request"], "next")
            self.assertEqual(state.continuations["cohort"], {"boundary": "accepted"})
            self.assertIn(("cohort", "request"), state.seen)
        finally:
            state.close()

    def test_fresh_reset_removes_only_md5_response_entries_without_reading_them(self):
        request = "GET /v3/reference/tickers?date=2026-11-27"
        for folder in ("http_cache", "result_cache"):
            atomic_json(self.root / folder / cache_name(request), {"accepted": True})
            atomic_json(self.root / folder / "unrelated.json", {"keep": True})
        atomic_json(self.root / "state/rate.json", {"keep": True})
        with patch.object(Path, "read_text", side_effect=AssertionError("cache reset opened payload")):
            self.assertEqual(clear_response_caches(self.root), {"http_cache": 1, "result_cache": 1})
        self.assertTrue((self.root / "state/rate.json").exists())
        self.assertTrue((self.root / "http_cache/unrelated.json").exists())

    def test_adopted_plan_and_warm_selector_forbid_completed_input_recalculation(self):
        old = selected([security("OLD")])
        old_plan = {**old["plan"], "schema": "cik.historical_batch_plan"}
        historical = self.root / "old.json"
        active = self.root / "active.json"
        atomic_json(
            historical,
            {"schema": "cik.plan_handoff", "version": 1, "selector": {"manifest": MANIFEST}, "plan": old_plan},
        )
        atomic_json(
            active,
            {
                "schema_version": 1,
                "catalogue_generation": "generation",
                "source_selection": MANIFEST["selection"],
                "exported_identity_count": 2,
                "last_session": SESSIONS[-1],
                "securities": [{"public_id": "current", "ticker": "NOW"}],
            },
        )
        with patch("super_plan.windows_from_export", side_effect=AssertionError("completed export read")):
            first, _, reused = ensure_plan(
                self.root / "manifest.json",
                MANIFEST,
                root=self.root,
                historical_plan=historical,
                active_selection=active,
            )
        self.assertFalse(reused)
        self.assertEqual(len(first["plan"]["ranges"]), 2)
        with patch("super_plan.compile_plan", side_effect=AssertionError("accepted plan recalculated")):
            second, _, reused = ensure_plan(self.root / "manifest.json", MANIFEST, root=self.root)
        self.assertTrue(reused)
        self.assertEqual(first, second)

    def test_comparison_distinguishes_changed_dates_without_reusing_old_results(self):
        handoff = selected([security("A")])
        row = handoff["plan"]["ranges"][0]
        old = {
            "ticker": "A",
            "query_date": SESSIONS[3],
            "cik_candidates": ["1"],
            "provider_matches": [match("A", "1")],
            "disposition": "cik_found",
        }
        new = {**old, "query_date": SESSIONS[4], "cik_candidates": ["2"]}
        result = comparison(
            handoff["plan"],
            {row["range_id"]: new},
            {"historical": {"results": [{"range": row, "observation": old}]}},
        )
        self.assertEqual(result["counts"]["different_or_previously_unspecified_date"], 1)
        self.assertEqual(result["counts"]["different_cik_candidates"], 1)
        self.assertEqual(result["differences"][0]["previous_date"], SESSIONS[3])

    def test_cold_and_adopted_plans_match_without_reselecting_accepted_inputs(self):
        records = []
        for identity, ticker, last, status in (("old", "OLD", 9, "inactive"), ("new", "NOW", 15, "active")):
            records.append(
                {
                    "public_id": identity,
                    "coverage": {"last_session": SESSIONS[last]},
                    "ticker_ranges": [
                        {"ticker": ticker, "first_session": SESSIONS[0], "last_session": SESSIONS[last]}
                    ],
                    "asset_snapshots": [
                        {
                            "symbol": ticker,
                            "observed_at": "2024-07-24T00:00:00Z",
                            "status": status,
                            "tradable": True,
                        }
                    ],
                }
            )
        manifest = self.root / "manifest.json"
        atomic_json(manifest, MANIFEST)
        with gzip.open(self.root / "securities.jsonl.gz", "wt") as stream:
            for row in records:
                stream.write(json.dumps(row) + "\n")
        calendar = self.root / "calendar.json"
        atomic_json(calendar, [{"date": day} for day in SESSIONS])
        cold, _, _ = ensure_plan(manifest, MANIFEST, root=self.root / "cold", calendar_path=calendar)
        historical = self.root / "history.json"
        active = self.root / "active.json"
        atomic_json(
            historical,
            {
                "schema": "cik.plan_handoff",
                "version": 1,
                "selector": {"manifest": MANIFEST},
                "plan": {
                    "through": SESSIONS[-1],
                    "ranges": [r for r in cold["plan"]["ranges"] if r["selection_kind"] == "historical"],
                },
            },
        )
        atomic_json(
            active,
            {
                "schema_version": 1,
                "catalogue_generation": "generation",
                "source_selection": MANIFEST["selection"],
                "exported_identity_count": 2,
                "last_session": SESSIONS[-1],
                "securities": [{"public_id": "new", "ticker": "NOW"}],
            },
        )
        with patch("super_plan.windows_from_export", side_effect=AssertionError("accepted selection repeated")):
            adopted, _, _ = ensure_plan(
                manifest,
                MANIFEST,
                root=self.root / "adopted",
                historical_plan=historical,
                active_selection=active,
            )
        self.assertEqual(cold, adopted)

    def test_fresh_cli_preserves_baseline_before_cache_reset_and_execution(self):
        old = self.root / "old_results.json"
        baseline = {"results": [{"ticker": "A", "cik": "123"}]}
        atomic_json(old, baseline)
        handoff = selected([security("A")])
        events = []

        def reset():
            copied = list((self.root / "runs").glob("fresh_*/baseline.json"))
            self.assertEqual(len(copied), 1)
            self.assertEqual(json.loads(copied[0].read_text()), {"active": baseline})
            events.append("clear")
            return {"http_cache": 2, "result_cache": 2}

        def run(plan, *, output, baseline):
            self.assertEqual(events, ["clear"])
            self.assertEqual(baseline, {"active": {"results": [{"ticker": "A", "cik": "123"}]}})
            return {
                "interrupted": False,
                "complete": True,
                "failure": None,
                "completed_ranges": 1,
            }, output

        with (
            patch.object(super_batch, "ROOT", self.root),
            patch.object(super_batch, "export_selector", return_value=(self.root / "manifest.json", MANIFEST)),
            patch.object(super_batch, "ensure_plan", return_value=(handoff, self.root / "plan.json", True)),
            patch.object(super_batch, "clear_response_caches", side_effect=reset),
            patch.object(super_batch, "execute", side_effect=run),
            patch.object(super_batch, "ObservationStore") as store_type,
        ):
            store_type.return_value.__enter__.return_value.import_run.return_value = {
                "source_items": 1,
                "range_links": 1,
                "distinct_range_links": 1,
                "unlinked_items": 0,
                "import_reused": False,
                "distinct_observations": 1,
                "metadata_export": export_binding(MANIFEST),
            }
            self.assertEqual(
                super_batch.main(
                    ["--meta-export", str(self.root / "manifest.json"), "--fresh", "--baseline-active", str(old)]
                ),
                0,
            )
            store_type.assert_called_once_with(self.root / "state" / "cik_observations.sqlite3")
            store_type.return_value.__enter__.return_value.import_run.assert_called_once_with(
                next((self.root / "runs").glob("fresh_*")),
                self.root / "manifest.json",
                plan_handoff=self.root / "plan.json",
            )

    def test_completed_sql_projection_requires_every_range_link(self):
        summary = {"completed_ranges": 2}
        imported = {
            "source_items": 2,
            "range_links": 2,
            "distinct_range_links": 2,
            "unlinked_items": 0,
        }
        super_batch.require_complete_sql_projection(summary, imported)
        for field, value in (
            ("source_items", 1),
            ("range_links", 1),
            ("distinct_range_links", 1),
            ("unlinked_items", 1),
        ):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "exact SQLite"):
                super_batch.require_complete_sql_projection(summary, {**imported, field: value})


if __name__ == "__main__":
    unittest.main()

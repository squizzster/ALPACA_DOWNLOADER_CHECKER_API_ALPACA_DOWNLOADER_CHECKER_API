"""Session-buffer, grouping and completed-observation handoff regressions."""

import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch

from historical_plan import build_plan, prepare_historical, session_windows
from lookup import ROOT, atomic_json

SESSIONS = [
    "2024-07-01",
    "2024-07-02",
    "2024-07-03",
    "2024-07-05",
    "2024-07-08",
    "2024-07-09",
    "2024-07-10",
    "2024-07-11",
    "2024-07-12",
    "2024-07-15",
    "2024-07-16",
    "2024-07-17",
    "2024-07-18",
    "2024-07-19",
    "2024-07-22",
    "2024-07-23",
]
SOURCE = {
    "schema_version": 1,
    "source_manifest": "completed-export",
    "catalogue_generation": "generation",
    "source_selection": {"kind": "all_online"},
    "exported_identity_count": 100,
}


def security(ticker="ABC", first=0, last=9, identity="identity"):
    return {
        "ticker": ticker,
        "public_id": identity,
        "first_session": SESSIONS[first],
        "last_session": SESSIONS[last],
        "identity_partition": "remaining",
    }


def plan(rows, **kwargs):
    return build_plan(SOURCE, rows, SESSIONS, through=SESSIONS[-1], **kwargs)


class HistoricalPlanTests(unittest.TestCase):
    def test_three_session_buffer_counts_exchange_sessions_across_holiday_and_weekend(self):
        row = session_windows([security()], SESSIONS)[0]
        self.assertEqual(row["eligible_first_session"], "2024-07-05")
        self.assertEqual(row["eligible_last_session"], "2024-07-10")
        self.assertEqual(row["range_session_count"], 10)
        self.assertEqual(row["date_rule"], "three_session_buffer")

    def test_all_short_lengths_use_later_middle_including_two_session_end(self):
        for count in range(1, 7):
            with self.subTest(count=count):
                row = session_windows([security(last=count - 1)], SESSIONS)[0]
                self.assertEqual(row["eligible_first_session"], SESSIONS[count // 2])
                self.assertEqual(row["eligible_last_session"], SESSIONS[count // 2])
                self.assertEqual(row["date_rule"], "short_range_later_middle")
        seven = session_windows([security(last=6)], SESSIONS)[0]
        self.assertEqual(seven["eligible_first_session"], SESSIONS[3])
        self.assertEqual(seven["eligible_last_session"], SESSIONS[3])
        self.assertEqual(seven["date_rule"], "three_session_buffer")

    def test_different_endpoints_share_an_interior_date_and_disjoint_range_stays_singleton(self):
        rows = [security("AAA", 0, 8), security("BBB", 1, 10), security("CCC", 8, 15)]
        batches, reused, summary = plan(rows)
        self.assertEqual(reused, [])
        self.assertEqual([b["tickers"] for b in batches], [["AAA", "BBB"], ["CCC"]])
        self.assertEqual([b["query_date"] for b in batches], [SESSIONS[5], SESSIONS[12]])
        self.assertEqual(summary["singleton_batch_count"], 1)
        self.assertEqual(summary["scheduled_range_count"], 3)

    def test_cap_and_sorting_preserve_same_label_identities_and_input_order_independence(self):
        rows = [security(f"T{i:04}", identity=f"id{i}") for i in range(401)]
        rows.append(security("T0000", identity="competing"))
        first = plan(rows)
        second = plan(list(reversed(rows)))
        self.assertEqual(first, second)
        self.assertEqual([len(b["tickers"]) for b in first[0]], [400, 1])
        self.assertEqual(len(first[0][0]["securities"]), 401)
        self.assertEqual(first[2]["scheduled_range_count"], 402)
        self.assertEqual(
            {r["public_id"] for r in first[0][0]["securities"] if r["ticker"] == "T0000"}, {"id0", "competing"}
        )
        with self.assertRaisesRegex(ValueError, "1 and 400"):
            plan(rows, batch_size=401)

    def report(self, row, *, at=5, matched=True, paginated=False):
        result = {
            "ticker": row["ticker"],
            "cik": "0000000123" if matched else None,
            "cik_candidates": ["0000000123"] if matched else [],
            "provider_matches": [{"ticker": row["ticker"], "cik": "0000000123"}] if matched else [],
        }
        return {
            **SOURCE,
            "kind": "historical_batch_trial",
            "query_date": SESSIONS[at],
            "http_status": 200,
            "valid_results": True,
            "next_page_available": paginated,
            "request": "completed-request",
            "cache_file": "completed.json",
            "securities": [row],
            "results": [result],
        }

    def test_completed_positive_and_negative_observations_carry_without_http_reinterpretation(self):
        for matched in [True, False]:
            row = security()
            report = self.report(row, matched=matched)
            with patch("lookup.Client.get", side_effect=AssertionError("completed HTTP repeated")):
                batches, reused, summary = plan([row], reports=[("report.json", report)])
            self.assertEqual(batches, [])
            self.assertIs(reused[0]["result"], report["results"][0])
            self.assertEqual(summary["reused_range_count"], 1)
            self.assertEqual(summary["reused_cik_count"], int(matched))

    def test_nearest_scope_invalidation_and_partial_absence_require_new_planning(self):
        row = security()
        for report in [
            self.report(row, at=2),
            self.report(row, at=7),
            self.report(row, matched=False, paginated=True),
        ]:
            batches, reused, summary = plan([row], reports=[("report.json", report)])
            self.assertEqual(len(batches), 1)
            self.assertEqual(reused, [])
            self.assertEqual(summary["scheduled_range_count"], 1)
        changed = {**self.report(row), "catalogue_generation": "changed"}
        with self.assertRaisesRegex(ValueError, "inapplicable"):
            plan([row], reports=[("report.json", changed)])

    def test_short_range_reuse_requires_the_selected_middle_date(self):
        row = security(last=1)
        self.assertEqual(plan([row], reports=[("old.json", self.report(row, at=0))])[2]["reused_range_count"], 0)
        self.assertEqual(plan([row], reports=[("end.json", self.report(row, at=1))])[2]["reused_range_count"], 1)

    def test_invalid_calendar_scope_fails_without_dropping_a_range(self):
        with self.assertRaisesRegex(ValueError, "outside"):
            plan([{**security(), "first_session": "1960-01-01"}])
        with self.assertRaisesRegex(ValueError, "reversed"):
            plan([security(first=5, last=2)])

    def test_selected_files_read_once_and_incomplete_publication_has_no_summary(self):
        parent = ROOT / "test_tmp"
        parent.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=parent) as temporary:
            root = Path(temporary)
            prepared = root / "prepared"
            prepared.mkdir()
            atomic_json(
                prepared / "summary.json",
                {**SOURCE, "through": SESSIONS[-1], "files": {"dated_batches": "dated_batches.json"}},
            )
            atomic_json(
                prepared / "dated_batches.json",
                {**SOURCE, "groups": [{"batches": [{"securities": [security()]}]}]},
            )
            calendar = root / "calendar.json"
            atomic_json(calendar, [{"date": session} for session in SESSIONS])
            expected = {prepared / "summary.json", prepared / "dated_batches.json", calendar}
            original_read = Path.read_text
            reads = Counter()

            def selected_read(path, *args, **kwargs):
                reads[path] += 1
                if path not in expected or reads[path] != 1:
                    raise AssertionError("unselected or repeated input read")
                return original_read(path, *args, **kwargs)

            def interrupted(path, value):
                if path.name == "reused.json":
                    raise KeyboardInterrupt
                atomic_json(path, value)

            with (
                patch.object(Path, "read_text", selected_read),
                patch("lookup.Client.get", side_effect=AssertionError("HTTP during planning")),
                patch("historical_plan.atomic_json", interrupted),
            ):
                with self.assertRaises(KeyboardInterrupt):
                    prepare_historical(prepared, calendar, root / "out")
            self.assertEqual(set(reads), expected)
            self.assertTrue((root / "out/batches.json").exists())
            self.assertFalse((root / "out/summary.json").exists())
            with patch.object(Path, "read_text", side_effect=AssertionError("input reread")):
                with self.assertRaises(FileExistsError):
                    prepare_historical(prepared, calendar, root / "out")


if __name__ == "__main__":
    unittest.main()

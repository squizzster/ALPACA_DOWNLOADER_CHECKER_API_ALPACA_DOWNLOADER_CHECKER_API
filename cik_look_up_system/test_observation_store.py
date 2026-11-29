"""Relational projection, ambiguity, atomic recovery and forbidden upstream work."""

import sqlite3
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch

from lookup import ROOT, atomic_json, batch_request_for, cache_name
from observation_store import ObservationStore


def result(ticker="ABC", *, identity="identity", day="2026-11-27", cik="0000000123", disposition="cik_found"):
    request = batch_request_for([ticker], session=day)
    return {
        "range": {"range_id": identity + ticker + day, "public_id": identity, "ticker": ticker},
        "observation": {
            "ticker": ticker,
            "query_date": day,
            "cik": cik,
            "cik_candidates": [cik] if cik else [],
            "disposition": disposition,
            "provider_matches": [{"ticker": ticker, "cik": cik}],
            "retrieved_at": "2026-11-29T00:00:00Z",
            "request": request,
            "requests": [request],
            "cache_file": cache_name(request),
            "cache_files": [cache_name(request)],
        },
    }


class ObservationStoreTests(unittest.TestCase):
    def setUp(self):
        parent = ROOT / "test_tmp"
        parent.mkdir(exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=parent)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.database = self.root / "observations.sqlite3"

    def completed(self, rows, name="run", **overrides):
        directory = self.root / name
        summary = {
            "schema": "cik.seek_execution",
            "version": 1,
            "plan_id": name,
            "complete": True,
            "failure": None,
            "completed_ranges": len(rows),
            "counts": dict(Counter(row["observation"]["disposition"] for row in rows)),
            "files": {"results": "results.json"},
            **overrides,
        }
        atomic_json(directory / "summary.json", summary)
        atomic_json(
            directory / "results.json",
            {"schema": "cik.range_observations", "version": 1, "plan_id": name, "results": rows},
        )
        return directory

    def test_batch_splits_400_tickers_retains_shared_identity_links_without_upstream_access(self):
        rows = [result(f"T{i:04}", identity=f"id{i}") for i in range(400)]
        rows.append({**rows[0], "range": {**rows[0]["range"], "range_id": "other", "public_id": "other"}})
        directory = self.completed(rows)
        original_read = Path.read_text
        reads = []

        def read(path, *args, **kwargs):
            self.assertIn(path, (directory / "summary.json", directory / "results.json"))
            reads.append(path)
            return original_read(path, *args, **kwargs)

        with (
            ObservationStore(self.database) as store,
            patch.object(Path, "read_text", read),
            patch("lookup.fetch", side_effect=AssertionError("HTTP forbidden")),
            patch("batch_execute.interpret_page", side_effect=AssertionError("reinterpretation forbidden")),
            patch("meta_plan.windows_from_export", side_effect=AssertionError("metadata replay forbidden")),
        ):
            imported = store.import_run(directory)
            self.assertEqual(imported["range_links"], 401)
            self.assertEqual(imported["distinct_observations"], 400)
            self.assertEqual(store.stats()["ticker_dates"], 400)
            self.assertEqual(store.lookup("T0000")[0]["cik"], "0000000123")
            self.assertEqual(len(reads), 2)
        with (
            ObservationStore(self.database) as store,
            patch.object(Path, "read_text", side_effect=AssertionError("completed input reopened")),
            patch("observation_store.digest", side_effect=AssertionError("completed projection replayed")),
        ):
            repeated = store.import_run(directory)
            self.assertTrue(repeated["import_reused"])
            self.assertEqual(store.stats()["lineage_links"], 401)

    def test_absence_missing_and_ambiguity_are_completed_and_evidence_is_exact(self):
        rows = [
            result("AAA", cik=None, disposition="ticker_not_returned"),
            result("BBB", cik=None, disposition="matched_without_cik"),
            result("CCC", cik=None, disposition="ambiguous_cik"),
        ]
        rows[0]["observation"]["provider_matches"] = []
        rows[2]["observation"]["cik_candidates"] = ["0000000001", "0000000002"]
        rows[2]["observation"]["requests"].append("GET completed-cursor?date=2026-11-27")
        rows[2]["observation"]["cache_files"].append("cursor.json")
        with ObservationStore(self.database) as store:
            store.import_run(self.completed(rows))
            for row in rows:
                observed = store.lookup(row["observation"]["ticker"])[0]
                self.assertEqual({key: observed[key] for key in row["observation"]}, row["observation"])
                self.assertIsNone(observed["cik"])

    def test_same_ticker_different_dates_and_conflicting_results_remain_separate(self):
        first = self.completed([result()], "first")
        second = self.completed([result(cik="0000000456")], "second")
        third = self.completed([result(day="2020-01-02")], "third")
        with ObservationStore(self.database) as store:
            for source in (first, second, third):
                store.import_run(source)
            self.assertEqual(len(store.lookup("ABC")), 3)
            self.assertEqual(
                {row["cik"] for row in store.lookup("ABC", "2026-11-27")}, {"0000000123", "0000000456"}
            )
            self.assertEqual(len(store.lookup("ABC", "2020-01-02")), 1)
            self.assertEqual(store.stats()["ticker_dates"], 2)

    def test_new_run_reuses_identical_observation_and_keeps_new_link(self):
        first = self.completed([result()], "first")
        second = self.completed([result(identity="new")], "second")
        with ObservationStore(self.database) as store:
            store.import_run(first)
            store.import_run(second)
            self.assertEqual(store.stats()["observations"], 1)
            self.assertEqual(store.stats()["lineage_links"], 2)

    def test_interruption_rolls_back_rows_and_acknowledgement_then_retry_completes(self):
        directory = self.completed([result()])

        def interrupt():
            raise KeyboardInterrupt()

        with ObservationStore(self.database) as store:
            with self.assertRaises(KeyboardInterrupt):
                store.import_run(directory, before_commit=interrupt)
            self.assertEqual(store.stats()["observations"], 0)
            self.assertEqual(store.stats()["imports"], 0)
        with ObservationStore(self.database) as store:
            self.assertFalse(store.import_run(directory)["import_reused"])
            self.assertEqual(store.stats()["lineage_links"], 1)

    def test_incomplete_or_incompatible_source_fails_without_altering_completed_peers(self):
        with ObservationStore(self.database) as store:
            store.import_run(self.completed([result()], "good"))
            for name, override in (
                ("incomplete", {"complete": False}),
                ("failure", {"failure": {"message": "failure"}}),
                ("version", {"version": 99}),
                ("traversal", {"files": {"results": "../results.json"}}),
                ("lost_projection", {"completed_ranges": 2}),
            ):
                with self.subTest(name=name):
                    directory = self.completed([result()], name, **override)
                    with self.assertRaises(ValueError):
                        store.import_run(directory)
            self.assertEqual(store.stats()["imports"], 1)
            self.assertEqual(store.stats()["observations"], 1)

    def test_database_version_and_paths_fail_closed(self):
        with sqlite3.connect(self.database) as database:
            database.execute("PRAGMA user_version=99")
        with self.assertRaisesRegex(ValueError, "incompatible"):
            ObservationStore(self.database)
        with self.assertRaisesRegex(ValueError, "trial files"):
            ObservationStore(ROOT.parent / "outside-trial.sqlite3")


if __name__ == "__main__":
    unittest.main()

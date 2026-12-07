"""Relational projection, ambiguity, atomic recovery and forbidden upstream work."""

import gzip
import json
import sqlite3
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch

from lookup import ROOT, atomic_json, batch_request_for, cache_name
from meta_plan import export_binding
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
            "provider_matches": [
                {
                    "ticker": ticker,
                    "name": "Example Security",
                    "cik": cik,
                    "composite_figi": "BBG000EXAMPLE",
                    "share_class_figi": "BBG001EXAMPLE",
                    "type": "CS",
                    "primary_exchange": "XNYS",
                    "active": True,
                }
            ],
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
        self.export = self.root / "meta_export"
        self.export.mkdir()
        self.manifest = self.export / "manifest.json"
        self.manifest_body = {
            "schema": "alpaca.security_metadata",
            "version": 4,
            "records_file": "securities.jsonl.gz",
            "extensions": ["asset_snapshots"],
            "catalogue_generation": "test-generation",
            "selection": {"kind": "all_online"},
            "identity_count": 4,
        }
        atomic_json(self.manifest, self.manifest_body)
        securities = [
            {
                "public_id": identity,
                "ticker_ranges": [
                    {
                        "ticker": ticker,
                        "first_session": "2016-01-04",
                        "last_session": "2026-11-27",
                    }
                ],
            }
            for ticker, identity in (("ABC", "identity"), ("ABC", "other"), ("XYZ", "conflict"))
        ]
        with gzip.open(self.export / "securities.jsonl.gz", "wt", encoding="utf-8") as stream:
            for security in securities:
                stream.write(json.dumps(security) + "\n")
        self.binding = export_binding(self.manifest_body)

    def completed(self, rows, name="run", **overrides):
        directory = self.root / name
        summary = {
            "schema": "cik.seek_execution",
            "version": 2,
            "plan_id": name,
            "metadata_export": self.binding,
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
            {
                "schema": "cik.range_observations",
                "version": 2,
                "plan_id": name,
                "metadata_export": self.binding,
                "results": rows,
            },
        )
        return directory

    def test_batch_splits_400_tickers_retains_shared_identity_links_without_upstream_access(self):
        rows = [result(f"T{i:04}", identity=f"id{i}") for i in range(400)]
        rows.append({**rows[0], "range": {**rows[0]["range"], "range_id": "other", "public_id": "other"}})
        directory = self.completed(rows)
        original_read = Path.read_text
        reads = []

        def read(path, *args, **kwargs):
            self.assertIn(path, (self.manifest, directory / "summary.json", directory / "results.json"))
            reads.append(path)
            return original_read(path, *args, **kwargs)

        with (
            ObservationStore(self.database) as store,
            patch.object(Path, "read_text", read),
            patch("lookup.fetch", side_effect=AssertionError("HTTP forbidden")),
            patch("batch_execute.interpret_page", side_effect=AssertionError("reinterpretation forbidden")),
            patch("meta_plan.windows_from_export", side_effect=AssertionError("metadata replay forbidden")),
        ):
            imported = store.import_run(directory, self.manifest)
            self.assertEqual(imported["range_links"], 401)
            self.assertEqual(imported["distinct_observations"], 400)
            self.assertEqual(store.stats()["ticker_dates"], 400)
            observed = store.lookup("T0000")[0]
            self.assertEqual(observed["cik"], "0000000123")
            self.assertEqual(observed["public_ids"], ["id0", "other"])
            self.assertEqual(
                {link["catalogue_generation"] for link in observed["lineage_links"]},
                {"test-generation"},
            )
            self.assertEqual(store.stats()["metadata_exports"], 1)
            self.assertEqual(store.stats()["unbound_imports"], 0)
            self.assertEqual(len(reads), 3)
        with (
            ObservationStore(self.database) as store,
            patch.object(Path, "read_text", side_effect=AssertionError("completed input reopened")),
            patch("observation_store.digest", side_effect=AssertionError("completed projection replayed")),
        ):
            repeated = store.import_run(directory, self.manifest)
            self.assertTrue(repeated["import_reused"])
            self.assertEqual(store.stats()["lineage_links"], 401)

    def test_range_run_rejects_a_different_metadata_export(self):
        directory = self.completed([result()])
        different = {**self.manifest_body, "catalogue_generation": "different"}
        atomic_json(self.manifest, different)
        with ObservationStore(self.database) as store:
            with self.assertRaisesRegex(ValueError, "selected metadata export"):
                store.import_run(directory, self.manifest)
            self.assertEqual(store.stats()["imports"], 0)

    def test_dated_report_rejects_a_different_catalogue_generation(self):
        report = self.root / "wrong-generation.json"
        atomic_json(
            report,
            {
                "schema_version": 1,
                "catalogue_generation": "wrong-generation",
                "started_at": "2026-11-29T00:00:00Z",
                "finished_at": "2026-11-29T00:00:01Z",
                "requested": 0,
                "completed": 0,
                "results": [],
            },
        )
        with ObservationStore(self.database) as store:
            with self.assertRaisesRegex(ValueError, "selected metadata export"):
                store.import_run(report, self.manifest)
            self.assertEqual(store.stats()["imports"], 0)

    def test_legacy_range_run_uses_its_completed_plan_export_binding(self):
        directory = self.completed([result()])
        for name in ("summary.json", "results.json"):
            path = directory / name
            body = json.loads(path.read_text())
            body["version"] = 1
            body.pop("metadata_export")
            atomic_json(path, body)
        plan = self.root / "plan.json"
        atomic_json(
            plan,
            {
                "schema": "cik.super_plan_handoff",
                "version": 1,
                "selector": {"manifest": self.manifest_body},
                "plan_id": "run",
                "plan": {},
            },
        )
        with ObservationStore(self.database) as store:
            with self.assertRaisesRegex(ValueError, "plan-handoff"):
                store.import_run(directory, self.manifest)
            imported = store.import_run(directory, self.manifest, plan_handoff=plan)
            self.assertEqual(imported["metadata_export"], self.binding)
            self.assertEqual(store.lookup("ABC")[0]["public_ids"], ["identity"])

    def test_direct_report_resolves_every_matching_public_id_from_export(self):
        report = {
            "schema_version": 1,
            "started_at": "2026-11-29T00:00:00Z",
            "finished_at": "2026-11-29T00:00:01Z",
            "requested": 1,
            "completed": 1,
            "results": [
                {
                    "ticker": "ABC",
                    "date": "2026-11-27",
                    "request": "GET /v3/reference/tickers/ABC?date=2026-11-27",
                    "http_status": 200,
                    "completed": True,
                    "cik": "0000000123",
                    "received_at_utc": "2026-11-29T00:00:00Z",
                    "provider_ticker": "ABC",
                    "provider_matches": result()["observation"]["provider_matches"],
                }
            ],
        }
        path = self.root / "direct.json"
        atomic_json(path, report)
        with ObservationStore(self.database) as store:
            imported = store.import_run(path, self.manifest)
            self.assertEqual(imported["range_links"], 2)
            self.assertEqual(imported["unlinked_items"], 0)
            self.assertEqual(store.lookup("ABC")[0]["public_ids"], ["identity", "other"])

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
            store.import_run(self.completed(rows), self.manifest)
            for row in rows:
                observed = store.lookup(row["observation"]["ticker"])[0]
                self.assertEqual({key: observed[key] for key in row["observation"]}, row["observation"])
                self.assertIsNone(observed["cik"])

    def test_same_ticker_different_dates_and_conflicting_results_remain_separate(self):
        first = self.completed([result()], "first")
        second = self.completed([result(cik="0000000456")], "second")
        third = self.completed([result(day="2020-01-02")], "third")
        reverted = self.completed([result()], "reverted")
        with ObservationStore(self.database) as store:
            for source in (first, second, third):
                store.import_run(source, self.manifest)
            reactivated = store.import_run(reverted, self.manifest)
            self.assertEqual(reactivated["reactivated_versions"], 1)
            self.assertEqual(len(store.lookup("ABC")), 3)
            self.assertEqual(
                {row["cik"] for row in store.lookup("ABC", "2026-11-27")}, {"0000000123", "0000000456"}
            )
            self.assertEqual(len(store.lookup("ABC", "2020-01-02")), 1)
            self.assertEqual(store.stats()["ticker_dates"], 2)
            versions = store.lookup("ABC", "2026-11-27")
            self.assertEqual([row["version_int"] for row in versions], [1, 2])
            self.assertEqual([row["is_current_version"] for row in versions], [True, False])

    def test_promotes_provider_fields_and_leaves_conflicting_values_null(self):
        consistent = result()
        conflicting = result(ticker="XYZ", identity="conflict")
        conflicting["observation"]["provider_matches"] = [
            {
                "ticker": "XYZ",
                "name": "First",
                "cik": "0000000123",
                "composite_figi": "ONE",
                "active": True,
            },
            {
                "ticker": "XYZ",
                "name": "Second",
                "cik": "0000000123",
                "composite_figi": "TWO",
                "active": False,
            },
        ]
        with ObservationStore(self.database) as store:
            store.import_run(self.completed([consistent, conflicting]), self.manifest)
            observed = store.lookup("ABC")[0]
            self.assertEqual(observed["name"], "Example Security")
            self.assertEqual(observed["composite_figi"], "BBG000EXAMPLE")
            self.assertEqual(observed["share_class_figi"], "BBG001EXAMPLE")
            self.assertEqual(observed["security_type"], "CS")
            self.assertEqual(observed["primary_exchange"], "XNYS")
            self.assertIs(observed["active"], True)
            disputed = store.lookup("XYZ")[0]
            self.assertIsNone(disputed["name"])
            self.assertIsNone(disputed["composite_figi"])
            self.assertIsNone(disputed["active"])
            self.assertEqual(len(disputed["provider_matches"]), 2)

    def test_same_material_result_reuses_version_despite_request_provenance(self):
        first = result()
        second = result(identity="new")
        second["observation"]["retrieved_at"] = "2026-11-29T01:00:00Z"
        second["observation"]["request"] += "&different-page=true"
        second["observation"]["requests"] = [second["observation"]["request"]]
        with ObservationStore(self.database) as store:
            store.import_run(self.completed([first], "first"), self.manifest)
            store.import_run(self.completed([second], "second"), self.manifest)
            observations = store.lookup("ABC")
            self.assertEqual(len(observations), 1)
            self.assertEqual(observations[0]["version_int"], 1)
            self.assertEqual(observations[0]["received_at_utc"], "2026-11-29T00:00:00Z")
            self.assertEqual(observations[0]["last_checked_at_utc"], "2026-11-29T01:00:00Z")

    def test_new_run_reuses_identical_observation_and_keeps_new_link(self):
        first = self.completed([result()], "first")
        second = self.completed([result(identity="new")], "second")
        with ObservationStore(self.database) as store:
            store.import_run(first, self.manifest)
            store.import_run(second, self.manifest)
            self.assertEqual(store.stats()["observations"], 1)
            self.assertEqual(store.stats()["lineage_links"], 2)

    def test_current_cik_carries_only_one_agreed_in_section_value_without_upstream_reads(self):
        rows = [
            result("A", day="2026-11-20"),
            result("B", day="2026-11-20", cik=None, disposition="matched_without_cik"),
            result("C", day="2020-01-02"),
            result("D", day="2026-11-19", cik="0000000456"),
            result("D", day="2026-11-21", cik="0000000456", identity="later"),
            result("E", day="2026-11-19", cik="0000000001"),
            result("E", day="2026-11-21", cik="0000000002", identity="changed"),
        ]
        planned = [
            {
                "range_id": ticker,
                "public_id": ticker,
                "ticker": ticker,
                "first_session": "2026-01-01",
                "last_session": "2026-11-27",
            }
            for ticker in "ABCDE"
        ]
        with ObservationStore(self.database) as store:
            store.import_run(self.completed(rows), self.manifest)
            with (
                patch.object(Path, "read_text", side_effect=AssertionError("source handoff reopened")),
                patch("lookup.fetch", side_effect=AssertionError("HTTP forbidden")),
                patch("observation_store.digest", side_effect=AssertionError("accepted result recalculated")),
            ):
                selected = store.current_cik_carries(planned)
        self.assertEqual(selected["counts"], {"carried_cik": 2, "missing_cik": 2, "conflicting_cik": 1})
        self.assertEqual(
            [(row["range_id"], row["query_date"], row["cik"]) for row in selected["carried_observations"]],
            [("A", "2026-11-20", "0000000123"), ("D", "2026-11-21", "0000000456")],
        )

    def test_listing_scoped_carry_requires_date_exchange_and_classification(self):
        rows = [result(ticker, day="2026-11-20") for ticker in ("GOOD", "WRONG", "NODATE", "NOTYPE")]
        rows[-1]["observation"]["provider_matches"][0]["type"] = None
        ranges = [
            dict(
                range_id=ticker,
                ticker=ticker,
                first_session="2026-01-01",
                last_session="2026-11-27",
                eligible_first_session="2026-11-21" if ticker == "NODATE" else "2026-11-19",
                eligible_last_session="2026-11-22",
                listing_exchange="XNAS" if ticker == "WRONG" else "XNYS",
            )
            for ticker in ("GOOD", "WRONG", "NODATE", "NOTYPE")
        ]
        with ObservationStore(self.database) as store:
            store.import_run(self.completed(rows), self.manifest)
            result_by_range = store.current_cik_carries(ranges)
        self.assertEqual(result_by_range["counts"], {"carried_cik": 1, "missing_cik": 3})
        self.assertEqual(result_by_range["carried_observations"][0]["range_id"], "GOOD")

    def test_imports_completed_individual_report_and_rejects_undated_batch(self):
        request = "GET /v3/reference/tickers/ABC?date=2026-11-27"
        report = {
            "schema_version": 1,
            "started_at": "2026-11-29T00:00:00Z",
            "finished_at": "2026-11-29T00:00:01Z",
            "requested": 1,
            "completed": 1,
            "results": [
                {
                    "ticker": "ABC",
                    "date": "2026-11-27",
                    "request": request,
                    "http_status": 200,
                    "completed": True,
                    "cache_file": cache_name(request),
                    "cik": "0000000123",
                    "received_at_utc": "2026-11-29T00:00:00Z",
                    "provider_ticker": "ABC",
                    "provider_name": "Example Security",
                    "provider_matches": result()["observation"]["provider_matches"],
                }
            ],
        }
        report_path = self.root / "individual.json"
        atomic_json(report_path, report)
        undated = self.root / "undated.json"
        atomic_json(undated, {**report, "kind": "active_batch"})
        with ObservationStore(self.database) as store:
            imported = store.import_run(report_path, self.manifest)
            self.assertEqual(imported["source_items"], 1)
            self.assertEqual(store.lookup("ABC")[0]["composite_figi"], "BBG000EXAMPLE")
            with self.assertRaisesRegex(ValueError, "undated"):
                store.import_run(undated, self.manifest)

    def test_interrupted_range_run_imports_its_completed_peer_rows(self):
        directory = self.completed([result()], complete=False, interrupted=True)
        with ObservationStore(self.database) as store:
            imported = store.import_run(directory, self.manifest)
            self.assertEqual(imported["source_items"], 1)
            self.assertEqual(store.stats()["observations"], 1)

    def test_version_one_database_migrates_without_reopening_sources(self):
        observed = result()["observation"]
        identifier = "legacy-observation"
        source = str(self.root / "legacy-run")
        with sqlite3.connect(self.database) as database:
            database.executescript(
                "CREATE TABLE imports(source TEXT PRIMARY KEY,plan_id TEXT NOT NULL,"
                "imported_at TEXT NOT NULL,summary_json TEXT NOT NULL);"
                "CREATE TABLE observations(observation_id TEXT PRIMARY KEY,provider TEXT NOT NULL,"
                "ticker TEXT NOT NULL,query_date TEXT NOT NULL,retrieved_at TEXT,"
                "disposition TEXT NOT NULL,cik TEXT,result_json TEXT NOT NULL);"
                "CREATE TABLE lineage_links(source TEXT NOT NULL REFERENCES imports(source),"
                "range_id TEXT NOT NULL,public_id TEXT NOT NULL,observation_id TEXT NOT NULL "
                "REFERENCES observations(observation_id),range_json TEXT NOT NULL,"
                "PRIMARY KEY(source,range_id));"
                "PRAGMA user_version=1;"
            )
            database.execute(
                "INSERT INTO imports VALUES(?,?,?,?)",
                (source, "legacy", "2026-11-29T00:00:00Z", '{"legacy":true}'),
            )
            database.execute(
                "INSERT INTO observations VALUES(?,?,?,?,?,?,?,?)",
                (
                    identifier,
                    "https://api.massive.com",
                    "ABC",
                    "2026-11-27",
                    observed["retrieved_at"],
                    observed["disposition"],
                    observed["cik"],
                    json.dumps(observed),
                ),
            )
            database.execute(
                "INSERT INTO lineage_links VALUES(?,?,?,?,?)",
                (source, "range", "identity", identifier, '{"range_id":"range"}'),
            )
        with ObservationStore(self.database) as store:
            migrated = store.lookup("ABC")[0]
            self.assertEqual(migrated["version_int"], 1)
            self.assertIs(migrated["is_current_version"], True)
            self.assertEqual(migrated["composite_figi"], "BBG000EXAMPLE")
            self.assertEqual(migrated["last_checked_at_utc"], observed["retrieved_at"])
            self.assertEqual(store.db.execute("PRAGMA user_version").fetchone()[0], 3)
            self.assertEqual(store.stats()["unbound_imports"], 1)

    def test_interruption_rolls_back_rows_and_acknowledgement_then_retry_completes(self):
        directory = self.completed([result()])

        def interrupt():
            raise KeyboardInterrupt()

        with ObservationStore(self.database) as store:
            with self.assertRaises(KeyboardInterrupt):
                store.import_run(directory, self.manifest, before_commit=interrupt)
            self.assertEqual(store.stats()["observations"], 0)
            self.assertEqual(store.stats()["imports"], 0)
        with ObservationStore(self.database) as store:
            self.assertFalse(store.import_run(directory, self.manifest)["import_reused"])
            self.assertEqual(store.stats()["lineage_links"], 1)

    def test_incomplete_or_incompatible_source_fails_without_altering_completed_peers(self):
        with ObservationStore(self.database) as store:
            store.import_run(self.completed([result()], "good"), self.manifest)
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
                        store.import_run(directory, self.manifest)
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

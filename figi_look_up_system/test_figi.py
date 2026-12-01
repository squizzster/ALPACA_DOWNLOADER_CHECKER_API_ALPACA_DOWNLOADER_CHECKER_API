"""Source binding, HTTP validation, versioning and cross-provider query tests."""

import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from http.client import IncompleteRead
from io import StringIO
from pathlib import Path

from figi import (
    HTTP_CACHE_VERSION,
    ORIGIN,
    RATE_LIMITS,
    ROOT,
    VERSION,
    ExperimentStore,
    NoRedirect,
    RequestWindow,
    atomic_json,
    cache_name,
    canonical,
    ingest_mapping_cache,
    main,
    mapping_jobs,
    mapping_request,
    request_options,
    run_experiment,
    select_provider_universe,
    select_source,
    strict_json,
    update_expanded_universe,
    validate_mapping,
)

FIRST = "BBG009S3NB21"
SECOND = "BBG009S39JY5"
OLD = "BBG001S902J2"


class FigiExperimentTests(unittest.TestCase):
    def setUp(self):
        parent = ROOT / "test_tmp"
        parent.mkdir(exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=parent)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "cik.sqlite3"
        self.target = self.root / "figi.sqlite3"
        self._create_source()

    def run_trial(self, *args, **kwargs):
        kwargs.setdefault("cache_root", self.root)
        return run_experiment(*args, **kwargs)

    def _create_source(self):
        with sqlite3.connect(self.source) as database:
            database.executescript(
                "PRAGMA user_version=3;"
                "CREATE TABLE metadata_exports(export_id TEXT PRIMARY KEY,catalogue_generation TEXT NOT NULL,"
                "source_selection_json TEXT NOT NULL,identity_count INTEGER NOT NULL,manifest_json TEXT NOT NULL);"
                "CREATE TABLE imports(source TEXT PRIMARY KEY,plan_id TEXT NOT NULL,imported_at TEXT NOT NULL,"
                "summary_json TEXT NOT NULL,export_id TEXT,meta_export_path TEXT);"
                "CREATE TABLE observations(id INTEGER PRIMARY KEY,ticker TEXT NOT NULL,query_date TEXT NOT NULL,"
                "cik TEXT,composite_figi TEXT,share_class_figi TEXT,security_type TEXT,primary_exchange TEXT,"
                "active INTEGER,name TEXT,result_digest TEXT NOT NULL);"
                "CREATE TABLE lineage_links(source TEXT NOT NULL,range_id TEXT NOT NULL,public_id TEXT NOT NULL,"
                "observation_id INTEGER NOT NULL,range_json TEXT NOT NULL);"
            )
            self._add_import(
                database,
                "old-run",
                "2026-11-29T00:00:00+00:00",
                [(1, "BRK.A", "0001067983", "BBG000DWCFL4", OLD, "old-public")],
            )
            current = [
                (2, "GOOG", "0001652044", "BBG009S3NB30", FIRST, "goog-public"),
                (3, "GOOGL", "0001652044", "BBG009S39JX6", SECOND, "googl-public"),
            ]
            current.extend(
                (
                    1000 + number,
                    f"TEST{number}",
                    f"{number:010d}",
                    f"BBGYYYYY{number:04d}",
                    f"BBGZZZZZ{number:04d}",
                    f"test-public-{number}",
                )
                for number in range(101)
            )
            self._add_import(
                database,
                "new-run",
                "2026-12-01T00:00:00+00:00",
                current,
            )
            database.execute(
                "INSERT INTO lineage_links VALUES(?,?,?,?,?)",
                ("new-run", "second-goog-range", "other-public", 2, "{}"),
            )

    @staticmethod
    def _add_import(database, source, imported_at, rows):
        export_id = source + "-export"
        database.execute(
            "INSERT INTO metadata_exports VALUES(?,?,?,?,?)",
            (export_id, source + "-generation", '{"kind":"all_online"}', len(rows), "{}"),
        )
        database.execute(
            "INSERT INTO imports VALUES(?,?,?,?,?,?)",
            (
                source,
                source + "-plan",
                imported_at,
                '{"schema":"cik.observation_import"}',
                export_id,
                "/data/alpaca/exports/metadata/manifest.json",
            ),
        )
        for identifier, ticker, cik, composite, share_class, public_id in rows:
            database.execute(
                "INSERT INTO observations VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (
                    identifier,
                    ticker,
                    "2026-11-27",
                    cik,
                    composite,
                    share_class,
                    "CS",
                    "XNAS",
                    1,
                    ticker + " Incorporated",
                    f"digest-{identifier}",
                ),
            )
            database.execute(
                "INSERT INTO lineage_links VALUES(?,?,?,?,?)",
                (source, f"range-{identifier}", public_id, identifier, "{}"),
            )

    @staticmethod
    def response(
        jobs,
        *,
        suffix="",
        mismatch=False,
        error=False,
        warning=False,
        ticker_overrides=None,
        status=200,
        headers=None,
    ):
        ticker_overrides = ticker_overrides or {}
        results = []
        for job in jobs:
            if warning:
                results.append({"warning": "No identifier found."})
                continue
            if error:
                results.append({"error": "No identifier found."})
                continue
            value = SECOND if mismatch else job["idValue"]
            ticker = ticker_overrides.get(job["idValue"], "GOOG" if job["idValue"] == FIRST else "GOOGL")
            composite = (
                "BBG009S3NB30"
                if job["idValue"] == FIRST
                else "BBG009S39JX6"
                if job["idValue"] == SECOND
                else job["idValue"]
            )
            results.append(
                {
                    "data": [
                        {
                            "figi": composite,
                            "compositeFIGI": composite,
                            "shareClassFIGI": value,
                            "ticker": ticker,
                            "name": ticker + " CLASS" + suffix,
                            "exchCode": "US",
                            "securityType": "Common Stock",
                            "securityType2": "Common Stock",
                            "marketSector": "Equity",
                            "securityDescription": ticker,
                            "uniqueIDFutOpt": "provider-field-" + ticker,
                        }
                    ]
                }
            )
        return {
            "schema_version": HTTP_CACHE_VERSION,
            "origin": ORIGIN,
            "request": mapping_request(jobs),
            "http_status": status,
            "retrieved_at": "2026-12-01T01:00:00+00:00",
            "headers": headers or {},
            "body": canonical(results),
        }

    def test_source_selection_uses_one_completed_import_and_preserves_links(self):
        selected = select_source(self.source, figis=[FIRST])
        self.assertEqual(selected["source_import"], "new-run")
        self.assertEqual(selected["figis"], [FIRST])
        self.assertEqual(
            selected["inputs"][FIRST][0]["links"],
            [
                {"public_id": "goog-public", "range_id": "range-2"},
                {"public_id": "other-public", "range_id": "second-goog-range"},
            ],
        )
        limited = select_source(self.source, limit=1)
        self.assertEqual(limited["figis"], [SECOND])
        self.assertEqual(len(select_source(self.source, all_figis=True)["figis"]), 103)
        old = select_source(self.source, source_import="old-run", figis=[OLD])
        self.assertEqual(old["source_import"], "old-run")
        with self.assertRaisesRegex(ValueError, "absent"):
            select_source(self.source, figis=[OLD])

    def test_mapping_contract_and_cross_provider_queries(self):
        calls = []

        def transport(jobs, key):
            self.assertEqual(key, "secret")
            calls.append(jobs)
            return self.response(jobs)

        summary = self.run_trial(
            self.source,
            self.target,
            figis=[FIRST, SECOND],
            key="secret",
            transport=transport,
        )
        self.assertEqual(summary["queried_figis"], 2)
        self.assertEqual(summary["record_count"], 2)
        self.assertEqual(len(calls), 1)
        self.assertEqual(
            [job["idValue"] for job in calls[0]],
            sorted([FIRST, SECOND]),
        )
        self.assertTrue(all(job["idType"] == "ID_BB_GLOBAL_SHARE_CLASS_LEVEL" for job in calls[0]))
        self.assertTrue(all(set(job) == {"idType", "idValue"} for job in calls[0]))
        with ExperimentStore(self.target) as store:
            self.assertEqual(store.stats()["current_figis"], 2)
            comparison = store.compare(FIRST)["comparisons"][0]
            self.assertEqual(comparison["massive"]["ciks"], ["0001652044"])
            self.assertEqual(comparison["alpaca"]["public_ids"], ["goog-public", "other-public"])
            self.assertEqual(
                comparison["exact_comparison"]["massive_composites_present_in_openfigi"],
                {"BBG009S3NB30": True},
            )
            self.assertEqual(
                comparison["exact_comparison"]["massive_tickers_present_in_openfigi"], {"GOOG": True}
            )
            self.assertEqual(store.search(cik="0001652044")["match_count"], 2)
            self.assertEqual(store.search(public_id="goog-public")["match_count"], 1)
            self.assertEqual(store.search(figi="BBG009S3NB30")["match_count"], 1)
            limited = store.search(cik="0001652044", limit=1)
            self.assertEqual(limited["match_count"], 2)
            self.assertEqual(limited["returned_matches"], 1)
            self.assertTrue(limited["truncated"])
        with redirect_stdout(StringIO()):
            self.assertEqual(main(["lookup", FIRST, "--database", str(self.target)]), 0)
        reused = self.run_trial(
            self.source,
            self.target,
            figis=[FIRST, SECOND],
            transport=lambda *_: self.fail("completed run repeated HTTP"),
        )
        self.assertTrue(reused["run_reused"])
        self.assertEqual(len(calls), 1)

    def test_refresh_versions_changed_result_and_reuses_identical_result(self):
        self.run_trial(
            self.source,
            self.target,
            figis=[FIRST],
            key="secret",
            transport=lambda jobs, _: self.response(jobs),
        )
        changed = self.run_trial(
            self.source,
            self.target,
            figis=[FIRST],
            refresh=True,
            key="secret",
            transport=lambda jobs, _: self.response(jobs, suffix=" UPDATED"),
        )
        self.assertEqual(changed["queried_figis"], 1)
        self.run_trial(
            self.source,
            self.target,
            figis=[FIRST],
            refresh=True,
            key="secret",
            transport=lambda jobs, _: self.response(jobs, suffix=" UPDATED"),
        )
        with ExperimentStore(self.target) as store:
            versions = store.lookup(FIRST)
            self.assertEqual([row["version"] for row in versions], [1, 2])
            self.assertEqual([row["current"] for row in versions], [False, True])
            self.assertEqual(store.stats()["observations"], 2)

    def test_bulk_mapping_batches_and_resumes_completed_runs(self):
        calls = []

        def transport(jobs, _):
            calls.append(jobs)
            return self.response(jobs)

        summary = self.run_trial(
            self.source,
            self.target,
            all_figis=True,
            key="secret",
            transport=transport,
        )
        self.assertEqual(summary["schema"], "figi.experiment_batch_operation")
        self.assertEqual(summary["batch_count"], 2)
        self.assertEqual(summary["queried_figis"], 103)
        self.assertEqual([len(jobs) for jobs in calls], [100, 3])
        reused = self.run_trial(
            self.source,
            self.target,
            all_figis=True,
            transport=lambda *_: self.fail("completed batches repeated HTTP"),
        )
        self.assertTrue(reused["all_runs_reused"])

    def test_provider_only_expanded_universe_resumes_without_upstream_links(self):
        universe = select_provider_universe(self.source)
        self.assertEqual(universe["source_import"], "new-run")
        self.assertEqual(len(universe["figis"]), 103)
        interrupted_calls = []

        def interrupted(jobs, _):
            interrupted_calls.append(jobs)
            if len(interrupted_calls) == 2:
                raise RuntimeError("synthetic interruption")
            return self.response(jobs)

        with self.assertRaisesRegex(RuntimeError, "synthetic interruption"):
            update_expanded_universe(
                self.source,
                self.target,
                key="secret",
                transport=interrupted,
                cache_root=self.root,
            )
        self.assertEqual([len(jobs) for jobs in interrupted_calls], [100, 3])
        with ExperimentStore(self.target) as store:
            self.assertEqual(store.stats()["include_unlisted_observations"], 100)
            self.assertEqual(store.stats()["provider_cache_imports"], 1)
            self.assertEqual(store.stats()["source_selections"], 0)
            self.assertEqual(store.stats()["source_observations"], 0)
            self.assertEqual(store.stats()["source_links"], 0)
            self.assertEqual(store.stats()["runs"], 0)

        resumed_calls = []

        def resumed(jobs, _):
            resumed_calls.append(jobs)
            return self.response(jobs)

        summary = update_expanded_universe(
            self.source,
            self.target,
            key="secret",
            transport=resumed,
            cache_root=self.root,
        )
        self.assertEqual([len(jobs) for jobs in resumed_calls], [3])
        self.assertTrue(summary["provider_only"])
        self.assertFalse(summary["upstream_rows_or_links_retained"])
        self.assertTrue(summary["complete"])
        self.assertEqual(summary["selected_figis"], 103)
        self.assertEqual(summary["carried_figis"], 100)
        self.assertEqual(summary["processed_figis"], 3)
        self.assertEqual(summary["scope"]["observed_figis"], 103)
        self.assertEqual(summary["scope"]["mapped_figis"], 103)
        self.assertEqual(summary["scope"]["record_count"], 103)
        self.assertEqual(summary["scope"]["cache_files"], 2)
        with ExperimentStore(self.target) as store:
            stats = store.stats()
            self.assertEqual(stats["include_unlisted_observations"], 103)
            self.assertEqual(stats["provider_cache_imports"], 2)
            self.assertEqual(stats["source_selections"], 0)
            self.assertEqual(stats["runs"], 0)
            raw_record = strict_json(store.db.execute("SELECT record_json FROM records LIMIT 1").fetchone()[0])
            self.assertTrue(raw_record["uniqueIDFutOpt"].startswith("provider-field-"))
            self.assertEqual(
                store.db.execute("SELECT count(*) FROM run_results").fetchone()[0],
                0,
            )
        reused = update_expanded_universe(
            self.source,
            self.target,
            transport=lambda *_: self.fail("accepted expanded scope repeated HTTP"),
            cache_root=self.root,
        )
        self.assertEqual(reused["carried_figis"], 103)
        self.assertEqual(reused["processed_figis"], 0)
        self.assertEqual(reused["network_requests"], 0)

    def test_local_search_includes_openfigi_tickers(self):
        self.run_trial(
            self.source,
            self.target,
            figis=[SECOND],
            key="secret",
            transport=lambda jobs, _: self.response(jobs, ticker_overrides={SECOND: "OPENONLY"}),
        )
        with ExperimentStore(self.target) as store:
            self.assertEqual(store.search(ticker="OPENONLY")["match_count"], 1)

    def test_mismatched_provider_identity_fails_before_publication(self):
        with self.assertRaisesRegex(ValueError, "different share-class"):
            self.run_trial(
                self.source,
                self.target,
                figis=[FIRST],
                key="secret",
                transport=lambda jobs, _: self.response(jobs, mismatch=True),
            )
        with ExperimentStore(self.target) as store:
            self.assertEqual(store.stats()["runs"], 0)
            self.assertEqual(store.stats()["observations"], 0)

    def test_completed_negative_mapping_is_retained(self):
        summary = self.run_trial(
            self.source,
            self.target,
            figis=[FIRST],
            key="secret",
            transport=lambda jobs, _: self.response(jobs, error=True),
        )
        self.assertEqual(summary["errors"], 1)
        self.assertEqual(summary["mapped_figis"], 0)
        with ExperimentStore(self.target) as store:
            self.assertEqual(store.lookup(FIRST)[0]["error"], "No identifier found.")

    def test_unlisted_scope_is_explicit_provider_only_sql_evidence(self):
        calls = []

        def missing(jobs, _):
            calls.append(jobs)
            return self.response(jobs, warning=True)

        def expanded(jobs, _):
            calls.append(jobs)
            return self.response(jobs)

        self.run_trial(
            self.source,
            self.target,
            figis=[FIRST],
            key="secret",
            transport=missing,
        )
        self.run_trial(
            self.source,
            self.target,
            figis=[FIRST],
            include_unlisted_equities=True,
            key="secret",
            transport=expanded,
        )
        self.assertEqual(set(calls[0][0]), {"idType", "idValue"})
        self.assertIs(calls[1][0]["includeUnlistedEquities"], True)
        with ExperimentStore(self.target) as store:
            scopes = store.db.execute(
                "SELECT include_unlisted_equities,exchange_code,mic_code,request_options_json "
                "FROM observations ORDER BY include_unlisted_equities"
            ).fetchall()
            self.assertEqual([row["include_unlisted_equities"] for row in scopes], [0, 1])
            self.assertEqual([row["exchange_code"] for row in scopes], [None, None])
            self.assertEqual([row["mic_code"] for row in scopes], [None, None])
            self.assertEqual(
                strict_json(scopes[1]["request_options_json"]),
                {
                    "id_type": "ID_BB_GLOBAL_SHARE_CLASS_LEVEL",
                    "include_unlisted_equities": True,
                },
            )
            visibility = store.visibility(FIRST)[0]
            self.assertEqual(visibility["openfigi_visibility"], "expanded_only")
            self.assertEqual(visibility["default_record_count"], 0)
            self.assertEqual(visibility["expanded_record_count"], 1)
            view_sql = store.db.execute(
                "SELECT sql FROM sqlite_master WHERE type='view' AND name='openfigi_visibility'"
            ).fetchone()[0]
            self.assertNotIn("source_", view_sql.lower())
            self.assertNotIn("run_", view_sql.lower())

    def test_mixed_raw_cache_import_is_idempotent_and_does_not_repeat_http(self):
        self.run_trial(
            self.source,
            self.target,
            figis=[FIRST],
            key="secret",
            transport=lambda jobs, _: self.response(jobs, warning=True),
        )
        jobs = [
            {
                "idType": "ID_BB_GLOBAL_SHARE_CLASS_LEVEL",
                "idValue": FIRST,
                "includeUnlistedEquities": True,
            },
            {
                "idType": "ID_BB_GLOBAL_SHARE_CLASS_LEVEL",
                "idValue": FIRST,
                "exchCode": "US",
            },
            {
                "idType": "ID_BB_GLOBAL_SHARE_CLASS_LEVEL",
                "idValue": FIRST,
                "exchCode": "US",
                "includeUnlistedEquities": True,
            },
        ]
        record = self.response(jobs)
        body = strict_json(record["body"])
        body[1] = {"warning": "No identifier found."}
        record["body"] = canonical(body)
        filename = cache_name(mapping_request(jobs))
        path = self.root / "http_cache" / filename
        atomic_json(path, record)
        imported = ingest_mapping_cache(filename, self.target, cache_root=self.root)
        self.assertFalse(imported["import_reused"])
        self.assertTrue(imported["provider_only"])
        self.assertEqual(imported["jobs"], 3)
        self.assertEqual(imported["openfigi_visibility"], {"expanded_only": 1})
        path.unlink()
        reused = ingest_mapping_cache(filename, self.target, cache_root=self.root)
        self.assertTrue(reused["import_reused"])
        with ExperimentStore(self.target) as store:
            self.assertEqual(store.stats()["provider_cache_imports"], 1)
            self.assertEqual(store.stats()["include_unlisted_observations"], 2)
            self.assertEqual(store.db.execute("SELECT count(*) FROM runs").fetchone()[0], 1)
            self.assertEqual(store.db.execute("SELECT count(*) FROM run_results").fetchone()[0], 1)
            scopes = store.db.execute(
                "SELECT include_unlisted_equities,exchange_code,mic_code FROM observations "
                "WHERE share_class_figi=? ORDER BY options_digest",
                (FIRST,),
            ).fetchall()
            self.assertEqual(len(scopes), 4)
            self.assertEqual(store.visibility(FIRST)[0]["openfigi_visibility"], "expanded_only")

    def test_raw_md5_cache_is_exact_and_reused_by_a_new_sqlite_consumer(self):
        jobs = mapping_jobs([FIRST], request_options())
        request = mapping_request(jobs)
        filename = cache_name(request)
        first = self.run_trial(
            self.source,
            self.target,
            figis=[FIRST],
            key="secret",
            transport=lambda selected, _: self.response(selected),
        )
        self.assertEqual(first["network_requests"], 1)
        self.assertRegex(filename, r"^[0-9a-f]{32}\.json$")
        cached = strict_json((self.root / "http_cache" / filename).read_text())
        self.assertEqual(cached["origin"], ORIGIN)
        self.assertEqual(cached["request"], request)
        second_target = self.root / "second.sqlite3"
        second = self.run_trial(
            self.source,
            second_target,
            figis=[FIRST],
            transport=lambda *_: self.fail("raw cache hit repeated HTTP"),
        )
        self.assertEqual(second["http_cache_hits"], 1)
        self.assertEqual(second["network_requests"], 0)
        with ExperimentStore(second_target) as store:
            self.assertEqual(store.lookup(FIRST)[0]["cache_file"], filename)

    def test_version_two_sqlite_migrates_request_scope_without_requerying(self):
        self.run_trial(
            self.source,
            self.target,
            figis=[FIRST],
            key="secret",
            transport=lambda jobs, _: self.response(jobs),
        )
        with sqlite3.connect(self.target) as database:
            database.execute("PRAGMA foreign_keys=OFF")
            database.execute("PRAGMA legacy_alter_table=ON")
            database.execute("DROP VIEW openfigi_visibility")
            database.execute("DROP TABLE provider_cache_imports")
            database.execute("ALTER TABLE observations RENAME TO observations_v3")
            database.execute(
                "CREATE TABLE observations(id INTEGER PRIMARY KEY AUTOINCREMENT,share_class_figi TEXT NOT NULL,"
                "options_digest TEXT NOT NULL,version_int INTEGER NOT NULL,is_current_version INTEGER NOT NULL "
                "CHECK(is_current_version IN (0,1)),first_received_at TEXT NOT NULL,last_checked_at TEXT NOT NULL,"
                "response_digest TEXT NOT NULL,cache_file TEXT,warning TEXT,error TEXT,response_json TEXT NOT NULL,"
                "UNIQUE(share_class_figi,options_digest,version_int),"
                "UNIQUE(share_class_figi,options_digest,response_digest))"
            )
            database.execute(
                "INSERT INTO observations SELECT id,share_class_figi,options_digest,version_int,"
                "is_current_version,first_received_at,last_checked_at,response_digest,cache_file,warning,error,"
                "response_json FROM observations_v3"
            )
            database.execute("DROP TABLE observations_v3")
            database.execute(
                "CREATE UNIQUE INDEX current_figi_options ON observations(share_class_figi,options_digest) "
                "WHERE is_current_version=1"
            )
            database.execute("PRAGMA user_version=2")
        with ExperimentStore(self.target, readonly=True) as store:
            self.assertEqual(store.schema_version, 2)
            self.assertEqual(store.stats()["provider_cache_imports"], 0)
        with ExperimentStore(self.target) as store:
            self.assertEqual(store.schema_version, 3)
            self.assertEqual(store.visibility(FIRST)[0]["openfigi_visibility"], "default_visible")
        with sqlite3.connect(self.target) as database:
            columns = {row[1] for row in database.execute("PRAGMA table_info(observations)")}
            self.assertIn("cache_file", columns)
            self.assertIn("include_unlisted_equities", columns)
            self.assertIn("request_options_json", columns)
            self.assertEqual(database.execute("PRAGMA user_version").fetchone()[0], 3)

    def test_readonly_inspection_does_not_create_a_database(self):
        missing = self.root / "missing.sqlite3"
        with self.assertRaises(sqlite3.OperationalError):
            ExperimentStore(missing, readonly=True)
        self.assertFalse(missing.exists())

    def test_json_redirect_version_and_request_guards(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            strict_json('{"a":1,"a":2}')
        with self.assertRaisesRegex(ValueError, "nonfinite"):
            strict_json('{"a":NaN}')
        self.assertIsNone(NoRedirect().redirect_request(None, None, 302, "", {}, "https://other"))
        options = request_options()
        self.assertEqual(
            mapping_jobs([FIRST], options),
            [{"idType": "ID_BB_GLOBAL_SHARE_CLASS_LEVEL", "idValue": FIRST}],
        )
        self.assertEqual(
            mapping_jobs([FIRST], request_options(include_unlisted_equities=True)),
            [
                {
                    "idType": "ID_BB_GLOBAL_SHARE_CLASS_LEVEL",
                    "idValue": FIRST,
                    "includeUnlistedEquities": True,
                }
            ],
        )
        jobs = mapping_jobs([FIRST], request_options())
        with self.assertRaisesRegex(ValueError, "requested jobs"):
            validate_mapping({"retrieved_at": "now", "response": []}, jobs)
        changelog = json.loads((ROOT / "change_log.json").read_text())
        self.assertEqual(VERSION, len(changelog))
        self.assertEqual(canonical(changelog), canonical(json.loads(canonical(changelog))))

    def test_endpoint_rate_windows_are_explicit(self):
        self.assertEqual(RATE_LIMITS["mapping"]["requests"], 250)
        self.assertEqual(RATE_LIMITS["search_filter"]["requests"], 20)
        now = [0.0]
        waits = []

        def sleep(seconds):
            waits.append(seconds)
            now[0] += seconds

        state = self.root / "rate.json"
        limiter = RequestWindow(
            {"requests": 2, "seconds": 60}, state_path=state, clock=lambda: now[0], sleep=sleep
        )
        limiter.acquire()
        limiter.acquire()
        limiter = RequestWindow(
            {"requests": 2, "seconds": 60}, state_path=state, clock=lambda: now[0], sleep=sleep
        )
        limiter.acquire()
        self.assertEqual(sum(waits), 60.0)
        self.assertLessEqual(max(waits), 10)

    def test_incomplete_or_malformed_http_body_is_retried_before_cache_acceptance(self):
        attempts = []

        class Limiter:
            def __init__(self):
                self.cooldowns = []

            def acquire(self):
                return None

            def observe(self, _):
                return None

            def defer(self, seconds):
                self.cooldowns.append(seconds)

        limiter = Limiter()

        def transport(jobs, _):
            attempts.append(jobs)
            if len(attempts) == 1:
                raise IncompleteRead(b"partial")
            if len(attempts) == 2:
                record = self.response(jobs)
                record["body"] = "[]"
                return record
            return self.response(jobs)

        summary = self.run_trial(
            self.source,
            self.target,
            figis=[FIRST],
            key="secret",
            transport=transport,
            limiter=limiter,
        )
        self.assertEqual(summary["network_requests"], 3)
        self.assertEqual(len(attempts), 3)
        self.assertEqual(limiter.cooldowns, [2, 4])
        with ExperimentStore(self.target) as store:
            self.assertEqual(store.stats()["observations"], 1)


if __name__ == "__main__":
    unittest.main()
